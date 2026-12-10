package contract

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/payment/rpc/paymentpb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/paymentsaga"
	"github.com/go-sql-driver/mysql"
	"github.com/segmentio/kafka-go"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestStage08PaymentSaga(t *testing.T) {
	work := os.Getenv("HMDP_STAGE08_WORK")
	if work == "" {
		t.Skip("run scripts/stage7-local.sh payment")
	}
	timeout := 210 * time.Second
	if os.Getenv("HMDP_PAYMENT_ATTEMPTS_TEST") == "1" {
		timeout = 320 * time.Second
	}
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	defer cancel()
	open := func(name string) *sql.DB {
		options := mysql.NewConfig()
		options.User, options.Net, options.Addr, options.DBName = "root", "unix", filepath.Join(work, "mysql.sock"), name
		db, err := sql.Open("mysql", options.FormatDSN())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		return db
	}
	tradeDB := open(os.Getenv("MYSQL_DATABASE"))
	paymentDB := open(os.Getenv("HMDP_STAGE08_PAYMENT_DB"))
	execute := func(db *sql.DB, query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	number := func(db *sql.DB, query string, args ...any) int {
		t.Helper()
		var result int
		if err := db.QueryRowContext(ctx, query, args...).Scan(&result); err != nil {
			t.Fatal(err)
		}
		return result
	}
	client := &http.Client{Timeout: 8 * time.Second}
	httpRequest := func(method, path string, user int, keys ...string) (int, map[string]any, error) {
		request, err := http.NewRequestWithContext(ctx, method, "http://"+os.Getenv("HTTP_ADDR")+path, nil)
		if err != nil {
			return 0, nil, err
		}
		if user != 0 {
			request.Header.Set("Authorization", "Bearer stage7-"+strconv.Itoa(user))
		}
		if len(keys) == 1 {
			request.Header.Set("Idempotency-Key", keys[0])
		}
		res, err := client.Do(request)
		if err != nil {
			return 0, nil, err
		}
		defer res.Body.Close()
		var payload struct {
			Data     map[string]any
			ErrorMsg string
		}
		if err := json.NewDecoder(res.Body).Decode(&payload); err != nil {
			return res.StatusCode, nil, err
		}
		return res.StatusCode, payload.Data, nil
	}
	request := func(method, path string, user int, want ...int) map[string]any {
		t.Helper()
		code, data, err := httpRequest(method, path, user)
		for _, allowed := range want {
			if code == allowed && err == nil {
				return data
			}
		}
		t.Fatalf("%s %s user=%d code=%d data=%v err=%v, expected %v", method, path, user, code, data, err, want)
		return nil
	}
	conn, err := grpc.NewClient(os.Getenv("HMDP_STAGE08_PAYMENT_ADDR"), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	provider := paymentpb.NewPaymentClient(conn)
	trusted := metadata.AppendToOutgoingContext(ctx, auth.CallerTokenMetadata, os.Getenv("HMDP_PAYMENT_RPC_CALLER_TOKEN"))
	if _, err := provider.GetPayment(ctx, &paymentpb.PaymentID{Id: strings.Repeat("A", 26)}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("unauthenticated provider call: %v", err)
	}
	capture := func(id, event string) error {
		_, err := provider.Capture(trusted, &paymentpb.CaptureRequest{PaymentId: id, EventId: event})
		return err
	}
	worker := func(binary, attempt string, environment ...string) (func(), string) {
		t.Helper()
		path := filepath.Join(work, binary+"-"+attempt+".log")
		log, err := os.Create(path)
		if err != nil {
			t.Fatal(err)
		}
		binaryDir := work
		if rollback := os.Getenv("HMDP_PAYMENT_ROLLBACK_BIN_DIR"); rollback != "" && binary == "payment-worker" && attempt == "resume" {
			binaryDir = rollback
		}
		cmd := exec.CommandContext(ctx, filepath.Join(binaryDir, binary))
		cmd.Env = append(os.Environ(), environment...)
		cmd.Stdout, cmd.Stderr = log, log
		if err := cmd.Start(); err != nil {
			log.Close()
			t.Fatal(err)
		}
		log.Close()
		stopped := false
		stop := func() {
			if !stopped {
				stopped = true
				_ = cmd.Process.Kill()
				_ = cmd.Wait()
			}
		}
		t.Cleanup(stop)
		return stop, path
	}
	tradeWorker := func(attempt string) func() {
		stop, _ := worker("trade-worker", attempt)
		awaitStage08(t, ctx, "Trade worker ready", func() bool {
			res, err := client.Get("http://" + os.Getenv("WORKER_HEALTH_ADDR") + "/health/ready")
			if err != nil {
				return false
			}
			res.Body.Close()
			return res.StatusCode == http.StatusOK
		})
		return stop
	}
	paymentWorker := func(attempt string) (func(), string) {
		return worker("payment-worker", attempt, "MYSQL_DATABASE="+os.Getenv("HMDP_STAGE08_PAYMENT_DB"),
			"MYSQL_USER="+os.Getenv("HMDP_STAGE08_PAYMENT_USER"), "MYSQL_PASSWORD="+os.Getenv("HMDP_STAGE08_PAYMENT_PASSWORD"))
	}
	broker := kafka.TCP(strings.Split(os.Getenv("KAFKA_BROKERS"), ",")...)
	publish := func(topic string, event paymentsaga.Event) {
		t.Helper()
		writer := &kafka.Writer{Addr: broker, Topic: topic, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll, BatchTimeout: 10 * time.Millisecond}
		defer writer.Close()
		data, err := json.Marshal(event)
		if err != nil {
			t.Fatal(err)
		}
		if err := writer.WriteMessages(ctx, kafka.Message{Key: []byte(event.OrderID), Value: data}); err != nil {
			t.Fatal(err)
		}
	}
	version := 1
	commandTopic, resultTopic := paymentsaga.Commands, paymentsaga.Results
	commandGroup, resultGroup := "hmdp-payment-commands-v1", "hmdp-trade-payment-results-v1"
	if os.Getenv("HMDP_PAYMENT_EXPIRY_TEST") == "1" {
		version = 2
		commandTopic, resultTopic = paymentsaga.CommandsV2, paymentsaga.ResultsV2
		commandGroup, resultGroup = "hmdp-payment-commands-v2", "hmdp-trade-payment-results-v2"
	}
	var orders [4]string
	stopTrade := tradeWorker("initial")
	// Keep the initial Redis reservation pending until an order worker starts again.
	stopTrade()
	orders[0] = request("POST", "/voucher-order/seckill/"+os.Getenv("HMDP_STAGE08_VOUCHER"), 1, 202)["orderId"].(string)
	request("POST", "/voucher-order/"+orders[0]+"/payment", 1, 409)
	request("POST", "/voucher-order/"+orders[0]+"/payment", 2, 404)
	stopTrade = tradeWorker("confirm")
	for i := 1; i < len(orders); i++ {
		orders[i] = request("POST", "/voucher-order/seckill/"+os.Getenv("HMDP_STAGE08_VOUCHER"), i+1, 202)["orderId"].(string)
	}
	for i, order := range orders {
		awaitStage08(t, ctx, "confirmed order", func() bool {
			return request("GET", "/voucher-order/"+order, i+1, 200)["status"] == "confirmed"
		})
	}
	stopTrade()
	var payments [4]string
	for i, order := range orders {
		path := "/voucher-order/" + order + "/payment"
		row := request("POST", path, i+1, 202)
		payments[i] = row["paymentId"].(string)
		if row["amount"] != float64(1234) || request("POST", path, i+1, 202)["paymentId"] != payments[i] {
			t.Fatalf("payment price or identity changed: %v", row)
		}
	}
	if number(tradeDB, "SELECT COUNT(*) FROM payment_event_outbox WHERE published_at IS NULL") != 4 {
		t.Fatal("payment commands did not survive stopped Trade worker")
	}
	if _, err := provider.GetPayment(trusted, &paymentpb.PaymentID{Id: payments[0]}); status.Code(err) != codes.NotFound {
		t.Fatalf("expected no payment before relay: %v", err)
	}
	// Replay the same refund twice before the Trade outbox publishes its payment request.
	earlyRefund := paymentsaga.NewEvent(paymentsaga.Refund, orders[1], payments[1], 1234).UseVersion(version)
	publish(commandTopic, earlyRefund)
	publish(commandTopic, earlyRefund)
	stopPayment, _ := paymentWorker("defer")
	awaitStage08(t, ctx, "durable early refund", func() bool {
		return number(paymentDB, "SELECT COUNT(*) FROM payment_deferred_refunds WHERE refund_id = ?", earlyRefund.RefundID) == 1
	})
	awaitStage08Offsets(t, ctx, broker, commandTopic, commandGroup)
	stopPayment()
	stopPayment, _ = paymentWorker("initial")
	stopTrade = tradeWorker("resume")
	for _, paymentID := range payments {
		awaitStage08(t, ctx, "Payment receives command", func() bool {
			row, err := provider.GetPayment(trusted, &paymentpb.PaymentID{Id: paymentID})
			return err == nil && row.Status == "pending"
		})
	}
	orderState := func(index int, orderState, paymentState string) {
		t.Helper()
		awaitStage08(t, ctx, orderState+"/"+paymentState, func() bool {
			row := request("GET", "/voucher-order/"+orders[index], index+1, 200)
			return row["status"] == orderState && row["paymentStatus"] == paymentState
		})
	}
	cancelOrder := func(i int) { request("POST", "/voucher-order/"+orders[i]+"/cancel", i+1, 200, 202) }
	if err := capture(payments[0], "callback-paid-first"); err != nil {
		t.Fatal(err)
	}
	if err := capture(payments[0], "callback-paid-first"); err != nil {
		t.Fatal(err)
	}
	if err := capture(payments[1], "callback-paid-first"); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("cross-payment callback reuse: %v", err)
	}
	orderState(0, "confirmed", "paid")
	execute(paymentDB, `CREATE TRIGGER stage08_fail_refund BEFORE INSERT ON payment_ledger FOR EACH ROW BEGIN
		IF NEW.kind = 'refund' THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'stage08 temporary refund failure'; END IF; END`)
	cancelOrder(0)
	orderState(0, "cancelled", "refunding")
	awaitStage08(t, ctx, "persisted refund retry", func() bool {
		return number(paymentDB, `SELECT COUNT(*) FROM payment_deferred_refunds WHERE payment_id=? AND attempts >= 1
		    AND next_attempt_at > UTC_TIMESTAMP(3) AND last_error LIKE '%stage08 temporary refund failure%'`, payments[0]) == 1
	})
	if os.Getenv("HMDP_PAYMENT_DELIVERY_TEST") == "1" {
		execute(paymentDB, "UPDATE payment_deferred_refunds SET attempts=7,next_attempt_at=UTC_TIMESTAMP(3) WHERE payment_id=?", payments[0])
		awaitStage08(t, ctx, "refund enters manual review on eighth failure", func() bool {
			return number(paymentDB, "SELECT COUNT(*) FROM payment_deferred_refunds WHERE payment_id=? AND attempts=8 AND manual_at IS NOT NULL", payments[0]) == 1
		})
	}
	if number(paymentDB, "SELECT COUNT(*) FROM payment_ledger WHERE kind='refund'") != 0 {
		t.Fatal("failed refund committed")
	}
	stopPayment()
	execute(paymentDB, "DROP TRIGGER stage08_fail_refund")
	stopPayment, _ = paymentWorker("resume")
	if os.Getenv("HMDP_PAYMENT_DELIVERY_TEST") == "1" {
		if number(paymentDB, "SELECT COUNT(*) FROM payment_deferred_refunds WHERE payment_id=? AND manual_at IS NOT NULL", payments[0]) != 1 {
			t.Fatal("refund did not retain manual state across restart")
		}
		replay := exec.CommandContext(ctx, filepath.Join(work, "payment-worker"), "replay-payment", "-task", "refund",
			"-id", payments[0], "-operator", "test-operator", "-reason", "removed refund fault")
		replay.Env = append(os.Environ(), "MYSQL_DATABASE="+os.Getenv("HMDP_STAGE08_PAYMENT_DB"),
			"MYSQL_USER="+os.Getenv("HMDP_STAGE08_PAYMENT_USER"), "MYSQL_PASSWORD="+os.Getenv("HMDP_STAGE08_PAYMENT_PASSWORD"))
		if output, err := replay.CombinedOutput(); err != nil {
			t.Fatalf("replay refund: %v %s", err, output)
		}
		if number(paymentDB, "SELECT COUNT(*) FROM payment_retry_audit WHERE task='refund' AND task_id=? AND operator='test-operator'", payments[0]) != 1 {
			t.Fatal("manual refund replay missing audit")
		}
	}
	orderState(0, "cancelled", "refunded")

	cancelOrder(1)
	orderState(1, "cancelled", "pending")
	stopTrade()
	if err := capture(payments[1], "callback-cancel-first"); err != nil {
		t.Fatal(err)
	}
	awaitStage08(t, ctx, "deferred refund settles without another Trade command", func() bool {
		return number(paymentDB, "SELECT COUNT(*) FROM payment_ledger WHERE kind='refund' AND reference_id = ?", earlyRefund.RefundID) == 1
	})
	stopTrade = tradeWorker("after-deferred-refund")
	orderState(1, "cancelled", "refunded")

	start := make(chan struct{})
	errs := make(chan error, 2)
	go func() { <-start; errs <- capture(payments[2], "callback-race") }()
	go func() {
		<-start
		code, _, err := httpRequest("POST", "/voucher-order/"+orders[2]+"/cancel", 3)
		if err == nil && code != 200 && code != 202 {
			err = fmt.Errorf("concurrent cancel returned %d", code)
		}
		errs <- err
	}()
	close(start)
	for range 2 {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	orderState(2, "cancelled", "refunded")
	if err := capture(payments[3], "callback-kept"); err != nil {
		t.Fatal(err)
	}
	orderState(3, "confirmed", "paid")

	// Publish old captures and refund commands after the refunds have settled.
	for i := 0; i < 3; i++ {
		for _, replay := range []struct{ topic, kind string }{{resultTopic, paymentsaga.Capture}, {commandTopic, paymentsaga.Refund}} {
			publish(replay.topic, paymentsaga.NewEvent(replay.kind, orders[i], payments[i], 1234).UseVersion(version))
		}
		cancelOrder(i)
		if err := capture(payments[i], "late-retry-"+strconv.Itoa(i)); err != nil {
			t.Fatal(err)
		}
	}
	awaitStage08Offsets(t, ctx, broker, commandTopic, commandGroup)
	awaitStage08Offsets(t, ctx, broker, resultTopic, resultGroup)

	for i := range 3 {
		orderState(i, "cancelled", "refunded")
	}
	for _, check := range []struct {
		db    *sql.DB
		query string
		want  int
	}{
		{paymentDB, "SELECT COUNT(*) FROM payment_ledger WHERE kind='capture'", 4},
		{paymentDB, "SELECT COUNT(*) FROM payment_ledger WHERE kind='refund'", 3},
		{paymentDB, "SELECT SUM(IF(kind='capture',amount,-CAST(amount AS SIGNED))) FROM payment_ledger", 1234},
		{paymentDB, "SELECT COUNT(*) FROM payment_ledger WHERE kind='refund' AND reference_id=CONCAT('refund-',payment_id)", 3},
		{paymentDB, "SELECT COUNT(*) FROM payment_deferred_refunds", 0},
		{tradeDB, "SELECT COUNT(*) FROM seckill_order_resolutions WHERE redis_synced AND reason='user_cancelled'", 3},
		{tradeDB, "SELECT COUNT(*) FROM seckill_order_claims", 1},
		{tradeDB, "SELECT COUNT(*) FROM payment_event_outbox", 7},
		{paymentDB, "SELECT COUNT(*) FROM payment_event_outbox", 7},
	} {
		if got := number(check.db, check.query); got != check.want {
			t.Fatalf("%s = %d, want %d", check.query, got, check.want)
		}
	}
	awaitStage08(t, ctx, "drained payment outboxes", func() bool {
		return number(tradeDB, "SELECT COUNT(*) FROM payment_event_outbox WHERE published_at IS NULL") == 0 &&
			number(paymentDB, "SELECT COUNT(*) FROM payment_event_outbox WHERE published_at IS NULL") == 0
	})
	t.Log("four captures, three full refunds, three inventory compensations, one paid order remains")
	if version == 2 {
		verifyPaymentExpiry(t, expiryFixture{
			ctx: ctx, tradeDB: tradeDB, paymentDB: paymentDB, broker: broker,
			request: request, provider: provider, trusted: trusted, publish: publish,
			paymentWorker: paymentWorker, stopPayment: stopPayment, tradeWorker: tradeWorker, stopTrade: stopTrade,
		})
	}
	if os.Getenv("HMDP_PAYMENT_ATTEMPTS_TEST") == "1" {
		verifyPaymentAttempts(t, ctx, trusted, tradeDB, paymentDB, provider, request, httpRequest)
	}
}

func awaitStage08Offsets(t *testing.T, ctx context.Context, broker net.Addr, topic, group string) {
	t.Helper()
	kafkaClient := &kafka.Client{Addr: broker, Timeout: 3 * time.Second}
	partitionIDs := []int{0, 1, 2}
	var partitions []kafka.OffsetRequest
	for _, id := range partitionIDs {
		partitions = append(partitions, kafka.LastOffsetOf(id))
	}
	target, err := kafkaClient.ListOffsets(ctx, &kafka.ListOffsetsRequest{Topics: map[string][]kafka.OffsetRequest{topic: partitions}})
	if err != nil || len(target.Topics[topic]) != len(partitions) {
		t.Fatalf("read %s offsets: result=%+v err=%v", topic, target, err)
	}
	awaitStage08(t, ctx, "committed offsets for "+group, func() bool {
		commits, err := kafkaClient.OffsetFetch(ctx, &kafka.OffsetFetchRequest{GroupID: group, Topics: map[string][]int{topic: partitionIDs}})
		if err != nil || commits.Error != nil {
			return false
		}
		byPartition := make(map[int]int64)
		for _, row := range commits.Topics[topic] {
			if row.Error == nil {
				byPartition[row.Partition] = max(0, row.CommittedOffset)
			}
		}
		for _, offset := range target.Topics[topic] {
			if offset.Error != nil || byPartition[offset.Partition] < offset.LastOffset {
				return false
			}
		}
		return true
	})
}

func awaitStage08(t *testing.T, ctx context.Context, what string, ready func() bool) {
	t.Helper()
	deadline := time.NewTimer(35 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(150 * time.Millisecond)
	defer ticker.Stop()
	for !ready() {
		select {
		case <-ctx.Done():
			t.Fatalf("wait for %s: %v", what, ctx.Err())
		case <-deadline.C:
			t.Fatalf("timed out waiting for %s", what)
		case <-ticker.C:
		}
	}
}

package contract

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"testing"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/payment/rpc/paymentpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func verifyPaymentAttempts(t *testing.T, ctx, trusted context.Context, tradeDB, paymentDB *sql.DB,
	provider paymentpb.PaymentClient, request func(string, string, int, ...int) map[string]any,
	httpRequest func(string, string, int, ...string) (int, map[string]any, error)) {
	t.Helper()
	const buyer = 11
	if _, err := tradeDB.ExecContext(ctx, "UPDATE tb_voucher SET pay_value=10000 WHERE id=?", os.Getenv("HMDP_STAGE08_VOUCHER")); err != nil {
		t.Fatal(err)
	}
	order := request("POST", "/voucher-order/seckill/"+os.Getenv("HMDP_STAGE08_VOUCHER"), buyer, 202)["orderId"].(string)
	path := "/voucher-order/" + order
	state := func(orderStatus, paymentStatus string) {
		t.Helper()
		awaitStage08(t, ctx, orderStatus+"/"+paymentStatus, func() bool {
			row := request("GET", path, buyer, 200)
			return row["status"] == orderStatus && row["paymentStatus"] == paymentStatus
		})
	}
	state("confirmed", "unpaid")
	startPayment := func(key string) (string, error) {
		code, row, err := httpRequest("POST", path+"/payment", buyer, key)
		id, _ := row["paymentId"].(string)
		if err != nil || code != 202 && code != 200 || id == "" {
			return "", fmt.Errorf("start with %s: code=%d row=%v err=%v", key, code, row, err)
		}
		return id, nil
	}
	mustStart := func(key string) string {
		t.Helper()
		id, err := startPayment(key)
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	pending := func(id string) {
		t.Helper()
		awaitStage08(t, ctx, "pending payment "+id, func() bool {
			row, err := provider.GetPayment(trusted, &paymentpb.PaymentID{Id: id})
			return err == nil && row.Status == "pending" && row.Amount == 10000
		})
	}
	first := mustStart("initial")
	pending(first)
	parallelStarts := func(keys ...string) []string {
		t.Helper()
		type result struct {
			id  string
			err error
		}
		results := make(chan result, len(keys))
		for _, key := range keys {
			go func() { id, err := startPayment(key); results <- result{id, err} }()
		}
		var ids []string
		for range keys {
			row := <-results
			if row.err != nil {
				t.Fatal(row.err)
			}
			ids = append(ids, row.id)
		}
		return ids
	}
	for _, id := range parallelStarts("unknown-a", "unknown-b", "unknown-c") {
		if id != first {
			t.Fatal("replaced an unresolved payment attempt")
		}
	}
	if _, err := provider.FailPayment(trusted, &paymentpb.FailPaymentRequest{PaymentId: first}); err != nil {
		t.Fatal(err)
	}
	state("confirmed", "failed")
	second := mustStart("retry")
	if second == first || mustStart("initial") != first || mustStart("unknown-a") != first || mustStart("retry") != second {
		t.Fatal("retry or replay resolved to wrong payment attempt")
	}
	pending(second)
	if _, err := provider.FailPayment(trusted, &paymentpb.FailPaymentRequest{PaymentId: second, ChannelClosed: true}); err != nil {
		t.Fatal(err)
	}
	state("confirmed", "failed")
	third := mustStart("after-close")
	if third == second || third == first {
		t.Fatal("closed attempt could not be replaced")
	}
	pending(third)
	capture := func(id, callback string, late bool) error {
		_, err := provider.Capture(trusted, &paymentpb.CaptureRequest{PaymentId: id, EventId: callback, LateChannelCapture: late})
		return err
	}
	if err := capture(third, "attempt-third", false); err != nil {
		t.Fatal(err)
	}
	state("confirmed", "paid")
	if err := capture(second, "attempt-late", false); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("ordinary capture after confirmed closure: %v", err)
	}
	for _, callback := range []string{"attempt-late", "attempt-late", "attempt-late-repeat"} {
		if err := capture(second, callback, true); err != nil {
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
	awaitStage08(t, ctx, "exactly one compensation for old attempt", func() bool {
		return number(tradeDB, `SELECT COUNT(*) FROM trade_payment_attempts WHERE payment_id=? AND status='refunded'`, second) == 1
	})
	if number(paymentDB, "SELECT COUNT(*) FROM payment_ledger WHERE payment_id=?", second) != 2 ||
		number(tradeDB, "SELECT COUNT(*) FROM trade_payment_attempts WHERE order_id=?", order) != 3 ||
		number(tradeDB, "SELECT COUNT(*) FROM seckill_orders WHERE id=? AND current_payment_id=?", order, third) != 1 {
		t.Fatal("late debit did not settle independently of active payment")
	}
	state("confirmed", "paid")

	// Either one 3000 request or the 5000 request loses the race.
	type result struct {
		key    string
		amount uint64
		row    *paymentpb.RefundRecord
		err    error
	}
	refunds := make(chan result, 3)
	refundRequest := func(key string, amount uint64) (*paymentpb.RefundRecord, error) {
		return provider.RequestRefund(trusted, &paymentpb.RefundRequest{PaymentId: third, IdempotencyKey: key, Amount: amount})
	}
	for key, amount := range map[string]uint64{"a": 3000, "b": 5000, "c": 3000} {
		go func() { row, err := refundRequest(key, amount); refunds <- result{key, amount, row, err} }()
	}
	var accepted, release result
	var refused result
	var reserved uint64
	for range 3 {
		r := <-refunds
		if r.err != nil {
			if status.Code(r.err) != codes.FailedPrecondition || refused.err != nil {
				t.Fatal(r.err)
			}
			refused = r
			continue
		}
		repeat, err := refundRequest(r.key, r.amount)
		if err != nil || repeat.GetRefundId() != r.row.RefundId {
			t.Fatalf("refund idempotency: %v %v", repeat, err)
		}
		if _, err := refundRequest(r.key, r.amount+1); status.Code(err) != codes.AlreadyExists {
			t.Fatalf("conflicting refund replay: %v", err)
		}
		reserved += r.amount
		if release.row == nil && r.amount == 3000 {
			release = r
		} else {
			accepted = r
		}
	}
	if refused.err == nil || accepted.row == nil || release.row == nil || reserved > 10000 || reserved+refused.amount <= 10000 {
		t.Fatal("concurrent refund ceiling was not enforced")
	}
	apply := func(id, outcome string) {
		t.Helper()
		row, err := provider.ApplyRefundResult(trusted, &paymentpb.RefundResultRequest{PaymentId: third, RefundId: id, Status: outcome})
		if err != nil || row.GetStatus() != outcome {
			t.Fatalf("apply refund outcome %s: %v %v", outcome, row, err)
		}
	}
	apply(accepted.row.RefundId, "unknown")
	if _, err := refundRequest("blocked-unknown", 10001-reserved); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("unknown result released funds: %v", err)
	}
	apply(release.row.RefundId, "failed")
	if accepted.amount == 3000 {
		apply(accepted.row.RefundId, "failed")
		row, err := refundRequest(refused.key, 5000)
		if err != nil {
			t.Fatal(err)
		}
		accepted.row = row
	}
	apply(accepted.row.RefundId, "succeeded")
	apply(accepted.row.RefundId, "succeeded")
	more, err := refundRequest("second-partial", 2000)
	if err != nil {
		t.Fatal(err)
	}
	apply(more.RefundId, "succeeded")
	waiting, err := refundRequest("wait-before-cancel", 1000)
	if err != nil {
		t.Fatal(err)
	}
	apply(waiting.RefundId, "unknown")
	request("POST", path+"/cancel", buyer, 200, 202)
	awaitStage08(t, ctx, "full cancellation waits for pending partial refund", func() bool {
		return number(paymentDB, "SELECT COUNT(*) FROM payment_deferred_refunds WHERE payment_id=? AND next_attempt_at > UTC_TIMESTAMP(3)", third) == 1
	})
	if _, err := refundRequest("after-cancel", 100); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("accepted new refund after cancellation command: %v", err)
	}
	apply(waiting.RefundId, "failed")
	state("cancelled", "refunded")
	if number(paymentDB, "SELECT COALESCE(SUM(amount),0) FROM payment_ledger WHERE payment_id=? AND kind='refund'", third) != 10000 ||
		number(paymentDB, "SELECT COUNT(*) FROM payment_ledger WHERE payment_id=? AND kind='refund'", third) != 3 ||
		number(paymentDB, "SELECT COUNT(*) FROM refunds WHERE payment_id=? AND purpose='full' AND amount=3000 AND status='succeeded'", third) != 1 {
		t.Fatal("cancellation failed to refund exactly the remaining balance")
	}
	t.Log("TEST-004 confirmed failures and closed attempts can be retried, late capture refunded exactly once")
	t.Log("TEST-005 concurrent reservations capped at 10000, unknown held, failure released and cancellation refunded 3000 remaining")
}

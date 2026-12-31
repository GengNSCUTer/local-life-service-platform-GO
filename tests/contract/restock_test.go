package contract

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/seckill"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/voucher"
	"github.com/go-sql-driver/mysql"
)

// Run after TestRedemptionSaga, sharing its shop, sessions and running workers.
// All customer actions go through the gateway. The driver needs no capture token.
func TestRestockSaga(t *testing.T) {
	if mode := os.Getenv("HMDP_RESTOCK_TEST"); mode == "" || mode == "0" {
		t.Skip("run HMDP_RESTOCK_TEST=1 with the full local redemption fixture")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	trade, payment := restockDatabases(t, ctx)
	call := redemptionHTTP(t, ctx)
	count := func(db *sql.DB, query string, args ...any) int {
		t.Helper()
		var n int
		if db.QueryRowContext(ctx, query, args...).Scan(&n) != nil {
			t.Fatal("query restock fixture")
		}
		return n
	}
	// Compare captures and refunds separately so an extra full refund cannot hide a charge.
	type totals struct{ attempts, entries, captured, refunded, journals int64 }
	funds := func() totals {
		t.Helper()
		var a totals
		if payment.QueryRowContext(ctx, `SELECT (SELECT COUNT(*) FROM payment_attempts), COUNT(*),
			SUM(IF(kind='capture',amount,0)), SUM(IF(kind='refund',amount,0)),
			(SELECT COUNT(*) FROM payment_journals) FROM payment_ledger`).
			Scan(&a.attempts, &a.entries, &a.captured, &a.refunded, &a.journals) != nil || a.captured == 0 || a.refunded == 0 {
			t.Fatal("expected previous simulated captures and refunds")
		}
		return a
	}
	initial := funds()
	const admin, buyer, subscriber, withdrawn = 1, 2, 3, 4
	start := time.Now().UTC().Truncate(time.Millisecond).Add(4 * time.Second)
	draft := voucher.WriteRequest{ShopID: 1, Title: "Restock pilot", PayValue: 1450, ActualValue: 2000,
		Stock: 1, BeginTime: start, EndTime: start.Add(20 * time.Minute),
		Redemption: &voucher.RedemptionWindow{From: start, Until: start.Add(time.Hour)}}
	var id uint64
	call("POST", "/voucher/seckill", admin, "restock-sale", draft, &id, 200)
	if id == 0 || count(trade, `SELECT COUNT(*) FROM tb_voucher v JOIN seckill_activities a ON a.id=v.id
		JOIN voucher_stock_init_tasks s ON s.voucher_id=v.id WHERE v.id=? AND v.pay_value=?
		AND s.status='ready' AND a.redis_shard BETWEEN 1 AND 16 AND a.redis_sub_shards=0`, id, draft.PayValue) != 1 {
		t.Fatal("expected a new paid V2 voucher with initialized stock")
	}
	voucherID := strconv.FormatUint(id, 10)
	subscription := "/voucher/" + voucherID + "/restock"
	buy := "/voucher-order/seckill/" + voucherID
	const alerts = "/restock-alerts"
	for _, method := range []string{"PUT", "DELETE", "GET"} {
		call(method, subscription, 0, "", nil, nil, 401)
	}
	call("GET", alerts, 0, "", nil, nil, 401)
	awaitStage08(t, ctx, "restock pilot opening", func() bool { return !time.Now().Before(start) })
	call("PUT", subscription, subscriber, "", nil, nil, 409)
	var accepted seckill.Order
	call("POST", buy, buyer, "", nil, &accepted, 202)
	if !seckill.ValidOrderID(accepted.ID) || !strings.HasPrefix(accepted.ID, "V2-") {
		t.Fatal("expected a V2 reservation")
	}
	order := "/voucher-order/" + accepted.ID
	awaitStage08(t, ctx, "unpaid confirmed restock order", func() bool {
		var row seckill.Order
		call("GET", order, buyer, "", nil, &row, 200)
		return row.ID == accepted.ID && row.VoucherID == id && row.Status == "confirmed" && row.PaymentStatus == "unpaid"
	})
	if call("POST", buy, subscriber, "", nil, nil, 409) != "sold out" {
		t.Fatal("expected a real sell-out")
	}
	call("PUT", subscription, buyer, "", nil, nil, 409)
	state := func(method string, user int, active bool, version uint64) {
		t.Helper()
		var got seckill.RestockSubscription
		call(method, subscription, user, "", nil, &got, 200)
		if got.VoucherID != id || got.Active != active || got.Version != version {
			t.Fatalf("unexpected subscription after %s", method)
		}
	}
	state("GET", subscriber, false, 0)
	for range 2 {
		state("PUT", subscriber, true, 1)
	}
	state("GET", withdrawn, false, 0)
	state("PUT", withdrawn, true, 1)
	for range 2 {
		state("DELETE", subscriber, false, 1)
	}
	state("GET", withdrawn, true, 1)
	state("DELETE", withdrawn, false, 1)
	state("PUT", subscriber, true, 2)
	state("GET", subscriber, true, 2)
	inbox := func(user int) []seckill.RestockAlert {
		t.Helper()
		var page seckill.RestockAlertPage
		call("GET", alerts, user, "", nil, &page, 200)
		if page.Alerts == nil || page.NextBeforeID != 0 {
			t.Fatal("expected a single inbox page")
		}
		return page.Alerts
	}
	if len(inbox(subscriber)) != 0 {
		t.Fatal("alert before cancellation")
	}
	restockInventory(t, ctx, id, 0)
	for range 2 {
		var result seckill.CancellationResult
		call("POST", order+"/cancel", buyer, "", nil, &result, 200, 202)
		if result.Order.ID != accepted.ID || result.Order.Status != "cancelled" || result.Order.PaymentStatus != "unpaid" {
			t.Fatal("unexpected cancellation of unpaid order")
		}
	}
	var alert seckill.RestockAlert
	awaitStage08(t, ctx, "worker restock alert", func() bool {
		rows := inbox(subscriber)
		if len(rows) == 0 {
			return false
		}
		alert = rows[0]
		if len(rows) != 1 || alert.ID == 0 || alert.VoucherID != id || alert.SentAt.IsZero() ||
			alert.ClickedAt != nil || alert.SoldOutAtClick != nil {
			t.Fatal("expected one unread alert for the new pilot")
		}
		return true
	})
	if len(inbox(withdrawn)) != 0 || len(inbox(buyer)) != 0 {
		t.Fatal("alert visible to another user")
	}
	click := alerts + "/" + strconv.FormatUint(alert.ID, 10) + "/click"
	call("POST", click, 0, "", nil, nil, 401)
	call("POST", click, withdrawn, "", nil, nil, 404)
	call("POST", click, subscriber, "", map[string]bool{"soldOutAtClick": true}, nil, 400)
	if rows := inbox(subscriber); len(rows) != 1 || rows[0].ClickedAt != nil || rows[0].SoldOutAtClick != nil {
		t.Fatal("rejected click updated the alert")
	}
	var first, retry seckill.RestockAlert
	call("POST", click, subscriber, "", nil, &first, 200)
	call("POST", click, subscriber, "", nil, &retry, 200)
	rows := inbox(subscriber)
	if len(rows) != 1 || first.ClickedAt == nil || first.ClickedAt.Before(alert.SentAt) {
		t.Fatal("expected a single recorded click")
	}
	for _, row := range []seckill.RestockAlert{first, retry, rows[0]} {
		if row.ID != alert.ID || row.VoucherID != id || !row.SentAt.Equal(alert.SentAt) ||
			row.ClickedAt == nil || !row.ClickedAt.Equal(*first.ClickedAt) || row.SoldOutAtClick == nil || *row.SoldOutAtClick {
			t.Fatal("retry or inbox changed the first in-stock click")
		}
	}
	if count(trade, "SELECT COUNT(*) FROM restock_events WHERE voucher_id=?", id) != 1 ||
		count(trade, "SELECT COUNT(*) FROM restock_alerts WHERE voucher_id=?", id) != 1 ||
		count(trade, `SELECT COUNT(*) FROM restock_events e JOIN seckill_order_resolutions r USING(order_id)
			JOIN restock_alerts a ON a.event_id=e.id AND a.voucher_id=e.voucher_id
			WHERE e.order_id=? AND e.voucher_id=? AND e.status='done' AND r.reason='user_cancelled' AND r.redis_synced
			AND e.cutoff_seq=r.restock_cutoff AND e.cursor_seq=e.cutoff_seq
			AND a.id=? AND a.user_id=? AND a.subscription_version=2 AND a.clicked_at=? AND a.sold_out_at_click=FALSE`,
			accepted.ID, id, alert.ID, subscriber, *first.ClickedAt) != 1 {
		t.Fatal("expected one synchronized return, one reactivated recipient and one persisted click")
	}
	if count(trade, "SELECT COUNT(*) FROM seckill_orders WHERE voucher_id=?", id) != 1 ||
		count(trade, "SELECT COUNT(*) FROM trade_payment_attempts WHERE order_id=?", accepted.ID) != 0 ||
		count(trade, "SELECT COUNT(*) FROM payment_event_outbox WHERE order_id=?", accepted.ID) != 0 ||
		count(payment, "SELECT COUNT(*) FROM payment_attempts WHERE order_id=?", accepted.ID) != 0 || funds() != initial {
		t.Fatal("restock changed orders, payment attempts or funds")
	}
	restockInventory(t, ctx, id, 1)
}

func restockDatabases(t *testing.T, ctx context.Context) (*sql.DB, *sql.DB) {
	t.Helper()
	work := os.Getenv("HMDP_STAGE08_WORK")
	addr, err := netip.ParseAddrPort(os.Getenv("HTTP_ADDR"))
	if err != nil || addr.Addr().String() != "127.0.0.1" || !filepath.IsAbs(work) ||
		os.Getenv("HMDP_RESTOCK_TEST") != "1" || os.Getenv("HMDP_REDEMPTION_TEST") != "1" || os.Getenv("HMDP_DAILY_DEMO") == "1" ||
		os.Getenv("TRADE_RESTOCK_ENABLED") != "true" || os.Getenv("TRADE_REDEMPTION_ENABLED") != "true" ||
		os.Getenv("TRADE_REDEMPTION_SALES") != "true" || os.Getenv("SECKILL_REDIS_SHARDED") != "true" ||
		os.Getenv("SECKILL_REDIS_CLUSTER_ADDRS") != "" || os.Getenv("REDIS_PASSWORD") == "" ||
		os.Getenv("MYSQL_DATABASE") != "hmdp_stage8_trade" || os.Getenv("HMDP_STAGE08_PAYMENT_DB") != "hmdp_stage8_payment" ||
		os.Getenv("WECHATPAY_ENABLED") != "false" || os.Getenv("TRADE_SIMULATED_PAYMENT") != "true" ||
		os.Getenv("TRADE_PAYMENT_CHANNEL") != "simulated" || os.Getenv("HMDP_PAYMENT_RPC_CALLER_TOKEN") != "" {
		t.Fatal("expected isolated V2 restock fixture without a payment RPC token")
	}
	for name, delta := range map[string]int{"MYSQL_ADDR": 1, "REDIS_ADDR": 2, "KAFKA_BROKERS": 3, "HMDP_STAGE08_PAYMENT_ADDR": 18} {
		if os.Getenv(name) != "127.0.0.1:"+strconv.Itoa(int(addr.Port())+delta) {
			t.Fatalf("unexpected restock endpoint for %s", name)
		}
	}
	open := func(name string) *sql.DB {
		t.Helper()
		cfg := mysql.NewConfig()
		cfg.User, cfg.Net, cfg.Addr, cfg.DBName = "root", "unix", filepath.Join(work, "mysql.sock"), name
		db, err := sql.Open("mysql", cfg.FormatDSN())
		if err != nil {
			t.Fatal("open restock database")
		}
		t.Cleanup(func() { db.Close() })
		var port int
		var socket, dir string
		if db.QueryRowContext(ctx, "SELECT @@port, @@socket, @@datadir").Scan(&port, &socket, &dir) != nil ||
			port != int(addr.Port())+1 || socket != cfg.Addr || filepath.Clean(dir) != filepath.Join(work, "source", "mysql") {
			t.Fatal("expected disposable MySQL instance")
		}
		return db
	}
	return open("hmdp_stage8_trade"), open("hmdp_stage8_payment")
}

func restockInventory(t *testing.T, ctx context.Context, id uint64, remaining int64) {
	t.Helper()
	work := os.Getenv("HMDP_STAGE08_WORK")
	cmd := exec.CommandContext(ctx, filepath.Join(work, "api"), "audit-seckill", "-voucher-id", strconv.FormatUint(id, 10))
	cmd.Env = stage08TradeEnv()
	out, err := cmd.Output()
	var a seckill.InventoryAudit
	if err != nil || json.Unmarshal(out, &a) != nil || a.Status != "consistent" || a.VoucherID != id ||
		a.TotalStock != 1 || a.ConfirmedOrders != 1-remaining || a.MySQLRemaining != remaining ||
		a.RedisRemaining == nil || *a.RedisRemaining != remaining || a.RedisBuyers == nil || *a.RedisBuyers != 1-remaining {
		t.Fatalf("expected %d remaining in both stores", remaining)
	}
	if remaining == 1 {
		report, err := json.Marshal(a)
		if err != nil || os.WriteFile(filepath.Join(work, "restock-inventory-audit.json"), report, 0600) != nil {
			t.Fatal("save restock inventory audit")
		}
	}
}

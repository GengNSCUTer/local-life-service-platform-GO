package contract

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/netip"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/payment/rpc/paymentpb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/paymentsaga"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/seckill"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/voucher"
	"github.com/go-sql-driver/mysql"
	"github.com/segmentio/kafka-go"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

const (
	dailyOwner    = 3
	dailyStaff    = 4
	dailyPrice    = 1750
	legacyVoucher = 9700
	dailyScan     = "daily-staff-scan"
	previousScan  = "pilot-staff-scan"
)

type dailyDemo struct {
	shopID         uint64
	owner          int
	t              *testing.T
	ctx            context.Context
	trade, payment *sql.DB
	call           func(string, string, int, string, any, any, ...int) string
	stateFile      string
	zone           *time.Location
}

// Only persist references needed across service restarts. The voucher code
// lives in TestRedemptionDailyRollback for just the duration of the scan.
type dailyState struct {
	VoucherID         uint64 `json:"newVoucherId"`
	SaleEnd           time.Time
	Previous, Current seckill.RedemptionReceipt
	Redeem, Cancel    dailyPurchase
	CancelledAt       time.Time
	Refunded          bool `json:"-"`
}

type dailyPurchase struct {
	OrderID, PaymentID string
}

func openDailyDemo(t *testing.T, sales bool) *dailyDemo {
	t.Helper()
	if os.Getenv("HMDP_DAILY_DEMO") != "1" {
		t.Skip("run bash scripts/redemption-smoke.sh")
	}
	work := os.Getenv("HMDP_STAGE08_WORK")
	addr, err := netip.ParseAddrPort(os.Getenv("HTTP_ADDR"))
	if err != nil || addr.Addr().String() != "127.0.0.1" || !filepath.IsAbs(work) ||
		os.Getenv("HMDP_REDEMPTION_TEST") != "1" || os.Getenv("WECHATPAY_ENABLED") != "false" ||
		os.Getenv("TRADE_SIMULATED_PAYMENT") != "true" || os.Getenv("TRADE_PAYMENT_CHANNEL") != "simulated" ||
		os.Getenv("TRADE_REDEMPTION_ENABLED") != "true" || os.Getenv("TRADE_REDEMPTION_SALES") != strconv.FormatBool(sales) ||
		os.Getenv("HMDP_STAGE08_VOUCHER") != "9700" || os.Getenv("MYSQL_DATABASE") != "hmdp_stage8_trade" ||
		os.Getenv("HMDP_STAGE08_PAYMENT_DB") != "hmdp_stage8_payment" {
		t.Fatal("expected the isolated simulated daily report fixture")
	}
	for name, delta := range map[string]int{"MYSQL_ADDR": 1, "KAFKA_BROKERS": 3, "HMDP_STAGE08_PAYMENT_ADDR": 18} {
		if os.Getenv(name) != "127.0.0.1:"+strconv.Itoa(int(addr.Port())+delta) {
			t.Fatalf("unexpected daily demo endpoint for %s", name)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	t.Cleanup(cancel)
	open := func(name string) *sql.DB {
		cfg := mysql.NewConfig()
		cfg.User, cfg.Net, cfg.Addr, cfg.DBName = "root", "unix", filepath.Join(work, "mysql.sock"), name
		cfg.ParseTime = true
		db, err := sql.Open("mysql", cfg.FormatDSN())
		if err != nil {
			t.Fatal("open daily demo database")
		}
		t.Cleanup(func() { db.Close() })
		var port int
		var socket, dir string
		if db.QueryRowContext(ctx, "SELECT @@port, @@socket, @@datadir").Scan(&port, &socket, &dir) != nil ||
			port != int(addr.Port())+1 || socket != cfg.Addr || filepath.Clean(dir) != filepath.Join(work, "source", "mysql") {
			t.Fatal("refusing to adjust journals outside the disposable MySQL instance")
		}
		return db
	}
	zone, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		t.Fatal("load daily report time zone")
	}
	return &dailyDemo{shopID: 1, owner: dailyOwner, t: t, ctx: ctx, trade: open("hmdp_stage8_trade"), payment: open("hmdp_stage8_payment"),
		call: redemptionHTTP(t, ctx), stateFile: filepath.Join(work, "daily-state.json"), zone: zone}
}

func (d *dailyDemo) readState() dailyState {
	var s dailyState
	info, err := os.Lstat(d.stateFile)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm() != 0600 {
		d.t.Fatal("expected private daily state")
	}
	data, err := os.ReadFile(d.stateFile)
	if err != nil || json.Unmarshal(data, &s) != nil || s.VoucherID == 0 || s.VoucherID == legacyVoucher ||
		s.Previous.ID == 0 || s.Previous.VoucherID == s.VoucherID ||
		s.Redeem.OrderID == s.Cancel.OrderID || s.Redeem.PaymentID == s.Cancel.PaymentID {
		d.t.Fatal("invalid daily state")
	}
	for _, p := range []dailyPurchase{s.Redeem, s.Cancel} {
		if !seckill.ValidOrderID(p.OrderID) || !paymentsaga.ValidPaymentID(p.PaymentID) {
			d.t.Fatal("invalid daily purchase")
		}
	}
	return s
}

func (d *dailyDemo) save(s dailyState) {
	flags := os.O_WRONLY | os.O_TRUNC
	if s.CancelledAt.IsZero() {
		flags = os.O_WRONLY | os.O_CREATE | os.O_EXCL
	}
	file, err := os.OpenFile(d.stateFile, flags, 0600)
	if err != nil {
		d.t.Fatal("open private daily state")
	}
	err = json.NewEncoder(file).Encode(s)
	if file.Close() != nil || err != nil {
		d.t.Fatal("save private daily state")
	}
}

func (d *dailyDemo) count(db *sql.DB, query string, args ...any) int {
	d.t.Helper()
	var n int
	if db.QueryRowContext(d.ctx, query, args...).Scan(&n) != nil {
		d.t.Fatal("count daily demo records")
	}
	return n
}

func (d *dailyDemo) drain() {
	broker := kafka.TCP(os.Getenv("KAFKA_BROKERS"))
	awaitStage08Offsets(d.t, d.ctx, broker, paymentsaga.Commands, "hmdp-payment-commands-v1")
	awaitStage08Offsets(d.t, d.ctx, broker, paymentsaga.Results, "hmdp-trade-payment-results-v1")
	awaitStage08Offsets(d.t, d.ctx, broker, paymentsaga.CommandsV2, "hmdp-payment-commands-v2")
	awaitStage08Offsets(d.t, d.ctx, broker, paymentsaga.ResultsV2, "hmdp-trade-payment-results-v2")
}

func (d *dailyDemo) awaitOrder(id string, user int, voucherID uint64, status, payment, entitlement string) {
	d.t.Helper()
	awaitStage08(d.t, d.ctx, status+"/"+payment+"/"+entitlement, func() bool {
		var order seckill.Order
		d.call("GET", "/voucher-order/"+id, user, "", nil, &order, 200)
		return order.ID == id && order.VoucherID == voucherID && order.Status == status &&
			order.PaymentStatus == payment && order.RedemptionStatus == entitlement
	})
}

func (d *dailyDemo) buy(user int, voucherID, price uint64, suppressCallback bool) dailyPurchase {
	var submitted seckill.Order
	d.call("POST", "/voucher-order/seckill/"+strconv.FormatUint(voucherID, 10), user, "", nil, &submitted, 202)
	if !seckill.ValidOrderID(submitted.ID) {
		d.t.Fatal("missing accepted order ID")
	}
	d.awaitOrder(submitted.ID, user, voucherID, "confirmed", "unpaid", "")
	return d.payConfirmed(submitted, user, voucherID, price, suppressCallback)
}

func (d *dailyDemo) payConfirmed(submitted seckill.Order, user int, voucherID, price uint64, suppressCallback bool) dailyPurchase {
	d.t.Helper()
	var attempt seckill.Payment
	d.call("POST", "/voucher-order/"+submitted.ID+"/payment", user, "", nil, &attempt, 202)
	if !paymentsaga.ValidPaymentID(attempt.PaymentID) || attempt.Status != "pending" || attempt.Amount != price {
		d.t.Fatal("unexpected daily payment attempt")
	}
	conn, err := grpc.NewClient(os.Getenv("HMDP_STAGE08_PAYMENT_ADDR"), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		d.t.Fatal("create local simulated Payment client")
	}
	defer conn.Close()
	provider := paymentpb.NewPaymentClient(conn)
	ctx := metadata.AppendToOutgoingContext(d.ctx, auth.CallerTokenMetadata, os.Getenv("HMDP_PAYMENT_RPC_CALLER_TOKEN"))
	awaitStage08(d.t, d.ctx, "simulated payment command", func() bool {
		row, err := provider.GetPayment(ctx, &paymentpb.PaymentID{Id: attempt.PaymentID})
		return err == nil && row.Status == "pending" && row.OrderId == submitted.ID && row.Amount == price
	})
	p := dailyPurchase{submitted.ID, attempt.PaymentID}
	event := "daily-" + submitted.ID
	var recovered seckill.DailyEntry
	if suppressCallback {
		recovered = d.recoverCapture(ctx, provider, p, event)
	}
	// For the lost callback this is a replay after the worker has posted.
	row, err := provider.Capture(ctx, &paymentpb.CaptureRequest{PaymentId: p.PaymentID, EventId: event})
	if err != nil || row.Status != "captured" || row.Amount != price || row.OrderId != submitted.ID || row.PaymentId != attempt.PaymentID {
		d.t.Fatal("unexpected simulated capture")
	}
	status, policy := "available", "single_shop_v1"
	if voucherID == legacyVoucher {
		status, policy = "", ""
	}
	d.awaitOrder(submitted.ID, user, voucherID, "confirmed", "paid", status)
	if d.count(d.payment, `SELECT COUNT(*) FROM payment_attempts WHERE payment_id=? AND order_id=? AND channel='simulated'
		AND amount=? AND redemption_policy=?`, attempt.PaymentID, submitted.ID, price, policy) != 1 {
		d.t.Fatal("unexpected payment policy")
	}
	if suppressCallback {
		posted := d.posting(p, "capture", dailyPrice)
		if posted.JournalID != recovered.JournalID || !posted.OccurredAt.Equal(*recovered.OccurredAt) ||
			!posted.RecordedAt.Equal(*recovered.RecordedAt) {
			d.t.Fatal("capture replay changed the recovered journal")
		}
		d.checkChannelTime(p, event, *recovered.OccurredAt)
	}
	return p
}

// Hold only this purchase's scheduled channel check until the simulated bank
// clock has been set. Never edit its ledger or journal to create this case.
func (d *dailyDemo) recoverCapture(ctx context.Context, provider paymentpb.PaymentClient, p dailyPurchase, event string) seckill.DailyEntry {
	update := func(query string, args ...any) {
		d.t.Helper()
		result, err := d.payment.ExecContext(d.ctx, query, args...)
		if err != nil {
			d.t.Fatal("adjust simulated capture fixture")
		}
		if n, err := result.RowsAffected(); err != nil || n != 1 {
			d.t.Fatal("expected one isolated channel update")
		}
	}
	update(`UPDATE payment_channel_checks SET next_check_at=UTC_TIMESTAMP(3)+INTERVAL 5 MINUTE
		WHERE payment_id=? AND NOT close_requested AND manual_at IS NULL`, p.PaymentID)
	row, err := provider.Capture(ctx, &paymentpb.CaptureRequest{PaymentId: p.PaymentID, EventId: event, SuppressCallback: true})
	if err != nil || row.Status != "pending" || row.PaymentId != p.PaymentID || row.OrderId != p.OrderID || row.Amount != dailyPrice {
		d.t.Fatal("suppressed callback must leave the payment pending")
	}
	var first time.Time
	err = d.payment.QueryRowContext(d.ctx, `SELECT c.captured_at FROM simulated_channel_payments c
		JOIN payment_attempts p ON p.payment_id=c.payment_id
		WHERE c.payment_id=? AND c.capture_reference=? AND c.status='captured' AND p.status='pending'
		AND p.channel='simulated' AND p.order_id=? AND p.redemption_policy='single_shop_v1'`, p.PaymentID, event, p.OrderID).Scan(&first)
	if err != nil || first.IsZero() ||
		d.count(d.payment, "SELECT COUNT(*) FROM payment_ledger WHERE payment_id=?", p.PaymentID) != 0 ||
		d.count(d.payment, "SELECT COUNT(*) FROM payment_journals WHERE payment_id=?", p.PaymentID) != 0 {
		d.t.Fatal("expected a persisted channel capture with no accounting entry")
	}
	midnight, err := time.ParseInLocation(time.DateOnly, d.day(first), d.zone)
	if err != nil {
		d.t.Fatal("parse simulated Shanghai capture day")
	}
	before := midnight.UTC().Add(-time.Millisecond)
	update("UPDATE simulated_channel_payments SET captured_at=? WHERE payment_id=? AND captured_at=?", before, p.PaymentID, first)
	update("UPDATE payment_channel_checks SET next_check_at=UTC_TIMESTAMP(3) WHERE payment_id=?", p.PaymentID)
	awaitStage08(d.t, d.ctx, "worker recovers suppressed capture", func() bool {
		return d.count(d.payment, "SELECT COUNT(*) FROM payment_attempts WHERE payment_id=? AND status='captured'", p.PaymentID) == 1
	})
	posted := d.posting(p, "capture", dailyPrice)
	// A run may itself cross midnight between capture and reconciliation.
	if !posted.OccurredAt.Equal(before) || posted.RecordedAt.Before(first) ||
		d.count(d.payment, "SELECT COUNT(*) FROM payment_journals WHERE id=? AND recorded_at<=UTC_TIMESTAMP(3)", posted.JournalID) != 1 ||
		d.count(d.payment, "SELECT COUNT(*) FROM payment_channel_checks WHERE payment_id=?", p.PaymentID) != 0 {
		d.t.Fatal("worker did not post on the original channel day")
	}
	d.checkChannelTime(p, event, before)
	return posted
}

func (d *dailyDemo) checkChannelTime(p dailyPurchase, event string, when time.Time) {
	d.t.Helper()
	if d.count(d.payment, `SELECT COUNT(*) FROM payment_ledger l JOIN simulated_channel_payments c
		ON c.payment_id=l.payment_id AND c.capture_reference=l.reference_id
		WHERE l.payment_id=? AND l.kind='capture' AND l.reference_id=? AND c.captured_at=? AND l.channel_occurred_at=?`,
		p.PaymentID, event, when, when) != 1 {
		d.t.Fatal("channel and ledger must retain the first capture reference and occurrence time")
	}
}

func (d *dailyDemo) receipt(key string) seckill.RedemptionReceipt {
	d.t.Helper()
	var receipt seckill.RedemptionReceipt
	d.call("GET", "/merchant/receipts/"+key, dailyStaff, "", nil, &receipt, 200)
	if receipt.ID == 0 || receipt.ShopID != 1 || receipt.RequestID != key || receipt.RedeemedAt.IsZero() {
		d.t.Fatal("invalid staff receipt")
	}
	return receipt
}

func (d *dailyDemo) authorizeStaff() seckill.RedemptionReceipt {
	const staff = "/merchant/shops/1/staff/4"
	const lookup = "/merchant/receipts/" + previousScan
	date := time.Now().In(d.zone).Format(time.DateOnly)
	daily := "/merchant/shops/1/daily?date=" + date
	d.call("GET", daily, 0, "", nil, nil, 401)
	d.call("GET", daily, 2, "", nil, nil, 403)
	d.call("GET", "/merchant/shops/3/daily?date="+date, dailyOwner, "", nil, nil, 403)
	d.call("PUT", staff, 2, "deny", nil, nil, 403)
	d.call("PUT", "/merchant/shops/3/staff/4", dailyOwner, "deny", nil, nil, 403)
	d.call("GET", lookup, dailyStaff, "", nil, nil, 403)
	change := func(method, key string, version uint64) {
		var result seckill.StaffAuthorization
		d.call(method, staff, dailyOwner, key, nil, &result, 200)
		if result != (seckill.StaffAuthorization{ShopID: 1, UserID: dailyStaff, RequestID: key, Active: method == "PUT", Version: version, Result: "changed"}) {
			d.t.Fatal("unexpected staff authorization result or replay")
		}
	}
	// TestRedemptionSaga left the original grant inactive at version 2.
	change("PUT", "daily-grant", 3)
	old := d.receipt(previousScan)
	d.call("GET", daily, dailyStaff, "", nil, nil, 403)
	d.call("PUT", "/merchant/shops/1/staff/5", dailyStaff, "deny", nil, nil, 403)
	d.call("DELETE", staff, dailyOwner, "daily-grant", nil, nil, 409)
	change("DELETE", "daily-revoke", 4)
	change("PUT", "daily-grant", 3)
	d.call("GET", lookup, dailyStaff, "", nil, nil, 403)
	change("PUT", "daily-restore", 5)
	change("DELETE", "daily-revoke", 4)
	if d.receipt(previousScan) != old || d.count(d.trade, `SELECT COUNT(*) FROM merchant_authorization_audit
		WHERE actor_id=3 AND shop_id=1 AND target_user_id=4 AND result='changed' AND version BETWEEN 3 AND 5`) != 3 {
		d.t.Fatal("authorization replay changed access or duplicated the audit")
	}
	return old
}

func TestRedemptionDaily(t *testing.T) {
	d := openDailyDemo(t, true)
	s := dailyState{Previous: d.authorizeStaff()}
	start := time.Now().UTC().Truncate(time.Millisecond).Add(4 * time.Second)
	s.SaleEnd = start.Add(20 * time.Minute)
	draft := voucher.WriteRequest{ShopID: 1, Title: "Daily pilot", PayValue: dailyPrice, ActualValue: 2000, Stock: 3,
		BeginTime: start, EndTime: s.SaleEnd, Redemption: &voucher.RedemptionWindow{From: start, Until: start.Add(time.Hour)}}
	d.call("POST", "/voucher/seckill", 1, "daily-sale", draft, &s.VoucherID, 200)
	if s.VoucherID == 0 || s.VoucherID == s.Previous.VoucherID || s.VoucherID == legacyVoucher {
		t.Fatal("expected a fresh pilot")
	}
	awaitStage08(t, d.ctx, "daily pilot sale", func() bool { return !time.Now().Before(start) })
	s.Redeem = d.buy(2, s.VoucherID, dailyPrice, true)
	s.Cancel = d.buy(5, s.VoucherID, dailyPrice, false)
	d.drain()
	entries := d.expected(s)
	d.checkDays(entries)
	d.injectDifferences(entries)
	d.checkEntries(d.expected(s), entries)
	d.checkDays(entries)
	d.save(s)
}

func TestRedemptionDailyUnavailable(t *testing.T) {
	d := openDailyDemo(t, true)
	s := d.readState()
	d.checkUnavailable(s)
}

func (d *dailyDemo) cancel(p dailyPurchase, user int, voucherID uint64, payment, entitlement string) time.Time {
	d.t.Helper()
	var result seckill.CancellationResult
	d.call("POST", "/voucher-order/"+p.OrderID+"/cancel", user, "", nil, &result, 200, 202)
	o := result.Order
	if o.ID != p.OrderID || o.VoucherID != voucherID || o.Status != "cancelled" || o.PaymentStatus != payment ||
		o.RedemptionStatus != entitlement || o.CancelledAt == nil || o.CancelledAt.IsZero() {
		d.t.Fatal("invalid daily cancellation")
	}
	return *o.CancelledAt
}

func TestRedemptionDailyPending(t *testing.T) {
	d := openDailyDemo(t, true)
	s := d.readState()
	d.checkDays(d.expected(s))
	if !s.CancelledAt.IsZero() || s.Current.ID != 0 || !time.Now().Before(s.SaleEnd) {
		t.Fatal("expected an open pilot and two unused purchases")
	}
	s.CancelledAt = d.cancel(s.Cancel, 5, s.VoucherID, "refunding", "void")
	d.checkPending(s)
	d.save(s)
}

func (d *dailyDemo) checkPending(s dailyState) {
	d.t.Helper()
	if s.CancelledAt.IsZero() {
		d.t.Fatal("missing pre-rollback cancellation")
	}
	d.awaitOrder(s.Cancel.OrderID, 5, s.VoucherID, "cancelled", "refunding", "void")
	awaitStage08(d.t, d.ctx, "refund command published and inventory synchronized", func() bool {
		return d.count(d.trade, `SELECT COUNT(*) FROM payment_event_outbox o
			JOIN seckill_order_resolutions r ON r.order_id=o.order_id
			JOIN seckill_orders s ON s.id=o.order_id
			WHERE o.order_id=? AND o.event_id=? AND o.published_at IS NOT NULL
			AND r.reason='user_cancelled' AND r.redis_synced AND s.cancelled_at=?`,
			s.Cancel.OrderID, paymentsaga.Refund+":"+s.Cancel.PaymentID, s.CancelledAt) == 1
	})
	if d.count(d.payment, "SELECT COUNT(*) FROM payment_ledger WHERE payment_id=? AND kind='refund'", s.Cancel.PaymentID) != 0 ||
		d.count(d.payment, "SELECT COUNT(*) FROM payment_attempts WHERE payment_id=? AND status='captured'", s.Cancel.PaymentID) != 1 {
		d.t.Fatal("refund posted before the Payment worker resumed")
	}
	d.checkDays(d.expected(s))
}

func TestRedemptionDailyRollback(t *testing.T) {
	d := openDailyDemo(t, false)
	s := d.readState()
	d.checkPending(s)
	if d.receipt(previousScan) != s.Previous || !time.Now().Before(s.SaleEnd) {
		t.Fatal("lost previous receipt or sale window already closed")
	}
	submit := "/voucher-order/seckill/" + strconv.FormatUint(s.VoucherID, 10)
	var prior seckill.Order
	if d.call("POST", submit, 12, "", nil, nil, 409) != "redemption sales are closed" {
		t.Fatal("expected sales switch rejection while the pilot still has stock")
	}
	d.call("POST", submit, 2, "", nil, &prior, 409)
	if prior.ID != s.Redeem.OrderID || d.count(d.trade, "SELECT COUNT(*) FROM seckill_orders WHERE voucher_id=? AND user_id=12", s.VoucherID) != 0 {
		t.Fatal("sales rollback must reject new buyers and preserve the accepted order")
	}
	var code seckill.VoucherCode
	d.call("POST", "/voucher-order/"+s.Redeem.OrderID+"/code", 2, "", nil, &code, 200)
	if code.Code == "" || !code.ExpiresAt.After(time.Now()) {
		t.Fatal("expected valid code after sales rollback")
	}
	scan := map[string]any{"shopId": 1, "code": code.Code}
	var verified seckill.VoucherVerification
	d.call("POST", "/merchant/verify", dailyStaff, "", scan, &verified, 200)
	if verified.ShopID != 1 || verified.VoucherID != s.VoucherID {
		t.Fatal("verification returned wrong voucher")
	}
	d.call("POST", "/merchant/redeem", dailyStaff, dailyScan, scan, nil, 200) // discard the first receipt
	d.call("POST", "/merchant/redeem", dailyStaff, dailyScan, scan, &s.Current, 200)
	if d.receipt(dailyScan) != s.Current || s.Current.VoucherID != s.VoucherID || s.Current.ID == s.Previous.ID {
		t.Fatal("scan retry did not recover its own receipt")
	}
	d.awaitOrder(s.Redeem.OrderID, 2, s.VoucherID, "confirmed", "paid", "redeemed")
	d.checkPending(s)
	d.save(s)
}

func (d *dailyDemo) finishRefund(p dailyPurchase, user int, voucherID uint64, entitlement string, when time.Time, price int64) {
	d.awaitOrder(p.OrderID, user, voucherID, "cancelled", "refunded", entitlement)
	if !d.cancel(p, user, voucherID, "refunded", entitlement).Equal(when) {
		d.t.Fatal("cancellation replay changed cancellation time")
	}
	awaitStage08(d.t, d.ctx, "cancelled inventory synchronized", func() bool {
		return d.count(d.trade, `SELECT COUNT(*) FROM seckill_order_resolutions
			WHERE order_id=? AND reason='user_cancelled' AND redis_synced`, p.OrderID) == 1
	})
	if d.count(d.payment, "SELECT COUNT(*) FROM payment_ledger WHERE payment_id=?", p.PaymentID) != 2 ||
		d.count(d.payment, `SELECT COUNT(*) FROM refunds WHERE payment_id=? AND purpose='full'
			AND amount=? AND status='succeeded'`, p.PaymentID, price) != 1 {
		d.t.Fatal("expected exactly one full refund")
	}
	d.posting(p, "capture", price)
	d.posting(p, "refund", price)
}

func TestRedemptionDailyRestored(t *testing.T) {
	d := openDailyDemo(t, false)
	s := d.readState()
	if s.Current.ID == 0 || s.CancelledAt.IsZero() {
		t.Fatal("missing pre-restart cancellation and receipt")
	}
	d.finishRefund(s.Cancel, 5, s.VoucherID, "void", s.CancelledAt, dailyPrice)
	s.Refunded = true
	d.checkDays(d.expected(s))
	legacy := d.buy(12, legacyVoucher, 10000, false)
	d.call("POST", "/voucher-order/"+legacy.OrderID+"/code", 12, "", nil, nil, 404)
	when := d.cancel(legacy, 12, legacyVoucher, "refunding", "")
	d.finishRefund(legacy, 12, legacyVoucher, "", when, 10000)
	d.drain()
	if d.receipt(previousScan) != s.Previous || d.receipt(dailyScan) != s.Current {
		t.Fatal("changed receipt after worker recovery")
	}
	d.checkDays(d.expected(s))
}

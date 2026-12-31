package contract

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/payment/rpc/paymentpb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/paymentsaga"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/seckill"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/voucher"
	"github.com/go-sql-driver/mysql"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// The stage 8 fixture owns both workers and keeps the previous orders in place.
func TestRedemptionSaga(t *testing.T) {
	work := os.Getenv("HMDP_STAGE08_WORK")
	if work == "" {
		t.Skip("run HMDP_REDEMPTION_TEST=1 scripts/stage7-local.sh payment")
	}
	for _, name := range []string{"HTTP_ADDR", "HMDP_STAGE08_PAYMENT_ADDR"} {
		addr, err := netip.ParseAddrPort(os.Getenv(name))
		if err != nil || !addr.Addr().IsLoopback() {
			t.Fatalf("expected loopback %s", name)
		}
	}
	if os.Getenv("TRADE_SIMULATED_PAYMENT") != "true" || os.Getenv("TRADE_PAYMENT_CHANNEL") != "simulated" ||
		os.Getenv("TRADE_REDEMPTION_ENABLED") != "true" || os.Getenv("TRADE_REDEMPTION_SALES") != "true" {
		t.Fatal("expected the local simulated redemption fixture")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	open := func(name string) *sql.DB {
		t.Helper()
		cfg := mysql.NewConfig()
		cfg.User, cfg.Net, cfg.Addr, cfg.DBName = "root", "unix", filepath.Join(work, "mysql.sock"), name
		db, err := sql.Open("mysql", cfg.FormatDSN())
		if err != nil {
			t.Fatal("open stage 8 database")
		}
		t.Cleanup(func() { db.Close() })
		return db
	}
	trade := open(os.Getenv("MYSQL_DATABASE"))
	payment := open(os.Getenv("HMDP_STAGE08_PAYMENT_DB"))
	execute := func(query string, args ...any) {
		t.Helper()
		if _, err := trade.ExecContext(ctx, query, args...); err != nil {
			t.Fatal("update redemption fixture")
		}
	}
	count := func(db *sql.DB, query string, args ...any) int {
		t.Helper()
		var n int
		if err := db.QueryRowContext(ctx, query, args...).Scan(&n); err != nil {
			t.Fatal("query redemption fixture")
		}
		return n
	}
	conn, err := grpc.NewClient(os.Getenv("HMDP_STAGE08_PAYMENT_ADDR"), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal("create local payment client")
	}
	defer conn.Close()
	provider := paymentpb.NewPaymentClient(conn)
	trusted := metadata.AppendToOutgoingContext(ctx, auth.CallerTokenMetadata, os.Getenv("HMDP_PAYMENT_RPC_CALLER_TOKEN"))
	call := redemptionHTTP(t, ctx)

	const admin, buyer, owner, staff, otherBuyer = 1, 2, 3, 4, 5
	// Authorize the owner at both shops, so a 403 at shop 2 tests code binding.
	execute("INSERT INTO merchant_shops(shop_id, owner_id) VALUES (1, ?), (2, ?)", owner, owner)
	execute("INSERT INTO merchant_staff(shop_id, user_id) VALUES (1, ?)", staff)
	const price = 1350
	start := time.Now().UTC().Truncate(time.Millisecond).Add(4 * time.Second)
	window := voucher.RedemptionWindow{From: start, Until: start.Add(time.Hour)}
	draft := voucher.WriteRequest{ShopID: 1, Title: "Redemption pilot", PayValue: price, ActualValue: 2000,
		Stock: 2, BeginTime: start, EndTime: start.Add(20 * time.Minute), Redemption: &window}
	var voucherID uint64
	call("POST", "/voucher/seckill", admin, "pilot-sale", draft, &voucherID, 200)
	voucherText := strconv.FormatUint(voucherID, 10)
	if voucherID == 0 || voucherText == os.Getenv("HMDP_STAGE08_VOUCHER") {
		t.Fatal("expected a new pilot voucher")
	}
	awaitStage08(t, ctx, "sale opening", func() bool { return !time.Now().Before(start) })

	awaitOrder := func(user int, path, state, paid, entitlement string) {
		t.Helper()
		awaitStage08(t, ctx, state+"/"+paid+"/"+entitlement, func() bool {
			var order seckill.Order
			call("GET", path, user, "", nil, &order, 200)
			return order.VoucherID == voucherID && path == "/voucher-order/"+order.ID &&
				order.Status == state && order.PaymentStatus == paid && order.RedemptionStatus == entitlement
		})
	}
	buy := func(user int) (orderID, paymentID string) {
		t.Helper()
		var submitted seckill.Order
		call("POST", "/voucher-order/seckill/"+voucherText, user, "", nil, &submitted, 202)
		if !seckill.ValidOrderID(submitted.ID) {
			t.Fatal("missing accepted order")
		}
		path := "/voucher-order/" + submitted.ID
		awaitOrder(user, path, "confirmed", "unpaid", "")
		call("POST", path+"/code", user, "", nil, nil, 404)
		var attempt seckill.Payment
		call("POST", path+"/payment", user, "", nil, &attempt, 202)
		if !paymentsaga.ValidPaymentID(attempt.PaymentID) || attempt.Amount != price || attempt.Status != "pending" {
			t.Fatal("unexpected payment attempt")
		}
		awaitStage08(t, ctx, "Payment receives pilot command", func() bool {
			row, err := provider.GetPayment(trusted, &paymentpb.PaymentID{Id: attempt.PaymentID})
			return err == nil && row.OrderId == submitted.ID && row.Status == "pending" && row.Amount == price
		})
		if count(payment, `SELECT COUNT(*) FROM payment_attempts WHERE payment_id=? AND channel='simulated'
			AND redemption_policy='single_shop_v1'`, attempt.PaymentID) != 1 {
			t.Fatal("missing simulated single-shop policy")
		}
		for range 2 {
			row, err := provider.Capture(trusted, &paymentpb.CaptureRequest{
				PaymentId: attempt.PaymentID, EventId: "pilot-" + submitted.ID,
			})
			if err != nil || row.Status != "captured" || row.Amount != price {
				t.Fatalf("simulated capture failed (RPC status %s)", status.Code(err))
			}
		}
		awaitOrder(user, path, "confirmed", "paid", "available")
		return submitted.ID, attempt.PaymentID
	}

	used, paid := buy(buyer)
	path := "/voucher-order/" + used
	call("POST", path+"/code", 0, "", nil, nil, 401)
	call("POST", path+"/code", staff, "", nil, nil, 404)
	issue := func(orderID string, user int) map[string]any {
		t.Helper()
		var code seckill.VoucherCode
		call("POST", "/voucher-order/"+orderID+"/code", user, "", nil, &code, 200)
		if code.Code == "" || !code.ExpiresAt.After(time.Now()) || code.ExpiresAt.After(time.Now().Add(time.Minute)) {
			t.Fatal("missing or invalid short-lived voucher code")
		}
		return map[string]any{"shopId": 1, "code": code.Code}
	}
	const verify, redeem = "/merchant/verify", "/merchant/redeem"
	const key = "pilot-staff-scan"
	const lookup = "/merchant/receipts/" + key
	scan := issue(used, buyer)
	call("POST", verify, 0, "", scan, nil, 401)
	call("POST", redeem, 0, key, scan, nil, 401)
	call("POST", redeem, staff, "", scan, nil, 400)
	wrongShop := map[string]any{"shopId": 2, "code": scan["code"]}
	call("POST", verify, owner, "", wrongShop, nil, 403)
	call("POST", redeem, owner, key, wrongShop, nil, 403)
	var verified seckill.VoucherVerification
	call("POST", verify, staff, "", scan, &verified, 200)
	if verified.ShopID != 1 || verified.VoucherID != voucherID || !verified.ValidFrom.Equal(window.From) ||
		!verified.ValidUntil.Equal(window.Until) {
		t.Fatal("verification did not identify the pilot voucher and its use window")
	}
	awaitOrder(buyer, path, "confirmed", "paid", "available")
	var receipt, retry, found seckill.RedemptionReceipt
	call("POST", redeem, staff, key, scan, &receipt, 200)
	if receipt.ID == 0 || receipt.ShopID != 1 || receipt.VoucherID != voucherID || receipt.RequestID != key || receipt.RedeemedAt.IsZero() {
		t.Fatal("invalid redemption receipt")
	}
	// Advance only this disposable code's timestamps. Its binding must survive expiry.
	expireCode := func(orderID string) {
		t.Helper()
		execute(`UPDATE redemption_codes SET created_at=UTC_TIMESTAMP(3)-INTERVAL 61 SECOND,
			expires_at=UTC_TIMESTAMP(3)-INTERVAL 1 SECOND WHERE entitlement_id=(
			SELECT id FROM voucher_entitlements WHERE order_id=?)`, orderID)
	}
	expireCode(used)
	call("POST", redeem, staff, key, scan, &retry, 200)
	call("GET", lookup, 0, "", nil, nil, 401)
	call("GET", lookup, owner, "", nil, nil, 404)
	call("GET", lookup, staff, "", nil, &found, 200)
	if retry != receipt || found != receipt {
		t.Fatal("retry or receipt lookup changed the original result")
	}
	call("POST", redeem, staff, "new-scan", scan, nil, 409)
	call("POST", path+"/cancel", buyer, "", nil, nil, 409)
	awaitOrder(buyer, path, "confirmed", "paid", "redeemed")

	unused, returned := buy(otherBuyer)
	if _, err := provider.RequestRefund(trusted, &paymentpb.RefundRequest{
		PaymentId: returned, IdempotencyKey: "pilot-partial", Amount: 1,
	}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("independent partial refund returned %s", status.Code(err))
	}
	expired := issue(unused, otherBuyer)
	expireCode(unused)
	call("POST", verify, staff, "", expired, nil, 410)
	call("POST", redeem, staff, "expired", expired, nil, 410)
	unusedScan := issue(unused, otherBuyer)
	call("POST", redeem, staff, key, unusedScan, nil, 409)
	execute("UPDATE merchant_staff SET active=FALSE, version=version+1 WHERE shop_id=1 AND user_id=?", staff)
	call("POST", verify, staff, "", unusedScan, nil, 403)
	call("POST", redeem, staff, "revoked", unusedScan, nil, 403)
	call("POST", redeem, staff, key, scan, nil, 403)
	call("GET", lookup, staff, "", nil, nil, 403)
	unusedPath := "/voucher-order/" + unused
	cancelUnused := func(paymentStatus string) time.Time {
		t.Helper()
		var result seckill.CancellationResult
		call("POST", unusedPath+"/cancel", otherBuyer, "", nil, &result, 200, 202)
		order := result.Order
		if order.ID != unused || order.VoucherID != voucherID || order.Status != "cancelled" ||
			order.RedemptionStatus != "void" || order.PaymentStatus != paymentStatus ||
			order.CancelledAt == nil || order.CancelledAt.IsZero() {
			t.Fatal("unexpected cancellation response for unused voucher")
		}
		return *order.CancelledAt
	}
	cancelledAt := cancelUnused("refunding")
	awaitOrder(otherBuyer, unusedPath, "cancelled", "refunded", "void")
	if !cancelUnused("refunded").Equal(cancelledAt) {
		t.Fatal("cancellation retry changed the original cancellation time")
	}
	call("POST", redeem, owner, "cancelled", unusedScan, nil, 409)

	if count(trade, `SELECT COUNT(*) FROM redemption_receipts r JOIN voucher_entitlements e ON e.id=r.entitlement_id
		WHERE e.order_id=? AND e.payment_id=? AND e.status='redeemed' AND e.redeemed_at=r.redeemed_at
		AND r.id=? AND r.actor_id=? AND r.authorization_role='staff' AND r.request_id=?`, used, paid, receipt.ID, staff, key) != 1 ||
		count(trade, `SELECT COUNT(*) FROM voucher_entitlements WHERE order_id=? AND payment_id=? AND status='void'`, unused, returned) != 1 ||
		count(trade, `SELECT COUNT(*) FROM redemption_receipts r JOIN voucher_entitlements e ON e.id=r.entitlement_id
			WHERE e.voucher_id=?`, voucherID) != 1 {
		t.Fatal("expected one staff receipt and one void entitlement")
	}
	if count(payment, "SELECT COUNT(*) FROM payment_ledger WHERE payment_id IN (?,?)", paid, returned) != 3 ||
		count(payment, "SELECT COUNT(DISTINCT payment_id) FROM payment_ledger WHERE payment_id IN (?,?) AND kind='capture' AND amount=?", paid, returned, price) != 2 ||
		count(payment, "SELECT COUNT(*) FROM payment_ledger WHERE payment_id=? AND kind='refund' AND amount=?", returned, price) != 1 {
		t.Fatal("expected two captures and one full refund of the unused order")
	}
	awaitStage08(t, ctx, "cancelled inventory restored", func() bool {
		return count(trade, `SELECT COUNT(*) FROM seckill_order_resolutions
			WHERE order_id=? AND reason='user_cancelled' AND redis_synced`, unused) == 1
	})
	cmd := exec.CommandContext(ctx, filepath.Join(work, "api"), "audit-seckill", "-voucher-id", voucherText)
	cmd.Env = stage08TradeEnv()
	output, err := cmd.Output()
	var audit seckill.InventoryAudit
	if err != nil || json.Unmarshal(output, &audit) != nil || audit.Status != "consistent" || audit.VoucherID != voucherID ||
		audit.TotalStock != 2 || audit.ConfirmedOrders != 1 || audit.MySQLRemaining != 1 ||
		audit.RedisRemaining == nil || *audit.RedisRemaining != 1 {
		t.Fatal("expected one confirmed order and one remaining unit in MySQL and Redis")
	}
	report, err := json.Marshal(audit)
	if err != nil || os.WriteFile(filepath.Join(work, "redemption-inventory-audit.json"), report, 0600) != nil {
		t.Fatal("save redemption inventory audit")
	}
	t.Log("two simulated captures, one staff redemption, one full cancellation refund, inventory consistent")
}

// Never print response bodies, authentication headers or submitted codes, even on failure.
func redemptionHTTP(t *testing.T, ctx context.Context) func(string, string, int, string, any, any, ...int) string {
	client := &http.Client{Timeout: 12 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}
	t.Cleanup(client.CloseIdleConnections)
	return func(method, path string, user int, key string, body, out any, want ...int) string {
		t.Helper()
		var buf bytes.Buffer
		if body != nil && json.NewEncoder(&buf).Encode(body) != nil {
			t.Fatal("encode redemption request")
		}
		req, err := http.NewRequestWithContext(ctx, method, "http://"+os.Getenv("HTTP_ADDR")+path, &buf)
		if err != nil {
			t.Fatal("create redemption request")
		}
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		if user > 0 {
			req.Header.Set("Authorization", "Bearer stage7-"+strconv.Itoa(user))
		}
		if key != "" {
			req.Header.Set("Idempotency-Key", key)
		}
		res, err := client.Do(req)
		if err != nil {
			t.Fatalf("%s redemption request failed", method)
		}
		defer res.Body.Close()
		if !slices.Contains(want, res.StatusCode) {
			t.Fatalf("%s redemption request returned %d, want %v", method, res.StatusCode, want)
		}
		var envelope struct {
			Success  bool
			ErrorMsg string
			Data     json.RawMessage
		}
		if json.NewDecoder(res.Body).Decode(&envelope) != nil || envelope.Success != (res.StatusCode < 400) ||
			(out != nil && json.Unmarshal(envelope.Data, out) != nil) {
			t.Fatalf("%s redemption request returned an invalid response", method)
		}
		if _, code := out.(*seckill.VoucherCode); code && res.Header.Get("Cache-Control") != "no-store" {
			t.Fatal("voucher codes must not be cached")
		}
		return envelope.ErrorMsg
	}
}

package seckill

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/paymentsaga"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func TestRedemptionFailureAudit(t *testing.T) {
	var output bytes.Buffer
	s := &Service{redemptionEnabled: true, logger: slog.New(slog.NewJSONHandler(&output, nil))}
	code := newVoucherCode()
	requestID := "private-request-" + code
	_, err := s.RedeemVoucher(t.Context(), 23, 42, code, requestID)
	if !errors.Is(err, ErrRedemptionInvalid) {
		t.Fatalf("unexpected rejection %v", err)
	}
	s.auditRedemptionFailure(23, 42, requestID, 7, errors.New("private-credential:"+code))
	s.auditRedemptionFailure(23, 42, requestID, 7, fmt.Errorf("private-message: %w", ErrRedemptionConflict))
	if strings.Contains(output.String(), code) || strings.Contains(output.String(), "private-") {
		t.Fatal("audit exposed code, caller input or backend error")
	}
	decoder := json.NewDecoder(&output)
	for _, want := range []struct {
		result  string
		version any
	}{{"invalid", "unknown"}, {"transaction_error", float64(7)}, {"conflict", float64(7)}} {
		var entry struct {
			Actor   uint64    `json:"actor_id"`
			Shop    uint64    `json:"shop_id"`
			Request string    `json:"request_id_sha256"`
			Version any       `json:"authorization_version"`
			At      time.Time `json:"occurred_at"`
			Result  string    `json:"result"`
		}
		if err := decoder.Decode(&entry); err != nil {
			t.Fatal(err)
		}
		if entry.Actor != 23 || entry.Shop != 42 || entry.Request != fmt.Sprintf("%x", sha256.Sum256([]byte(requestID))) ||
			entry.Version != want.version || entry.Result != want.result || entry.At.IsZero() {
			t.Fatalf("missing or incorrect audit fields for %s", want.result)
		}
	}
}

func TestRedemptionCodeBinaryBinding(t *testing.T) {
	db, err := gorm.Open(mysql.New(mysql.Config{SkipInitializeWithVersion: true}), &gorm.Config{
		DisableAutomaticPing: true, DryRun: true, SkipDefaultTransaction: true, Logger: logger.Discard,
	})
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	now := time.Now().UTC().Truncate(time.Millisecond)
	issued := VoucherCode{Code: newVoucherCode(), ExpiresAt: now.Add(time.Minute)}
	digest, err := voucherCodeDigest(issued.Code)
	if err != nil {
		t.Fatal(err)
	}
	result := insertVoucherCode(db, entitlement{ID: 23, ShopID: 42}, issued, now)
	if result.Error != nil {
		t.Fatal(result.Error)
	}
	args := result.Statement.Vars
	if len(args) != 5 {
		t.Fatalf("expected five code columns, got %d parameters", len(args))
	}
	got, ok := args[0].([]byte)
	if !ok || len(got) != sha256.Size || !bytes.Equal(got, digest) {
		t.Fatal("code_hash must bind the lookup digest as one binary parameter")
	}
}

func TestRedemptionOrderSnapshot(t *testing.T) {
	// Exercise both public query paths without opening a connection. Inject
	// two list results to catch a second read or per-order lookup.
	db, err := gorm.Open(mysql.New(mysql.Config{SkipInitializeWithVersion: true}), &gorm.Config{
		DisableAutomaticPing: true, DryRun: true, Logger: logger.Discard,
	})
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	var queries []string
	row := buyerOrderRow{Order: Order{ID: rand.Text(), UserID: 7, Status: statusConfirmed, PaymentStatus: paymentPaid}}
	if err := db.Callback().Query().After("gorm:query").Register("test:buyer_snapshot", func(tx *gorm.DB) {
		queries = append(queries, tx.Statement.SQL.String())
		switch dest := tx.Statement.Dest.(type) {
		case *buyerOrderRow:
			*dest = row
		case *[]buyerOrderRow:
			*dest = []buyerOrderRow{row, row}
		}
	}); err != nil {
		t.Fatal(err)
	}
	for _, migrated := range []bool{false, true} {
		s := &Service{db: db, redemptionSchema: migrated}
		queries = nil
		if migrated {
			row.EntitlementStatus = "redeemed"
		}
		order, err := s.FindOrder(t.Context(), row.ID, row.UserID)
		if err != nil || order.RedemptionStatus != row.EntitlementStatus {
			t.Fatalf("detail: %+v, %v", order, err)
		}
		list, err := s.ListOrders(t.Context(), row.UserID, 1)
		if err != nil || len(list) != 2 || list[1].RedemptionStatus != row.EntitlementStatus {
			t.Fatalf("list: %+v, %v", list, err)
		}
		if len(queries) != 2 {
			t.Fatalf("want one read per detail or list, got %d", len(queries))
		}
		for _, query := range queries {
			if !migrated && strings.Contains(query, "voucher_entitlements") {
				t.Fatal("legacy query touched entitlement table")
			}
			if migrated {
				for _, match := range []string{"LEFT JOIN voucher_entitlements", "e.order_id=o.id", "e.user_id=o.user_id", "e.voucher_id=o.voucher_id", "e.payment_id=o.current_payment_id"} {
					if !strings.Contains(query, match) {
						t.Fatalf("incomplete snapshot query %s", query)
					}
				}
			}
		}
		if _, err := s.FindOrder(t.Context(), row.ID, row.UserID+1); !errors.Is(err, ErrOrderNotFound) {
			t.Fatalf("wrong owner read order: %v", err)
		}
	}
}

func TestRedemptionBoundaries(t *testing.T) {
	start := time.Now().UTC()
	end := start.Add(time.Hour)
	e := entitlement{Status: "available", ValidFrom: start, ValidUntil: end}
	if e.statusAt(start.Add(-time.Millisecond)) != "not_yet_valid" || e.statusAt(start) != "available" ||
		e.statusAt(end.Add(-time.Millisecond)) != "available" || e.statusAt(end) != "expired" {
		t.Fatal("expected half-open use window")
	}
	for _, status := range []string{"void", "redeemed"} {
		e.Status = status
		if e.statusAt(end) != status {
			t.Fatal("expiry replaced a terminal state")
		}
	}
	code := newVoucherCode()
	h, err := voucherCodeDigest(code)
	expected := sha256.Sum256([]byte(code))
	if err != nil || len(code) != 43 || code == newVoucherCode() || !bytes.Equal(h, expected[:]) {
		t.Fatal("unexpected code format or digest")
	}
	for _, bad := range []string{"", "a", code + "=", strings.Repeat("!", 43), code[:42] + "\n"} {
		if _, err := voucherCodeDigest(bad); !errors.Is(err, ErrRedemptionInvalid) {
			t.Fatal("accepted a malformed code")
		}
	}
	for _, bad := range []string{"", ".", "..", "a/b", "a b", strings.Repeat("q", 129)} {
		if validRedemptionRequestID(bad) {
			t.Fatal("accepted a malformed receipt request ID")
		}
	}
	if !validRedemptionRequestID(strings.Repeat("a", 128)) || !validRedemptionRequestID("a.1-B_c:D") {
		t.Fatal("rejected a valid receipt request ID")
	}
	for _, disabled := range []bool{true, false} {
		s := &Service{redemptionEnabled: !disabled, logger: slog.New(slog.DiscardHandler)}
		want := ErrRedemptionForbidden
		if disabled {
			want = ErrRedemptionDisabled
		}
		_, issue := s.IssueVoucherCode(t.Context(), rand.Text(), 0)
		_, verify := s.VerifyVoucher(t.Context(), 0, 1, code)
		_, redeem := s.RedeemVoucher(t.Context(), 0, 1, code, "request")
		_, receipt := s.GetRedemptionReceipt(t.Context(), 0, "request")
		for _, err := range []error{issue, verify, redeem, receipt} {
			if !errors.Is(err, want) {
				t.Fatalf("got %v want %v", err, want)
			}
		}
	}
	s := &Service{redemptionEnabled: true, logger: slog.New(slog.DiscardHandler)}
	if _, err := s.RedeemVoucher(t.Context(), 1, 2, code, "request-"+code); !errors.Is(err, ErrRedemptionInvalid) {
		t.Fatal("accepted a code in the request ID")
	}
	if status, _ := (Submission{Outcome: "redemption_sales_closed"}).HTTPStatus(); status != 409 {
		t.Fatal("expected a conflict for paused sales")
	}
}

type redemptionFixture struct {
	*Service
	t                           *testing.T
	shop, owner, staff, voucher uint64
	orders                      [2]Order
}

func (f *redemptionFixture) must(err error) {
	f.t.Helper()
	if err != nil {
		f.t.Fatal(err)
	}
}

func (f *redemptionFixture) check(want int, query string, args ...any) {
	f.t.Helper()
	var got int
	f.must(f.db.Raw(query, args...).Row().Scan(&got))
	if got != want {
		f.t.Fatalf("got %d, want %d for %s", got, want, query)
	}
}

func redemptionTestDSN(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv("HMDP_REDEMPTION_TEST_DSN")
	if dsn == "" {
		t.Skip("set HMDP_REDEMPTION_TEST_DSN to an isolated Trade database migrated through 032")
	}
	return dsn
}

// Concurrent scans require committed fixtures on separate connections. Never
// truncate a table or touch other tests' orders when cleaning up.
func newRedemptionFixture(t *testing.T, buckets uint8, pilot bool) *redemptionFixture {
	t.Helper()
	dsn := redemptionTestDSN(t)
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	pool.SetMaxOpenConns(16)
	t.Cleanup(func() { pool.Close() })
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Millisecond)
	shop := uint64(time.Now().UnixNano())
	f := &redemptionFixture{Service: &Service{db: db, logger: slog.New(slog.DiscardHandler)}, t: t, shop: shop, owner: shop + 2, staff: shop + 3}
	f.must(f.EnablePayment(ctx, true, time.Hour))
	f.must(f.EnableRedemption(ctx))
	f.must(db.Transaction(func(tx *gorm.DB) error {
		f.must(tx.Exec("INSERT INTO merchant_shops (shop_id, owner_id, version) VALUES (?,?,5),(?,?,1)", shop, f.owner, shop+1, f.owner).Error)
		f.must(tx.Exec("INSERT INTO merchant_staff (shop_id, user_id, version) VALUES (?,?,7)", shop, f.staff).Error)
		f.must(tx.Exec("INSERT INTO tb_voucher (shop_id,title,type,pay_value) VALUES (?, 'redemption', 1, 500)", shop).Error)
		f.must(tx.Raw("SELECT LAST_INSERT_ID()").Row().Scan(&f.voucher))
		f.must(InsertActivity(tx, Activity{ID: f.voucher, StockBuckets: buckets, TotalStock: 2, RemainingStock: 2,
			StartsAt: now.Add(-3 * time.Hour), EndsAt: now.Add(-2 * time.Hour)}))
		f.must(tx.Exec("INSERT INTO voucher_seckill_links (voucher_id) VALUES (?)", f.voucher).Error)
		if pilot {
			f.must(tx.Exec("INSERT INTO voucher_redemption_rules (voucher_id,shop_id,valid_from,valid_until) VALUES (?,?,?,?)",
				f.voucher, shop, now.Add(-time.Hour), now.Add(time.Hour)).Error)
		}
		for i := range f.orders {
			f.orders[i] = Order{ID: rand.Text(), UserID: shop + 10 + uint64(i), VoucherID: f.voucher, Status: statusConfirmed, CreatedAt: now.Add(-150 * time.Minute)}
			f.must(f.writeOrder(tx, f.orders[i], buckets))
		}
		return nil
	}))
	t.Cleanup(func() {
		ids := []string{f.orders[0].ID, f.orders[1].ID}
		if err := db.Transaction(func(tx *gorm.DB) error {
			for _, table := range []string{"redemption_receipts", "redemption_codes", "voucher_entitlements", "voucher_redemption_rules"} {
				if err := tx.Exec("DELETE FROM "+table+" WHERE shop_id=?", shop).Error; err != nil {
					return err
				}
			}
			for _, table := range []string{"payment_event_outbox", "trade_payment_attempts", "seckill_order_resolutions", "seckill_order_claims"} {
				if err := tx.Exec("DELETE FROM "+table+" WHERE order_id IN ?", ids).Error; err != nil {
					return err
				}
			}
			for _, query := range []string{"DELETE FROM seckill_orders WHERE voucher_id=?", "DELETE FROM voucher_seckill_links WHERE voucher_id=?",
				"DELETE FROM seckill_stock_buckets WHERE voucher_id=?", "DELETE FROM seckill_activities WHERE id=?", "DELETE FROM tb_voucher WHERE id=?"} {
				if err := tx.Exec(query, f.voucher).Error; err != nil {
					return err
				}
			}
			if err := tx.Exec("DELETE FROM merchant_staff WHERE shop_id=?", shop).Error; err != nil {
				return err
			}
			return tx.Exec("DELETE FROM merchant_shops WHERE shop_id IN (?,?)", shop, shop+1).Error
		}); err != nil {
			t.Errorf("cleanup committed redemption fixture: %v", err)
		}
	})
	for _, order := range f.orders {
		p, err := f.StartPayment(ctx, order.ID, order.UserID, "")
		f.must(err)
		f.must(db.Transaction(func(tx *gorm.DB) error { return f.ApplyPaymentResult(tx, p.event(paymentsaga.Capture, order.ID)) }))
	}
	return f
}

func (f *redemptionFixture) code(index int) string {
	f.t.Helper()
	order := f.orders[index]
	code, err := f.IssueVoucherCode(f.t.Context(), order.ID, order.UserID)
	f.must(err)
	hash := sha256.Sum256([]byte(code.Code))
	f.check(1, `SELECT COUNT(*) FROM redemption_codes WHERE code_hash=? AND shop_id=? AND expires_at=?
		AND TIMESTAMPDIFF(MICROSECOND,created_at,expires_at)=60000000`, hash[:], f.shop, code.ExpiresAt)
	return code.Code
}

func (f *redemptionFixture) expireCode(code string) {
	f.t.Helper()
	hash := sha256.Sum256([]byte(code))
	f.must(f.db.Exec(`UPDATE redemption_codes SET created_at=UTC_TIMESTAMP(3)-INTERVAL 2 MINUTE,
		expires_at=UTC_TIMESTAMP(3)-INTERVAL 1 MINUTE WHERE code_hash=?`, hash[:]).Error)
}

func TestRedemptionHundredScans(t *testing.T) {
	f := newRedemptionFixture(t, 0, true)
	ctx := t.Context()
	order := f.orders[0]
	if got := f.Submit(ctx, f.voucher, order.UserID); got.Outcome != "duplicate" || got.OrderID != order.ID {
		t.Fatalf("lost original reservation during sales pause: %+v", got)
	}
	if got := f.Submit(ctx, f.voucher, f.staff); got.Outcome != "redemption_sales_closed" {
		t.Fatalf("accepted new pilot reservation during pause: %+v", got)
	}
	if _, err := f.IssueVoucherCode(ctx, order.ID, f.staff); !errors.Is(err, ErrRedemptionNotFound) {
		t.Fatalf("issued to non-owner: %v", err)
	}
	code, alternate, other := f.code(0), f.code(0), f.code(1)
	for _, actorID := range []uint64{f.staff, f.owner} {
		result, err := f.VerifyVoucher(ctx, actorID, f.shop, code)
		f.must(err)
		data, err := json.Marshal(result)
		f.must(err)
		var fields map[string]any
		f.must(json.Unmarshal(data, &fields))
		if len(fields) != 4 || result.VoucherID != f.voucher || result.ShopID != f.shop || fields["validFrom"] == nil || fields["validUntil"] == nil {
			t.Fatal("verification did not return only merchant-safe fields")
		}
	}
	f.check(0, "SELECT COUNT(*) FROM redemption_receipts WHERE shop_id=?", f.shop)
	f.check(2, "SELECT COUNT(*) FROM voucher_entitlements WHERE shop_id=? AND status='available' AND version=1", f.shop)
	if _, err := f.VerifyVoucher(ctx, f.owner, f.shop+1, code); !errors.Is(err, ErrRedemptionForbidden) {
		t.Fatalf("cross-shop verification: %v", err)
	}
	if _, err := f.RedeemVoucher(ctx, f.owner, f.shop+1, code, "wrong"); !errors.Is(err, ErrRedemptionForbidden) {
		t.Fatalf("cross-shop redemption: %v", err)
	}
	type scan struct {
		receipt RedemptionReceipt
		err     error
	}
	start := make(chan struct{})
	results := make(chan scan, 100)
	for i := range 100 {
		go func() {
			<-start
			r, err := f.RedeemVoucher(ctx, f.staff, f.shop, code, fmt.Sprintf("scan-%d", i))
			results <- scan{r, err}
		}()
	}
	close(start)
	var winner RedemptionReceipt
	var successes int
	for range 100 {
		result := <-results
		if result.err == nil {
			successes++
			winner = result.receipt
		} else if !errors.Is(result.err, ErrRedemptionConflict) {
			t.Errorf("unexpected failure: %v", result.err)
		}
	}
	if successes != 1 || winner.ID == 0 || winner.VoucherID != f.voucher || winner.ShopID != f.shop {
		t.Fatalf("%d successful scans, receipt %+v", successes, winner)
	}
	f.check(1, "SELECT COUNT(*) FROM redemption_receipts WHERE shop_id=? AND authorization_role='staff' AND authorization_version=7", f.shop)
	f.check(1, "SELECT COUNT(*) FROM voucher_entitlements WHERE order_id=? AND status='redeemed' AND version=2", order.ID)
	if _, err := f.cancelOrder(ctx, order.event(), reasonUserCancelled); !errors.Is(err, ErrOrderState) {
		t.Fatalf("cancelled redeemed order: %v", err)
	}
	f.expireCode(code)
	for _, retryCode := range []string{code, alternate} {
		replay, err := f.RedeemVoucher(ctx, f.staff, f.shop, retryCode, winner.RequestID)
		f.must(err)
		if replay != winner {
			t.Fatal("same entitlement replay changed receipt")
		}
	}
	receipt, err := f.GetRedemptionReceipt(ctx, f.staff, winner.RequestID)
	f.must(err)
	if receipt != winner {
		t.Fatal("receipt lookup differs after code expiry")
	}
	if _, err := f.GetRedemptionReceipt(ctx, f.owner, winner.RequestID); !errors.Is(err, ErrRedemptionNotFound) {
		t.Fatalf("other actor obtained receipt: %v", err)
	}
	if _, err := f.RedeemVoucher(ctx, f.staff, f.shop, other, winner.RequestID); !errors.Is(err, ErrRedemptionConflict) {
		t.Fatalf("reused request on different entitlement: %v", err)
	}
	f.must(f.db.Exec("UPDATE merchant_staff SET active=FALSE, version=version+1 WHERE shop_id=?", f.shop).Error)
	_, verify := f.VerifyVoucher(ctx, f.staff, f.shop, other)
	_, redeem := f.RedeemVoucher(ctx, f.staff, f.shop, other, "new")
	_, retry := f.RedeemVoucher(ctx, f.staff, f.shop, code, winner.RequestID)
	_, lookup := f.GetRedemptionReceipt(ctx, f.staff, winner.RequestID)
	for _, err := range []error{verify, redeem, retry, lookup} {
		if !errors.Is(err, ErrRedemptionForbidden) {
			t.Fatalf("revoked staff: %v", err)
		}
	}
}

func TestRedemptionExpiryAndRefund(t *testing.T) {
	f := newRedemptionFixture(t, 2, true)
	ctx := t.Context()
	order := f.orders[0]
	code := f.code(0)
	f.expireCode(code)
	_, verify := f.VerifyVoucher(ctx, f.owner, f.shop, code)
	_, redeem := f.RedeemVoucher(ctx, f.owner, f.shop, code, "expired")
	if !errors.Is(verify, ErrRedemptionExpired) || !errors.Is(redeem, ErrRedemptionExpired) {
		t.Fatalf("expired code: verify %v, redeem %v", verify, redeem)
	}
	until := time.Now().UTC().Truncate(time.Millisecond).Add(30 * time.Second)
	f.must(f.db.Exec("UPDATE voucher_entitlements SET valid_until=? WHERE order_id=?", until, order.ID).Error)
	fresh, err := f.IssueVoucherCode(ctx, order.ID, order.UserID)
	f.must(err)
	if !fresh.ExpiresAt.Equal(until) {
		t.Fatalf("code ends at %v, want %v", fresh.ExpiresAt, until)
	}
	f.must(f.db.Exec("UPDATE voucher_entitlements SET valid_until=UTC_TIMESTAMP(3)-INTERVAL 1 SECOND WHERE order_id=?", order.ID).Error)
	_, issue := f.IssueVoucherCode(ctx, order.ID, order.UserID)
	_, verify = f.VerifyVoucher(ctx, f.owner, f.shop, fresh.Code)
	_, redeem = f.RedeemVoucher(ctx, f.owner, f.shop, fresh.Code, "past-end")
	for _, err := range []error{issue, verify, redeem} {
		if !errors.Is(err, ErrRedemptionExpired) {
			t.Fatalf("expired use window: %v", err)
		}
	}
	got, err := f.FindOrder(ctx, order.ID, order.UserID)
	f.must(err)
	list, err := f.ListOrders(ctx, order.UserID, 1)
	f.must(err)
	if got.RedemptionStatus != "expired" || len(list) != 1 || list[0].RedemptionStatus != "expired" {
		t.Fatal("missing expired order status")
	}
	cancelled, err := f.cancelOrder(ctx, order.event(), reasonUserCancelled)
	f.must(err)
	if cancelled.PaymentStatus != paymentRefunding || cancelled.RedemptionStatus != "void" {
		t.Fatalf("cancelled %+v", cancelled)
	}
	replay, err := f.cancelOrder(ctx, order.event(), reasonUserCancelled)
	f.must(err)
	if replay.RedemptionStatus != cancelled.RedemptionStatus {
		t.Fatalf("cancel retry status %q, want %q", replay.RedemptionStatus, cancelled.RedemptionStatus)
	}
	f.check(1, "SELECT COUNT(*) FROM voucher_entitlements WHERE order_id=? AND status='void' AND version=2", order.ID)
	f.check(1, "SELECT COUNT(*) FROM payment_event_outbox WHERE order_id=? AND event_id LIKE 'refund_requested:%'", order.ID)
	f.check(1, "SELECT "+BucketRemainingSQL+" FROM seckill_activities a WHERE id=?", f.voucher)
	p, err := loadTradePayment(f.db, order.ID)
	f.must(err)
	f.must(f.db.Transaction(func(tx *gorm.DB) error { return f.ApplyPaymentResult(tx, p.event(paymentsaga.Refunded, order.ID)) }))
	got, err = f.FindOrder(ctx, order.ID, order.UserID)
	f.must(err)
	if got.Status != statusCancelled || got.PaymentStatus != paymentRefunded || got.RedemptionStatus != "void" {
		t.Fatalf("unexpected refund result %+v", got)
	}
	if _, err := f.RedeemVoucher(ctx, f.owner, f.shop, fresh.Code, "cancelled"); !errors.Is(err, ErrRedemptionConflict) {
		t.Fatalf("redeemed void entitlement: %v", err)
	}
	f.check(0, "SELECT COUNT(*) FROM redemption_receipts WHERE shop_id=?", f.shop)
}

func TestRedemptionRejectedRequestRetry(t *testing.T) {
	f := newRedemptionFixture(t, 0, true)
	var output bytes.Buffer
	f.logger = slog.New(slog.NewJSONHandler(&output, nil))
	code := f.code(0)
	f.expireCode(code)
	const requestID = "receipt-after-rejection"
	_, err := f.RedeemVoucher(t.Context(), f.staff, f.shop, code, requestID)
	if !errors.Is(err, ErrRedemptionExpired) {
		t.Fatalf("expired code returned %v", err)
	}
	if strings.Contains(output.String(), code) || strings.Contains(output.String(), requestID) {
		t.Fatal("rejected transaction logged a code or request ID")
	}
	var event struct {
		Version uint64 `json:"authorization_version"`
		Result  string `json:"result"`
	}
	f.must(json.Unmarshal(output.Bytes(), &event))
	if event.Version != 7 || event.Result != "expired" {
		t.Fatal("missing verified grant on rollback")
	}
	f.check(0, "SELECT COUNT(*) FROM redemption_receipts WHERE shop_id=?", f.shop)
	output.Reset()
	receipt, err := f.RedeemVoucher(t.Context(), f.staff, f.shop, f.code(0), requestID)
	f.must(err)
	if receipt.ID == 0 || receipt.RequestID != requestID || output.Len() != 0 {
		t.Fatal("expected a successful receipt without a failure audit")
	}
}

func TestRedemptionSameRequestRace(t *testing.T) {
	redemptionTestDSN(t)
	for _, same := range []bool{true, false} {
		t.Run(fmt.Sprintf("same_entitlement_%t", same), func(t *testing.T) {
			f := newRedemptionFixture(t, 2, true)
			ctx := t.Context()
			codes := []string{f.code(0), f.code(1)}
			if same {
				codes[1] = f.code(0)
			}
			start := make(chan struct{})
			type result struct {
				receipt RedemptionReceipt
				err     error
			}
			results := make(chan result, 2)
			for _, code := range codes {
				go func() {
					<-start
					r, err := f.RedeemVoucher(ctx, f.owner, f.shop, code, "same-request")
					results <- result{r, err}
				}()
			}
			close(start)
			a, b := <-results, <-results
			if a.err != nil {
				a, b = b, a
			}
			f.must(a.err)
			if same {
				f.must(b.err)
				if a.receipt != b.receipt {
					t.Fatal("concurrent retry changed receipt")
				}
			} else if !errors.Is(b.err, ErrRedemptionConflict) {
				t.Fatalf("reused request on different orders: %v", b.err)
			}
			f.check(1, "SELECT COUNT(*) FROM redemption_receipts WHERE shop_id=? AND authorization_role='owner' AND authorization_version=5", f.shop)
			f.check(1, "SELECT COUNT(*) FROM voucher_entitlements WHERE shop_id=? AND status='available'", f.shop)
			f.check(1, "SELECT COUNT(*) FROM voucher_entitlements WHERE shop_id=? AND status='redeemed'", f.shop)
		})
	}
}

func TestRedemptionCancelRace(t *testing.T) {
	redemptionTestDSN(t)
	for _, buckets := range []uint8{0, 2} {
		t.Run(fmt.Sprintf("buckets_%d", buckets), func(t *testing.T) {
			f := newRedemptionFixture(t, buckets, true)
			ctx := t.Context()
			order := f.orders[0]
			code := f.code(0)
			start := make(chan struct{})
			cancel, redeem := make(chan error, 1), make(chan error, 1)
			go func() {
				<-start
				_, err := f.cancelOrder(ctx, order.event(), reasonUserCancelled)
				cancel <- err
			}()
			go func() {
				<-start
				_, err := f.RedeemVoucher(ctx, f.owner, f.shop, code, "race")
				redeem <- err
			}()
			close(start)
			cancelErr, redeemErr := <-cancel, <-redeem
			got, err := f.FindOrder(ctx, order.ID, order.UserID)
			f.must(err)
			refunds, receipts := 0, 0
			switch {
			case cancelErr == nil && errors.Is(redeemErr, ErrRedemptionConflict):
				refunds = 1
				if got.Status != statusCancelled || got.PaymentStatus != paymentRefunding || got.RedemptionStatus != "void" {
					t.Fatalf("invalid cancelled order %+v", got)
				}
			case redeemErr == nil && errors.Is(cancelErr, ErrOrderState):
				receipts = 1
				if got.Status != statusConfirmed || got.PaymentStatus != paymentPaid || got.RedemptionStatus != "redeemed" {
					t.Fatalf("invalid redeemed order %+v", got)
				}
			default:
				t.Fatalf("cancel=%v redeem=%v", cancelErr, redeemErr)
			}
			f.check(refunds, "SELECT COUNT(*) FROM payment_event_outbox WHERE order_id=? AND event_id LIKE 'refund_requested:%'", order.ID)
			f.check(refunds, "SELECT "+BucketRemainingSQL+" FROM seckill_activities a WHERE id=?", f.voucher)
			f.check(receipts, "SELECT COUNT(*) FROM redemption_receipts WHERE shop_id=?", f.shop)
			f.check(receipts, "SELECT COUNT(*) FROM seckill_order_claims WHERE order_id=?", order.ID)
		})
	}
}

func TestRedemptionLegacyOrder(t *testing.T) {
	f := newRedemptionFixture(t, 0, false)
	ctx := t.Context()
	order := f.orders[0]
	result, err := f.closedRedemptionSale(ctx, f.voucher, order.UserID)
	f.must(err)
	if result.Outcome != "" {
		t.Fatalf("legacy activity blocked: %+v", result)
	}
	if _, err := f.IssueVoucherCode(ctx, order.ID, order.UserID); !errors.Is(err, ErrRedemptionNotFound) {
		t.Fatalf("code for legacy order: %v", err)
	}
	_, err = f.cancelOrder(ctx, order.event(), reasonUserCancelled)
	f.must(err)
	f.check(1, "SELECT COUNT(*) FROM payment_event_outbox WHERE order_id=? AND event_id LIKE 'refund_requested:%'", order.ID)
	f.check(0, "SELECT COUNT(*) FROM voucher_entitlements WHERE order_id=?", order.ID)
}

package seckill

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/growth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/paymentsaga"
	"gorm.io/gorm"
)

func TestExperimentReportGuard(t *testing.T) {
	s := new(Service)
	ctx := t.Context()
	if _, err := s.GetExperimentReport(ctx, 1, 2, 3); !errors.Is(err, ErrExperimentDisabled) {
		t.Fatal(err)
	}
	s.experimentEnabled = true
	if _, err := s.GetExperimentReport(ctx, 0, 2, 3); !errors.Is(err, ErrRedemptionForbidden) {
		t.Fatal(err)
	}
	for _, ids := range [][2]uint64{{0, 3}, {2, 0}} {
		if _, err := s.GetExperimentReport(ctx, 1, ids[0], ids[1]); !errors.Is(err, ErrRedemptionInvalid) {
			t.Fatal(err)
		}
	}
}

// newExperimentFixture enforces HMDP_EXPERIMENT_TEST_DSN and an isolated
// worker-free Redis. Buy, capture and redeem through the actual Trade code,
// then replay those facts on a fixed closed Shanghai business day.
func TestExperimentReportMySQL(t *testing.T) {
	f := newExperimentFixture(t, 0)
	ctx := t.Context()
	t.Cleanup(func() {
		for _, table := range []string{"growth_inventory_coverage", "growth_exposure_coverage", "redemption_after_sales", "growth_operators", "merchant_staff"} {
			if err := f.db.Exec("DELETE FROM "+table+" WHERE shop_id=?", f.shop).Error; err != nil {
				t.Error(err)
			}
		}
	})
	exec := func(q string, args ...any) { t.Helper(); f.must(f.db.Exec(q, args...).Error) }
	read := func() growth.Report {
		t.Helper()
		r, err := f.GetExperimentReport(ctx, f.owner, f.shop, f.shop)
		f.must(err)
		return r
	}
	exec("INSERT INTO merchant_staff(shop_id,user_id) VALUES(?,?)", f.shop, f.buyer)
	if _, err := f.GetExperimentReport(ctx, f.buyer, f.shop, f.shop); !errors.Is(err, ErrRedemptionForbidden) {
		t.Fatal(err)
	}
	if _, err := f.GetExperimentReport(ctx, f.owner, f.shop+1, f.shop); !errors.Is(err, ErrRedemptionForbidden) {
		t.Fatal(err)
	}
	if _, err := f.GetExperimentReport(ctx, f.owner, f.shop, f.shop+1); !errors.Is(err, ErrRedemptionNotFound) {
		t.Fatal(err)
	}
	if r := read(); r.Estimate != nil || !slices.Contains(r.Reasons, "observation_open") {
		t.Fatalf("early look: %+v", r)
	}
	for range 2 {
		_, err := f.RecordExposure(ctx, f.buyer, f.voucher, rand.Text())
		f.must(err)
	}
	e := f.accepted(f.buy())
	f.must(f.persistOrder(ctx, e))
	f.must(f.finalize(ctx, e.ID))
	p, err := f.StartPayment(ctx, e.ID, e.UserID, "report")
	f.must(err)
	f.must(f.db.Transaction(func(tx *gorm.DB) error { return f.ApplyPaymentResult(tx, p.event(paymentsaga.Capture, e.ID)) }))
	code, err := f.IssueVoucherCode(ctx, e.ID, e.UserID)
	f.must(err)
	_, err = f.RedeemVoucher(ctx, f.owner, f.shop, code.Code, rand.Text())
	f.must(err)

	day, err := shanghaiDay("2025-01-06")
	f.must(err)
	used := day.start.Add(14 * time.Hour)
	exec(`UPDATE growth_experiments SET published_at=?, starts_at=?, claim_until=?, observe_until=? WHERE id=?`,
		day.start.Add(-time.Hour), day.start, used, day.end, f.shop)
	exec("UPDATE growth_offers SET claimed_at=? WHERE experiment_id=?", used.Add(-time.Hour), f.shop)
	exec("UPDATE growth_order_bindings SET bound_at=? WHERE order_id=?", used.Add(-time.Minute), e.ID)
	exec("UPDATE growth_events SET occurred_at=? WHERE shop_id=?", used.Add(-time.Minute), f.shop)
	exec("UPDATE seckill_orders SET created_at=? WHERE id=?", used.Add(-time.Minute), e.ID)
	exec("UPDATE voucher_entitlements SET valid_from=?,valid_until=?,issued_at=?,redeemed_at=? WHERE order_id=?",
		day.start, day.end, used.Add(-time.Minute), used, e.ID)
	exec("UPDATE redemption_receipts SET redeemed_at=? WHERE shop_id=?", used, f.shop)
	r := read()
	if r.ShopID != f.shop || r.RuleVersion != 2 || r.Control.Users+r.Treatment.Users != 128 || r.Treatment.OfferUsers != 1 ||
		r.Treatment.ObservedExposedUsers != 1 || r.Treatment.ExposedUsers != nil || r.Treatment.ClaimedUsers != 1 ||
		r.Treatment.OffPeak != 1 || r.Treatment.AllDay != 1 || r.Treatment.PaidCents != 1000 || r.Treatment.SubsidyCents != 500 ||
		r.Estimate != nil || !slices.Contains(r.Reasons, "inventory_unknown") || !slices.Contains(r.Reasons, "exposure_unknown") {
		t.Fatalf("unsealed facts: %+v", r)
	}
	wire, err := json.Marshal(r)
	f.must(err)
	for _, private := range []string{e.ID, p.PaymentID, f.offer.OfferID, "userId", "orderId", "actorId", "paymentId"} {
		if strings.Contains(string(wire), private) {
			t.Fatal("report included an identity")
		}
	}

	exec("INSERT INTO growth_exposure_coverage(shop_id,business_date,expected_count) VALUES(?,'2025-01-06',2)", f.shop)
	exec(`INSERT INTO growth_inventory_coverage
		(experiment_id,rule_version,shop_id,voucher_id,covered_from,covered_until,affected,evidence_hash)
		VALUES(?,2,?,?,?,?,TRUE,UNHEX(SHA2('synthetic audit',256)))`, f.shop, f.shop, f.voucher, day.start.Add(time.Hour), day.end)
	if r = read(); r.Inventory != "unknown" || r.Treatment.ExposedUsers == nil || *r.Treatment.ExposedUsers != 1 {
		t.Fatalf("partial history: %+v", r)
	}
	exec("UPDATE growth_inventory_coverage SET covered_from=? WHERE experiment_id=?", day.start, f.shop)
	// One unit is available now. This cannot invalidate an earlier stockout.
	if r = read(); r.Estimate != nil || !slices.Contains(r.Reasons, "inventory_affected") {
		t.Fatalf("ignored historical blocking: %+v", r)
	}
	exec("UPDATE growth_inventory_coverage SET affected=FALSE WHERE experiment_id=?", f.shop)
	if r = read(); r.Estimate != nil || r.Bootstrap == nil || r.Bootstrap.OffPeak95[0] != 0 || !slices.Contains(r.Reasons, "off_peak_unproven") {
		t.Fatalf("sparse outcome: %+v", r)
	}
	exec("DELETE FROM growth_events WHERE order_id=?", e.ID)
	if r = read(); !slices.Contains(r.Reasons, "incomplete_evidence") || r.Bootstrap != nil {
		t.Fatal("missing confirmation did not suppress inference")
	}
	exec("UPDATE growth_exposure_coverage SET expected_count=3 WHERE shop_id=?", f.shop)
	if r = read(); r.Treatment.ExposedUsers != nil || !slices.Contains(r.Reasons, "exposure_unknown") {
		t.Fatal("missed stale exposure seal")
	}

	// A simulated late refund on the receipt's own attempt changes the
	// original window on replay. Normal cancellation after use stays blocked.
	exec("UPDATE trade_payment_attempts SET status='refunded' WHERE payment_id=?", p.PaymentID)
	if r = read(); r.Treatment.OffPeak != 0 || r.Treatment.PaidCents != 0 || r.Treatment.SubsidyCents != 0 || r.Treatment.OfferUsers != 1 {
		t.Fatalf("late refund: %+v", r)
	}
	exec("UPDATE trade_payment_attempts SET status='captured' WHERE payment_id=?", p.PaymentID)
	exec("INSERT INTO growth_operators(shop_id,actor_id) VALUES(?,?)", f.shop, f.owner)
	f.must(f.RecordAfterSale(ctx, f.owner, f.shop, e.ID, rand.Text(), 1, "reversed"))
	if r = read(); r.Treatment.AllDay != 0 || r.Treatment.RedeemedUsers != 0 || r.Treatment.SubsidyCents != 0 {
		t.Fatalf("late reversal: %+v", r)
	}
	exec("UPDATE merchant_shops SET active=FALSE,version=version+1 WHERE shop_id=?", f.shop)
	if _, err = f.GetExperimentReport(ctx, f.owner, f.shop, f.shop); !errors.Is(err, ErrRedemptionForbidden) {
		t.Fatal(err)
	}
}

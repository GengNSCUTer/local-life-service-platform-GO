package contract

import (
	"crypto/rand"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/growth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/seckill"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/voucher"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

const (
	experimentID      = 91
	experimentShop    = 9
	experimentOwner   = 13
	experimentPrice   = 1800
	experimentNet     = 1300
	experimentVersion = 2
	experimentClaim   = "/experiments/91/claim"
	experimentReport  = "/merchant/shops/9/experiments/91/report"
)

func openExperiment(t *testing.T, sales bool) *dailyDemo {
	t.Helper()
	if os.Getenv("HMDP_EXPERIMENT_TEST") != "1" || os.Getenv("HMDP_GROWTH_TEST") != "1" {
		t.Skip("run HMDP_GROWTH_TEST=1 HMDP_EXPERIMENT_TEST=1 bash scripts/redemption-smoke.sh")
	}
	d := openDailyDemo(t, sales)
	d.shopID, d.owner = experimentShop, experimentOwner
	return d
}

func claimBody(id uint64) map[string]any {
	return map[string]any{"voucherId": id, "ruleVersion": experimentVersion}
}

func offerBody(id string) map[string]any {
	return map[string]any{"offerId": id, "ruleVersion": experimentVersion}
}

func experimentBuy(id uint64) string {
	return "/voucher-order/seckill/" + strconv.FormatUint(id, 10)
}

// Before the migration, neither endpoint may silently fall back to a plain sale.
func TestExperimentDisabled(t *testing.T) {
	d := openExperiment(t, true)
	if d.count(d.trade, "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name='growth_experiments'") != 0 {
		t.Fatal("expected pre-experiment Trade 034")
	}
	d.call("POST", experimentClaim, 12, "", claimBody(legacyVoucher), nil, 503)
	d.call("POST", experimentBuy(legacyVoucher), 12, "", offerBody(rand.Text()), nil, 503)
}

func (d *dailyDemo) publishExperiment() growth.ExperimentSpec {
	d.growthInsert("INSERT INTO merchant_shops(shop_id,owner_id) VALUES(?,?)", d.shopID, d.owner)
	start := time.Now().UTC().Truncate(time.Millisecond).Add(5 * time.Second)
	draft := voucher.WriteRequest{ShopID: d.shopID, Title: "Experiment", PayValue: experimentPrice, ActualValue: 2500, Stock: 5,
		BeginTime: start, EndTime: start.Add(20 * time.Minute), Redemption: &voucher.RedemptionWindow{From: start, Until: start.Add(time.Hour)}}
	var id uint64
	d.call("POST", "/voucher/seckill", 1, "experiment-sale", draft, &id, 200)
	if id == 0 || id == legacyVoucher {
		d.t.Fatal("expected a fresh experiment sale")
	}
	db, err := gorm.Open(mysql.New(mysql.Config{Conn: d.trade}), &gorm.Config{Logger: logger.Discard})
	if err != nil {
		d.t.Fatal("open isolated Trade for publication")
	}
	spec := growth.ExperimentSpec{ExperimentID: experimentID, ShopID: d.shopID, VoucherID: id, OwnerVersion: 1, RuleVersion: experimentVersion,
		RequestID: "experiment-approved", OriginalCents: experimentPrice, Segment: growth.OffPeak, StartsAt: start,
		ClaimUntil: start.Add(10 * time.Minute), ObserveUntil: start.Add(time.Hour), HistoricalVariance: 1, MinimumDifference: 1}
	users := make([]uint64, 237)
	for i := range users {
		users[i] = uint64(i + 20)
	}
	if db.Transaction(func(tx *gorm.DB) error { return growth.Assign(d.ctx, tx, uint64(d.owner), spec, users) }) != nil {
		d.t.Fatal("publish and freeze experiment")
	}
	awaitStage08(d.t, d.ctx, "experiment start", func() bool { return !time.Now().Before(start) })
	return spec
}

func (d *dailyDemo) checkExperimentBudget() {
	d.t.Helper()
	if d.count(d.trade, "SELECT COUNT(*) FROM growth_experiments WHERE id=? AND reserved_count=60 AND reserved_cents=30000", experimentID) != 1 ||
		d.count(d.trade, "SELECT COUNT(DISTINCT user_id) FROM growth_offers WHERE experiment_id=? AND discount_cents=500", experimentID) != 60 ||
		d.count(d.trade, "SELECT COUNT(*) FROM growth_offers WHERE experiment_id=?", experimentID) != 60 {
		d.t.Fatal("expected exactly sixty permanent debits totaling 30000 cents")
	}
}

func (d *dailyDemo) claimOffers(s growth.ExperimentSpec) (control int, buyers []int) {
	t := d.t
	control = d.count(d.trade, "SELECT MIN(user_id) FROM growth_assignments WHERE experiment_id=? AND arm='control'", s.ExperimentID)
	rows, err := d.trade.QueryContext(d.ctx, "SELECT user_id FROM growth_assignments WHERE experiment_id=? AND arm='treatment' ORDER BY user_id LIMIT 61", s.ExperimentID)
	if err != nil {
		t.Fatal("read treatment group")
	}
	defer rows.Close()
	var users []int
	for rows.Next() {
		var user int
		if rows.Scan(&user) != nil {
			t.Fatal("read assigned buyer")
		}
		users = append(users, user)
	}
	if rows.Err() != nil || len(users) != 61 {
		t.Fatal("expected 61 eligible buyers")
	}
	body := claimBody(s.VoucherID)
	d.call("POST", experimentClaim, 0, "", body, nil, 401)
	d.call("POST", experimentClaim, control, "", body, nil, 400)
	d.call("POST", experimentClaim, d.owner, "", body, nil, 400)
	d.call("POST", experimentClaim, users[0], "", map[string]any{"voucherId": s.VoucherID, "ruleVersion": 1}, nil, 400)
	d.call("POST", experimentClaim, users[0], "", map[string]any{"voucherId": s.VoucherID, "ruleVersion": experimentVersion, "discountCents": 1}, nil, 400)

	// Parallel subtests use their own clients and deadlines. Each writes to
	// a distinct slot. Inspect responses only after the whole group returns.
	messages := make([]string, len(users))
	if !t.Run("quota", func(t *testing.T) {
		for i, user := range users {
			t.Run("buyer", func(t *testing.T) {
				t.Parallel()
				messages[i] = redemptionHTTP(t, d.ctx)("POST", experimentClaim, user, "", body, nil, 200, 409)
			})
		}
	}) {
		t.Fatal("one or more concurrent claims failed")
	}
	for i, message := range messages {
		switch message {
		case "":
			buyers = append(buyers, users[i])
		case "offer quota exhausted":
			d.call("POST", experimentClaim, users[i], "", body, nil, 409)
		default:
			t.Fatal("unexpected concurrent claim refusal")
		}
	}
	if len(buyers) != 60 {
		t.Fatal("expected sixty HTTP claims and one quota rejection")
	}
	d.checkExperimentBudget()
	return control, buyers
}

func (d *dailyDemo) repeatClaim(id uint64, user int) growth.Offer {
	d.t.Helper()
	var offer growth.Offer
	d.call("POST", experimentClaim, user, "", claimBody(id), &offer, 200)
	if !growth.ValidOffer(offer.OfferID, offer.RuleVersion) || offer.RuleVersion != experimentVersion ||
		offer.ExperimentID != experimentID || offer.VoucherID != id || offer.OriginalCents != experimentPrice ||
		offer.DiscountCents != 500 || offer.PayableCents != experimentNet || !offer.ExpiresAt.After(time.Now()) ||
		d.count(d.trade, `SELECT COUNT(*) FROM growth_offers o JOIN growth_experiments e ON e.id=o.experiment_id
          WHERE o.user_id=? AND o.offer_id=? AND o.experiment_id=? AND e.claim_until=?`, user, offer.OfferID, experimentID, offer.ExpiresAt) != 1 {
		d.t.Fatal("invalid claim replay or changed offer")
	}
	return offer
}

func (d *dailyDemo) submitExperimentOrder(id uint64, user int, body any) seckill.Order {
	d.t.Helper()
	var o seckill.Order
	d.call("POST", experimentBuy(id), user, "", body, &o, 202)
	// The optional V2/V3 routing prefix precedes the 26-byte order suffix.
	marker := byte('8')
	if body != nil {
		marker = '9'
	}
	if !seckill.ValidOrderID(o.ID) || o.ID[len(o.ID)-26] != marker {
		d.t.Fatal("missing experiment order or incorrect price marker")
	}
	return o
}

func TestExperimentPurchases(t *testing.T) {
	d := openExperiment(t, true)
	s := d.publishExperiment()
	control, buyers := d.claimOffers(s)
	id := s.VoucherID
	path := experimentBuy(id)
	first := d.repeatClaim(id, buyers[0])
	second := d.repeatClaim(id, buyers[1])
	if first != d.repeatClaim(id, buyers[0]) || first.OfferID == second.OfferID {
		t.Fatal("offer replay or uniqueness failed")
	}
	d.call("POST", path, control, "", offerBody(first.OfferID), nil, 400)
	d.call("POST", path, buyers[0], "", offerBody(rand.Text()), nil, 400)
	d.call("POST", path, buyers[0], "", map[string]any{"offerId": first.OfferID, "ruleVersion": 1}, nil, 400)
	d.call("POST", path, buyers[0], "", map[string]any{"offerId": first.OfferID, "ruleVersion": experimentVersion, "payableCents": 1}, nil, 400)
	d.call("POST", path, buyers[0], "", map[string]any{}, nil, 400)
	d.call("POST", path+"?discountCents=500", buyers[0], "", nil, nil, 400)

	plain := d.submitExperimentOrder(id, control, nil)
	used := d.submitExperimentOrder(id, buyers[0], offerBody(first.OfferID))
	returned := d.submitExperimentOrder(id, buyers[1], offerBody(second.OfferID))
	d.awaitOrder(plain.ID, control, id, "confirmed", "unpaid", "")
	d.awaitOrder(used.ID, buyers[0], id, "confirmed", "unpaid", "")
	d.awaitOrder(returned.ID, buyers[1], id, "confirmed", "unpaid", "")
	var prior seckill.Order
	d.call("POST", path, buyers[0], "", offerBody(first.OfferID), &prior, 409)
	if prior.ID != used.ID || d.call("POST", path, buyers[0], "", nil, nil, 409) != "offer conflicts with an existing order" {
		t.Fatal("retry changed order or price choice")
	}
	if d.count(d.trade, `SELECT COUNT(*) FROM seckill_orders o LEFT JOIN growth_order_bindings b ON b.order_id=o.id
        WHERE o.voucher_id=? AND o.original_cents=? AND
        ((o.id=? AND o.payable_cents=? AND b.offer_id IS NULL) OR
         (o.payable_cents=? AND ((o.id=? AND b.offer_id=?) OR (o.id=? AND b.offer_id=?))))`,
		id, experimentPrice, plain.ID, experimentPrice, experimentNet, used.ID, first.OfferID, returned.ID, second.OfferID) != 3 {
		t.Fatal("confirmation lost the price snapshot or offer binding")
	}

	// Change the catalog only after all three confirmations, before even
	// the first payment. Capture, refund and daily queries must agree.
	d.growthInsert("UPDATE tb_voucher SET pay_value=2300 WHERE id=? AND pay_value=?", id, experimentPrice)
	full := d.payConfirmed(plain, control, id, experimentPrice, false)
	discounted := d.payConfirmed(used, buyers[0], id, experimentNet, false)
	cancelled := d.payConfirmed(returned, buyers[1], id, experimentNet, false)
	var code seckill.VoucherCode
	d.call("POST", "/voucher-order/"+used.ID+"/code", buyers[0], "", nil, &code, 200)
	var receipt seckill.RedemptionReceipt
	d.call("POST", "/merchant/redeem", d.owner, "experiment-scan", map[string]any{"shopId": d.shopID, "code": code.Code}, &receipt, 200)
	if receipt.ID == 0 || receipt.ShopID != d.shopID || receipt.VoucherID != id {
		t.Fatal("incorrect discounted receipt")
	}
	d.awaitOrder(used.ID, buyers[0], id, "confirmed", "paid", "redeemed")
	when := d.cancel(cancelled, buyers[1], id, "refunding", "void")
	d.finishRefund(cancelled, buyers[1], id, "void", when, experimentNet)
	d.drain()
	d.checkDays([]seckill.DailyEntry{
		d.posting(full, "capture", experimentPrice), full.entry("paid_unused", experimentPrice),
		d.posting(discounted, "capture", experimentNet), discounted.redeemed(receipt, experimentNet),
		d.posting(cancelled, "capture", experimentNet), d.posting(cancelled, "refund", experimentNet),
	})
	d.growthInsert("UPDATE tb_voucher SET pay_value=? WHERE id=? AND pay_value=2300", experimentPrice, id)
	if d.call("POST", path, buyers[1], "", offerBody(second.OfferID), nil, 409) != "offer conflicts with an existing order" {
		t.Fatal("refunded offer reused")
	}
	d.checkExperimentBudget()
	d.checkExperimentReport(id)
}

func (d *dailyDemo) checkExperimentReport(id uint64) {
	d.t.Helper()
	d.call("GET", experimentReport, 0, "", nil, nil, 401)
	d.call("GET", experimentReport, dailyOwner, "", nil, nil, 403)
	d.call("GET", "/merchant/shops/1/experiments/91/report", d.owner, "", nil, nil, 403)
	var report growth.Report
	d.call("GET", experimentReport, d.owner, "", nil, &report, 200)
	if report.ShopID != d.shopID || report.ExperimentID != experimentID || report.RuleVersion != experimentVersion ||
		report.VoucherID != id || !report.Simulated || report.Inventory != "unknown" || report.Estimate != nil ||
		report.Bootstrap != nil || !report.DataCutoff.Before(report.ObserveUntil) ||
		!slices.Contains(report.Reasons, "observation_open") || !slices.Contains(report.Reasons, "inventory_unknown") ||
		!slices.Contains(report.Reasons, "exposure_unknown") || slices.Contains(report.Reasons, "incomplete_evidence") {
		d.t.Fatal("open experiment must report missing coverage without an increment")
	}
	a, b := report.Control, report.Treatment
	if a.Users+b.Users != 237 || a.Users != uint64(d.count(d.trade, "SELECT COUNT(*) FROM growth_assignments WHERE experiment_id=? AND arm='control'", experimentID)) ||
		a.ExposedUsers != nil || b.ExposedUsers != nil || a.OfferUsers != 0 || b.OfferUsers != 60 ||
		a.ClaimedUsers != 1 || b.ClaimedUsers != 2 || a.RedeemedUsers != 0 || b.RedeemedUsers != 1 ||
		a.PaidCents != 0 || a.SubsidyCents != 0 || b.PaidCents != experimentNet || b.SubsidyCents != 500 {
		d.t.Fatal("assigned denominator, refunded purchase or net receipt differs from experiment report")
	}
}

// Select one still-unused offer deterministically. No credential crosses the
// process boundary. Only the accepted order ID goes into the private backup.
func (d *dailyDemo) unusedOffer() (id uint64, user int, offer string) {
	d.t.Helper()
	if d.trade.QueryRowContext(d.ctx, `SELECT e.voucher_id,o.user_id,o.offer_id FROM growth_experiments e
        JOIN growth_offers o ON o.experiment_id=e.id
        LEFT JOIN growth_order_bindings b ON b.offer_id=o.offer_id
        WHERE e.id=? AND e.shop_id=? AND b.order_id IS NULL ORDER BY o.user_id LIMIT 1`, experimentID, d.shopID).Scan(&id, &user, &offer) != nil {
		d.t.Fatal("missing unused offer")
	}
	return id, user, offer
}

func (d *dailyDemo) experimentOrderPath() string {
	return filepath.Join(filepath.Dir(d.stateFile), "daily-backup", "experiment-order")
}

func TestExperimentReserve(t *testing.T) {
	d := openExperiment(t, true)
	id, user, offer := d.unusedOffer()
	o := d.submitExperimentOrder(id, user, offerBody(offer))
	var pending seckill.Order
	d.call("GET", "/voucher-order/"+o.ID, user, "", nil, &pending, 200)
	if pending.ID != o.ID || pending.Status != "pending" || pending.VoucherID != id ||
		d.count(d.trade, "SELECT COUNT(*) FROM seckill_orders WHERE id=?", o.ID) != 0 {
		t.Fatal("expected a Redis reservation before consumption")
	}
	if os.WriteFile(d.experimentOrderPath(), []byte(o.ID), 0600) != nil {
		t.Fatal("save private reservation reference")
	}
	// Advance only the offer cutoff in the disposable DB, never the activity
	// end or the pending timeout. The consumer must detect this independently.
	d.growthInsert(`UPDATE growth_experiments SET claim_until=UTC_TIMESTAMP(3)
        WHERE id=? AND starts_at<UTC_TIMESTAMP(3) AND claim_until>UTC_TIMESTAMP(3)`, experimentID)
}

func TestExperimentCompensated(t *testing.T) {
	d := openExperiment(t, true)
	raw, err := os.ReadFile(d.experimentOrderPath())
	order := string(raw)
	if err != nil || !seckill.ValidOrderID(order) {
		t.Fatal("missing accepted reservation reference")
	}
	id, user, offer := d.unusedOffer()
	awaitStage08(t, d.ctx, "expired offer DLQ and Redis compensation", func() bool {
		return d.count(d.trade, `SELECT COUNT(*) FROM seckill_orders o
            JOIN seckill_order_resolutions r ON r.order_id=o.id AND r.reason='order_conflict' AND r.redis_synced
            JOIN seckill_dead_letters l ON l.order_id=o.id AND l.reason=r.reason AND l.outcome='compensated'
            WHERE o.id=? AND o.user_id=? AND o.voucher_id=? AND o.status='cancelled'
            AND o.original_cents IS NULL AND o.payable_cents IS NULL AND o.current_payment_id IS NULL
            AND LOCATE(?,l.payload)=0`, order, user, id, offer) == 1
	})
	d.awaitOrder(order, user, id, "cancelled", "unpaid", "")
	d.call("POST", experimentClaim, user, "", claimBody(id), nil, 400)
	d.call("POST", experimentBuy(id), user, "", offerBody(offer), nil, 400)
	if d.count(d.trade, "SELECT COUNT(*) FROM growth_order_bindings WHERE order_id=?", order) != 0 ||
		d.count(d.trade, "SELECT COUNT(*) FROM trade_payment_attempts WHERE order_id=?", order) != 0 ||
		d.count(d.trade, "SELECT COUNT(*) FROM seckill_order_claims WHERE voucher_id=? AND user_id=?", id, user) != 0 ||
		d.count(d.trade, "SELECT COUNT(*) FROM seckill_orders WHERE voucher_id=?", id) != 4 ||
		d.count(d.payment, "SELECT COUNT(*) FROM payment_attempts WHERE order_id=?", order) != 0 {
		t.Fatal("expired reservation retained a claim, binding or charge")
	}
	d.checkExperimentBudget()
	d.checkExperimentReport(id)
}

func TestExperimentPaused(t *testing.T) {
	d := openExperiment(t, false)
	id, user, offer := d.unusedOffer()
	if d.call("POST", experimentClaim, user, "", claimBody(id), nil, 409) != "redemption sales are closed" ||
		d.call("POST", experimentBuy(id), user, "", offerBody(offer), nil, 409) != "redemption sales are closed" {
		t.Fatal("expected the sales switch to block an otherwise valid offer")
	}
	d.checkExperimentBudget()
}

package contract

import (
	"errors"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/seckill"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// Each checkpoint runs against the same disposable daily saga. Only the
// checked Trade socket is used for the seal and internal operator commands.
func openGrowth(t *testing.T, sales bool) (*dailyDemo, dailyState) {
	t.Helper()
	if os.Getenv("HMDP_GROWTH_TEST") != "1" {
		t.Skip("run HMDP_GROWTH_TEST=1 bash scripts/redemption-smoke.sh")
	}
	d := openDailyDemo(t, sales)
	if d.count(d.trade, "SELECT COUNT(*) FROM merchant_shops WHERE shop_id=1 AND owner_id=3 AND active") != 1 {
		t.Fatal("missing growth fixture owner")
	}
	return d, d.readState()
}

func (d *dailyDemo) growthInsert(query string, args ...any) {
	d.t.Helper()
	result, err := d.trade.ExecContext(d.ctx, query, args...)
	if err != nil {
		d.t.Fatal("insert isolated growth fixture")
	}
	if n, err := result.RowsAffected(); err != nil || n != 1 {
		d.t.Fatal("unexpected fixture row count")
	}
}

func (d *dailyDemo) review(order, key string, stars int, comment string) seckill.Review {
	d.t.Helper()
	path := "/voucher-order/" + order + "/review"
	body := map[string]any{"stars": stars}
	if comment != "" {
		body["comment"] = comment
	}
	d.call("POST", path, 0, key, body, nil, 401)
	d.call("POST", path, 5, key, body, nil, 404)
	d.call("POST", path, 2, "", body, nil, 400)
	for _, invalid := range []map[string]any{
		{"stars": 0}, {"stars": 6}, {"stars": 3, "comment": strings.Repeat("茶", 201)},
		{"stars": 4, "userId": 5}, {"stars": 4, "reversed": true},
	} {
		d.call("POST", path, 2, key, invalid, nil, 400)
	}
	var first, replay seckill.Review
	d.call("POST", path, 2, key, body, &first, 200)
	d.call("POST", path, 2, key, body, &replay, 200)
	if first.OrderID != order || first.Comment != comment || first.Stars != stars || first.CreatedAt.IsZero() || replay != first {
		d.t.Fatal("review did not replay the original buyer result")
	}
	d.call("POST", path, 2, key, map[string]int{"stars": 1}, nil, 409)
	d.call("POST", path, 2, key+"-other", body, nil, 409)
	return first
}

func exposurePath(id uint64) string {
	return "/voucher/" + strconv.FormatUint(id, 10) + "/exposure"
}

func (d *dailyDemo) exposures(s dailyState) map[string][]int {
	d.t.Helper()
	// Replay the three known impressions at each checkpoint. The same
	// request ID from another buyer is a different impression.
	views := make(map[string][]int)
	for _, v := range []struct {
		user int
		key  string
		id   uint64
	}{{2, "seen", s.VoucherID}, {5, "seen", s.VoucherID}, {2, "again", s.Previous.VoucherID}} {
		var first, retry seckill.Exposure
		path := exposurePath(v.id)
		d.call("POST", path, v.user, v.key, nil, &first, 200)
		d.call("POST", path, v.user, v.key, nil, &retry, 200)
		if first != retry || first.VoucherID != v.id || first.OccurredAt.IsZero() {
			d.t.Fatal("exposure replay changed the voucher or occurrence time")
		}
		date := d.day(first.OccurredAt)
		views[date] = append(views[date], v.user)
	}
	d.call("POST", exposurePath(s.Previous.VoucherID), 2, "seen", nil, nil, 409)
	if d.count(d.trade, "SELECT COUNT(*) FROM growth_events WHERE source='exposure'") != 3 {
		d.t.Fatal("unexpected exposure count")
	}
	return views
}

func TestGrowthOpen(t *testing.T) {
	d, s := openGrowth(t, true)
	path := exposurePath(s.VoucherID)
	d.call("POST", path, 0, "anon", nil, nil, 401)
	d.call("POST", path, 2, "", nil, nil, 400)
	d.call("POST", path, 2, "fake", map[string]int{"shopId": 2}, nil, 400)
	d.call("POST", exposurePath(legacyVoucher), 2, "legacy", nil, nil, 404)
	d.call("POST", "/voucher-order/"+s.Redeem.OrderID+"/review", 2, "fresh", map[string]int{"stars": 3}, nil, 409)
	date := d.day(s.Previous.RedeemedAt)
	// A distinct active owner cannot read even the discrepancy references.
	d.growthInsert("INSERT INTO merchant_shops(shop_id,owner_id) VALUES(3,6)")
	for _, user := range []int{0, 2, dailyStaff, 6} {
		code := 403
		if user == 0 {
			code = 401
		}
		d.call("GET", "/merchant/shops/1/dashboard?date="+date, user, "", nil, nil, code)
	}
	d.call("GET", "/merchant/shops/3/dashboard?date="+date, dailyOwner, "", nil, nil, 403)
	d.call("GET", "/merchant/shops/1/dashboard?date=2026-02-29", dailyOwner, "", nil, nil, 400)
	// The other shop knows one impression is missing. An actual zero here
	// would hide a feed gap. Its owner must also see none of shop 1's data.
	d.growthInsert("INSERT INTO growth_exposure_coverage(shop_id,business_date,expected_count) VALUES(3,?,1)", date)
	var gap seckill.ShopDashboard
	d.call("GET", "/merchant/shops/3/dashboard?date="+date, 6, "", nil, &gap, 200)
	if gap.ShopID != 3 || gap.Date != date || gap.ObservedExposure.Count != 0 || gap.Occurred.Exposure != nil ||
		gap.Occurred.DenominatorUsers != nil || gap.Cohort.Claimed == nil || gap.Cohort.Claimed.Count != 0 ||
		len(gap.Differences) != 1 || gap.Differences[0].Kind != "exposure_count_mismatch" {
		t.Fatal("missing impression hidden or other shop's orders leaked")
	}
	views := d.exposures(s)
	for day, users := range views {
		r := d.dashboard(day)
		if r.Occurred.Exposure != nil || r.Occurred.DenominatorUsers != nil || r.ObservedExposure.Count != uint64(len(users)) ||
			len(r.Differences) != 1 || r.Differences[0].Kind != "exposure_unsealed" {
			t.Fatal("unsealed impressions must remain unknown")
		}
		// Seal from the independent list of accepted requests, never COUNT(*).
		d.growthInsert("INSERT INTO growth_exposure_coverage(shop_id,business_date,expected_count) VALUES(1,?,?)", day, len(users))
	}
	d.review(d.previousGrowthOrder(s, 2).OrderID, "prior", 5, strings.Repeat("茶", 200))
	d.checkGrowth(s, views, firstRating(), false)
}

func firstRating() seckill.ReviewSummary {
	return seckill.ReviewSummary{Total: 1, Valid: 1, Stars: [5]uint64{0, 0, 0, 0, 1}, Average: new(5.0)}
}

func TestGrowthUnavailable(t *testing.T) {
	d, s := openGrowth(t, true)
	d.checkGrowth(s, d.exposures(s), firstRating(), true)
}

func TestGrowthPending(t *testing.T) {
	d, s := openGrowth(t, true)
	if s.CancelledAt.IsZero() || s.Current.ID != 0 {
		t.Fatal("expected one cancellation held before sales rollback")
	}
	d.call("POST", "/voucher-order/"+s.Cancel.OrderID+"/review", 5, "void", map[string]int{"stars": 4}, nil, 409)
	d.checkGrowth(s, d.exposures(s), firstRating(), false)
}

func TestGrowthRestored(t *testing.T) {
	d, s := openGrowth(t, false)
	s.Refunded = true
	views := d.exposures(s)
	order := s.Redeem.OrderID
	d.call("POST", "/voucher-order/"+order+"/review", 2, "prior", map[string]int{"stars": 5}, nil, 409)
	review := d.review(order, "fresh", 3, "")
	ratings := seckill.ReviewSummary{Total: 2, Valid: 2, Stars: [5]uint64{0, 0, 1, 0, 1}, Average: new(4.0)}
	d.checkGrowth(s, views, ratings, false)

	// No HTTP route grants this role. Exercise the real internal use case
	// with an independently provisioned operator in the disposable Trade DB.
	db, err := gorm.Open(mysql.New(mysql.Config{Conn: d.trade}), &gorm.Config{Logger: logger.Discard})
	if err != nil {
		t.Fatal("open operator fixture")
	}
	svc := seckill.New(db, nil, slog.New(slog.DiscardHandler), 0, seckill.Admission{}, seckill.Layout{})
	if svc.EnablePayment(d.ctx, true, 15*time.Minute) != nil || svc.EnableRedemption(d.ctx) != nil || svc.EnableGrowth(d.ctx) != nil {
		t.Fatal("enable operator fixture")
	}
	d.growthInsert("INSERT INTO growth_operators(shop_id,actor_id) VALUES(1,11)")
	for _, actor := range []uint64{dailyOwner, dailyStaff, 2} {
		if err := svc.RecordAfterSale(d.ctx, actor, 1, order, "deny", 1, "reversed"); !errors.Is(err, seckill.ErrRedemptionForbidden) {
			t.Fatal("merchant or customer could act as operator")
		}
	}
	for i, kind := range []string{"after_sale", "reversed"} {
		for range 2 {
			if svc.RecordAfterSale(d.ctx, 11, 1, order, "case-"+kind, uint64(i+1), kind) != nil {
				t.Fatal("operator command or replay failed")
			}
		}
		ratings.AfterSale = 1
		if kind == "reversed" {
			ratings = firstRating()
			ratings.Total, ratings.AfterSale, ratings.Reversed = 2, 1, 1
		}
		d.checkGrowth(s, views, ratings, false)
	}
	var replay seckill.Review
	d.call("POST", "/voucher-order/"+order+"/review", 2, "fresh", map[string]int{"stars": 3}, &replay, 200)
	if replay != review || d.receipt(dailyScan) != s.Current || d.receipt(previousScan) != s.Previous {
		t.Fatal("business reversal changed immutable review or receipt")
	}
	// Both genuine payment refunds, all receipts and the daily ledger stay intact.
	d.checkDays(d.expected(s))
	if d.count(d.trade, `SELECT COUNT(*) FROM voucher_reviews r JOIN voucher_entitlements e ON e.id=r.entitlement_id
		AND e.user_id=r.user_id AND e.shop_id=r.shop_id WHERE e.status='redeemed'`) != 2 {
		t.Fatal("unexpected number of buyer reviews")
	}
}

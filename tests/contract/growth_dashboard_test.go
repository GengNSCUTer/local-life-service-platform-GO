package contract

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/growth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/seckill"
)

func (d *dailyDemo) dashboard(day string) seckill.ShopDashboard {
	d.t.Helper()
	var raw json.RawMessage
	d.call("GET", "/merchant/shops/1/dashboard?date="+day, dailyOwner, "", nil, &raw, 200)
	var out seckill.ShopDashboard
	if json.Unmarshal(raw, &out) != nil || out.ShopID != 1 || out.Date != day || out.Cutoff.IsZero() ||
		!out.Simulated || out.Interviewed || out.POSAvailable || out.Differences == nil {
		d.t.Fatal("invalid dashboard identity, cutoff or simulation flags")
	}
	// Explicit nulls (including unknown money) are part of the wire contract.
	// Do not silently ignore extra response fields such as a customer ID.
	allowed, err := json.Marshal(out)
	var actual, expected any
	if err != nil || json.Unmarshal(raw, &actual) != nil || json.Unmarshal(allowed, &expected) != nil || !reflect.DeepEqual(actual, expected) {
		d.t.Fatal("dashboard contained unknown fields or omitted required values")
	}
	return out
}

type growthFact struct {
	user  int
	stage string
	cents int64
}

type growthDay struct {
	occurred, cohort []growthFact
}

// Count the independently identified orders, never query aggregated dashboard
// tables or invoke ShopFunnel to manufacture the expected response.
func expectedMetric(facts []growthFact, stage string) *growth.Metric {
	m := &growth.Metric{}
	if stage != "exposure" && stage != "claimed" {
		m.AmountCents = new(int64)
	}
	people := map[int]bool{}
	for _, fact := range facts {
		if fact.stage == stage {
			m.Count++
			people[fact.user] = true
			if m.AmountCents != nil {
				*m.AmountCents += fact.cents
			}
		}
	}
	m.Users = uint64(len(people))
	return m
}

func expectedFunnel(facts []growthFact, cohort, sealed, offline bool) growth.Funnel {
	stage := func(name string) *growth.Metric { return expectedMetric(facts, name) }
	f := growth.Funnel{Claimed: stage("claimed"), Redeemed: stage("redeemed"), Reversed: stage("reversed")}
	f.NetRedemptions = new(int64(f.Redeemed.Count) - int64(f.Reversed.Count))
	if cohort {
		f.DenominatorUsers = &f.Claimed.Users
	} else if sealed {
		f.Exposure = stage("exposure")
		f.DenominatorUsers = &f.Exposure.Users
	}
	if !offline {
		f.Captured, f.Refunded, f.FinancialReversal = stage("capture"), stage("refund"), stage("financial_reversal")
		f.NetCents = new(*f.Captured.AmountCents - *f.Refunded.AmountCents)
	}
	return f
}

// Pin the four-order oracle to hand-calculated totals, independently of
// dates and journal availability in the running fixture.
func TestGrowthFixtureTotals(t *testing.T) {
	facts := []growthFact{
		{2, "exposure", 0}, {5, "exposure", 0}, {2, "exposure", 0},
		{2, "claimed", 0}, {2, "capture", 1350}, {2, "redeemed", 1350},
		{5, "claimed", 0}, {5, "capture", 1350}, {5, "refund", 1350},
		{2, "claimed", 0}, {2, "capture", 1750}, {2, "redeemed", 1750}, {2, "reversed", 1750},
		{5, "claimed", 0}, {5, "capture", 1750}, {5, "refund", 1750},
	}
	f := expectedFunnel(facts, false, true, false)
	if f.Exposure.Count != 3 || *f.DenominatorUsers != 2 || f.Claimed.Users != 2 || f.Claimed.Count != 4 ||
		f.Captured.Users != 2 || *f.Captured.AmountCents != 6200 || f.Refunded.Users != 1 || *f.Refunded.AmountCents != 3100 ||
		*f.NetCents != 3100 || f.Redeemed.Users != 1 || f.Redeemed.Count != 2 || *f.NetRedemptions != 1 {
		t.Fatal("fixture totals disagree with the four-order example")
	}
	f = expectedFunnel(facts, true, false, true)
	if f.Exposure != nil || *f.DenominatorUsers != 2 || f.NetCents != nil || f.Captured != nil || f.Refunded != nil || *f.NetRedemptions != 1 {
		t.Fatal("journal outage must preserve trade evidence and withhold money")
	}
}

func (d *dailyDemo) previousGrowthOrder(s dailyState, user int) dailyPurchase {
	d.t.Helper()
	var p dailyPurchase
	if d.trade.QueryRowContext(d.ctx, `SELECT order_id,payment_id FROM voucher_entitlements
		WHERE shop_id=1 AND voucher_id=? AND user_id=?`, s.Previous.VoucherID, user).Scan(&p.OrderID, &p.PaymentID) != nil {
		d.t.Fatal("missing growth pilot order")
	}
	return p
}

func (d *dailyDemo) checkGrowth(s dailyState, views map[string][]int, ratings seckill.ReviewSummary, offline bool) {
	d.t.Helper()
	days := map[string]*growthDay{}
	day := func(date string) *growthDay {
		if days[date] == nil {
			days[date] = new(growthDay)
		}
		return days[date]
	}
	for date, users := range views {
		for _, user := range users {
			day(date).occurred = append(day(date).occurred, growthFact{user, "exposure", 0})
		}
	}
	// Two buyers each placed two orders. One of the new captures occurred
	// before midnight, and the second refund arrives only after recovery.
	refs := make(map[string]int64)
	for _, row := range []struct {
		p                  dailyPurchase
		user               int
		price              int64
		receipt            seckill.RedemptionReceipt
		refunded, reversed bool
	}{
		{d.previousGrowthOrder(s, 2), 2, 1350, s.Previous, false, false},
		{d.previousGrowthOrder(s, 5), 5, 1350, seckill.RedemptionReceipt{}, true, false},
		{s.Redeem, 2, dailyPrice, s.Current, false, ratings.Reversed > 0},
		{s.Cancel, 5, dailyPrice, seckill.RedemptionReceipt{}, s.Refunded, false},
	} {
		var order, claim time.Time
		err := d.trade.QueryRowContext(d.ctx, `SELECT o.created_at,g.occurred_at FROM seckill_orders o
			JOIN growth_events g ON g.order_id=o.id AND g.voucher_id=o.voucher_id AND g.user_id=o.user_id
			WHERE o.id=? AND o.user_id=? AND g.source='claimed' AND g.shop_id=1 AND g.event_hash=UNHEX(SHA2(o.id,256))`,
			row.p.OrderID, row.user).Scan(&order, &claim)
		if err != nil || order.IsZero() || claim.IsZero() {
			d.t.Fatal("missing original order or confirmation evidence")
		}
		hash := sha256.Sum256([]byte(row.p.OrderID))
		refs[hex.EncodeToString(hash[:8])] = row.price
		batch := day(d.day(order))
		add := func(stage string, when time.Time, amount int64) {
			flow := day(d.day(when))
			fact := growthFact{row.user, stage, amount}
			flow.occurred = append(flow.occurred, fact)
			batch.cohort = append(batch.cohort, fact)
		}
		add("claimed", claim, 0)
		add("capture", *d.posting(row.p, "capture", row.price).OccurredAt, row.price)
		if row.refunded {
			add("refund", *d.posting(row.p, "refund", row.price).OccurredAt, row.price)
		}
		if row.receipt.ID != 0 {
			add("redeemed", row.receipt.RedeemedAt, row.price)
		}
		if row.reversed {
			var at time.Time
			if d.trade.QueryRowContext(d.ctx, `SELECT x.created_at FROM redemption_after_sales x JOIN voucher_entitlements e
				ON e.id=x.entitlement_id WHERE e.order_id=? AND x.shop_id=1 AND x.actor_id=11 AND x.kind='reversed'
				AND x.version=2 AND x.operator_version=1`, row.p.OrderID).Scan(&at) != nil {
				d.t.Fatal("missing trusted reversal evidence")
			}
			add("reversed", at, row.price)
		}
	}
	if len(days) < 2 || len(refs) != 4 {
		d.t.Fatal("expected four original orders across multiple Shanghai dates")
	}
	audit := map[string]seckill.ShopDashboard{}
	for date, facts := range days {
		_, sealed := views[date]
		r := d.dashboard(date)
		if !reflect.DeepEqual(r.Occurred, expectedFunnel(facts.occurred, false, sealed, offline)) ||
			!reflect.DeepEqual(r.Cohort, expectedFunnel(facts.cohort, true, sealed, offline)) ||
			!reflect.DeepEqual(&r.ObservedExposure, expectedMetric(facts.occurred, "exposure")) {
			d.t.Fatalf("dashboard user, count, denominator, amount or net mismatch on %s", date)
		}
		if !reflect.DeepEqual(r.Reviews, ratings) {
			d.t.Fatal("incorrect rating distribution, after-sale status or average")
		}
		missingSeal := !sealed
		seen := map[string]bool{}
		for _, diff := range r.Differences {
			switch {
			case missingSeal && diff == (seckill.GrowthDifference{Kind: "exposure_unsealed"}):
				missingSeal = false
			case offline && diff.Kind == "journal_unavailable" && refs[diff.OrderRef] > 0 && !seen[diff.OrderRef] &&
				diff.ExpectedCents != nil && *diff.ExpectedCents == refs[diff.OrderRef] && diff.ActualCents == nil:
				seen[diff.OrderRef] = true
			default:
				d.t.Fatal("unrecognized or unmasked dashboard difference")
			}
		}
		if missingSeal || (offline && len(seen) != 4) {
			d.t.Fatal("missing discrepancy for unavailable evidence")
		}
		if ratings.Reversed == 1 {
			// No order-level evidence survives the disposable run.
			r.Differences = nil
			audit[date] = r
		}
	}
	if len(audit) > 0 {
		data, err := json.MarshalIndent(audit, "", "  ")
		if err != nil || os.WriteFile(filepath.Join(filepath.Dir(d.stateFile), "growth-dashboard.json"), data, 0600) != nil {
			d.t.Fatal("write aggregate growth audit")
		}
	}
}

// Reuse TEST-004's short-lived cross-day journal faults before its deferred
// restoration. This check never edits a journal, entitlement or payment.
func (d *dailyDemo) checkGrowthCapture(date string, entries []seckill.DailyEntry, fault *seckill.DailyDifference) {
	d.t.Helper()
	if os.Getenv("HMDP_GROWTH_TEST") != "1" {
		return
	}
	r := d.dashboard(date)
	if fault != nil {
		hash := sha256.Sum256([]byte(fault.OrderID))
		want := seckill.GrowthDifference{OrderRef: hex.EncodeToString(hash[:8]), Kind: fault.Kind,
			ExpectedCents: fault.ExpectedCents, ActualCents: fault.ActualCents}
		found := 0
		for _, diff := range r.Differences {
			if reflect.DeepEqual(diff, want) {
				found++
			}
		}
		if found != 1 || r.Occurred.Captured != nil || r.Occurred.NetCents != nil {
			d.t.Fatalf("cross-day %s must mask the order and withhold occurrence-day money", fault.Kind)
		}
		var created time.Time
		if d.trade.QueryRowContext(d.ctx, "SELECT created_at FROM seckill_orders WHERE id=?", fault.OrderID).Scan(&created) != nil {
			d.t.Fatal("missing original order for journal fault")
		}
		cohort := d.dashboard(d.day(created)).Cohort
		if cohort.Captured != nil || cohort.NetCents != nil {
			d.t.Fatal("faulty payment counted in the original order cohort")
		}
		return
	}
	var captured, refunds int64
	for _, row := range entries {
		if row.OccurredAt != nil && d.day(*row.OccurredAt) == date {
			switch row.Kind {
			case "capture":
				captured += row.AmountCents
			case "refund":
				refunds += row.AmountCents
			}
		}
	}
	f := r.Occurred
	if f.Captured == nil || f.Captured.AmountCents == nil || *f.Captured.AmountCents != captured ||
		f.NetCents == nil || *f.NetCents != captured-refunds || len(r.Differences) != 1 || r.Differences[0].Kind != "exposure_unsealed" {
		d.t.Fatal("restored cross-day posting did not recover occurrence-day money")
	}
}

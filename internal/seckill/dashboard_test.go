package seckill

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/common/journalrpc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/growth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/paymentsaga"
	"gorm.io/gorm"
)

func TestDashboardGuard(t *testing.T) {
	ctx := t.Context()
	s := &Service{}
	for _, enabled := range []bool{false, true} {
		s.growthEnabled = enabled
		want := ErrRedemptionDisabled
		if enabled {
			want = ErrRedemptionForbidden
		}
		_, view := s.RecordExposure(ctx, 0, 1, "request")
		_, read := s.GetShopDashboard(ctx, 0, 1, "2026-12-30")
		if !errors.Is(view, want) || !errors.Is(read, want) {
			t.Fatal(view, read)
		}
	}
	if _, err := s.RecordExposure(ctx, 1, 1, ""); !errors.Is(err, ErrRedemptionInvalid) {
		t.Fatal(err)
	}
	if _, err := s.GetShopDashboard(ctx, 1, 1, "2026-2-3"); !errors.Is(err, ErrRedemptionInvalid) {
		t.Fatal(err)
	}
}

// Two confirmed orders by one customer. Both paid next day. The first
// receipt is later reversed, the second order refunded a further day later.
func TestDashboardReplay(t *testing.T) {
	const date = "2026-12-30"
	day, _ := shanghaiDay(date)
	first := growthOrder{ID: "private-order", UserID: 4, Status: statusConfirmed, PaymentStatus: paymentPaid, CreatedAt: day.start, ClaimedAt: day.start.Add(time.Second), ReversedAt: day.end.Add(24 * time.Hour)}
	second := growthOrder{ID: "private-order2", UserID: 4, Status: statusCancelled, PaymentStatus: paymentRefunded, CreatedAt: day.start, ClaimedAt: day.end}
	p := dailyTestAttempt("private-payment", "captured")
	p.OrderID, p.ReceiptID, p.Entitlement, p.UsedAt, p.RedeemedAt = first.ID, 5, "redeemed", day.end, day.end
	q := dailyTestAttempt("private-payment2", paymentRefunded)
	q.OrderID, q.IsCurrent = second.ID, true
	first.CurrentPaymentID, second.CurrentPaymentID = p.PaymentID, q.PaymentID
	view := growth.Metric{Count: 1, Users: 1}
	snap := growthSnapshot{cutoff: day.end.Add(10 * 24 * time.Hour), orders: []growthOrder{first, second}, attempts: []dailyAttempt{p, q}, exposures: view, expected: new(uint64(1)),
		inbox: map[string]string{paymentsaga.Capture + ":" + p.PaymentID: first.ID + ":applied", paymentsaga.Capture + ":" + q.PaymentID: second.ID + ":applied", paymentsaga.Refunded + ":" + q.PaymentID: second.ID + ":applied"}}
	capture := dailyTestJournal(1, p.PaymentID, "capture", day.end)
	reversal := capture
	reversal.Source, reversal.Action, reversal.ID, reversal.ReversalOf = "reversal", "reverse", 4, 1
	journals := []journalrpc.Journal{capture, capture, reversal, dailyTestJournal(2, q.PaymentID, "capture", day.end), dailyTestJournal(3, q.PaymentID, "refund", first.ReversedAt)}
	get := func(date string, rows []journalrpc.Journal, available bool) ShopDashboard {
		t.Helper()
		d, _ := shanghaiDay(date)
		r, err := snap.dashboard(42, date, d, rows, available)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	r := get(date, journals, true)
	if r.Cutoff != snap.cutoff || !r.Simulated || r.POSAvailable || r.Interviewed || r.Occurred.Exposure.Count != 1 || r.Occurred.Claimed.Count != 1 || *r.Occurred.NetCents != 0 ||
		*r.Cohort.DenominatorUsers != 1 || r.Cohort.Claimed.Count != 2 || r.Cohort.Captured.Count != 2 || *r.Cohort.Captured.AmountCents != 1000 || *r.Cohort.NetCents != 500 ||
		r.Cohort.Redeemed.Count != 1 || r.Cohort.Reversed.Count != 1 || *r.Cohort.NetRedemptions != 0 || r.Cohort.FinancialReversal.Count != 1 {
		t.Fatalf("wrong dashboard %+v", r)
	}
	wire, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	for _, private := range []string{"private-", "userId", "orderId", "paymentId", "receiptId", "requestId", "comment", "actorId"} {
		if strings.Contains(string(wire), private) {
			t.Fatalf("disclosed %q", private)
		}
	}
	if len(r.Differences) != 1 || len(r.Differences[0].OrderRef) != 16 || r.Differences[0].Kind != "reversal" {
		t.Fatalf("bad difference %+v", r.Differences)
	}
	r = get("2026-12-31", journals, true)
	if *r.Occurred.NetCents != 1000 || *r.Occurred.NetRedemptions != 1 || r.Cohort.Captured.Count != 0 || r.Occurred.FinancialReversal.Count != 1 {
		t.Fatal("cross-day payments")
	}
	r = get("2027-01-01", journals, true)
	if *r.Occurred.NetCents != -500 || *r.Occurred.NetRedemptions != -1 {
		t.Fatal("late reversal and refund")
	}
	r = get(date, nil, false)
	if r.Cohort.NetCents != nil || r.Occurred.Refunded != nil || r.Cohort.FinancialReversal != nil || *r.Cohort.NetRedemptions != 0 {
		t.Fatal("unavailable payment evidence")
	}
	r = get(date, journals[:4], true)
	if r.Cohort.Refunded != nil || r.Cohort.NetCents != nil || r.Cohort.Captured.Count != 2 {
		t.Fatal("missing posting")
	}
	snap.expected = new(uint64(2))
	delete(snap.inbox, paymentsaga.Refunded+":"+q.PaymentID)
	r = get(date, journals, true)
	if r.Occurred.Exposure != nil || r.Occurred.DenominatorUsers != nil || r.ObservedExposure.Users != 1 || r.Cohort.Refunded != nil || r.Cohort.NetCents != nil {
		t.Fatal("lost event reported as zero")
	}
	snap.expected = nil
	snap.inbox[paymentsaga.Refunded+":"+q.PaymentID] = second.ID + ":applied"
	snap.orders[0].ClaimedAt = time.Time{}
	r = get(date, journals, true)
	if r.Occurred.Exposure != nil || r.Occurred.Claimed != nil || r.Cohort.Claimed.Count != 2 || *r.Cohort.NetCents != 500 {
		t.Fatal("legacy timestamp or retry")
	}
	snap.orders = append(snap.orders, growthOrder{ID: "ambiguous", UserID: 8, Status: statusCancelled, Reason: reasonUserCancelled, CreatedAt: day.start})
	r = get(date, journals, true)
	if r.Cohort.Claimed != nil || r.Cohort.DenominatorUsers != nil {
		t.Fatal("ambiguous cancellation counted as a confirmation")
	}
}

func TestDashboardTrade(t *testing.T) {
	f := newGrowthFixture(t, 0)
	ctx := t.Context()
	key := rand.Text()
	view, err := f.RecordExposure(ctx, f.orders[0].UserID, f.voucher, key)
	f.must(err)
	replay, err := f.RecordExposure(ctx, f.orders[0].UserID, f.voucher, key)
	f.must(err)
	if replay != view {
		t.Fatal("exposure replay moved event time")
	}
	if _, err := f.RecordExposure(ctx, f.orders[0].UserID, f.voucher+1, key); !errors.Is(err, ErrRedemptionConflict) {
		t.Fatal(err)
	}
	_, err = f.RecordExposure(ctx, f.orders[1].UserID, f.voucher, key)
	f.must(err)
	zone, err := time.LoadLocation("Asia/Shanghai")
	f.must(err)
	date := view.OccurredAt.In(zone).Format(time.DateOnly)
	f.must(f.db.Exec("INSERT INTO growth_exposure_coverage(shop_id,business_date,expected_count) VALUES(?,?,2)", f.shop, date).Error)
	if _, err := f.GetShopDashboard(ctx, f.staff, f.shop, date); !errors.Is(err, ErrRedemptionForbidden) {
		t.Fatal(err)
	}
	f.SetJournalReader(dailyReaderFunc(func(ctx context.Context, ids []string) ([]journalrpc.Journal, error) {
		return nil, errors.New("offline")
	}))
	r, err := f.GetShopDashboard(ctx, f.owner, f.shop, date)
	f.must(err)
	if r.Occurred.Exposure == nil || r.Occurred.Exposure.Users != 2 || r.Occurred.Captured != nil {
		t.Fatalf("coverage %+v", r)
	}
	// Make 20,001 unique views by the same two people without simulating
	// client traffic. Recheck both a stale and a refreshed coverage seal.
	f.must(f.db.Exec(`INSERT INTO growth_events (source,event_hash,shop_id,voucher_id,user_id,occurred_at)
		WITH RECURSIVE seq(n) AS (SELECT 0 UNION ALL SELECT n+1 FROM seq WHERE n<199)
		SELECT 'exposure',UNHEX(SHA2(CONCAT(?,':test:',a.n,':',b.n),256)),?,?,?,?
		FROM seq a CROSS JOIN seq b WHERE b.n<100 AND (a.n<>0 OR b.n<>0)`,
		f.shop, f.shop, f.voucher, f.orders[0].UserID, view.OccurredAt).Error)
	r, err = f.GetShopDashboard(ctx, f.owner, f.shop, date)
	f.must(err)
	if r.ObservedExposure.Count != 20001 || r.ObservedExposure.Users != 2 || r.Occurred.Exposure != nil || r.Occurred.DenominatorUsers != nil {
		t.Fatal("large exposure count hid a stale seal")
	}
	f.must(f.db.Exec("UPDATE growth_exposure_coverage SET expected_count=20001 WHERE shop_id=? AND business_date=?", f.shop, date).Error)
	r, err = f.GetShopDashboard(ctx, f.owner, f.shop, date)
	f.must(err)
	if r.Occurred.Exposure == nil || r.Occurred.Exposure.Count != 20001 || *r.Occurred.DenominatorUsers != 2 || r.Occurred.Redeemed == nil {
		t.Fatal("large exposure day disabled the dashboard")
	}
	f.SetJournalReader(dailyReaderFunc(func(ctx context.Context, ids []string) ([]journalrpc.Journal, error) {
		update, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		f.must(f.db.WithContext(update).Exec("UPDATE merchant_shops SET version=version+2 WHERE shop_id=?", f.shop).Error)
		return nil, nil
	}))
	if r, err := f.GetShopDashboard(ctx, f.owner, f.shop, date); !errors.Is(err, ErrRedemptionForbidden) || r.ShopID != 0 {
		t.Fatalf("stale owner %+v %v", r, err)
	}
}

func TestGrowthConfirmationTrade(t *testing.T) {
	f := newGrowthFixture(t, 2)
	ctx := t.Context()
	event := func(buyer uint64) orderEvent {
		return orderEvent{Version: 1, ID: rand.Text(), VoucherID: f.voucher, UserID: buyer, CreatedAt: time.Now().UTC().Add(-time.Hour).Truncate(time.Millisecond)}
	}
	a, b, c, d := event(f.shop+101), event(f.shop+102), event(f.shop+103), event(f.shop+104)
	ids := []string{a.ID, b.ID, c.ID, d.ID}
	t.Cleanup(func() {
		for _, table := range []string{"growth_events", "seckill_order_claims"} {
			if err := f.db.Exec("DELETE FROM "+table+" WHERE order_id IN ?", ids).Error; err != nil {
				t.Error(err)
			}
		}
		if err := f.db.Exec("DELETE FROM seckill_orders WHERE id IN ?", ids).Error; err != nil {
			t.Error(err)
		}
	})
	f.must(f.db.Exec("UPDATE seckill_activities SET total_stock=6 WHERE id=?", f.voucher).Error)
	f.must(f.db.Exec("UPDATE seckill_stock_buckets SET total_stock=3, remaining_stock=2 WHERE voucher_id=?", f.voucher).Error)
	layout, err := f.orderInventoryLayout(ctx, f.voucher)
	f.must(err)
	if layout.growthShopID != f.shop {
		t.Fatal("missing growth membership on cache miss")
	}
	if cached, ok := f.cachedLayout(f.voucher); !ok || cached.growthShopID != f.shop {
		t.Fatal("missing cached growth membership")
	}
	f.must(f.persistOrder(ctx, a))
	f.must(f.persistOrder(ctx, a))
	written, err := f.persistOrderBatch(ctx, []orderEvent{b, c})
	f.must(err)
	if !written {
		t.Fatal("batch not written")
	}
	f.check(3, `SELECT COUNT(*) FROM growth_events g JOIN seckill_orders o ON o.id=g.order_id
		WHERE g.shop_id=? AND g.source='claimed' AND g.user_id=o.user_id AND g.occurred_at>o.created_at`, f.shop)
	// Failure after the event insert must roll back both the confirmation and the bucket.
	stop := errors.New("rollback confirmation")
	err = f.db.Transaction(func(tx *gorm.DB) error {
		if err := f.writeOrder(tx, d.order(statusConfirmed), 2); err != nil {
			return err
		}
		if err := recordClaims(tx, []string{d.ID}); err != nil {
			return err
		}
		return stop
	})
	if !errors.Is(err, stop) {
		t.Fatal(err)
	}
	f.check(0, "SELECT COUNT(*) FROM growth_events WHERE order_id=?", d.ID)
	f.check(0, "SELECT COUNT(*) FROM seckill_orders WHERE id=?", d.ID)
	f.check(1, "SELECT SUM(remaining_stock) FROM seckill_stock_buckets WHERE voucher_id=?", f.voucher)
}

func TestDashboardCoverage(t *testing.T) {
	const date = "2026-12-30"
	day, _ := shanghaiDay(date)
	s := growthSnapshot{cutoff: day.end.Add(72 * time.Hour), expected: new(uint64(20001)), exposures: growth.Metric{Count: 20001, Users: 19}}
	report := func() ShopDashboard {
		t.Helper()
		r, err := s.dashboard(42, date, day, nil, true)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	r := report()
	if r.ObservedExposure != s.exposures || r.Occurred.Exposure == nil || r.Occurred.Exposure.Count != 20001 || *r.Occurred.DenominatorUsers != 19 || *r.Occurred.NetCents != 0 {
		t.Fatal("large sealed day")
	}
	s.expected = new(uint64(20000))
	r = report()
	if r.Occurred.Exposure != nil || r.Occurred.DenominatorUsers != nil || r.ObservedExposure != s.exposures || *r.Occurred.NetCents != 0 {
		t.Fatal("large unsealed day")
	}
}

func TestDashboardEarlierPosting(t *testing.T) {
	const date = "2026-12-30"
	day, _ := shanghaiDay(date)
	order := growthOrder{ID: "order", Status: statusConfirmed, PaymentStatus: paymentPaid, CurrentPaymentID: "p", UserID: 1, CreatedAt: day.end, ClaimedAt: day.end}
	s := growthSnapshot{cutoff: day.end.Add(72 * time.Hour), orders: []growthOrder{order}, attempts: []dailyAttempt{dailyTestAttempt("p", "captured")}, inbox: map[string]string{}}
	capture := dailyTestJournal(1, "p", "capture", day.end.Add(-time.Millisecond))
	get := func(date string) ShopDashboard {
		t.Helper()
		d, _ := shanghaiDay(date)
		r, err := s.dashboard(42, date, d, []journalrpc.Journal{capture}, true)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	gap := func() {
		t.Helper()
		flow, batch := get(date), get("2026-12-31")
		if flow.Occurred.Captured != nil || flow.Occurred.NetCents != nil || flow.Occurred.Refunded == nil ||
			batch.Cohort.Captured != nil || batch.Cohort.NetCents != nil || flow.Cohort.Captured == nil || batch.Occurred.Captured == nil {
			t.Fatal("cross-day gap spread to wrong day or stage")
		}
	}
	gap()
	s.inbox[paymentsaga.Capture+":p"] = "order:applied"
	capture.DebitAmount++
	gap()
	capture.DebitAmount--
	capture.OccurredAtUnknown = true
	if get(date).Occurred.Captured != nil || get("2026-12-31").Occurred.Captured != nil {
		t.Fatal("unknown channel date treated as known")
	}
	capture.OccurredAtUnknown = false
	if *get(date).Occurred.NetCents != 500 || *get("2026-12-31").Cohort.NetCents != 500 {
		t.Fatal("restored capture")
	}
}

func TestDashboardCurrentAttempt(t *testing.T) {
	const date = "2026-12-30"
	day, _ := shanghaiDay(date)
	o := growthOrder{ID: "order", CurrentPaymentID: "current", UserID: 1, Status: statusConfirmed, PaymentStatus: paymentPaid, CreatedAt: day.start, ClaimedAt: day.start}
	old := dailyTestAttempt("old", paymentFailed)
	current := dailyTestAttempt("current", paymentFailed)
	current.IsCurrent = true
	s := growthSnapshot{cutoff: day.end.Add(72 * time.Hour), expected: new(uint64)}
	check := func(kind string, attempts ...dailyAttempt) {
		t.Helper()
		s.orders = []growthOrder{o}
		s.attempts = attempts
		r, err := s.dashboard(42, date, day, nil, true)
		if err != nil || len(r.Differences) != 1 || r.Differences[0].Kind != kind || r.Occurred.Captured != nil || r.Cohort.Captured != nil || r.Occurred.NetCents != nil || r.Cohort.NetCents != nil {
			t.Fatalf("bad current attempt %+v %v", r, err)
		}
	}
	check("payment_attempt_missing", old)
	check("payment_attempt_mismatch", old, current)
	o.PaymentStatus = paymentPending
	check("payment_attempt_missing")
	o.PaymentStatus, o.Status = paymentRefunded, statusCancelled
	check("payment_attempt_missing", old)
	check("payment_attempt_mismatch", current)
	// An old failed attempt may have been captured late and compensated,
	// while the newer payment remains pending.
	o.PaymentStatus, o.Status = paymentPending, statusConfirmed
	old.Status, current.Status = paymentRefunded, paymentPending
	s.orders = []growthOrder{o}
	s.attempts = []dailyAttempt{old, current}
	s.inbox = map[string]string{paymentsaga.Capture + ":old": "order:applied", paymentsaga.Refunded + ":old": "order:applied"}
	r, err := s.dashboard(42, date, day, []journalrpc.Journal{dailyTestJournal(1, "old", "capture", day.start), dailyTestJournal(2, "old", "refund", day.start)}, true)
	if err != nil || len(r.Differences) != 0 || *r.Occurred.NetCents != 0 || r.Cohort.Refunded.Count != 1 {
		t.Fatalf("valid compensation %+v %v", r, err)
	}
}

func TestDashboardClaimBounds(t *testing.T) {
	const date = "2026-12-30"
	day, _ := shanghaiDay(date)
	o := growthOrder{ID: "order", Status: statusConfirmed, UserID: 1, CreatedAt: day.start, PaymentStatus: paymentUnpaid}
	s := growthSnapshot{cutoff: day.end.Add(72 * time.Hour)}
	get := func(date string) ShopDashboard {
		t.Helper()
		s.orders = []growthOrder{o}
		d, _ := shanghaiDay(date)
		r, err := s.dashboard(42, date, d, nil, true)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	o.IssuedAt, o.RedeemedAt = day.end.Add(-time.Millisecond), day.end
	if get(date).Occurred.Claimed != nil || get(date).Cohort.Claimed.Count != 1 || get("2026-12-31").Occurred.Claimed == nil {
		t.Fatal("issuance upper bound")
	}
	o.IssuedAt = time.Time{}
	if get("2026-12-31").Occurred.Claimed != nil || get("2027-01-01").Occurred.Claimed == nil {
		t.Fatal("receipt upper bound")
	}
	o.Status, o.Reason, o.RedeemedAt, o.CancelledAt = statusCancelled, reasonUserCancelled, time.Time{}, day.end.Add(-time.Millisecond)
	if get(date).Cohort.Claimed != nil || get(date).Occurred.Claimed != nil || get("2026-12-31").Occurred.Claimed == nil {
		t.Fatal("ambiguous cancellation upper bound")
	}
}

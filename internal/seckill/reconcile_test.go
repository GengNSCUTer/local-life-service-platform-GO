package seckill

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/common/journalrpc"
)

func dailyTestAttempt(id, status string) dailyAttempt {
	a := dailyAttempt{OrderID: "order", PaymentID: id, Status: status, Amount: 500, Channel: "simulated", Currency: "CNY"}
	if status == "captured" {
		a.IsCurrent, a.OrderStatus, a.PaymentStatus, a.Entitlement = true, statusConfirmed, paymentPaid, "available"
	}
	return a
}

func dailyTestJournal(id uint64, payment, action string, when time.Time) journalrpc.Journal {
	return journalrpc.Journal{
		ID: id, PaymentID: payment, Channel: "simulated", Currency: "CNY", Source: "operational", Action: action, ActionID: payment,
		OccurredAt: when, RecordedAt: when.Add(48 * time.Hour), DebitAmount: 500, AmountValid: true,
	}
}

func testDailyReport(t *testing.T, date string, attempts []dailyAttempt, rows []journalrpc.Journal, available bool) DailyReport {
	t.Helper()
	day, err := shanghaiDay(date)
	if err != nil {
		t.Fatal(err)
	}
	r, err := reconcileDay(42, date, day, attempts, rows, available)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestDailyReportBoundaries(t *testing.T) {
	for _, date := range []string{"", "2026-02-29", "2026-2-03", "2026-02-03 ", "2026-02-03T00:00:00Z", "0000-01-01"} {
		if _, err := shanghaiDay(date); !errors.Is(err, ErrRedemptionInvalid) {
			t.Fatalf("accepted %q", date)
		}
	}
	day, err := shanghaiDay("2024-02-29")
	start := time.Date(2024, 2, 28, 16, 0, 0, 0, time.UTC)
	if err != nil || day.start != start || day.end != start.Add(24*time.Hour) ||
		day.contains(start.Add(-time.Millisecond)) || !day.contains(start) ||
		!day.contains(day.end.Add(-time.Millisecond)) || day.contains(day.end) {
		t.Fatalf("bad Shanghai day %+v %v", day, err)
	}
	s := &Service{}
	if _, err := s.DailyReport(t.Context(), 1, 1, "2024-02-29"); !errors.Is(err, ErrRedemptionDisabled) {
		t.Fatal(err)
	}
	s.redemptionEnabled = true
	if _, err := s.DailyReport(t.Context(), 0, 1, "2024-02-29"); !errors.Is(err, ErrRedemptionForbidden) {
		t.Fatal(err)
	}
	if _, err := s.DailyReport(t.Context(), 1, 0, "2024-02-29"); !errors.Is(err, ErrRedemptionInvalid) {
		t.Fatal(err)
	}
}

func TestDailyReportFlows(t *testing.T) {
	day, _ := shanghaiDay("2026-12-30")
	current := dailyTestAttempt("now", "captured")
	current.ReceiptID, current.Entitlement, current.UsedAt, current.RedeemedAt = 9, "redeemed", day.end, day.end
	// The first attempt was compensated. A second refund is still pending.
	attempts := []dailyAttempt{current, dailyTestAttempt("old", paymentRefunded), dailyTestAttempt("open", paymentRefunding)}
	capture := dailyTestJournal(1, "now", "capture", day.start)
	replay := capture
	replay.ID = 99
	bill := capture
	bill.ID, bill.Source = 98, "fund_bill"
	rows := []journalrpc.Journal{bill, replay, dailyTestJournal(3, "old", "refund", day.end),
		dailyTestJournal(2, "old", "capture", day.end.Add(-time.Millisecond)), dailyTestJournal(4, "open", "capture", day.start.Add(-time.Millisecond)), capture}
	first := testDailyReport(t, "2026-12-30", attempts, rows, true)
	if !first.Complete || *first.Captured != (DailyTotal{2, 1000}) || *first.NetCents != 1000 ||
		first.RefundPending != (DailyTotal{1, 500}) || first.Redeemed.Count != 0 || first.Refunded.Count != 0 || len(first.Entries) != 3 {
		t.Fatalf("bad payment day %+v", first)
	}
	if first.Entries[0].JournalID != 1 || !first.Entries[0].RecordedAt.After(day.end) {
		t.Fatalf("lost late posting %+v", first.Entries)
	}
	second := testDailyReport(t, "2026-12-31", attempts, rows, true)
	if !second.Complete || second.Captured.Count != 0 || *second.NetCents != -500 || *second.Refunded != (DailyTotal{1, 500}) ||
		second.Redeemed != (DailyTotal{1, 500}) || second.PaidUnused.Count != 0 || second.RefundPending.Count != 1 || len(second.Entries) != 3 {
		t.Fatalf("bad refund day %+v", second)
	}
	if second.Entries[0].ReceiptID != 9 || second.Entries[1].PaymentID != "old" || second.Entries[0].OrderID != second.Entries[1].OrderID {
		t.Fatalf("missing link to original order %+v", second.Entries)
	}
}

func TestDailyReportDifferences(t *testing.T) {
	const date = "2026-12-30"
	day, _ := shanghaiDay(date)
	a := []dailyAttempt{dailyTestAttempt("now", "captured")}
	j := dailyTestJournal(1, "now", "capture", day.start)
	check := func(rows []journalrpc.Journal, available bool, kind string) DailyReport {
		t.Helper()
		r := testDailyReport(t, date, a, rows, available)
		if r.Complete || len(r.Differences) != 1 || r.Differences[0].Kind != kind ||
			r.Differences[0].PaymentID != "now" || r.Differences[0].OrderID != "order" || *r.Differences[0].ExpectedCents != 500 {
			t.Fatalf("expected %s, got %+v", kind, r)
		}
		return r
	}
	unavailable := check([]journalrpc.Journal{j}, false, "journal_unavailable")
	if unavailable.Captured != nil || unavailable.Refunded != nil || unavailable.NetCents != nil || unavailable.JournalStatus != "unavailable" ||
		unavailable.PaidUnused != (DailyTotal{1, 500}) {
		t.Fatalf("unsafe partial report %+v", unavailable)
	}
	missing := check(nil, true, "missing_capture")
	if missing.JournalStatus != "available" || missing.Differences[0].ActualCents != nil {
		t.Fatalf("bad missing amount %+v", missing)
	}
	unknown := j
	unknown.AmountValid = false
	r := check([]journalrpc.Journal{unknown}, true, "amount_unknown")
	if r.Entries[1].AmountKnown || r.Differences[0].ActualCents != nil || *r.NetCents != 0 {
		t.Fatalf("guessed amount %+v", r)
	}
	unknown.AmountValid, unknown.DebitAmount = true, math.MaxUint64
	check([]journalrpc.Journal{unknown}, true, "amount_unknown")
	wrong := j
	wrong.DebitAmount = 123
	r = check([]journalrpc.Journal{wrong}, true, "amount_mismatch")
	if *r.NetCents != 123 || *r.Differences[0].ActualCents != 123 || r.Differences[0].JournalID != 1 {
		t.Fatalf("wrong amount %+v", r)
	}
	conflict := wrong
	conflict.ID = 2
	r = check([]journalrpc.Journal{j, conflict}, true, "invalid_journal")
	if *r.NetCents != 500 {
		t.Fatalf("counted conflicting duplicate %+v", r)
	}
	other := j
	other.ID, other.MerchantID = 3, "new-merchant"
	r = check([]journalrpc.Journal{j, other}, true, "duplicate_capture")
	if *r.NetCents != 1000 {
		t.Fatalf("merged distinct merchant domains %+v", r)
	}
	reversal := j
	reversal.ID, reversal.Source, reversal.Action, reversal.ReversalOf = 4, "reversal", "reverse", 1
	r = check([]journalrpc.Journal{reversal, j}, true, "reversal")
	if *r.NetCents != 500 || r.Refunded.Count != 0 || r.Entries[2].ReversalOf != 1 || r.Entries[2].Kind != "reversal" {
		t.Fatalf("bad reversal %+v", r)
	}
	reversal.ReversalOf = 404
	check([]journalrpc.Journal{j, reversal}, true, "invalid_journal")
	if got := testDailyReport(t, date, a, []journalrpc.Journal{j}, true); !got.Complete || *got.NetCents != 500 {
		t.Fatalf("did not recover %+v", got)
	}
	a[0] = dailyTestAttempt("now", paymentPending)
	check([]journalrpc.Journal{j}, true, "unexpected_capture")
	a[0] = dailyTestAttempt("now", paymentRefunded)
	check([]journalrpc.Journal{j}, true, "missing_refund")
	a[0].Status = paymentRefunding
	r = check([]journalrpc.Journal{j, dailyTestJournal(2, "now", "refund", day.start)}, true, "unexpected_refund")
	if *r.NetCents != 0 || r.RefundPending.Count != 1 {
		t.Fatal("late Trade notification changed the journal balance")
	}
}

type dailyReaderFunc func(context.Context, []string) ([]journalrpc.Journal, error)

func (fn dailyReaderFunc) BatchGetJournals(ctx context.Context, ids []string) ([]journalrpc.Journal, error) {
	return fn(ctx, ids)
}

func TestDailyReportBatches(t *testing.T) {
	attempts := make([]dailyAttempt, 201)
	for i := range attempts {
		attempts[i] = dailyTestAttempt(rand.Text(), paymentPending)
	}
	var batches []int
	reader := dailyReaderFunc(func(ctx context.Context, ids []string) ([]journalrpc.Journal, error) {
		if _, ok := ctx.Deadline(); !ok {
			t.Fatal("unbounded journal call")
		}
		if err := journalrpc.ValidateBatch(ids); err != nil {
			t.Fatal(err)
		}
		batches = append(batches, len(ids))
		if len(batches) == 3 {
			return nil, errors.New("down")
		}
		return []journalrpc.Journal{{PaymentID: ids[0]}}, nil
	})
	rows, ok, err := readDailyJournals(t.Context(), reader, attempts)
	if err != nil || ok || rows != nil || !slices.Equal(batches, []int{100, 100, 1}) {
		t.Fatalf("unsafe partial response %v %v %v %v", batches, rows, ok, err)
	}
	if _, ok, err := readDailyJournals(t.Context(), nil, attempts); err != nil || ok {
		t.Fatal("nil reader was available")
	}
	if _, _, err := readDailyJournals(t.Context(), reader, make([]dailyAttempt, maxDailyAttempts+1)); !errors.Is(err, ErrDailyReportLimit) {
		t.Fatal(err)
	}
	reader = func(context.Context, []string) ([]journalrpc.Journal, error) {
		return make([]journalrpc.Journal, maxDailyJournals+1), nil
	}
	if _, _, err := readDailyJournals(t.Context(), reader, attempts); !errors.Is(err, ErrDailyReportLimit) {
		t.Fatal(err)
	}
	total := DailyTotal{1, math.MaxInt64}
	if err := new(DailyReport).add(&total, DailyEntry{}, new(int64(1))); !errors.Is(err, ErrDailyReportLimit) {
		t.Fatal("amount overflow")
	}
}

func TestDailyReportIsolatedTrade(t *testing.T) {
	f := newRedemptionFixture(t, 0, true)
	ctx := t.Context()
	const date = "2026-12-30"
	day, _ := shanghaiDay(date)
	receipt, err := f.RedeemVoucher(ctx, f.staff, f.shop, f.code(0), "private-request")
	f.must(err)
	f.must(f.db.Exec("UPDATE redemption_receipts SET redeemed_at=? WHERE id=?", day.start, receipt.ID).Error)
	f.must(f.db.Exec("UPDATE voucher_entitlements SET redeemed_at=? WHERE order_id=?", day.start, f.orders[0].ID).Error)
	old, open := rand.Text(), rand.Text()
	f.must(f.db.Exec("UPDATE trade_payment_attempts SET attempt_no=3 WHERE order_id=?", f.orders[0].ID).Error)
	f.must(f.db.Exec(`INSERT INTO trade_payment_attempts(order_id,payment_id,amount,protocol_version,attempt_no,status)
		VALUES (?,?,500,1,1,'refunded'),(?,?,500,1,2,'pending')`, f.orders[0].ID, old, f.orders[0].ID, open).Error)
	calls := 0
	f.SetJournalReader(dailyReaderFunc(func(ctx context.Context, ids []string) ([]journalrpc.Journal, error) {
		calls++
		if len(ids) != 4 || !slices.Contains(ids, old) || !slices.Contains(ids, open) {
			t.Fatalf("wrong attempts %v", ids)
		}
		var rows []journalrpc.Journal
		for i, id := range ids {
			if id != open {
				rows = append(rows, dailyTestJournal(uint64(i+1), id, "capture", day.start))
			}
		}
		return append(rows, dailyTestJournal(5, old, "refund", day.start)), nil
	}))
	for _, actor := range []uint64{f.staff, f.owner + 100} {
		if _, err := f.DailyReport(ctx, actor, f.shop, date); !errors.Is(err, ErrRedemptionForbidden) {
			t.Fatal(err)
		}
	}
	empty, err := f.DailyReport(ctx, f.owner, f.shop+1, date)
	f.must(err)
	if calls != 0 || len(empty.Entries) != 0 || !empty.Complete {
		t.Fatal("leaked another shop's attempts")
	}
	r, err := f.DailyReport(ctx, f.owner, f.shop, date)
	f.must(err)
	if calls != 1 || !r.Complete || *r.NetCents != 1000 || r.PaidUnused.Count != 1 || r.Redeemed.Count != 1 {
		t.Fatalf("bad report %+v", r)
	}
	data, err := json.Marshal(r)
	f.must(err)
	for _, private := range []string{"private-request", "requestId", "actorId", "userId", "buyerId", "code", "checkoutUrl"} {
		if strings.Contains(string(data), private) {
			t.Fatalf("report included private field %q", private)
		}
	}
	for _, change := range []string{"version=version+2", "active=false, version=version+1"} {
		f.SetJournalReader(dailyReaderFunc(func(ctx context.Context, ids []string) ([]journalrpc.Journal, error) {
			// A separate committed write must be possible during the RPC.
			update, cancel := context.WithTimeout(ctx, time.Second)
			defer cancel()
			f.must(f.db.WithContext(update).Exec("UPDATE merchant_shops SET "+change+" WHERE shop_id=?", f.shop).Error)
			return nil, errors.New("unavailable")
		}))
		if r, err := f.DailyReport(ctx, f.owner, f.shop, date); !errors.Is(err, ErrRedemptionForbidden) || r.ShopID != 0 {
			t.Fatalf("stale owner received data %+v %v", r, err)
		}
	}
}

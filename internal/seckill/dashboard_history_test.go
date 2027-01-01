package seckill

import (
	"context"
	"reflect"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/common/journalrpc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/merchantinsight"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/paymentsaga"
)

type dashboardBatch struct {
	growthSnapshot
	dates [analysisDays]string
	days  [analysisDays]dailyWindow
	rows  []journalrpc.Journal
}

func makeDashboardBatch(t testing.TB, perDay int) dashboardBatch {
	t.Helper()
	var f dashboardBatch
	f.dates, _ = AnalysisDates("2026-01-03")
	for i, date := range f.dates {
		day, err := shanghaiDay(date)
		if err != nil {
			t.Fatal(err)
		}
		f.days[i] = day
	}
	f.cutoff = f.days[analysisDays-1].end.Add(time.Hour)
	f.exposureSealedAt, f.expected = f.cutoff, new(uint64)
	f.inbox = make(map[string]string)
	for i, d := range f.days {
		for n := 0; n < perDay; n++ {
			id := i*perDay + n + 1
			p := strconv.Itoa(id)
			a := dailyTestAttempt(p, "captured")
			a.OrderID = "order" + p
			f.attempts = append(f.attempts, a)
			f.orders = append(f.orders, growthOrder{ID: a.OrderID, Status: statusConfirmed, PaymentStatus: paymentPaid, CurrentPaymentID: p, UserID: uint64(id), CreatedAt: d.start, ClaimedAt: d.start})
			f.inbox[paymentsaga.Capture+":"+p] = a.OrderID + ":applied"
			j := dailyTestJournal(uint64(id), p, "capture", d.start.Add(time.Hour))
			j.RecordedAt = f.cutoff
			f.rows = append(f.rows, j)
		}
	}
	slices.Reverse(f.rows)
	return f
}

func TestDashboardHistoryEquivalent(t *testing.T) {
	for _, tc := range []string{"cross-day", "duplicate", "late", "mismatch", "unavailable"} {
		t.Run(tc, func(t *testing.T) {
			f := makeDashboardBatch(t, 10)
			last := &f.rows[len(f.rows)-1]
			switch tc {
			case "cross-day":
				last.OccurredAt = f.days[1].start
			case "duplicate":
				dup := *last
				dup.ID = 1000
				f.rows = append(f.rows, dup)
			case "late":
				last.RecordedAt = f.cutoff.Add(time.Millisecond)
			case "mismatch":
				last.DebitAmount++
			case "unavailable":
				f.rows = nil
			}
			available := tc != "unavailable"
			before := slices.Clone(f.rows)
			e, err := f.prepareDashboard(42, f.rows, available)
			if err != nil {
				t.Fatal(err)
			}
			// Compare the shared evidence in reverse date order and revisit a day.
			for _, i := range []int{7, 6, 5, 4, 3, 2, 1, 0, 1} {
				got, err := f.dashboardDay(f.dates[i], f.days[i], e)
				if err != nil {
					t.Fatal(err)
				}
				want, err := f.dashboard(42, f.dates[i], f.days[i], f.rows, available)
				if err != nil || !reflect.DeepEqual(got, want) {
					t.Fatalf("day %d diverged: %v", i, err)
				}
				switch tc {
				case "cross-day", "duplicate":
					count := uint64(10)
					if tc == "cross-day" && i < 2 {
						count = uint64(9 + 2*i)
					}
					if len(got.Differences) != 0 || got.Occurred.Captured.Count != count || got.Cohort.Captured.Count != 10 {
						t.Fatalf("wrong payment attribution on day %d", i)
					}
				default:
					if len(got.Differences) == 0 || got.historyDay(t.Context()).Fallback == "" {
						t.Fatal("lost discrepancy")
					}
				}
			}
			if !slices.Equal(before, f.rows) {
				t.Fatal("mutated payment batch")
			}
		})
	}
}

func TestDashboardFutureOccurrence(t *testing.T) {
	f := makeDashboardBatch(t, 10)
	const i = analysisDays - 1
	j := &f.rows[0]
	j.OccurredAt = f.cutoff
	read := func() ShopDashboard {
		d, err := f.dashboard(42, f.dates[i], f.days[i], f.rows, true)
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	d := read()
	if len(d.Differences) != 0 || d.Cohort.Captured.Users != 10 || d.Occurred.Captured.Users != 9 {
		t.Fatal("cutoff not inclusive")
	}
	j.OccurredAt = f.cutoff.Add(time.Millisecond)
	d = read()
	if j.OccurredAtUnknown || d.Occurred.Captured != nil || d.Occurred.NetCents != nil || d.Cohort.Captured != nil || d.Cohort.NetCents != nil {
		t.Fatal("future movement must invalidate cash figures without changing input")
	}
	if h := d.historyDay(t.Context()); h.Fallback != "differences" || len(h.Facts) != 0 {
		t.Fatal("accepted contradictory history")
	}
	r := merchantinsight.Build(t.Context(), d.analysisInput(), analysisReviewerFunc(func(context.Context, []merchantinsight.Fact) ([]merchantinsight.Suggestion, error) {
		t.Error("called reviewer on contradictory history")
		return nil, nil
	}))
	if r.Fallback != "differences" {
		t.Fatal(r.Fallback)
	}

	j.OccurredAt = f.days[i].start
	reversal := *j
	reversal.ID, reversal.Source, reversal.Action, reversal.ReversalOf = 1001, "reversal", "reverse", j.ID
	reversal.OccurredAt = f.cutoff.Add(time.Millisecond)
	f.rows = append(f.rows, reversal)
	d = read()
	if d.Occurred.FinancialReversal != nil || d.Cohort.FinancialReversal != nil || d.Occurred.NetCents == nil || *d.Occurred.NetCents != 5000 {
		t.Fatal("a suspicious reversal must not erase verified cash")
	}
	f.rows[len(f.rows)-1].RecordedAt = f.cutoff.Add(time.Millisecond)
	if d = read(); len(d.Differences) != 0 {
		t.Fatal("included a later posting")
	}
	f.rows[len(f.rows)-1].RecordedAt = f.cutoff
	bill := *j
	bill.ID, bill.Source = 1000, "fund_bill"
	f.rows[len(f.rows)-1].ReversalOf = bill.ID
	f.rows = append(f.rows, bill)
	if d = read(); len(d.Differences) != 0 || d.Occurred.FinancialReversal.Count != 0 {
		t.Fatal("included a fund bill reversal")
	}
}

func BenchmarkDashboardHistory(b *testing.B) {
	f := makeDashboardBatch(b, 200)
	for _, reuse := range []bool{false, true} {
		name := "single-day-loop"
		if reuse {
			name = "shared"
		}
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				var evidence dashboardEvidence
				var err error
				if reuse {
					evidence, err = f.prepareDashboard(42, f.rows, true)
					if err != nil {
						b.Fatal(err)
					}
				}
				for i, date := range f.dates {
					var d ShopDashboard
					if reuse {
						d, err = f.dashboardDay(date, f.days[i], evidence)
					} else {
						d, err = f.dashboard(42, date, f.days[i], f.rows, true)
					}
					if err != nil || d.Occurred.Captured.Count != 200 {
						b.Fatal("incorrect dashboard", err)
					}
				}
			}
		})
	}
}

package seckill

import (
	"cmp"
	"context"
	"slices"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/common/journalrpc"
)

// The RPC has a separate budget so that even a failed last batch leaves
// time for reauthorization. Never publish the earlier batches in isolation.
func readDailyJournals(ctx context.Context, reader journalrpc.Reader, attempts []dailyAttempt) ([]journalrpc.Journal, bool, error) {
	if len(attempts) > maxDailyAttempts {
		return nil, false, ErrDailyReportLimit
	}
	if reader == nil {
		return nil, false, nil
	}
	ctx, cancel := context.WithTimeout(ctx, 4500*time.Millisecond)
	defer cancel()
	var journals []journalrpc.Journal
	for batch := range slices.Chunk(attempts, journalrpc.MaxBatch) {
		ids := make([]string, len(batch))
		for i, a := range batch {
			ids[i] = a.PaymentID
		}
		rows, err := reader.BatchGetJournals(ctx, ids)
		if err != nil || ctx.Err() != nil {
			return nil, false, nil
		}
		if len(rows) > maxDailyJournals-len(journals) {
			return nil, false, ErrDailyReportLimit
		}
		journals = append(journals, rows...)
	}
	return journals, true, nil
}

type dailyAction struct{ channel, merchant, currency, source, action, id string }

type dailyPosting struct {
	journalrpc.Journal
	invalid bool
}

func groupDailyJournals(journals []journalrpc.Journal) map[string][]dailyPosting {
	byPayment := make(map[string][]dailyPosting)
	// Match Payment's uq_payment_journal_action across batches. Ignore
	// response order and preserve separate capture/refund action domains.
	slices.SortFunc(journals, func(a, b journalrpc.Journal) int { return cmp.Compare(a.ID, b.ID) })
	seen := make(map[dailyAction]journalrpc.Journal, len(journals))
	originals := make(map[uint64]*journalrpc.Journal)
	for i := range journals {
		j := &journals[i]
		if j.Source == "operational" || j.Source == "fund_bill" {
			originals[j.ID] = j
		}
	}
	for _, j := range journals {
		if j.Source != "operational" && j.Source != "reversal" {
			continue
		}
		invalid := false
		if j.Source == "reversal" {
			original := originals[j.ReversalOf]
			if original != nil && original.Source == "fund_bill" {
				continue
			}
			if original == nil || original.PaymentID != j.PaymentID || original.MerchantID != j.MerchantID ||
				original.Channel != j.Channel || original.Currency != j.Currency || j.Action != "reverse" {
				invalid = true
			}
		}
		key := dailyAction{j.Channel, j.MerchantID, j.Currency, j.Source, j.Action, j.ActionID}
		if prior, ok := seen[key]; ok {
			if prior.PaymentID == j.PaymentID && prior.DebitAmount == j.DebitAmount &&
				prior.AmountValid == j.AmountValid && prior.OccurredAt.Equal(j.OccurredAt) &&
				prior.OccurredAtUnknown == j.OccurredAtUnknown && prior.ReversalOf == j.ReversalOf {
				continue
			}
			// A conflicting duplicate must not silently count twice.
			invalid = true
		} else {
			seen[key] = j
		}
		byPayment[j.PaymentID] = append(byPayment[j.PaymentID], dailyPosting{j, invalid})
	}
	return byPayment
}

func reconcileDay(shopID uint64, date string, day dailyWindow, attempts []dailyAttempt, journals []journalrpc.Journal, available bool) (DailyReport, error) {
	r := DailyReport{ShopID: shopID, Date: date, JournalStatus: "unavailable", Entries: []DailyEntry{}, Differences: []DailyDifference{}}
	var byPayment map[string][]dailyPosting
	if available {
		r.Captured, r.Refunded = new(DailyTotal), new(DailyTotal)
		r.JournalStatus = "available"
		byPayment = groupDailyJournals(journals)
	}
	for _, a := range attempts {
		if err := r.tradeEntry(day, a); err != nil {
			return DailyReport{}, err
		}
		if !available {
			r.difference(a, "journal_unavailable", 0, nil)
			continue
		}
		if err := r.journalEntries(day, a, byPayment[a.PaymentID]); err != nil {
			return DailyReport{}, err
		}
	}
	if available {
		r.NetCents = new(r.Captured.AmountCents - r.Refunded.AmountCents)
	}
	r.Complete = available && len(r.Differences) == 0
	return r, nil
}

// Check existence across the full history before applying the day filter.
// Missing entries have no date, so differences also cover other days.
func (r *DailyReport) journalEntries(day dailyWindow, a dailyAttempt, rows []dailyPosting) error {
	wantCapture := a.Status == "captured" || a.Status == paymentRefunding || a.Status == paymentRefunded
	wantRefund := a.Status == paymentRefunded
	var captured, refunded bool
	for _, j := range rows {
		if j.Channel != a.Channel || j.Currency != a.Currency || j.Currency != "CNY" || j.Channel != "simulated" ||
			j.invalid || j.ActionID == "" || (!j.OccurredAtUnknown && j.OccurredAt.IsZero()) || j.RecordedAt.IsZero() ||
			(j.Source == "operational" && (j.ReversalOf != 0 || (j.Action != "capture" && j.Action != "refund"))) ||
			(j.Source == "reversal" && j.ReversalOf == 0) {
			r.difference(a, "invalid_journal", j.ID, nil)
			continue
		}
		amount := dailyCents(j.DebitAmount)
		if !j.AmountValid || amount == nil {
			amount = nil
			r.difference(a, "amount_unknown", j.ID, nil)
		} else if a.Amount != j.DebitAmount {
			r.difference(a, "amount_mismatch", j.ID, amount)
		}
		entry := DailyEntry{OrderID: a.OrderID, PaymentID: a.PaymentID, Kind: j.Action, JournalID: j.ID,
			ReversalOf: j.ReversalOf, OccurredAt: new(j.OccurredAt.UTC()), RecordedAt: new(j.RecordedAt.UTC())}
		var total *DailyTotal
		if j.Source == "reversal" {
			// Preserve the original journal. A reversal requires a separate
			// review and never counts as a customer refund.
			entry.Kind = "reversal"
			if day.contains(j.OccurredAt) {
				r.difference(a, "reversal", j.ID, amount)
			}
		} else {
			seen, want := &captured, wantCapture
			total = r.Captured
			if j.Action == "refund" {
				seen, want, total = &refunded, wantRefund, r.Refunded
			}
			if *seen {
				r.difference(a, "duplicate_"+j.Action, j.ID, amount)
			} else if !want {
				r.difference(a, "unexpected_"+j.Action, j.ID, amount)
			}
			*seen = true
		}
		// An old capture is present, but its estimated timestamp cannot
		// identify a business day. Keep the discrepancy on every recompute.
		if j.OccurredAtUnknown {
			r.difference(a, "occurred_at_unknown", j.ID, amount)
			continue
		}
		if day.contains(j.OccurredAt) {
			if err := r.add(total, entry, amount); err != nil {
				return err
			}
		}
	}
	if wantCapture && !captured {
		r.difference(a, "missing_capture", 0, nil)
	}
	if wantRefund && !refunded {
		r.difference(a, "missing_refund", 0, nil)
	}
	return nil
}

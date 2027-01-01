package seckill

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strconv"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/common/journalrpc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/growth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/paymentsaga"
)

type paymentStage struct {
	paymentID string
	stage     growth.Stage
}

type dashboardBuilder struct {
	// Presence means P4 verified at least one occurrence time for the stage.
	// The value says whether this Shanghai day contains such an occurrence.
	onDay map[paymentStage]bool
	ShopDashboard
	day              dailyWindow
	orders           map[string]growthOrder
	events           []growth.Event
	occurred, cohort growth.Window
}

func (b *dashboardBuilder) difference(orderID, kind string, expected, actual *int64) {
	d := GrowthDifference{Kind: kind, ExpectedCents: expected, ActualCents: actual}
	if orderID != "" {
		digest := sha256.Sum256([]byte(orderID))
		d.OrderRef = hex.EncodeToString(digest[:8])
	}
	b.Differences = append(b.Differences, d)
}

// A channel posting may precede the Trade order's creation date. Use the
// verified journal date for cash-flow gaps. Without a trustworthy time we
// cannot exclude any elapsed business day. Cohorts always use order dates.
func (b *dashboardBuilder) unknown(o growthOrder, paymentID string, stages ...growth.Stage) {
	for _, stage := range stages {
		onDay, known := b.onDay[paymentStage{paymentID, stage}]
		if onDay || (!known && !b.day.start.After(b.Cutoff)) {
			b.occurred.Unknown[stage] = true
		}
		if o.ID == "" || b.day.contains(o.CreatedAt) {
			b.cohort.Unknown[stage] = true
		}
	}
}

func (b *dashboardBuilder) add(o growthOrder, stage growth.Stage, id string, when time.Time, cents int64) {
	// Preserve both occurrence-day and original-order attribution. Unknown
	// stages and discrepancies are tracked independently of event storage.
	if !b.day.contains(when) && !b.day.contains(o.CreatedAt) {
		return
	}
	b.events = append(b.events, growth.Event{Stage: stage, ID: id, UserID: o.UserID, ShopID: b.ShopID,
		OrderID: o.ID, OrderAt: o.CreatedAt, OccurredAt: when, AmountCents: cents})
}

// A deadline, entitlement or receipt proves prior confirmation. Those
// timestamps constrain its possible date but cannot replace the missing fact.
func (o growthOrder) possibleClaimDay(day dailyWindow, cutoff time.Time) bool {
	last := cutoff
	for _, bound := range []time.Time{o.IssuedAt, o.RedeemedAt, o.CancelledAt} {
		if !bound.IsZero() && bound.Before(last) {
			last = bound
		}
	}
	return o.CreatedAt.Before(day.end) && !last.Before(day.start)
}

// Only the currently bound attempt may substantiate the order payment state.
// Previous attempts can still capture late and be compensated independently.
func (o growthOrder) attemptDifference(current dailyAttempt, attempted bool) string {
	if o.CurrentPaymentID == "" {
		if !attempted && (o.PaymentStatus == paymentUnpaid || o.PaymentStatus == paymentClosed) &&
			o.IssuedAt.IsZero() && o.ReversedAt.IsZero() {
			return ""
		}
		return "payment_attempt_missing"
	}
	if current.PaymentID != o.CurrentPaymentID || current.OrderID != o.ID {
		return "payment_attempt_missing"
	}
	switch o.PaymentStatus {
	case paymentPaid:
		if current.Status == "captured" && o.Status == statusConfirmed {
			return ""
		}
	case paymentRefunding, paymentRefunded:
		if current.Status == o.PaymentStatus && o.Status == statusCancelled {
			return ""
		}
	case paymentPending:
		if current.Status == paymentPending {
			return ""
		}
	case paymentFailed, paymentClosed:
		// A failed attempt can time out without a second channel close.
		if current.Status == paymentFailed || current.Status == paymentClosed {
			return ""
		}
	}
	return "payment_attempt_mismatch"
}

func (b *dashboardBuilder) claims(s growthSnapshot, evidence dashboardEvidence) {
	for _, o := range s.orders {
		attempted := evidence.attempted[o.ID]
		if kind := o.attemptDifference(evidence.current[o.ID], attempted); kind != "" {
			b.difference(o.ID, kind, nil, nil)
			b.unknown(o, o.CurrentPaymentID, growth.Captured, growth.Refunded, growth.FinancialReversal, growth.Redeemed, growth.Reversed)
		}
		proven := o.Status == statusConfirmed || attempted || o.ConfirmationEvidence ||
			o.Reason == reasonPaymentTimeout || o.Reason == reasonRedemptionExpired || !o.ClaimedAt.IsZero() ||
			!o.IssuedAt.IsZero() || !o.RedeemedAt.IsZero()
		if !proven {
			if o.Status == statusCancelled && (o.Reason == reasonUserCancelled || o.Reason == "") {
				possible := o.possibleClaimDay(b.day, b.Cutoff)
				if possible || b.day.contains(o.CreatedAt) {
					b.difference(o.ID, "confirmation_unknown", nil, nil)
				}
				if possible {
					b.occurred.Unknown[growth.Claimed] = true
				}
				if b.day.contains(o.CreatedAt) {
					b.cohort.Unknown[growth.Claimed] = true
				}
			}
			continue
		}
		if o.ClaimedAt.IsZero() && o.possibleClaimDay(b.day, b.Cutoff) {
			b.occurred.Unknown[growth.Claimed] = true
			b.difference(o.ID, "confirmation_time_unknown", nil, nil)
		}
		b.add(o, growth.Claimed, o.ID, o.ClaimedAt, 0)
	}
}

func (b *dashboardBuilder) checkInbox(s growthSnapshot) {
	for _, a := range s.attempts {
		o := b.orders[a.OrderID]
		check := func(kind string, stage growth.Stage, want bool) {
			state, exists := s.inbox[kind+":"+a.PaymentID]
			if (want && state == a.OrderID+":applied") || (!want && !exists) {
				return
			}
			b.difference(a.OrderID, string(stage)+"_result_unconfirmed", dailyCents(a.Amount), nil)
			b.unknown(o, a.PaymentID, stage)
		}
		check(paymentsaga.Capture, growth.Captured, a.Status == "captured" || a.Status == paymentRefunding || a.Status == paymentRefunded)
		check(paymentsaga.Refunded, growth.Refunded, a.Status == paymentRefunded)
	}
}

func (b *dashboardBuilder) reconcile(r DailyReport, actions map[uint64]growth.Stage) {
	if r.JournalStatus != "available" {
		b.unknown(growthOrder{}, "", growth.Captured, growth.Refunded, growth.FinancialReversal)
		if len(r.Differences) == 0 {
			b.difference("", "journal_unavailable", nil, nil)
		}
	}
	for _, d := range r.Differences {
		o := b.orders[d.OrderID]
		b.difference(d.OrderID, d.Kind, d.ExpectedCents, d.ActualCents)
		switch d.Kind {
		case "reversal", "journal_unavailable":
			// Financial reversals remain visible as a separate stage.
		case "missing_capture", "unexpected_capture", "duplicate_capture":
			b.unknown(o, d.PaymentID, growth.Captured)
		case "missing_refund", "unexpected_refund", "duplicate_refund":
			b.unknown(o, d.PaymentID, growth.Refunded)
		case "trade_mismatch":
			b.unknown(o, d.PaymentID, growth.Redeemed, growth.Reversed)
		default:
			if stage := actions[d.JournalID]; stage != "" {
				paymentID := d.PaymentID
				if d.Kind == "invalid_journal" || d.Kind == "occurred_at_unknown" {
					paymentID = ""
				}
				b.unknown(o, paymentID, stage)
			} else {
				b.unknown(o, d.PaymentID, growth.Captured, growth.Refunded, growth.FinancialReversal)
				if d.JournalID == 0 {
					b.unknown(o, d.PaymentID, growth.Redeemed, growth.Reversed)
				}
			}
		}
	}
	for _, e := range r.Entries {
		if e.OccurredAt == nil || !e.AmountKnown {
			continue
		}
		o := b.orders[e.OrderID]
		if e.Kind == "redeemed" {
			id := strconv.FormatUint(e.ReceiptID, 10)
			b.add(o, growth.Redeemed, id, *e.OccurredAt, e.AmountCents)
			if !o.ReversedAt.IsZero() {
				b.add(o, growth.Reversed, id, o.ReversedAt, e.AmountCents)
			}
		} else if stage := actions[e.JournalID]; stage != "" {
			b.add(o, stage, strconv.FormatUint(e.JournalID, 10), *e.OccurredAt, e.AmountCents)
		}
	}
}

// A single Trade snapshot and its Payment batch share the same cutoff.
// The resulting entries and differences are read-only within this request.
type dashboardEvidence struct {
	report    DailyReport
	actions   map[uint64]growth.Stage
	orders    map[string]growthOrder
	attempted map[string]bool
	current   map[string]dailyAttempt
}

func (s growthSnapshot) prepareDashboard(shopID uint64, journals []journalrpc.Journal, available bool) (dashboardEvidence, error) {
	// Reuse P4 validation and action-domain deduplication across the full
	// history. Late journals belong to their business day, not their arrival.
	actions := make(map[uint64]growth.Stage, len(journals))
	known := make([]journalrpc.Journal, 0, len(journals))
	for _, j := range journals {
		if j.RecordedAt.After(s.cutoff) {
			continue
		}
		// An already posted movement cannot occur after this snapshot.
		// Mark the local copy unknown so a conflicting time never becomes zero.
		if (j.Source == "operational" || j.Source == "reversal") && j.OccurredAt.After(s.cutoff) {
			j.OccurredAtUnknown = true
		}
		known = append(known, j)
		switch {
		case j.Source == "reversal":
			actions[j.ID] = growth.FinancialReversal
		case j.Action == "capture":
			actions[j.ID] = growth.Captured
		case j.Action == "refund":
			actions[j.ID] = growth.Refunded
		}
	}
	history := dailyWindow{end: s.cutoff.Add(time.Nanosecond)}
	// The history window determines inclusion. Its report has no single business date.
	r, err := reconcileDay(shopID, "", history, s.attempts, known, available)
	if err != nil {
		return dashboardEvidence{}, err
	}
	evidence := dashboardEvidence{
		report: r, actions: actions,
		orders:    make(map[string]growthOrder, len(s.orders)),
		attempted: make(map[string]bool, len(s.attempts)),
		current:   make(map[string]dailyAttempt, min(len(s.attempts), len(s.orders))),
	}
	for _, o := range s.orders {
		evidence.orders[o.ID] = o
	}
	for _, a := range s.attempts {
		evidence.attempted[a.OrderID] = true
		if a.IsCurrent {
			evidence.current[a.OrderID] = a
		}
	}
	return evidence, nil
}

func (s growthSnapshot) dashboard(shopID uint64, date string, day dailyWindow, journals []journalrpc.Journal, available bool) (ShopDashboard, error) {
	evidence, err := s.prepareDashboard(shopID, journals, available)
	if err != nil {
		return ShopDashboard{}, err
	}
	return s.dashboardDay(date, day, evidence)
}

func (s growthSnapshot) dashboardDay(date string, day dailyWindow, evidence dashboardEvidence) (ShopDashboard, error) {
	r, actions := evidence.report, evidence.actions
	shopID := r.ShopID
	window := func(cohort bool) growth.Window {
		return growth.Window{Start: day.start, End: day.end, Cutoff: s.cutoff, Cohort: cohort, Unknown: make(map[growth.Stage]bool)}
	}
	b := dashboardBuilder{ShopDashboard: ShopDashboard{ShopID: shopID, Date: date, Cutoff: s.cutoff, Simulated: true,
		Reviews: s.reviews, Differences: []GrowthDifference{}}, day: day, orders: evidence.orders,
		onDay: make(map[paymentStage]bool, len(actions)), occurred: window(false), cohort: window(true)}

	for _, entry := range r.Entries {
		if stage := actions[entry.JournalID]; stage != "" && entry.OccurredAt != nil {
			key := paymentStage{entry.PaymentID, stage}
			b.onDay[key] = b.onDay[key] || day.contains(*entry.OccurredAt)
		}
	}
	b.claims(s, evidence)
	b.checkInbox(s)
	b.reconcile(r, actions)
	var err error
	b.Occurred, err = growth.ShopFunnel(shopID, b.occurred, b.events)
	if err == nil {
		b.Cohort, err = growth.ShopFunnel(shopID, b.cohort, b.events)
	}
	if errors.Is(err, growth.ErrOverflow) {
		return ShopDashboard{}, ErrDailyReportLimit
	}
	if err != nil {
		return ShopDashboard{}, err
	}
	b.ObservedExposure = s.exposures
	b.Occurred.Exposure = &b.ObservedExposure
	b.Occurred.DenominatorUsers = new(b.ObservedExposure.Users)
	if s.expected == nil || *s.expected != b.ObservedExposure.Count {
		kind := "exposure_unsealed"
		if s.expected != nil {
			kind = "exposure_count_mismatch"
		}
		b.difference("", kind, nil, nil)
		b.Occurred.Exposure = nil
		b.Occurred.DenominatorUsers = nil
	} else {
		b.exposureSealedAfterClose = !s.exposureSealedAt.Before(day.end) && !s.exposureSealedAt.After(s.cutoff)
	}
	return b.ShopDashboard, nil
}

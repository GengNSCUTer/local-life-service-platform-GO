package contract

import (
	"context"
	"encoding/json"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/seckill"
)

func (p dailyPurchase) entry(kind string, amount int64) seckill.DailyEntry {
	return seckill.DailyEntry{OrderID: p.OrderID, PaymentID: p.PaymentID, Kind: kind, AmountKnown: true, AmountCents: amount}
}

func (p dailyPurchase) redeemed(receipt seckill.RedemptionReceipt, amount int64) seckill.DailyEntry {
	e := p.entry("redeemed", amount)
	e.ReceiptID, e.OccurredAt = receipt.ID, &receipt.RedeemedAt
	return e
}

// Use the original channel ledger and known sale price as the amount oracle.
// Read each domain separately, with no dependence on the daily report itself.
func (d *dailyDemo) posting(p dailyPurchase, kind string, amount int64) seckill.DailyEntry {
	d.t.Helper()
	e := p.entry(kind, amount)
	var occurred, recorded time.Time
	err := d.payment.QueryRowContext(d.ctx, `SELECT j.id,j.occurred_at,j.recorded_at FROM payment_ledger l
		JOIN payment_attempts p ON p.payment_id=l.payment_id
		JOIN payment_journals j ON j.payment_id=l.payment_id AND j.action=l.kind AND j.action_id=l.reference_id
		WHERE l.payment_id=? AND l.kind=? AND p.order_id=? AND p.amount=? AND l.amount=?
		AND j.source='operational' AND j.channel='simulated' AND j.currency='CNY'`,
		p.PaymentID, kind, p.OrderID, amount, amount).Scan(&e.JournalID, &occurred, &recorded)
	if err != nil || e.JournalID == 0 || occurred.IsZero() || recorded.IsZero() ||
		d.count(d.payment, `SELECT COUNT(*) FROM payment_ledger WHERE payment_id=? AND kind=?`, p.PaymentID, kind) != 1 ||
		d.count(d.payment, `SELECT COUNT(DISTINCT side) FROM payment_journal_lines WHERE journal_id=? AND amount=?`, e.JournalID, amount) != 2 {
		d.t.Fatalf("invalid %s journal for daily demo", kind)
	}
	e.OccurredAt, e.RecordedAt = &occurred, &recorded
	return e
}

func (d *dailyDemo) expected(s dailyState) []seckill.DailyEntry {
	previous := func(user int, status string) dailyPurchase {
		var p dailyPurchase
		if d.trade.QueryRowContext(d.ctx, `SELECT order_id,payment_id FROM voucher_entitlements
			WHERE voucher_id=? AND shop_id=1 AND user_id=? AND status=?`, s.Previous.VoucherID, user, status).
			Scan(&p.OrderID, &p.PaymentID) != nil {
			d.t.Fatal("missing previous pilot order")
		}
		return p
	}
	used, returned := previous(2, "redeemed"), previous(5, "void")
	recovered := d.posting(s.Redeem, "capture", dailyPrice)
	entries := []seckill.DailyEntry{
		d.posting(used, "capture", 1350), used.redeemed(s.Previous, 1350),
		d.posting(returned, "capture", 1350), d.posting(returned, "refund", 1350),
		recovered, d.posting(s.Cancel, "capture", dailyPrice),
	}
	if s.Current.ID == 0 {
		entries = append(entries, s.Redeem.entry("paid_unused", dailyPrice))
	} else {
		if d.day(s.Current.RedeemedAt) <= d.day(*recovered.OccurredAt) {
			d.t.Fatal("expected redemption after the simulated capture day")
		}
		entries = append(entries, s.Redeem.redeemed(s.Current, dailyPrice))
	}
	if s.CancelledAt.IsZero() {
		return append(entries, s.Cancel.entry("paid_unused", dailyPrice))
	}
	if !s.Refunded {
		return append(entries, s.Cancel.entry("refund_pending", dailyPrice))
	}
	return append(entries, d.posting(s.Cancel, "refund", dailyPrice))
}

func (d *dailyDemo) day(at time.Time) string {
	return at.In(d.zone).Format(time.DateOnly)
}

func (d *dailyDemo) checkDays(entries []seckill.DailyEntry) {
	d.t.Helper()
	days := map[string]bool{}
	for _, e := range entries {
		if e.OccurredAt != nil {
			days[d.day(*e.OccurredAt)] = true
		}
		if e.RecordedAt != nil {
			days[d.day(*e.RecordedAt)] = true
		}
	}
	for day := range days {
		d.checkDay(day, entries)
	}
}

func (d *dailyDemo) report(day string) seckill.DailyReport {
	d.t.Helper()
	var raw json.RawMessage
	d.call("GET", "/merchant/shops/"+strconv.FormatUint(d.shopID, 10)+"/daily?date="+day, d.owner, "", nil, &raw, 200)
	var report seckill.DailyReport
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &report) != nil || json.Unmarshal(raw, &fields) != nil || report.ShopID != d.shopID || report.Date != day ||
		string(fields["complete"]) != "true" && string(fields["complete"]) != "false" {
		d.t.Fatal("invalid daily report identity or completeness flag")
	}
	if report.JournalStatus == "unavailable" {
		for _, key := range []string{"captured", "refunded", "netCents"} {
			if string(fields[key]) != "null" {
				d.t.Fatalf("unavailable %s must be explicitly null", key)
			}
		}
	}
	return report
}

// Current balances apply to every query. All other rows belong only to their
// Shanghai occurrence date, even if this run straddled midnight.
func (d *dailyDemo) checkDay(day string, entries []seckill.DailyEntry, differences ...seckill.DailyDifference) {
	d.t.Helper()
	r := d.report(day)
	if r.JournalStatus != "available" || r.Complete != (len(differences) == 0) || !slices.EqualFunc(r.Differences, differences,
		func(a, b seckill.DailyDifference) bool { return reflect.DeepEqual(a, b) }) {
		d.t.Fatalf("unexpected journal status or differences on %s", day)
	}
	totals := map[string]seckill.DailyTotal{}
	want := []seckill.DailyEntry{}
	for _, e := range entries {
		if e.OccurredAt != nil && d.day(*e.OccurredAt) != day {
			continue
		}
		want = append(want, e)
		if e.AmountKnown {
			total := totals[e.Kind]
			total.Count++
			total.AmountCents += e.AmountCents
			totals[e.Kind] = total
		}
	}
	if r.Captured == nil || r.Refunded == nil || r.NetCents == nil || *r.Captured != totals["capture"] || *r.Refunded != totals["refund"] ||
		*r.NetCents != r.Captured.AmountCents-r.Refunded.AmountCents || r.Redeemed != totals["redeemed"] ||
		r.PaidUnused != totals["paid_unused"] || r.RefundPending != totals["refund_pending"] {
		d.t.Fatalf("wrong daily count or amount on %s", day)
	}
	d.checkEntries(r.Entries, want)
}

func (d *dailyDemo) checkEntries(got, want []seckill.DailyEntry) {
	d.t.Helper()
	compare := func(a, b seckill.DailyEntry) int {
		if a.PaymentID != b.PaymentID {
			return strings.Compare(a.PaymentID, b.PaymentID)
		}
		return strings.Compare(a.Kind, b.Kind)
	}
	slices.SortFunc(got, compare)
	slices.SortFunc(want, compare)
	if !reflect.DeepEqual(got, want) {
		d.t.Fatal("daily entries differ from order, payment, amount, receipt or journal timestamps")
	}
}

func (d *dailyDemo) checkUnavailable(s dailyState) {
	r := d.report(d.day(s.Previous.RedeemedAt))
	want := []seckill.DailyEntry{}
	missing := map[string]seckill.DailyEntry{}
	for _, e := range d.expected(s) {
		if e.Kind == "capture" {
			missing[e.PaymentID] = e
		}
		if e.Kind == "redeemed" || e.Kind == "paid_unused" {
			want = append(want, e)
		}
	}
	if r.Complete || r.JournalStatus != "unavailable" || r.Redeemed != (seckill.DailyTotal{Count: 1, AmountCents: 1350}) ||
		r.PaidUnused != (seckill.DailyTotal{Count: 2, AmountCents: 2 * dailyPrice}) || r.RefundPending != (seckill.DailyTotal{}) {
		d.t.Fatal("expected incomplete report with intact Trade balances")
	}
	d.checkEntries(r.Entries, want)
	for _, diff := range r.Differences {
		e, ok := missing[diff.PaymentID]
		if !ok || diff.OrderID != e.OrderID || diff.Kind != "journal_unavailable" || diff.JournalID != 0 ||
			diff.ExpectedCents == nil || *diff.ExpectedCents != e.AmountCents || diff.ActualCents != nil {
			d.t.Fatal("RPC failure misclassified as an accounting discrepancy")
		}
		delete(missing, diff.PaymentID)
	}
	if len(missing) != 0 {
		d.t.Fatal("missing journal outage diagnostic")
	}
}

// The independent RPC must see committed changes. Always restore the targeted
// row before leaving this function, including on a failed HTTP assertion.
func (d *dailyDemo) injectDifferences(entries []seckill.DailyEntry) {
	original := entries[0]
	actualDay := d.day(*original.OccurredAt)
	midnight, err := time.ParseInLocation(time.DateOnly, actualDay, d.zone)
	if err != nil {
		d.t.Fatal("parse original Shanghai capture day")
	}
	before := midnight.UTC().Add(-time.Millisecond)
	previousDay := d.day(before)
	diff := seckill.DailyDifference{OrderID: original.OrderID, PaymentID: original.PaymentID, Kind: "missing_capture", ExpectedCents: &original.AmountCents}
	id := original.JournalID
	adjust := func(n int64, query string, args ...any) {
		d.t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		result, err := d.payment.ExecContext(ctx, query, args...)
		if err != nil {
			d.t.Fatal("adjust isolated payment journal")
		}
		if affected, err := result.RowsAffected(); err != nil || affected != n {
			d.t.Fatal("unexpected number of adjusted journal rows")
		}
	}
	const header = "UPDATE payment_journals SET payment_id=?, occurred_at=? WHERE id=?"
	adjust(1, "UPDATE payment_journals SET payment_id=NULL WHERE id=? AND payment_id=?", id, original.PaymentID)
	defer adjust(1, header, original.PaymentID, original.OccurredAt, id)
	d.checkDay(actualDay, entries[1:], diff)
	// Restore the missing reference with an earlier occurrence date while
	// preserving the real ingestion timestamp and original order association.
	adjust(1, header, original.PaymentID, before, id)
	late := slices.Clone(entries)
	late[0].OccurredAt = &before
	d.checkDay(previousDay, late)
	d.checkDay(actualDay, late)
	if useDay := d.day(*entries[1].OccurredAt); useDay != actualDay {
		d.checkDay(useDay, late)
	}
	diff.JournalID = id
	func() {
		const lines = "UPDATE payment_journal_lines SET amount=? WHERE journal_id=?"
		wrong := original.AmountCents + 1
		adjust(2, lines, wrong, id)
		defer adjust(2, lines, original.AmountCents, id)
		diff.Kind, diff.ActualCents = "amount_mismatch", &wrong
		late[0].AmountCents = wrong
		d.checkDay(previousDay, late, diff)
		d.checkGrowthCapture(previousDay, late, &diff)
		adjust(1, lines+" AND side='credit'", original.AmountCents+2, id)
		diff.Kind, diff.ActualCents = "amount_unknown", nil
		late[0].AmountCents, late[0].AmountKnown = 0, false
		d.checkDay(previousDay, late, diff)
		d.checkGrowthCapture(previousDay, late, &diff)
	}()
	late[0].AmountCents, late[0].AmountKnown = original.AmountCents, true
	d.checkDay(previousDay, late)
	d.checkGrowthCapture(previousDay, late, nil)

	// A separate, balanced reversal points back to this capture. It is
	// reviewable on its own day and never a second customer refund.
	result, err := d.payment.ExecContext(d.ctx, `INSERT INTO payment_journals
		(channel,merchant_id,currency,source,action,action_id,payment_id,reversal_of,occurred_at,recorded_at)
		SELECT channel,merchant_id,currency,'reversal','reverse',CONCAT('daily-',id),payment_id,id,?,recorded_at
		FROM payment_journals WHERE id=?`, midnight.UTC(), id)
	if err != nil {
		d.t.Fatal("insert demo reversal")
	}
	rid, err := result.LastInsertId()
	if err != nil || rid <= 0 {
		d.t.Fatal("missing demo reversal ID")
	}
	defer adjust(1, "DELETE FROM payment_journals WHERE id=? AND reversal_of=? AND source='reversal'", rid, id)
	adjust(2, `INSERT INTO payment_journal_lines (journal_id,line_no,account,side,amount)
		SELECT ?,line_no,account,IF(side='debit','credit','debit'),amount FROM payment_journal_lines WHERE journal_id=?`, rid, id)
	defer adjust(2, "DELETE FROM payment_journal_lines WHERE journal_id=?", rid)
	reversal := original
	reversal.Kind, reversal.JournalID, reversal.ReversalOf, reversal.OccurredAt = "reversal", uint64(rid), id, new(midnight.UTC())
	diff.Kind, diff.JournalID, diff.ActualCents = "reversal", uint64(rid), &original.AmountCents
	d.checkDay(actualDay, append(late, reversal), diff)
	d.checkDay(previousDay, late)
}

package growth

import (
	"errors"
	"math"
	"testing"
	"time"
)

func TestShopFunnel(t *testing.T) {
	start := time.Date(2026, 12, 29, 16, 0, 0, 0, time.UTC)
	w := Window{Start: start, End: start.Add(24 * time.Hour), Cutoff: start.Add(72 * time.Hour)}
	event := func(stage Stage, id, order string, user uint64, at time.Time, cents int64) Event {
		return Event{Stage: stage, ID: id, OrderID: order, ShopID: 1, UserID: user, OccurredAt: at, OrderAt: start, AmountCents: cents}
	}
	claim := event(Claimed, "1", "first", 1, start, 0)
	view := event(Exposure, "1", "", 3, start, 0)
	paid := event(Captured, "1", "first", 1, w.End, 500)
	otherShop := paid
	otherShop.ShopID = 2
	events := []Event{view, view, event(Exposure, "2", "", 3, w.End.Add(-time.Millisecond), 0),
		paid, paid, claim, otherShop, event(Claimed, "2", "other", 1, start, 0),
		event(Captured, "2", "other", 1, w.End, 700), event(Captured, "3", "unrelated", 2, w.End, 900),
		event(Refunded, "1", "first", 1, w.Cutoff, 500), event(Refunded, "2", "other", 1, w.Cutoff.Add(time.Millisecond), 700)}
	f, err := ShopFunnel(1, w, events)
	if err != nil || f.Exposure.Count != 2 || *f.DenominatorUsers != 1 || f.Claimed.Users != 1 || f.Claimed.Count != 2 || f.Captured.Count != 0 || *f.NetCents != 0 {
		t.Fatalf("occurrence %+v %v", f, err)
	}
	w.Cohort = true
	f, err = ShopFunnel(1, w, events)
	if err != nil || f.Exposure != nil || *f.DenominatorUsers != 1 || f.Captured.Users != 1 || f.Captured.Count != 2 || *f.Captured.AmountCents != 1200 || *f.NetCents != 700 {
		t.Fatalf("cohort %+v %v", f, err)
	}
	w.Unknown = map[Stage]bool{Claimed: true, Refunded: true, Reversed: true}
	f, err = ShopFunnel(1, w, events)
	if err != nil || f.DenominatorUsers != nil || f.Refunded != nil || f.NetCents != nil || f.NetRedemptions != nil {
		t.Fatal("gap treated as zero")
	}
	conflict := paid
	conflict.AmountCents++
	if _, err := ShopFunnel(1, w, append(events, conflict)); !errors.Is(err, ErrConflict) {
		t.Fatalf("duplicate conflict %v", err)
	}
	huge := event(Captured, "huge", "first", 1, w.End, math.MaxInt64)
	if _, err := ShopFunnel(1, w, append(events, huge)); !errors.Is(err, ErrOverflow) {
		t.Fatalf("overflow %v", err)
	}
}

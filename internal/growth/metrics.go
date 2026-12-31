// Package growth aggregates facts from Trade and the read-only journal API.
package growth

import (
	"errors"
	"math"
	"time"

	"gorm.io/gorm"
)

type Stage string

const (
	Exposure          Stage = "exposure"
	Claimed           Stage = "claimed"
	Captured          Stage = "captured"
	Redeemed          Stage = "redeemed"
	Refunded          Stage = "refunded"
	Reversed          Stage = "reversed"
	FinancialReversal Stage = "financial_reversal"
)

var (
	ErrConflict = errors.New("conflicting growth event")
	ErrOverflow = errors.New("growth aggregate overflow")
)

// RecordEvent persists either a batch of new confirmations, or a single
// exposure. Source and event digest are unique. Trade serializes claim replay
// on the order PK and re-reads exposure duplicates before retrying the insert.
func RecordEvent(tx *gorm.DB, source Stage, orders []string, exposure *View) error {
	switch {
	case source == Claimed && len(orders) > 0 && exposure == nil:
		result := tx.Exec(`INSERT INTO growth_events (source,event_hash,order_id,shop_id,voucher_id,user_id)
			SELECT 'claimed',UNHEX(SHA2(o.id,256)),o.id,r.shop_id,o.voucher_id,o.user_id
			FROM seckill_orders o JOIN voucher_redemption_rules r ON r.voucher_id=o.voucher_id
			WHERE o.id IN ? AND o.status='confirmed'`, orders)
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected != int64(len(orders)) {
			return ErrConflict
		}
		return nil
	case source == Exposure && len(orders) == 0 && exposure != nil:
		return tx.Exec(`INSERT INTO growth_events (source,event_hash,shop_id,voucher_id,user_id)
			VALUES ('exposure',?,?,?,?)`, exposure.Hash[:], exposure.ShopID, exposure.VoucherID, exposure.UserID).Error
	default:
		return ErrConflict
	}
}

type View struct {
	Hash                      [32]byte
	ShopID, VoucherID, UserID uint64
}

type Event struct {
	Stage               Stage
	ID, OrderID         string
	ShopID, UserID      uint64
	OccurredAt, OrderAt time.Time
	AmountCents         int64
}

type Metric struct {
	Users       uint64 `json:"users"`
	Count       uint64 `json:"count"`
	AmountCents *int64 `json:"amountCents"`
}

// A nil metric denotes unknown coverage. Exposure has no order attribution.
// Each stage counts distinct users independently, without dividing daily flows.
type Funnel struct {
	Exposure          *Metric `json:"exposure"`
	Claimed           *Metric `json:"claimed"`
	Captured          *Metric `json:"captured"`
	Redeemed          *Metric `json:"redeemed"`
	Refunded          *Metric `json:"refunded"`
	Reversed          *Metric `json:"reversed"`
	FinancialReversal *Metric `json:"financialReversal"`
	DenominatorUsers  *uint64 `json:"denominatorUsers"`
	NetCents          *int64  `json:"netCents"`
	NetRedemptions    *int64  `json:"netRedemptions"`
}

type Window struct {
	Start, End, Cutoff time.Time
	Cohort             bool
	Unknown            map[Stage]bool
}

func (w Window) includes(t time.Time) bool {
	return !t.Before(w.Start) && t.Before(w.End) && !t.After(w.Cutoff)
}

func ShopFunnel(shopID uint64, w Window, events []Event) (Funnel, error) {
	type identity struct {
		stage Stage
		id    string
	}
	seen := make(map[identity]Event)
	totals := map[Stage]*Metric{}
	users := map[Stage]map[uint64]bool{}
	for _, stage := range []Stage{Exposure, Claimed, Captured, Redeemed, Refunded, Reversed, FinancialReversal} {
		m := new(Metric)
		if stage != Exposure && stage != Claimed {
			m.AmountCents = new(int64)
		}
		totals[stage] = m
		users[stage] = make(map[uint64]bool)
	}
	cohort := make(map[string]uint64)
	if w.Cohort {
		for _, e := range events {
			if e.Stage == Claimed && e.ShopID == shopID && e.OrderID != "" && w.includes(e.OrderAt) && !e.OccurredAt.After(w.Cutoff) {
				cohort[e.OrderID] = e.UserID
			}
		}
	}
	for _, e := range events {
		if w.Cohort && (e.Stage == Exposure || cohort[e.OrderID] != e.UserID) {
			continue
		}
		if e.ShopID != shopID || e.OccurredAt.After(w.Cutoff) {
			continue
		}
		when := e.OccurredAt
		if w.Cohort {
			when = e.OrderAt
		}
		if !w.includes(when) {
			continue
		}
		key := identity{e.Stage, e.ID}
		m := totals[e.Stage]
		if m == nil || e.ID == "" || e.UserID == 0 || (m.AmountCents == nil) != (e.AmountCents == 0) || e.AmountCents < 0 {
			return Funnel{}, ErrConflict
		}
		if prior, ok := seen[key]; ok {
			if prior != e {
				return Funnel{}, ErrConflict
			}
			continue
		}
		seen[key] = e
		if m.AmountCents != nil {
			if *m.AmountCents > math.MaxInt64-e.AmountCents {
				return Funnel{}, ErrOverflow
			}
			*m.AmountCents += e.AmountCents
		}
		m.Count++
		if !users[e.Stage][e.UserID] {
			m.Users++
			users[e.Stage][e.UserID] = true
		}
	}
	for stage, unknown := range w.Unknown {
		if unknown {
			totals[stage] = nil
		}
	}
	if w.Cohort {
		totals[Exposure] = nil
	}
	out := Funnel{Exposure: totals[Exposure], Claimed: totals[Claimed], Captured: totals[Captured], Redeemed: totals[Redeemed],
		Refunded: totals[Refunded], Reversed: totals[Reversed], FinancialReversal: totals[FinancialReversal]}
	denominator := out.Exposure
	if w.Cohort {
		denominator = out.Claimed
	}
	if denominator != nil {
		out.DenominatorUsers = new(denominator.Users)
	}
	if out.Captured != nil && out.Refunded != nil {
		out.NetCents = new(*out.Captured.AmountCents - *out.Refunded.AmountCents)
	}
	if out.Redeemed != nil && out.Reversed != nil {
		out.NetRedemptions = new(int64(out.Redeemed.Count) - int64(out.Reversed.Count))
	}
	return out, nil
}

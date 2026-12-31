package seckill

import (
	"cmp"
	"context"
	"errors"
	"math"
	"slices"
	"time"
	_ "time/tzdata" // Trade also runs in images without the system zoneinfo files.

	"github.com/GengNSCUTer/local-life-service-platform-GO/common/journalrpc"
	"gorm.io/gorm"
)

const (
	maxDailyAttempts = 2000
	maxDailyJournals = 6000
)

var ErrDailyReportLimit = errors.New("daily report exceeds pilot limits")

type DailyTotal struct {
	Count       uint64 `json:"count"`
	AmountCents int64  `json:"amountCents"`
}

// PaidUnused and RefundPending are current Trade balances. Cash flows and
// redemptions cover only Date. A failed journal read invalidates all cash totals.
type DailyReport struct {
	ShopID        uint64            `json:"shopId"`
	Date          string            `json:"date"`
	Complete      bool              `json:"complete"`
	JournalStatus string            `json:"journalStatus"`
	Captured      *DailyTotal       `json:"captured"`
	Refunded      *DailyTotal       `json:"refunded"`
	NetCents      *int64            `json:"netCents"`
	Redeemed      DailyTotal        `json:"redeemed"`
	PaidUnused    DailyTotal        `json:"paidUnused"`
	RefundPending DailyTotal        `json:"refundPending"`
	Entries       []DailyEntry      `json:"entries"`
	Differences   []DailyDifference `json:"differences"`
}

type DailyEntry struct {
	OrderID     string     `json:"orderId"`
	PaymentID   string     `json:"paymentId"`
	Kind        string     `json:"kind"`
	JournalID   uint64     `json:"journalId,omitempty"`
	ReversalOf  uint64     `json:"reversalOf,omitempty"`
	ReceiptID   uint64     `json:"receiptId,omitempty"`
	AmountCents int64      `json:"amountCents"`
	AmountKnown bool       `json:"amountKnown"`
	OccurredAt  *time.Time `json:"occurredAt,omitempty"`
	RecordedAt  *time.Time `json:"recordedAt,omitempty"`
}

type DailyDifference struct {
	OrderID       string `json:"orderId"`
	PaymentID     string `json:"paymentId"`
	Kind          string `json:"kind"`
	JournalID     uint64 `json:"journalId,omitempty"`
	ExpectedCents *int64 `json:"expectedCents"`
	ActualCents   *int64 `json:"actualCents"`
}

type dailyWindow struct{ start, end time.Time }

func shanghaiDay(date string) (dailyWindow, error) {
	loc, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		return dailyWindow{}, err
	}
	start, err := time.ParseInLocation(time.DateOnly, date, loc)
	if err != nil || start.Year() < 1000 {
		return dailyWindow{}, ErrRedemptionInvalid
	}
	return dailyWindow{start.UTC(), start.AddDate(0, 0, 1).UTC()}, nil
}

func (d dailyWindow) contains(t time.Time) bool {
	return !t.Before(d.start) && t.Before(d.end)
}

// SetJournalReader is called during Trade startup, before serving requests.
func (s *Service) SetJournalReader(reader journalrpc.Reader) { s.journalReader = reader }

func dailyOwner(db *gorm.DB, actorID, shopID uint64) (uint64, error) {
	grant, err := authorizeMerchant(db, actorID, shopID, false)
	if err != nil {
		return 0, err
	}
	if grant.Role != "owner" {
		return 0, ErrRedemptionForbidden
	}
	return grant.ShopVersion, nil
}

func (s *Service) DailyReport(ctx context.Context, actorID, shopID uint64, date string) (DailyReport, error) {
	if !s.redemptionEnabled {
		return DailyReport{}, ErrRedemptionDisabled
	}
	if actorID == 0 {
		return DailyReport{}, ErrRedemptionForbidden
	}
	if shopID == 0 {
		return DailyReport{}, ErrRedemptionInvalid
	}
	day, err := shanghaiDay(date)
	if err != nil {
		return DailyReport{}, err
	}
	db := s.db.WithContext(ctx)
	version, err := dailyOwner(db, actorID, shopID)
	if err != nil {
		return DailyReport{}, err
	}
	attempts, err := dailyAttempts(db, shopID)
	if err != nil {
		return DailyReport{}, err
	}
	journals, available, err := readDailyJournals(ctx, s.journalReader, attempts)
	if err != nil {
		return DailyReport{}, err
	}
	report, err := reconcileDay(shopID, date, day, attempts, journals, available)
	if err != nil {
		return DailyReport{}, err
	}
	// No transaction or lock spans the RPC. A revoke and re-grant to the
	// same owner must also invalidate the in-flight report.
	current, err := dailyOwner(db, actorID, shopID)
	if err != nil {
		return DailyReport{}, err
	}
	if current != version {
		return DailyReport{}, ErrRedemptionForbidden
	}
	return report, nil
}

type dailyAttempt struct {
	OrderID, PaymentID, Status, Channel, Currency string
	Amount, ReceiptID                             uint64
	IsCurrent                                     bool
	OrderStatus, PaymentStatus, Entitlement       string
	UsedAt, RedeemedAt                            time.Time
}

// One non-locking statement gives Trade a consistent snapshot. A late
// capture can belong to any old attempt, even a failed or closed one.
func dailyAttempts(db *gorm.DB, shopID uint64) ([]dailyAttempt, error) {
	var attempts []dailyAttempt
	err := db.Raw(`SELECT p.order_id, p.payment_id, p.amount, p.status, p.channel, p.currency,
		o.current_payment_id=p.payment_id AS is_current, o.status AS order_status, o.payment_status,
		e.status AS entitlement, e.redeemed_at AS used_at, rr.id AS receipt_id, rr.redeemed_at
		FROM voucher_redemption_rules r
		JOIN seckill_orders o ON o.voucher_id=r.voucher_id
		JOIN trade_payment_attempts p ON p.order_id=o.id
		LEFT JOIN voucher_entitlements e ON e.order_id=o.id AND e.payment_id=p.payment_id
			AND e.voucher_id=r.voucher_id AND e.shop_id=r.shop_id AND e.user_id=o.user_id
		LEFT JOIN redemption_receipts rr ON rr.entitlement_id=e.id AND rr.shop_id=r.shop_id
		WHERE r.shop_id=? LIMIT ?`, shopID, maxDailyAttempts+1).Scan(&attempts).Error
	if err != nil {
		return nil, err
	}
	if len(attempts) > maxDailyAttempts {
		return nil, ErrDailyReportLimit
	}
	slices.SortFunc(attempts, func(a, b dailyAttempt) int { return cmp.Compare(a.PaymentID, b.PaymentID) })
	return attempts, nil
}

func dailyCents(value uint64) *int64 {
	if value == 0 || value > math.MaxInt64 {
		return nil
	}
	return new(int64(value))
}

func (r *DailyReport) difference(a dailyAttempt, kind string, id uint64, actual *int64) {
	r.Differences = append(r.Differences, DailyDifference{
		OrderID: a.OrderID, PaymentID: a.PaymentID, Kind: kind, JournalID: id, ExpectedCents: dailyCents(a.Amount), ActualCents: actual,
	})
}

func (r *DailyReport) add(total *DailyTotal, entry DailyEntry, amount *int64) error {
	if amount != nil {
		entry.AmountKnown = true
		entry.AmountCents = *amount
		if total != nil {
			if total.AmountCents > math.MaxInt64-*amount {
				return ErrDailyReportLimit
			}
			total.Count++
			total.AmountCents += *amount
		}
	}
	r.Entries = append(r.Entries, entry)
	return nil
}

func (r *DailyReport) tradeEntry(day dailyWindow, a dailyAttempt) error {
	amount := dailyCents(a.Amount)
	if amount == nil {
		r.difference(a, "amount_unknown", 0, nil)
	}
	paid := a.Status == "captured"
	validPaid := a.IsCurrent && a.OrderStatus == statusConfirmed && a.PaymentStatus == paymentPaid
	used := a.ReceiptID != 0
	if paid != validPaid || (paid && a.Entitlement != "available" && a.Entitlement != "redeemed") ||
		(used != (a.Entitlement == "redeemed")) || (used && !a.RedeemedAt.Equal(a.UsedAt)) ||
		(!paid && (used || a.Entitlement == "available")) {
		r.difference(a, "trade_mismatch", 0, nil)
	}
	entry := DailyEntry{OrderID: a.OrderID, PaymentID: a.PaymentID}
	switch {
	case used && day.contains(a.RedeemedAt):
		entry.Kind, entry.ReceiptID, entry.OccurredAt = "redeemed", a.ReceiptID, new(a.RedeemedAt.UTC())
		return r.add(&r.Redeemed, entry, amount)
	case validPaid && paid && !used && a.Entitlement == "available":
		entry.Kind = "paid_unused"
		return r.add(&r.PaidUnused, entry, amount)
	case a.Status == paymentRefunding:
		entry.Kind = "refund_pending"
		return r.add(&r.RefundPending, entry, amount)
	}
	return nil
}

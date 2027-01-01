package seckill

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/growth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/paymentsaga"
	"gorm.io/gorm"
)

type ShopDashboard struct {
	ShopID           uint64             `json:"shopId"`
	Date             string             `json:"date"`
	Cutoff           time.Time          `json:"cutoff"`
	Simulated        bool               `json:"simulated"`
	POSAvailable     bool               `json:"posAvailable"`
	Interviewed      bool               `json:"interviewed"`
	ObservedExposure growth.Metric      `json:"observedExposure"`
	Occurred         growth.Funnel      `json:"occurred"`
	Cohort           growth.Funnel      `json:"cohort"`
	Reviews          ReviewSummary      `json:"reviews"`
	Differences      []GrowthDifference `json:"differences"`

	// A live dashboard may report a matching provisional count. Only a
	// post-close seal from this same snapshot qualifies for the assistant.
	exposureSealedAfterClose bool
}

type GrowthDifference struct {
	OrderRef      string `json:"orderRef,omitempty"`
	Kind          string `json:"kind"`
	ExpectedCents *int64 `json:"expectedCents"`
	ActualCents   *int64 `json:"actualCents"`
}

type growthOrder struct {
	ID, Status, Reason, PaymentStatus, CurrentPaymentID string
	IssuedAt, RedeemedAt, CancelledAt                   time.Time
	UserID                                              uint64
	CreatedAt, ClaimedAt, ReversedAt                    time.Time
	ConfirmationEvidence                                bool
}

type growthSnapshot struct {
	cutoff           time.Time
	orders           []growthOrder
	attempts         []dailyAttempt
	inbox            map[string]string
	reviews          ReviewSummary
	exposures        growth.Metric
	expected         *uint64
	exposureSealedAt time.Time
}

// Read all Trade evidence from one snapshot, then release the connection
// before calling Payment. Never write a derived total back over these facts.
func readGrowthSnapshot(tx *gorm.DB, shopID uint64) (growthSnapshot, error) {
	var snap growthSnapshot
	if err := tx.Raw("SELECT UTC_TIMESTAMP(3) FROM merchant_shops WHERE shop_id=?", shopID).Row().Scan(&snap.cutoff); err != nil {
		return snap, err
	}
	var err error
	snap.reviews, err = shopReviews(tx, shopID)
	if err != nil {
		return snap, err
	}
	snap.attempts, err = dailyAttempts(tx, shopID)
	if err != nil {
		return snap, err
	}

	// A cancellation can be a rejected reservation, without any confirmation.
	// A payment deadline or stock bucket can only be set by order persistence.
	err = tx.Raw(`SELECT o.id,o.status,o.payment_status,o.current_payment_id,o.created_at,o.user_id,s.reason,g.occurred_at AS claimed_at,
		e.issued_at,rr.redeemed_at,o.cancelled_at,
		o.payment_due_at IS NOT NULL OR o.stock_bucket IS NOT NULL AS confirmation_evidence,
		x.created_at AS reversed_at
		FROM voucher_redemption_rules r JOIN seckill_orders o ON o.voucher_id=r.voucher_id
		LEFT JOIN seckill_order_resolutions s ON s.order_id=o.id
		LEFT JOIN growth_events g ON g.order_id=o.id AND g.shop_id=r.shop_id AND g.voucher_id=r.voucher_id
			AND g.user_id=o.user_id AND g.source='claimed'
		LEFT JOIN voucher_entitlements e ON e.order_id=o.id AND e.shop_id=r.shop_id AND e.user_id=o.user_id AND e.voucher_id=r.voucher_id
		LEFT JOIN redemption_receipts rr ON rr.entitlement_id=e.id AND rr.shop_id=r.shop_id
		LEFT JOIN redemption_after_sales x ON x.entitlement_id=e.id AND x.kind='reversed' AND x.shop_id=r.shop_id
		WHERE r.shop_id=? ORDER BY o.id LIMIT ?`, shopID, maxDailyAttempts+1).Scan(&snap.orders).Error
	if err != nil {
		return snap, err
	}
	if len(snap.orders) > maxDailyAttempts {
		return snap, ErrDailyReportLimit
	}

	snap.inbox = make(map[string]string)
	if len(snap.attempts) > 0 {
		ids := make([]string, 0, len(snap.attempts)*2)
		for _, a := range snap.attempts {
			ids = append(ids, paymentsaga.Capture+":"+a.PaymentID, paymentsaga.Refunded+":"+a.PaymentID)
		}
		var rows []struct{ EventID, OrderID, State string }
		err = tx.Raw(`SELECT event_id,order_id,state FROM payment_event_inbox
			WHERE event_id IN ? AND topic IN ?`, ids, []string{paymentsaga.Results, paymentsaga.ResultsV2}).Scan(&rows).Error
		if err != nil {
			return snap, err
		}
		for _, r := range rows {
			snap.inbox[r.EventID] = r.OrderID + ":" + r.State
		}
	}
	return snap, nil
}

// The caller copies the common snapshot once per requested day. Never reuse
// the previous date's exposure count or seal when the next seal is missing.
func (snap growthSnapshot) withExposure(tx *gorm.DB, shopID uint64, date string, day dailyWindow) (growthSnapshot, error) {
	// Source / event digest already guarantees one persisted row per view.
	// Count in MySQL so traffic volume cannot disable the rest of the report.
	err := tx.Raw(`SELECT COUNT(*),COUNT(DISTINCT user_id) FROM growth_events
		WHERE shop_id=? AND source='exposure' AND occurred_at>=? AND occurred_at<? AND occurred_at<=?`,
		shopID, day.start, day.end, snap.cutoff).Row().Scan(&snap.exposures.Count, &snap.exposures.Users)
	if err != nil {
		return snap, err
	}
	var expected uint64
	err = tx.Raw("SELECT expected_count,sealed_at FROM growth_exposure_coverage WHERE shop_id=? AND business_date=? AND sealed_at<=?",
		shopID, date, snap.cutoff).Row().Scan(&expected, &snap.exposureSealedAt)
	if err == nil {
		snap.expected = &expected
	} else if !errors.Is(err, sql.ErrNoRows) {
		return snap, err
	}
	return snap, nil
}

func (s *Service) GetShopDashboard(ctx context.Context, actorID, shopID uint64, date string) (ShopDashboard, error) {
	if !s.growthEnabled {
		return ShopDashboard{}, ErrRedemptionDisabled
	}
	if actorID == 0 {
		return ShopDashboard{}, ErrRedemptionForbidden
	}
	if shopID == 0 {
		return ShopDashboard{}, ErrRedemptionInvalid
	}
	day, err := shanghaiDay(date)
	if err != nil {
		return ShopDashboard{}, err
	}
	db := s.db.WithContext(ctx)
	version, err := dailyOwner(db, actorID, shopID)
	if err != nil {
		return ShopDashboard{}, err
	}
	var snap growthSnapshot
	err = db.Transaction(func(tx *gorm.DB) error {
		base, err := readGrowthSnapshot(tx, shopID)
		if err != nil {
			return err
		}
		snap, err = base.withExposure(tx, shopID, date, day)
		return err
	}, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return ShopDashboard{}, err
	}
	journals, available, err := readDailyJournals(ctx, s.journalReader, snap.attempts)
	if err != nil {
		return ShopDashboard{}, err
	}
	out, err := snap.dashboard(shopID, date, day, journals, available)
	if err != nil {
		return ShopDashboard{}, err
	}
	current, err := dailyOwner(db, actorID, shopID)
	if err != nil {
		return ShopDashboard{}, err
	}
	if current != version {
		return ShopDashboard{}, ErrRedemptionForbidden
	}
	return out, nil
}

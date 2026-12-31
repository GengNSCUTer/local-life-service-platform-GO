package growth

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"regexp"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

var (
	ErrQuotaExhausted = errors.New("growth offer quota exhausted")
	offerPattern      = regexp.MustCompile(`^[A-Z2-7]{26}$`)
)

// The user comes from the authenticated session. Neither the original price
// nor any discount is an input to Claim.
type ClaimRequest struct {
	ExperimentID uint64 `json:"experimentId"`
	VoucherID    uint64 `json:"voucherId"`
	RuleVersion  uint64 `json:"ruleVersion"`
}

type Offer struct {
	OfferID       string    `json:"offerId"`
	ExperimentID  uint64    `json:"experimentId"`
	VoucherID     uint64    `json:"voucherId"`
	RuleVersion   uint64    `json:"ruleVersion"`
	OriginalCents uint64    `json:"originalCents"`
	DiscountCents uint64    `json:"discountCents"`
	PayableCents  uint64    `json:"payableCents"`
	ExpiresAt     time.Time `json:"expiresAt"`
}

// Claim debits once per assignment. A failed or ambiguous commit returns no
// credential. A retry during the claim window reads the committed result.
func Claim(ctx context.Context, db *gorm.DB, userID uint64, req ClaimRequest) (Offer, error) {
	if db == nil || userID == 0 || req.ExperimentID == 0 || req.VoucherID == 0 || req.RuleVersion == 0 {
		return Offer{}, ErrIneligible
	}
	var out Offer
	err := db.Session(&gorm.Session{Context: ctx, Logger: logger.Discard}).Transaction(func(tx *gorm.DB) error {
		var err error
		out, err = claimTx(tx, userID, req)
		return err
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return Offer{}, err
	}
	return out, nil
}

// Lock the individual assignment, not the entire experiment, for retries.
// Recheck the frozen segment at publication, never against post-treatment
// receipts. The same merchant grant must remain active through commit.
func lockAssignment(tx *gorm.DB, userID uint64, req ClaimRequest) (ExperimentSpec, error) {
	s := ExperimentSpec{ExperimentID: req.ExperimentID, VoucherID: req.VoucherID, RuleVersion: req.RuleVersion}
	var published time.Time
	var last *time.Time
	err := tx.Raw(`SELECT e.shop_id,e.published_at,e.starts_at,e.claim_until,e.observe_until,
		r.original_cents,r.segment,a.last_redeemed_at
		FROM growth_experiments e
		JOIN merchant_shops m ON m.shop_id=e.shop_id AND m.owner_id=e.actor_id AND m.version=e.owner_version AND m.active
		JOIN growth_rules r ON r.experiment_id=e.id AND r.rule_version=e.rule_version
		JOIN growth_assignments a ON a.experiment_id=e.id AND a.rule_version=e.rule_version AND a.arm='treatment'
		WHERE e.id=? AND e.voucher_id=? AND e.rule_version=? AND a.user_id=?
		  AND r.discount_cents=500 AND r.quota_count=60 AND r.budget_cents=30000
		FOR UPDATE OF a FOR SHARE OF m`, req.ExperimentID, req.VoucherID, req.RuleVersion, userID).
		Row().Scan(&s.ShopID, &published, &s.StartsAt, &s.ClaimUntil, &s.ObserveUntil, &s.OriginalCents, &s.Segment, &last)
	if errors.Is(err, sql.ErrNoRows) {
		return s, ErrIneligible
	}
	if err != nil {
		return s, err
	}
	if s.OriginalCents <= DiscountCents || !s.Segment.eligible(published, last) ||
		assignedArm(s.ShopID, s.ExperimentID, userID) != Treatment {
		return s, ErrIneligible
	}
	return s, nil
}

func (s ExperimentSpec) open(now time.Time) bool {
	return !now.Before(s.StartsAt) && now.Before(s.ClaimUntil)
}

// A non-bucketed confirmation takes this row exclusively before writing
// the order and binding an offer. Never hold an assignment or an offer
// while waiting for this activity or an uncommitted buyer claim.
func lockOfferActivity(tx *gorm.DB, voucherID uint64) error {
	var id uint64
	err := tx.Raw("SELECT id FROM seckill_activities WHERE id=? FOR SHARE", voucherID).Row().Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrIneligible
	}
	return err
}

func claimTx(tx *gorm.DB, userID uint64, req ClaimRequest) (Offer, error) {
	if err := lockOfferActivity(tx, req.VoucherID); err != nil {
		return Offer{}, err
	}
	var orderID string
	err := tx.Raw("SELECT order_id FROM seckill_order_claims WHERE voucher_id=? AND user_id=? FOR SHARE", req.VoucherID, userID).Row().Scan(&orderID)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return Offer{}, err
	}
	alreadyPurchased := err == nil
	s, err := lockAssignment(tx, userID, req)
	if err != nil {
		return Offer{}, err
	}
	sale, err := lockSale(tx, s)
	if err != nil {
		return Offer{}, err
	}
	now, err := tradeNow(tx)
	if err != nil {
		return Offer{}, err
	}
	if !s.open(now) {
		return Offer{}, ErrIneligible
	}
	out := Offer{ExperimentID: s.ExperimentID, VoucherID: s.VoucherID, RuleVersion: s.RuleVersion,
		OriginalCents: s.OriginalCents, DiscountCents: DiscountCents, PayableCents: s.OriginalCents - DiscountCents, ExpiresAt: s.ClaimUntil}
	// A later purchase, stockout or full budget must not hide this receipt.
	var version, amount uint64
	var claimed time.Time
	err = tx.Raw(`SELECT offer_id,rule_version,discount_cents,claimed_at FROM growth_offers
		WHERE experiment_id=? AND user_id=?`, s.ExperimentID, userID).Row().Scan(&out.OfferID, &version, &amount, &claimed)
	if err == nil {
		if !offerPattern.MatchString(out.OfferID) || version != s.RuleVersion || amount != DiscountCents || !s.open(claimed) || claimed.After(now) {
			return Offer{}, ErrIneligible
		}
		return out, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return Offer{}, err
	}
	if alreadyPurchased {
		return Offer{}, ErrIneligible
	}
	if err := sale.requireStock(tx, s.VoucherID); err != nil {
		return Offer{}, err
	}

	debit := tx.Exec(`UPDATE growth_experiments SET reserved_count=reserved_count+1,reserved_cents=reserved_cents+?
		WHERE id=? AND voucher_id=? AND rule_version=? AND reserved_count<? AND reserved_cents<=?`,
		DiscountCents, s.ExperimentID, s.VoucherID, s.RuleVersion, QuotaCount, BudgetCents-DiscountCents)
	if debit.Error != nil {
		return Offer{}, debit.Error
	}
	// UTC_TIMESTAMP in the UPDATE would be evaluated before a lock wait.
	now, err = tradeNow(tx)
	if err != nil {
		return Offer{}, err
	}
	if !s.open(now) {
		return Offer{}, ErrIneligible
	}
	if debit.RowsAffected != 1 {
		return Offer{}, ErrQuotaExhausted
	}
	out.OfferID = rand.Text()
	err = tx.Exec(`INSERT INTO growth_offers (offer_id,experiment_id,user_id,rule_version,discount_cents,claimed_at)
		VALUES (?,?,?,?,?,?)`, out.OfferID, s.ExperimentID, userID, s.RuleVersion, DiscountCents, now).Error
	if err != nil {
		return Offer{}, err
	}
	return out, nil
}

package growth

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// Only the public rules can leave the Trade policy reader. The identity,
// price, experiment design and candidate population are server-owned.
type campaignPolicy struct {
	Rules                                 CampaignRules
	OriginalCents                         uint64
	HistoricalVariance, MinimumDifference float64
	ValidFrom                             time.Time
	Active                                bool
}

func ReadCampaignRules(ctx context.Context, db *gorm.DB, actorID, shopID, experimentID uint64) (CampaignRules, error) {
	if db == nil || shopID == 0 || experimentID == 0 {
		return CampaignRules{}, ErrInvalidExperiment
	}
	var p campaignPolicy
	err := db.Session(&gorm.Session{Context: ctx, Logger: logger.Discard}).Transaction(func(tx *gorm.DB) error {
		var err error
		p, err = readCampaignPolicy(tx, actorID, shopID, experimentID)
		return err
	})
	if err != nil {
		return CampaignRules{}, err
	}
	return p.Rules, nil
}

func readCampaignPolicy(tx *gorm.DB, actorID, shopID, experimentID uint64) (campaignPolicy, error) {
	if _, err := campaignOwner(tx, actorID, shopID, false); err != nil {
		return campaignPolicy{}, err
	}
	p, err := lockPolicy(tx, shopID, experimentID, false)
	if err != nil {
		return campaignPolicy{}, err
	}
	return p, p.available(tx, p.Rules.StartsAt)
}

// CheckCampaignSale checks the target voucher using the same current Trade
// reads as Assign. It does not reserve stock or infer availability from the
// previous experiment. Authorization failures must never become stock hints.
func CheckCampaignSale(ctx context.Context, db *gorm.DB, actorID uint64, rules CampaignRules) (bool, error) {
	if db == nil || !rules.valid() {
		return false, ErrInvalidExperiment
	}
	available := false
	err := db.Session(&gorm.Session{Context: ctx, Logger: logger.Discard}).Transaction(func(tx *gorm.DB) error {
		p, err := readCampaignPolicy(tx, actorID, rules.ShopID, rules.ExperimentID)
		if err != nil {
			return err
		}
		if p.Rules != rules {
			return ErrConflict
		}
		sale, err := lockSale(tx, ExperimentSpec{ShopID: rules.ShopID, VoucherID: rules.VoucherID, OriginalCents: p.OriginalCents,
			StartsAt: rules.StartsAt, ClaimUntil: rules.ClaimUntil, ObserveUntil: rules.ObserveUntil})
		if err == nil {
			err = sale.requireStock(tx, rules.VoucherID)
		}
		if errors.Is(err, ErrIneligible) {
			return nil
		}
		available = err == nil
		return err
	})
	return available && err == nil, err
}

func campaignLock(write bool) string {
	if write {
		return " FOR UPDATE"
	}
	return " FOR SHARE"
}

func campaignOwner(tx *gorm.DB, actorID, shopID uint64, write bool) (uint64, error) {
	if actorID == 0 {
		return 0, ErrIneligible
	}
	var version uint64
	err := tx.Raw(`SELECT version FROM merchant_shops WHERE shop_id=? AND owner_id=? AND active`+campaignLock(write),
		shopID, actorID).Row().Scan(&version)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, ErrIneligible
	}
	return version, err
}

func lockPolicy(tx *gorm.DB, shopID, experimentID uint64, write bool) (campaignPolicy, error) {
	var p campaignPolicy
	r := &p.Rules
	r.ShopID, r.ExperimentID = shopID, experimentID
	err := tx.Raw(`SELECT voucher_id,rule_version,segment,starts_at,claim_until,observe_until,
		budget_cents,discount_cents,quota_count,expires_at,DATE_FORMAT(dashboard_date,'%Y-%m-%d'),reference_experiment_id,
		original_cents,historical_variance,minimum_difference,valid_from,active
		FROM growth_campaign_policies WHERE experiment_id=? AND shop_id=?`+campaignLock(write),
		experimentID, shopID).Row().Scan(&r.VoucherID, &r.RuleVersion, &r.Segment, &r.StartsAt, &r.ClaimUntil, &r.ObserveUntil,
		&r.BudgetCents, &r.DiscountCents, &r.QuotaCount, &r.ExpiresAt, &r.Date, &r.ReferenceExperimentID,
		&p.OriginalCents, &p.HistoricalVariance, &p.MinimumDifference, &p.ValidFrom, &p.Active)
	if errors.Is(err, sql.ErrNoRows) {
		return campaignPolicy{}, ErrIneligible
	}
	return p, err
}

func (p campaignPolicy) available(tx *gorm.DB, startsAt time.Time) error {
	r := p.Rules
	if !p.Active {
		return ErrIneligible
	}
	if !r.valid() || !campaignTime(p.ValidFrom) || !p.ValidFrom.Before(r.ExpiresAt) ||
		p.OriginalCents <= DiscountCents || p.OriginalCents > math.MaxInt64 {
		return ErrInvalidExperiment
	}
	if _, err := MinPerArm(p.HistoricalVariance, p.MinimumDifference); err != nil {
		return err
	}
	if r.ReferenceExperimentID != 0 {
		var id uint64
		err := tx.Raw("SELECT id FROM growth_experiments WHERE id=? AND shop_id=? FOR SHARE",
			r.ReferenceExperimentID, r.ShopID).Row().Scan(&id)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrIneligible
		}
		if err != nil {
			return err
		}
	}
	now, err := tradeNow(tx)
	if err != nil {
		return err
	}
	if now.Before(p.ValidFrom) {
		return ErrIneligible
	}
	if !now.Before(r.ExpiresAt) || !now.Before(startsAt) {
		return ErrApprovalExpired
	}
	return nil
}

// The exclusive policy lock also blocks FK checks for new rows. Lock every
// existing candidate in PK order so removals cannot race the approval hash.
func campaignCandidates(tx *gorm.DB, experimentID uint64) ([]uint64, error) {
	var ids []uint64
	err := tx.Raw(`SELECT user_id FROM growth_campaign_candidates WHERE experiment_id=?
		ORDER BY user_id LIMIT ? FOR SHARE`, experimentID, maxBootstrapUsers+1).Scan(&ids).Error
	if err != nil {
		return nil, err
	}
	if len(ids) == 0 || ids[0] == 0 {
		return nil, ErrIneligible
	}
	if len(ids) > maxBootstrapUsers {
		return nil, ErrReportLimit
	}
	return ids, nil
}

func (p campaignPolicy) spec(form CampaignForm, requestID string, ownerVersion uint64) ExperimentSpec {
	return ExperimentSpec{ExperimentID: form.ExperimentID, ShopID: form.ShopID, VoucherID: form.VoucherID,
		RuleVersion: form.RuleVersion, OwnerVersion: ownerVersion, RequestID: requestID, OriginalCents: p.OriginalCents,
		Segment: form.Segment, StartsAt: form.StartsAt, ClaimUntil: form.ClaimUntil, ObserveUntil: form.ObserveUntil,
		HistoricalVariance: p.HistoricalVariance, MinimumDifference: p.MinimumDifference}
}

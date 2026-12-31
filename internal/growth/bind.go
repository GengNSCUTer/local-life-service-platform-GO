package growth

import (
	"database/sql"
	"errors"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// ValidOffer checks only the wire format. Authorization requires Trade locks.
func ValidOffer(id string, version uint64) bool {
	return version != 0 && offerPattern.MatchString(id)
}

// CheckOfferTx holds the offer, assignment, merchant grant and sale controls
// until the caller has either finished reserving in Redis or committed SQL.
func CheckOfferTx(tx *gorm.DB, voucherID, userID uint64, id string, version uint64) (time.Time, error) {
	s, err := checkOffer(tx, voucherID, userID, id, version)
	return s.ClaimUntil, err
}

func checkOffer(tx *gorm.DB, voucherID, userID uint64, id string, version uint64) (ExperimentSpec, error) {
	if !ValidOffer(id, version) || voucherID == 0 || userID == 0 {
		return ExperimentSpec{}, ErrIneligible
	}
	tx = tx.Session(&gorm.Session{Logger: logger.Discard})
	if err := lockOfferActivity(tx, voucherID); err != nil {
		return ExperimentSpec{}, err
	}
	// Discover the experiment without taking the offer lock. Claim and
	// binding both lock the assignment first. Recheck all fields below.
	req := ClaimRequest{VoucherID: voucherID, RuleVersion: version}
	err := tx.Raw(`SELECT experiment_id FROM growth_offers
		WHERE offer_id=? AND user_id=? AND rule_version=?`,
		id, userID, version).Row().Scan(&req.ExperimentID)
	if errors.Is(err, sql.ErrNoRows) {
		return ExperimentSpec{}, ErrIneligible
	}
	if err != nil {
		return ExperimentSpec{}, err
	}
	s, err := lockAssignment(tx, userID, req)
	if err != nil {
		return ExperimentSpec{}, err
	}
	var claimed time.Time
	err = tx.Raw(`SELECT claimed_at FROM growth_offers
		WHERE offer_id=? AND experiment_id=? AND user_id=? AND rule_version=? AND discount_cents=500 FOR UPDATE`,
		id, req.ExperimentID, userID, version).Row().Scan(&claimed)
	if errors.Is(err, sql.ErrNoRows) {
		return ExperimentSpec{}, ErrIneligible
	}
	if err != nil {
		return ExperimentSpec{}, err
	}
	if _, err := lockSale(tx, s); err != nil {
		return ExperimentSpec{}, err
	}
	var used string
	err = tx.Raw("SELECT order_id FROM growth_order_bindings WHERE offer_id=? FOR SHARE", id).Row().Scan(&used)
	if err == nil {
		return ExperimentSpec{}, ErrConflict
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return ExperimentSpec{}, err
	}
	now, err := tradeNow(tx)
	if err != nil {
		return ExperimentSpec{}, err
	}
	if !s.open(now) || !s.open(claimed) || claimed.After(now) {
		return ExperimentSpec{}, ErrIneligible
	}
	return s, nil
}

// BindOfferTx runs after inserting the confirmed pilot order and decrementing
// stock, in that same transaction. The caller must roll back on any error.
// An explicit offer can never fall through to the full-price branch.
func BindOfferTx(tx *gorm.DB, orderID string, voucherID, userID uint64, id string, version uint64) error {
	if _, ok := tx.Statement.ConnPool.(gorm.TxCommitter); !ok {
		return ErrConflict
	}
	tx = tx.Session(&gorm.Session{Logger: logger.Discard})
	var original, discount uint64
	if id != "" || version != 0 {
		s, err := checkOffer(tx, voucherID, userID, id, version)
		if err != nil {
			return err
		}
		original, discount = s.OriginalCents, DiscountCents
		bind := tx.Exec(`INSERT INTO growth_order_bindings (order_id,offer_id,bound_at)
			SELECT ?,?,UTC_TIMESTAMP(3) WHERE UTC_TIMESTAMP(3)<?`, orderID, id, s.ClaimUntil)
		if bind.Error != nil {
			return bind.Error
		}
		if bind.RowsAffected != 1 {
			return ErrIneligible
		}
	} else {
		// A pause after admission must not discard an accepted plain order.
		err := tx.Raw(`SELECT v.pay_value FROM tb_voucher v
			JOIN voucher_redemption_rules r ON r.voucher_id=v.id AND r.shop_id=v.shop_id
			WHERE v.id=? AND v.type=1 AND v.pay_value>0 FOR SHARE`, voucherID).Row().Scan(&original)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrIneligible
		}
		if err != nil {
			return err
		}
	}
	result := tx.Exec(`UPDATE seckill_orders SET original_cents=?,payable_cents=?
		WHERE id=? AND voucher_id=? AND user_id=? AND status='confirmed'
		AND original_cents IS NULL AND payable_cents IS NULL`, original, original-discount, orderID, voucherID, userID)
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected != 1 {
		return ErrConflict
	}
	return nil
}

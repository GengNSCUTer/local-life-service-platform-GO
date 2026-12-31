package seckill

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// EnableGrowth is called only at split Trade startup after EnableRedemption.
func (s *Service) EnableGrowth(ctx context.Context) error {
	if !s.redemptionEnabled {
		return errors.New("TRADE_GROWTH_ENABLED requires TRADE_REDEMPTION_ENABLED")
	}
	for _, query := range []string{
		"SELECT entitlement_id,shop_id,user_id,request_hash,stars,comment,created_at FROM voucher_reviews LIMIT 0",
		"SELECT shop_id,actor_id,active,version FROM growth_operators LIMIT 0",
		"SELECT entitlement_id,shop_id,kind,version,actor_id,operator_version,request_hash,created_at FROM redemption_after_sales LIMIT 0",
		"SELECT shop_id,business_date,expected_count,sealed_at FROM growth_exposure_coverage LIMIT 0",
		"SELECT source,event_hash,shop_id,voucher_id,user_id,order_id,occurred_at FROM growth_events LIMIT 0",
	} {
		rows, err := s.db.WithContext(ctx).Raw(query).Rows()
		if err != nil {
			return fmt.Errorf("TRADE_GROWTH_ENABLED requires Trade migration 034: %w", err)
		}
		if err := rows.Close(); err != nil {
			return err
		}
	}
	for i := range s.inventoryLayouts {
		s.inventoryLayouts[i].Store(nil)
	}
	s.growthEnabled = true
	return nil
}

type Review struct {
	OrderID   string    `json:"orderId"`
	Stars     int       `json:"stars"`
	Comment   string    `json:"comment"`
	CreatedAt time.Time `json:"createdAt"`
}

func ValidReview(stars int, comment, requestID string) bool {
	return stars >= 1 && stars <= 5 && validRedemptionRequestID(requestID) &&
		utf8.ValidString(comment) && utf8.RuneCountInString(comment) <= 200 && strings.IndexFunc(comment, unicode.IsControl) < 0
}

// As with redemption, lock the order before the entitlement. The immutable
// receipt and captured attempt must agree with this buyer, shop and use time.
func lockReviewedOrder(tx *gorm.DB, orderID string, buyerID, shopID uint64) (entitlement, error) {
	order, err := lockPaymentOrder(tx, orderID)
	if errors.Is(err, ErrOrderNotFound) || (err == nil && buyerID != 0 && order.UserID != buyerID) {
		return entitlement{}, ErrRedemptionNotFound
	}
	if err != nil {
		return entitlement{}, err
	}
	e, err := lockEntitlement(tx, orderID)
	if errors.Is(err, ErrRedemptionNotFound) {
		return entitlement{}, ErrRedemptionConflict
	}
	if err != nil {
		return entitlement{}, err
	}
	if shopID != 0 && shopID != e.ShopID {
		return entitlement{}, ErrRedemptionNotFound
	}
	if !e.matchesPaidOrder(order) || e.Status != "redeemed" {
		return entitlement{}, ErrRedemptionConflict
	}
	var valid bool
	err = tx.Raw(`SELECT EXISTS (SELECT 1 FROM voucher_entitlements e
		JOIN redemption_receipts r ON r.entitlement_id=e.id AND r.shop_id=e.shop_id AND r.redeemed_at=e.redeemed_at
		JOIN trade_payment_attempts p ON p.order_id=e.order_id AND p.payment_id=e.payment_id
		WHERE e.id=? AND p.status='captured' AND p.amount>0 AND p.channel='simulated'
			AND e.redeemed_at>=e.valid_from AND e.redeemed_at<e.valid_until)`, e.ID).Row().Scan(&valid)
	if err != nil {
		return entitlement{}, err
	}
	if !valid {
		return entitlement{}, ErrRedemptionConflict
	}
	return e, nil
}

func (s *Service) CreateReview(ctx context.Context, orderID string, buyerID uint64, stars int, comment, requestID string) (Review, error) {
	if !s.growthEnabled {
		return Review{}, ErrRedemptionDisabled
	}
	if buyerID == 0 {
		return Review{}, ErrRedemptionForbidden
	}
	if !ValidOrderID(orderID) || !ValidReview(stars, comment, requestID) {
		return Review{}, ErrRedemptionInvalid
	}
	key := sha256.Sum256([]byte(requestID))
	var out Review
	err := s.redemptionTransaction(ctx, func(tx *gorm.DB) error {
		tx = tx.Session(&gorm.Session{Logger: logger.Discard})
		e, err := lockReviewedOrder(tx, orderID, buyerID, 0)
		if err != nil {
			return err
		}
		var same bool
		out = Review{OrderID: orderID}
		err = tx.Raw(`SELECT entitlement_id=? AND user_id=? AND request_hash=?, stars,comment,created_at
			FROM voucher_reviews WHERE entitlement_id=? OR (user_id=? AND request_hash=?) LIMIT 1`,
			e.ID, buyerID, key[:], e.ID, buyerID, key[:]).Row().Scan(&same, &out.Stars, &out.Comment, &out.CreatedAt)
		if err == nil {
			if !same || out.Stars != stars || out.Comment != comment {
				return ErrRedemptionConflict
			}
			return nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		var reversed bool
		if err := tx.Raw("SELECT EXISTS (SELECT 1 FROM redemption_after_sales WHERE entitlement_id=? AND kind='reversed')", e.ID).Row().Scan(&reversed); err != nil {
			return err
		}
		if reversed {
			return ErrRedemptionConflict
		}
		out = Review{OrderID: orderID, Stars: stars, Comment: comment, CreatedAt: time.Now().UTC().Truncate(time.Millisecond)}
		return tx.Exec(`INSERT INTO voucher_reviews (entitlement_id,shop_id,user_id,request_hash,stars,comment,created_at)
			VALUES (?,?,?,?,?,?,?)`, e.ID, e.ShopID, buyerID, key[:], stars, comment, out.CreatedAt).Error
	})
	if err != nil {
		return Review{}, err
	}
	return out, nil
}

// RecordAfterSale is an internal use case only. Version starts at one per
// entitlement. A reversal is final, and can also be the first recorded fact.
func (s *Service) RecordAfterSale(ctx context.Context, actorID, shopID uint64, orderID, requestID string, version uint64, kind string) error {
	if !s.growthEnabled {
		return ErrRedemptionDisabled
	}
	if actorID == 0 {
		return ErrRedemptionForbidden
	}
	if shopID == 0 || !ValidOrderID(orderID) || !validRedemptionRequestID(requestID) || version == 0 || (kind != "after_sale" && kind != "reversed") {
		return ErrRedemptionInvalid
	}
	key := sha256.Sum256([]byte(requestID))
	return s.redemptionTransaction(ctx, func(tx *gorm.DB) error {
		tx = tx.Session(&gorm.Session{Logger: logger.Discard})
		var grant uint64
		err := tx.Raw("SELECT version FROM growth_operators WHERE shop_id=? AND actor_id=? AND active FOR SHARE", shopID, actorID).Row().Scan(&grant)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrRedemptionForbidden
		}
		if err != nil {
			return err
		}
		e, err := lockReviewedOrder(tx, orderID, 0, shopID)
		if err != nil {
			return err
		}
		var same bool
		err = tx.Raw(`SELECT entitlement_id=? AND kind=? AND version=? FROM redemption_after_sales
			WHERE actor_id=? AND request_hash=?`, e.ID, kind, version, actorID, key[:]).Row().Scan(&same)
		if err == nil {
			if !same {
				return ErrRedemptionConflict
			}
			return nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		var next uint64
		var reversed bool
		if err := tx.Raw(`SELECT COUNT(*)+1, COUNT(CASE WHEN kind='reversed' THEN 1 END)>0
			FROM redemption_after_sales WHERE entitlement_id=?`, e.ID).Row().Scan(&next, &reversed); err != nil {
			return err
		}
		if reversed || version != next || (next > 1 && kind != "reversed") {
			return ErrRedemptionConflict
		}
		return tx.Exec(`INSERT INTO redemption_after_sales
			(entitlement_id,shop_id,kind,version,actor_id,operator_version,request_hash)
			VALUES (?,?,?,?,?,?,?)`, e.ID, shopID, kind, version, actorID, grant, key[:]).Error
	})
}

// Stars counts valid reviews from one to five. An after-sale report does
// not invalidate a rating. A later reversal can overlap the AfterSale count.
type ReviewSummary struct {
	Total     uint64    `json:"total"`
	Stars     [5]uint64 `json:"stars"`
	AfterSale uint64    `json:"afterSale"`
	Reversed  uint64    `json:"reversed"`
	Valid     uint64    `json:"valid"`
	Average   *float64  `json:"average"`
}

func (s *Service) ReviewSummary(ctx context.Context, actorID, shopID uint64) (ReviewSummary, error) {
	if !s.growthEnabled {
		return ReviewSummary{}, ErrRedemptionDisabled
	}
	if actorID == 0 {
		return ReviewSummary{}, ErrRedemptionForbidden
	}
	if shopID == 0 {
		return ReviewSummary{}, ErrRedemptionInvalid
	}
	db := s.db.WithContext(ctx)
	version, err := dailyOwner(db, actorID, shopID)
	if err != nil {
		return ReviewSummary{}, err
	}
	out, err := shopReviews(db, shopID)
	if err != nil {
		return ReviewSummary{}, err
	}
	current, err := dailyOwner(db, actorID, shopID)
	if err != nil {
		return ReviewSummary{}, err
	}
	if version != current {
		return ReviewSummary{}, ErrRedemptionForbidden
	}
	return out, nil
}

func shopReviews(db *gorm.DB, shopID uint64) (ReviewSummary, error) {
	rows, err := db.Raw(`SELECT r.stars, COUNT(*), COUNT(a.entitlement_id), COUNT(x.entitlement_id)
		FROM voucher_reviews r
		LEFT JOIN redemption_after_sales a ON a.entitlement_id=r.entitlement_id AND a.kind='after_sale'
		LEFT JOIN redemption_after_sales x ON x.entitlement_id=r.entitlement_id AND x.kind='reversed'
		WHERE r.shop_id=? GROUP BY r.stars`, shopID).Rows()
	if err != nil {
		return ReviewSummary{}, err
	}
	defer rows.Close()
	var out ReviewSummary
	for rows.Next() {
		var stars int
		var count, reported, reversed uint64
		if err := rows.Scan(&stars, &count, &reported, &reversed); err != nil {
			return ReviewSummary{}, err
		}
		if stars < 1 || stars > 5 || reversed > count {
			return ReviewSummary{}, ErrRedemptionConflict
		}
		out.Stars[stars-1] = count - reversed
		out.Total += count
		out.AfterSale += reported
		out.Reversed += reversed
	}
	if err := rows.Err(); err != nil {
		return ReviewSummary{}, err
	}
	out.Valid = out.Total - out.Reversed
	if out.Valid > 0 {
		var sum float64
		for i, n := range out.Stars {
			sum += float64(i+1) * float64(n)
		}
		out.Average = new(sum / float64(out.Valid))
	}
	return out, nil
}

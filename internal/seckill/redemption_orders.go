package seckill

import (
	"context"
	"database/sql"
	"errors"
	"strconv"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/growth"
	"github.com/redis/go-redis/v9"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type redemptionKind struct {
	ID    uint64
	Pilot bool
}

// The creation transaction inserts an activity and its optional rule together.
// Existing vouchers cannot join the pilot. Never cache a missing activity:
// the creator may still be committing it. No mutable sale status is cached.
func (s *Service) redemptionKind(ctx context.Context, voucherID uint64) (redemptionKind, error) {
	slot := &s.redemptionKinds[voucherID%uint64(len(s.redemptionKinds))]
	if hit := slot.Load(); hit != nil && hit.ID == voucherID {
		return *hit, nil
	}
	var kind redemptionKind
	err := s.db.WithContext(ctx).Table("seckill_activities a").
		Select("a.id, r.voucher_id IS NOT NULL AS pilot").
		Joins("LEFT JOIN voucher_redemption_rules r ON r.voucher_id=a.id").
		Find(&kind, "a.id=?", voucherID).Error
	if err == nil && kind.ID != 0 {
		slot.Store(&kind)
	}
	return kind, err
}

// Discovery and admission share the same mutable sale predicates. The
// HGET/claim lookup for retries deliberately does not require an active sale.
const activeRedemptionSaleSQL = `
	FROM voucher_redemption_rules r
	JOIN merchant_shops m ON m.shop_id=r.shop_id AND m.active=TRUE AND m.owner_id>0
	JOIN tb_voucher v ON v.id=r.voucher_id AND v.shop_id=r.shop_id AND v.type=1 AND v.status=1 AND v.pay_value>0
	JOIN voucher_stock_init_tasks t ON t.voucher_id=v.id AND t.status='ready'
	JOIN seckill_activities a ON a.id=v.id AND (a.redis_sub_shards=0 OR a.redis_ready=TRUE)
`

type pilotAuthorization struct {
	activity  Activity
	offer     offerRef
	expires   time.Time
	attempted bool
}

// Redis TIME may differ from Trade by up to 50 ms in either direction.
const pilotClockSkew = 50 * time.Millisecond

// A slow Redis clock must see at most one second of authority and reject
// new reservations by the earliest Trade deadline. Lua compares milliseconds.
func pilotExpiry(ctx context.Context, now, validUntil, lockDeadline time.Time) time.Time {
	expires := now.Add(time.Second)
	if deadline, ok := ctx.Deadline(); ok && deadline.Before(expires) {
		expires = deadline
	}
	if validUntil.Before(expires) {
		expires = validUntil
	}
	if release := lockDeadline.Add(-100 * time.Millisecond); release.Before(expires) {
		expires = release
	}
	return expires.Add(-pilotClockSkew).Truncate(time.Millisecond)
}

func (s *Service) submitRedemption(ctx context.Context, voucherID, userID uint64, ref offerRef) Submission {
	if s.redemptionEnabled && s.redemptionSalesEnabled {
		result := s.reserveRedemption(ctx, voucherID, userID, ref)
		if result.Outcome == "stock_fenced" || result.Outcome == "offer_invalid" || result.Outcome == "offer_conflict" {
			// A fenced or expired request can still be a retry. Inspect the
			// previous reservation after releasing the authorization locks.
			previous, err := s.closedRedemptionSale(ctx, voucherID, userID)
			if err == nil && previous.Outcome == "duplicate" {
				return s.matchSubmission(ctx, previous, voucherID, userID, ref)
			}
			if err != nil && ref.id != "" {
				return Submission{Outcome: "reservation_unknown", RetryAfter: 1}
			}
		}
		if result.Outcome != "" {
			return s.matchSubmission(ctx, result, voucherID, userID, ref)
		}
	}
	// A failed eligibility check must not hide an accepted order.
	result, err := s.closedRedemptionSale(ctx, voucherID, userID)
	if err != nil {
		return Submission{Outcome: "error"}
	}
	if result.Outcome == "" {
		if ref.id != "" {
			return Submission{Outcome: "offer_invalid"}
		}
		return Submission{Outcome: "redemption_sales_closed"}
	}
	return s.matchSubmission(ctx, result, voucherID, userID, ref)
}

// Lock only mutable sale controls. The query also loads the route so Lua
// needs no second SQL connection. Never retry this transaction: Redis may
// already have reserved stock. Empty outcome means the sale is closed.
func (s *Service) reserveRedemption(ctx context.Context, voucherID, userID uint64, ref offerRef) Submission {
	if ctx.Err() != nil {
		return Submission{Outcome: "error"}
	}
	// A disconnected caller cannot release the authorization locks while a
	// queued command may still execute. Bound even a blocked Begin/SELECT.
	lockDeadline := time.Now().Add(3 * time.Second)
	locks, release := context.WithDeadline(context.WithoutCancel(ctx), lockDeadline)
	defer release()
	var result Submission
	err := s.db.WithContext(locks).Transaction(func(tx *gorm.DB) error {
		var sale struct {
			Activity
			OrderID    string
			ValidUntil time.Time
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		read := tx.Raw(`SELECT a.id,a.redis_shard,a.redis_sub_shards,a.redis_ready,a.redis_rebalance,
			r.valid_until,COALESCE(c.order_id,'') AS order_id
			`+activeRedemptionSaleSQL+`
			LEFT JOIN seckill_order_claims c ON c.voucher_id=r.voucher_id AND c.user_id=?
			WHERE r.voucher_id=?
			FOR SHARE OF m,v,t`, userID, voucherID).Scan(&sale)
		if read.Error != nil || read.RowsAffected == 0 {
			return read.Error
		}
		if sale.OrderID != "" {
			result = Submission{Outcome: "duplicate", OrderID: sale.OrderID}
			return nil
		}
		until, err := ref.deadline(tx, voucherID, userID, sale.ValidUntil)
		if errors.Is(err, growth.ErrIneligible) {
			result = Submission{Outcome: "offer_invalid"}
			return nil
		}
		if errors.Is(err, growth.ErrConflict) {
			result = Submission{Outcome: "offer_conflict"}
			return nil
		}
		if err != nil {
			return err
		}
		now := time.Now()
		if !now.Before(until) {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		auth := pilotAuthorization{activity: sale.Activity, offer: ref, expires: pilotExpiry(ctx, now, until, lockDeadline)}
		if !now.Before(auth.expires) {
			return context.DeadlineExceeded
		}
		reserve, cancel := context.WithDeadline(ctx, auth.expires)
		defer cancel()
		result = s.submitReservation(reserve, voucherID, userID, &auth)
		if auth.attempted && result.Outcome == "reservation_unknown" {
			// A client timeout cannot distinguish a lost acknowledgement from a
			// command still queued at Redis. Even the slowest allowed Redis
			// clock must reach the cutoff before these locks are released.
			wait(locks, time.Until(auth.expires.Add(pilotClockSkew)))
		}
		return nil
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		// No SQL changes to undo. A failed release does not cancel Lua.
		if s.logger != nil {
			s.logger.Warn("redemption sale transaction failed", "reservation_outcome", result.Outcome,
				"deadline_exceeded", errors.Is(err, context.DeadlineExceeded))
		}
		if result.Outcome == "" {
			return Submission{Outcome: "error"}
		}
	}
	return result
}

// A paused pilot still serves previously accepted orders, including pending
// Redis reservations that have not reached the SQL claims table yet.
func (s *Service) closedRedemptionSale(ctx context.Context, voucherID, userID uint64) (Submission, error) {
	var sale struct{ OrderID string }
	result := s.db.WithContext(ctx).Table("voucher_redemption_rules AS r").
		Select("COALESCE(c.order_id, '') AS order_id").
		Joins("LEFT JOIN seckill_order_claims c ON c.voucher_id = r.voucher_id AND c.user_id = ?", userID).
		Find(&sale, "r.voucher_id = ?", voucherID)
	if result.Error != nil || result.RowsAffected == 0 {
		return Submission{}, result.Error
	}
	if sale.OrderID != "" {
		return Submission{Outcome: "duplicate", OrderID: sale.OrderID}, nil
	}
	activity, err := s.orderInventoryLayout(ctx, voucherID)
	if err != nil {
		return Submission{}, err
	}
	shard := activity.routeFor(userID)
	if s.redis != nil || (shard != 0 && s.shardRedis != nil) {
		orderID, err := s.redisFor(shard).HGet(ctx, shard.activity(voucherID)+":buyers", strconv.FormatUint(userID, 10)).Result()
		if err == nil {
			return Submission{Outcome: "duplicate", OrderID: orderID}, nil
		}
		if !errors.Is(err, redis.Nil) {
			return Submission{}, err
		}
	}
	return Submission{Outcome: "redemption_sales_closed"}, nil
}

type entitlement struct {
	ID, UserID, ShopID, VoucherID uint64
	OrderID, PaymentID, Status    string
	ValidFrom, ValidUntil         time.Time
}

func (e entitlement) statusAt(now time.Time) string {
	switch {
	case e.Status != "available":
		return e.Status
	case now.Before(e.ValidFrom):
		return "not_yet_valid"
	case !now.Before(e.ValidUntil):
		return "expired"
	default:
		return "available"
	}
}

// A single statement keeps the order and its entitlement on one snapshot,
// even if a capture, cancellation or redemption commits during this read.
type buyerOrderRow struct {
	Order
	EntitlementStatus     string
	ValidFrom, ValidUntil time.Time
}

func (s *Service) buyerOrderQuery(ctx context.Context) *gorm.DB {
	query := s.db.WithContext(ctx).Table("seckill_orders AS o")
	if !s.redemptionSchema {
		return query.Select("o.*")
	}
	return query.Select("o.*, e.status AS entitlement_status, e.valid_from, e.valid_until").
		Joins(`LEFT JOIN voucher_entitlements e ON e.order_id=o.id AND e.user_id=o.user_id
			AND e.voucher_id=o.voucher_id AND e.payment_id=o.current_payment_id`)
}

func (row buyerOrderRow) orderAt(now time.Time) Order {
	e := entitlement{Status: row.EntitlementStatus, ValidFrom: row.ValidFrom, ValidUntil: row.ValidUntil}
	row.RedemptionStatus = e.statusAt(now)
	return row.Order
}

func (s *Service) loadBuyerOrder(ctx context.Context, id string) (Order, error) {
	var row buyerOrderRow
	err := s.buyerOrderQuery(ctx).Take(&row, "o.id = ?", id).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return Order{}, ErrOrderNotFound
	}
	return row.orderAt(time.Now()), err
}

func lockEntitlement(tx *gorm.DB, orderID string) (entitlement, error) {
	var e entitlement
	err := tx.Table("voucher_entitlements").Clauses(clause.Locking{Strength: "UPDATE"}).Take(&e, "order_id = ?", orderID).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return entitlement{}, ErrRedemptionNotFound
	}
	return e, err
}

func (e entitlement) matchesPaidOrder(order Order) bool {
	return e.OrderID == order.ID && e.UserID == order.UserID && e.VoucherID == order.VoucherID &&
		order.Status == statusConfirmed && order.PaymentStatus == paymentPaid &&
		order.CurrentPaymentID != nil && *order.CurrentPaymentID == e.PaymentID
}

// Called with the order locked. A paid pilot must have an entitlement. A
// cancellation may void it even after the use window has closed.
func voidUnusedEntitlement(tx *gorm.DB, order *Order) error {
	e, err := lockEntitlement(tx, order.ID)
	if errors.Is(err, ErrRedemptionNotFound) {
		if order.PaymentStatus != paymentPaid {
			return nil
		}
		var count int64
		if err := tx.Table("voucher_redemption_rules").Where("voucher_id = ?", order.VoucherID).Count(&count).Error; err != nil {
			return err
		}
		if count != 0 {
			return ErrOrderState
		}
		return nil
	}
	if err != nil {
		return err
	}
	if e.Status != "available" || !e.matchesPaidOrder(*order) {
		return ErrOrderState
	}
	if err := tx.Exec(`UPDATE voucher_entitlements SET status='void', version=version+1, voided_at=UTC_TIMESTAMP(3)
		WHERE id=?`, e.ID).Error; err != nil {
		return err
	}
	order.RedemptionStatus = "void"
	return nil
}

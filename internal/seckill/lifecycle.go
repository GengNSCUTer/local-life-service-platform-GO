package seckill

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/paymentsaga"
	mysqldriver "github.com/go-sql-driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

var (
	ErrOrderNotFound = errors.New("order not found")
	ErrOrderState    = errors.New("order state cannot be cancelled")
)

const (
	reasonUserCancelled     = "user_cancelled"
	reasonPendingTimeout    = "pending_timeout"
	reasonPaymentTimeout    = "payment_timeout"
	reasonRedemptionExpired = "redemption_expired"
	reasonOrderConflict     = "order_conflict"
	reasonInventoryMismatch = "inventory_mismatch"
	reasonInvalidEvent      = "invalid_order_event"
)

type CancellationResult struct {
	Order               Order `json:"order"`
	CompensationPending bool  `json:"compensationPending"`
}

func (s *Service) cancelOrder(ctx context.Context, event orderEvent, reason string) (Order, error) {
	if experimentMarker(event.ID) != 0 {
		if err := s.checkCancellationIdentity(ctx, event); err != nil {
			return Order{}, err
		}
	}
	activity, err := findInventoryLayout(ctx, s.db, event.VoucherID)
	if errors.Is(err, gorm.ErrRecordNotFound) || (err == nil && !activity.accepts(event)) {
		return Order{}, ErrOrderNotFound
	}
	if err != nil {
		return Order{}, err
	}
	var cancelled Order
	for attempt := 0; attempt < 3; attempt++ {
		err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			return s.cancelOrderTx(tx, activity, event, reason, nil, &cancelled)
		}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		if err == nil {
			return cancelled, nil
		}
		if !retryableTransaction(err) {
			return Order{}, err
		}
	}
	return Order{}, errors.New("cancel order transaction retries exhausted")
}

// Legacy confirmation locks the activity first. Bucketed confirmation takes the order lock first.
func lockCancellationActivity(tx *gorm.DB, activity Activity) error {
	if activity.StockBuckets != 0 {
		return nil
	}
	var locked Activity
	return tx.Clauses(clause.Locking{Strength: "UPDATE"}).Table("seckill_activities").
		Select("id").Take(&locked, "id = ?", activity.ID).Error
}

func (s *Service) cancelOrderTx(tx *gorm.DB, activity Activity, event orderEvent, reason string, closed *paymentsaga.Event, cancelled *Order) error {
	if err := lockCancellationActivity(tx, activity); err != nil {
		return err
	}
	var existing Order
	err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Table("seckill_orders").
		Take(&existing, "id = ?", event.ID).Error
	switch {
	case err == nil:
		if existing.UserID != event.UserID || existing.VoucherID != event.VoucherID {
			return ErrOrderNotFound
		}
		if experimentMarker(event.ID) != 0 {
			if _, err := storedChoice(tx, existing); err != nil {
				return err
			}
		}
		*cancelled = existing
		if reason == reasonPaymentTimeout {
			canCancel, err := closeOrderPayment(tx, existing, closed)
			if err != nil || !canCancel {
				return err
			}
			cancelled.PaymentStatus = paymentClosed
		}
		if existing.Status == statusCancelled && reason == reasonUserCancelled && s.redemptionSchema {
			// The first cancellation returns the state it just wrote. A retry
			// must report that same state without refunding or voiding twice.
			var e entitlement
			err := tx.Table("voucher_entitlements").Select("status").
				Find(&e, "order_id = ? AND user_id = ? AND voucher_id = ? AND payment_id = ?",
					existing.ID, existing.UserID, existing.VoucherID, existing.CurrentPaymentID).Error
			cancelled.RedemptionStatus = e.Status
			return err
		}
		if existing.Status == statusCancelled || (existing.Status == statusConfirmed && reason != reasonUserCancelled && reason != reasonPaymentTimeout) {
			return nil
		}
		if existing.Status != statusPending && existing.Status != statusConfirmed {
			return ErrOrderState
		}
		if s.redemptionSchema && reason == reasonUserCancelled && existing.Status == statusConfirmed {
			if err := voidUnusedEntitlement(tx, cancelled); err != nil {
				return err
			}
		}
		if existing.PaymentStatus == paymentPaid {
			payment, err := loadTradePayment(tx, event.ID)
			if err != nil {
				return err
			}
			if err := requestRefund(tx, existing, payment); err != nil {
				return err
			}
			cancelled.PaymentStatus = paymentRefunding
		}
		if err := cancelLockedOrder(tx, activity, cancelled, reason); err != nil {
			return err
		}
		if s.restockEnabled && eligibleRestockReturn(activity, existing, reason) {
			return freezeRestockCutoff(tx, existing)
		}
		return nil
	case errors.Is(err, gorm.ErrRecordNotFound):
		if reason == reasonPaymentTimeout {
			return ErrOrderNotFound
		}
		now := time.Now().UTC().Truncate(time.Millisecond)
		*cancelled = event.order(statusCancelled)
		cancelled.CancelledAt = &now
		if err := tx.Table("seckill_orders").Create(cancelled).Error; err != nil {
			return err
		}
	default:
		return err
	}
	return recordCancellation(tx, event.ID, reason)
}

// The caller holds the cancellation locks and has handled any payment refund.
func cancelLockedOrder(tx *gorm.DB, activity Activity, cancelled *Order, reason string) error {
	if cancelled.Status == statusConfirmed {
		if (cancelled.StockBucket != nil) != (activity.StockBuckets > 0) {
			return errors.New("confirmed order has an inconsistent inventory layout")
		}
		if err := restoreOrderStock(tx, *cancelled); err != nil {
			return err
		}
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	if err := tx.Table("seckill_orders").Where("id = ?", cancelled.ID).
		Updates(map[string]any{"status": statusCancelled, "cancelled_at": now}).Error; err != nil {
		return err
	}
	if err := tx.Table("seckill_order_claims").Where("order_id = ?", cancelled.ID).Delete(&orderClaim{}).Error; err != nil {
		return err
	}
	cancelled.Status = statusCancelled
	cancelled.CancelledAt = &now
	return recordCancellation(tx, cancelled.ID, reason)
}

func recordCancellation(tx *gorm.DB, orderID, reason string) error {
	return tx.Exec(`
		INSERT INTO seckill_order_resolutions (order_id, reason, redis_synced)
		VALUES (?, ?, FALSE)
	`, orderID, reason).Error
}

func retryableTransaction(err error) bool {
	var mysqlErr *mysqldriver.MySQLError
	return errors.As(err, &mysqlErr) && (mysqlErr.Number == 1062 || mysqlErr.Number == 1205 || mysqlErr.Number == 1213)
}

func (s *Service) syncResolution(ctx context.Context, event orderEvent) (reason string, syncErr error) {
	return s.syncResolutionWithGuard(ctx, event, "")
}

type resolutionState struct {
	Reason        string
	RedisSynced   bool
	RestockCutoff *uint64
}

var errPendingRestock = errors.New("pending restock event requires TRADE_RESTOCK_ENABLED=true and the Trade redemption configuration")

// A V2 cancellation freezes its cutoff before committing the resolution.
// When the feature is off, inspect that same row before touching Redis. The
// wildcard leaves RestockCutoff nil on databases predating migration 033.
func (s *Service) loadResolution(ctx context.Context, id string, apply bool) (resolutionState, error) {
	var state resolutionState
	columns := "reason, redis_synced"
	if shard := orderShard(id); apply && !s.restockEnabled && shard != 0 && shard <= shardCount {
		columns = "*"
	}
	err := s.db.WithContext(ctx).Table("seckill_order_resolutions").Select(columns).
		Take(&state, "order_id = ?", id).Error
	if err == nil && !state.RedisSynced && state.RestockCutoff != nil && !s.restockEnabled && apply {
		return state, errPendingRestock
	}
	return state, err
}

func (s *Service) syncResolutionWithGuard(ctx context.Context, event orderEvent, totalStock string) (reason string, syncErr error) {
	started := time.Now()
	defer func() { s.observe(started, "compensation", operationOutcome(syncErr)) }()
	state, err := s.loadResolution(ctx, event.ID, true)
	if err != nil || state.RedisSynced {
		return state.Reason, err
	}
	if experimentMarker(event.ID) != 0 {
		stored, err := loadOrder(ctx, s.db, event.ID)
		if err != nil {
			return state.Reason, err
		}
		if stored.Status != statusCancelled || stored.UserID != event.UserID || stored.VoucherID != event.VoucherID {
			return state.Reason, errReservationMismatch
		}
		if _, err := storedChoice(s.db.WithContext(ctx), stored); err != nil {
			if errors.Is(err, errUnsafeReservation) {
				return state.Reason, errReservationMismatch
			}
			return state.Reason, err
		}
	}
	stockLimit := ""
	if orderShard(event.ID) >= subShardStart {
		activity, err := s.orderInventoryLayout(ctx, event.VoucherID)
		if err != nil {
			return state.Reason, err
		}
		if !activity.accepts(event) || state.Reason == reasonInventoryMismatch {
			return state.Reason, errReservationMismatch
		}
		totalStock = strconv.FormatUint(uint64(activity.quotaFor(event.UserID)), 10)
		if activity.RedisRebalance {
			totalStock = "dynamic"
		}
	} else if state.Reason == reasonInventoryMismatch {
		var activity Activity
		if err := s.db.WithContext(ctx).Table("seckill_activities AS a").Select(BucketRemainingSQL+" AS remaining_stock").
			Take(&activity, "a.id = ?", event.VoucherID).Error; err != nil {
			return state.Reason, err
		}
		stockLimit = strconv.FormatUint(uint64(activity.RemainingStock), 10)
	}
	err = s.compensate(ctx, event, stockLimit, totalStock)
	if err != nil {
		message := err.Error()
		if len(message) > 512 {
			message = message[:512]
		}
		if updateErr := s.db.WithContext(ctx).Table("seckill_order_resolutions").Where("order_id = ? AND redis_synced = FALSE", event.ID).
			Updates(map[string]any{"attempts": gorm.Expr("attempts + 1"), "last_error": message}).Error; updateErr != nil {
			return state.Reason, errors.Join(err, fmt.Errorf("record compensation failure: %w", updateErr))
		}
		return state.Reason, err
	}
	return state.Reason, s.markResolutionSynced(ctx, event.ID)
}

func (s *Service) markResolutionSynced(ctx context.Context, orderID string) error {
	mark := func(tx *gorm.DB) *gorm.DB {
		return tx.Table("seckill_order_resolutions").Where("order_id = ? AND redis_synced = FALSE", orderID).
			Updates(map[string]any{
				"redis_synced": true,
				"attempts":     gorm.Expr("attempts + 1"),
				"last_error":   nil,
			})
	}
	db := s.db.WithContext(ctx)
	if !s.restockEnabled || orderShard(orderID) == 0 || orderShard(orderID) > shardCount {
		return mark(db).Error
	}
	return db.Transaction(func(tx *gorm.DB) error {
		result := mark(tx)
		if result.Error != nil || result.RowsAffected == 0 {
			return result.Error
		}
		return tx.Exec(`
            INSERT INTO restock_events (order_id,voucher_id,cutoff_seq)
            SELECT r.order_id,o.voucher_id,r.restock_cutoff
            FROM seckill_order_resolutions r
            JOIN seckill_orders o ON o.id=r.order_id
            WHERE r.order_id=? AND r.restock_cutoff IS NOT NULL
              AND o.status=? AND r.reason IN (?,?)`,
			orderID, statusCancelled, reasonUserCancelled, reasonPaymentTimeout).Error
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
}

func (s *Service) pendingResolutions(ctx context.Context, limit int) ([]orderEvent, error) {
	events := make([]orderEvent, 0, limit)
	err := s.db.WithContext(ctx).Table("seckill_order_resolutions AS r").
		Select("1 AS version, o.id, o.voucher_id, o.user_id, o.created_at").
		Joins("JOIN seckill_orders AS o ON o.id = r.order_id").
		Where("r.redis_synced = FALSE AND o.status = ?", statusCancelled).
		Where("NOT (r.reason = ? AND o.id LIKE 'V3-%')", reasonInventoryMismatch).
		Order("r.updated_at ASC").Limit(limit).Find(&events).Error
	return events, err
}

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
	reasonOrderConflict     = "order_conflict"
	reasonInventoryMismatch = "inventory_mismatch"
	reasonInvalidEvent      = "invalid_order_event"
)

type CancellationResult struct {
	Order               Order `json:"order"`
	CompensationPending bool  `json:"compensationPending"`
}

func (s *Service) cancelOrder(ctx context.Context, event orderEvent, reason string) (Order, error) {
	return s.cancelOrderWithPayment(ctx, event, reason, nil)
}

func (s *Service) cancelOrderWithPayment(ctx context.Context, event orderEvent, reason string, closed *paymentsaga.Event) (Order, error) {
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
			// Legacy confirmation locks the activity first; bucketed confirmation takes the order lock first.
			if activity.StockBuckets == 0 {
				var locked Activity
				if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Table("seckill_activities").Select("id").Take(&locked, "id = ?", event.VoucherID).Error; err != nil {
					return err
				}
			}
			var existing Order
			err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Table("seckill_orders").
				Take(&existing, "id = ?", event.ID).Error
			switch {
			case err == nil:
				if existing.UserID != event.UserID || existing.VoucherID != event.VoucherID {
					return ErrOrderNotFound
				}
				cancelled = existing
				if reason == reasonPaymentTimeout {
					canCancel, err := closeOrderPayment(tx, existing, closed)
					if err != nil || !canCancel {
						return err
					}
					cancelled.PaymentStatus = paymentClosed
				}
				if existing.Status == statusCancelled || (existing.Status == statusConfirmed && reason != reasonUserCancelled && reason != reasonPaymentTimeout) {
					return nil
				}
				if existing.Status != statusPending && existing.Status != statusConfirmed {
					return ErrOrderState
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
				if existing.Status == statusConfirmed {
					if (existing.StockBucket != nil) != (activity.StockBuckets > 0) {
						return errors.New("confirmed order has an inconsistent inventory layout")
					}
					if err := restoreOrderStock(tx, existing); err != nil {
						return err
					}
				}
				now := time.Now().UTC().Truncate(time.Millisecond)
				if err := tx.Table("seckill_orders").Where("id = ?", event.ID).
					Updates(map[string]any{"status": statusCancelled, "cancelled_at": now}).Error; err != nil {
					return err
				}
				if err := tx.Table("seckill_order_claims").Where("order_id = ?", event.ID).Delete(&orderClaim{}).Error; err != nil {
					return err
				}
				cancelled.Status = statusCancelled
				cancelled.CancelledAt = &now
			case errors.Is(err, gorm.ErrRecordNotFound):
				if reason == reasonPaymentTimeout {
					return ErrOrderNotFound
				}
				now := time.Now().UTC().Truncate(time.Millisecond)
				cancelled = event.order(statusCancelled)
				cancelled.CancelledAt = &now
				if err := tx.Table("seckill_orders").Create(&cancelled).Error; err != nil {
					return err
				}
			default:
				return err
			}
			return tx.Exec(`
				INSERT INTO seckill_order_resolutions (order_id, reason, redis_synced)
				VALUES (?, ?, FALSE)
			`, event.ID, reason).Error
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

func retryableTransaction(err error) bool {
	var mysqlErr *mysqldriver.MySQLError
	return errors.As(err, &mysqlErr) && (mysqlErr.Number == 1062 || mysqlErr.Number == 1205 || mysqlErr.Number == 1213)
}

func (s *Service) syncResolution(ctx context.Context, event orderEvent) (reason string, syncErr error) {
	return s.syncResolutionWithGuard(ctx, event, "")
}

func (s *Service) syncResolutionWithGuard(ctx context.Context, event orderEvent, totalStock string) (reason string, syncErr error) {
	started := time.Now()
	defer func() { s.observe(started, "compensation", operationOutcome(syncErr)) }()
	var state struct {
		Reason      string
		RedisSynced bool
	}
	if err := s.db.WithContext(ctx).Table("seckill_order_resolutions").
		Select("reason, redis_synced").Take(&state, "order_id = ?", event.ID).Error; err != nil {
		return state.Reason, err
	}
	if state.RedisSynced {
		return state.Reason, nil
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
	err := s.compensate(ctx, event, stockLimit, totalStock)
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
	return s.db.WithContext(ctx).Table("seckill_order_resolutions").Where("order_id = ? AND redis_synced = FALSE", orderID).
		Updates(map[string]any{
			"redis_synced": true,
			"attempts":     gorm.Expr("attempts + 1"),
			"last_error":   nil,
		}).Error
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

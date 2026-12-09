package seckill

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/go-sql-driver/mysql"
	"gorm.io/gorm"
)

const (
	statusPending   = "pending"
	statusConfirmed = "confirmed"
	statusCancelled = "cancelled"
)

var errOrderConflict = errors.New("order ID or buyer conflicts with an existing order")
var errInventoryMismatch = errors.New("MySQL inventory does not match the seckill reservation")

type Activity struct {
	ID             uint64
	TotalStock     uint32
	RemainingStock uint32
	StartsAt       time.Time
	EndsAt         time.Time
	RedisShard     redisShard `json:"-"`
	StockBuckets   uint8      `json:"-"`
	RedisSubShards uint8      `json:"-"`
	RedisReady     bool       `json:"-"`
	RedisRebalance bool       `json:"-"`
}

type Order struct {
	ID                      string     `json:"orderId"`
	VoucherID               uint64     `json:"voucherId"`
	UserID                  uint64     `json:"-"`
	Status                  string     `json:"status"`
	PaymentStatus           string     `json:"paymentStatus,omitempty" gorm:"default:(-)"`
	CurrentPaymentID        *string    `json:"-" gorm:"default:(-)"`
	PaymentDueAt            *time.Time `json:"-" gorm:"default:(-)"`
	PaymentCloseRequestedAt *time.Time `json:"-" gorm:"default:(-)"`
	CreatedAt               time.Time  `json:"createdAt"`
	CancelledAt             *time.Time `json:"cancelledAt,omitempty"`
	StockBucket             *uint8     `json:"-"`
}

type orderClaim struct {
	VoucherID uint64
	UserID    uint64
	OrderID   string
	CreatedAt time.Time
}

type orderEvent struct {
	Version      int               `json:"schema_version"`
	ID           string            `json:"order_id"`
	VoucherID    uint64            `json:"voucher_id"`
	UserID       uint64            `json:"user_id"`
	CreatedAt    time.Time         `json:"occurred_at"`
	AcceptedAtMS int64             `json:"accepted_at_ms,omitempty" gorm:"-"`
	TraceHeaders map[string]string `json:"trace,omitempty" gorm:"-"`
}

func (e orderEvent) valid(id string) bool {
	return e.Version == 1 && e.ID == id && orderIDPattern.MatchString(e.ID) && e.VoucherID > 0 && e.UserID > 0 &&
		(orderShard(id) == 0 || orderShard(id) >= subShardStart || orderShard(id) == activityShard(e.VoucherID)) &&
		e.CreatedAt.UTC().Year() >= 1000 && e.CreatedAt.UTC().Year() <= 9999
}

func (e orderEvent) order(status string) Order {
	return Order{ID: e.ID, VoucherID: e.VoucherID, UserID: e.UserID, Status: status, CreatedAt: e.CreatedAt}
}

func (o Order) event() orderEvent {
	return orderEvent{Version: 1, ID: o.ID, VoucherID: o.VoucherID, UserID: o.UserID, CreatedAt: o.CreatedAt}
}

func loadOrder(ctx context.Context, db *gorm.DB, id string) (Order, error) {
	var order Order
	err := db.WithContext(ctx).Table("seckill_orders").Take(&order, "id = ?", id).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return Order{}, ErrOrderNotFound
	}
	return order, err
}

func createActivity(ctx context.Context, db *gorm.DB, activity Activity, validate func(Activity) error) error {
	var validationErr error
	if activity.StartsAt.After(time.Now()) {
		err := db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			if err := validate(activity); err != nil {
				return err
			}
			return InsertActivity(tx, activity)
		})
		if errors.Is(err, ErrRedisSubShards) {
			validationErr = err
		}
		if !duplicateKey(err) && validationErr == nil {
			return err
		}
	}
	var existing Activity
	err := db.WithContext(ctx).Table("seckill_activities").First(&existing, "id = ?", activity.ID).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		if validationErr != nil {
			return validationErr
		}
		return ErrStockWindowStarted
	}
	if err != nil {
		return err
	}
	if existing.TotalStock != activity.TotalStock || existing.RedisSubShards != activity.RedisSubShards || !existing.StartsAt.Equal(activity.StartsAt) || !existing.EndsAt.Equal(activity.EndsAt) {
		return errors.New("activity ID already has different stock, times or Redis sub-shards")
	}
	return nil
}

func (s *Service) persistOrder(ctx context.Context, event orderEvent) error {
	db := s.db
	order := event.order(statusConfirmed)
	started := time.Now()
	existing, err := loadOrder(ctx, db, order.ID)
	lookupOutcome := operationOutcome(err)
	if errors.Is(err, ErrOrderNotFound) {
		lookupOutcome = "missing"
	}
	s.metrics.observeStep(started, "mysql_order_lookup", lookupOutcome)
	if err == nil {
		return matchFinalOrder(existing, order)
	}
	if !errors.Is(err, ErrOrderNotFound) {
		return err
	}
	activity, err := s.orderInventoryLayout(ctx, order.VoucherID)
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return errInventoryMismatch
	}
	if err != nil {
		return err
	}
	if !activity.accepts(event) {
		return errOrderConflict
	}
	started = time.Now()
	var commitStarted time.Time
	err = db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		s.metrics.observeStep(started, "mysql_begin", "ok")
		if err := s.writeOrder(tx, order, activity.StockBuckets); err != nil {
			return err
		}
		// GORM commits immediately after this callback returns successfully.
		commitStarted = time.Now()
		return nil
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if !commitStarted.IsZero() {
		s.metrics.observeStep(commitStarted, "mysql_commit", operationOutcome(err))
		if err == nil {
			s.observeOrderConfirmation(event, time.Now())
		}
	}
	if !duplicateKey(err) && !errors.Is(err, errInventoryMismatch) {
		return err
	}

	stored, lookupErr := loadOrder(ctx, db, order.ID)
	if lookupErr == nil {
		return matchFinalOrder(stored, order)
	}
	if !errors.Is(lookupErr, ErrOrderNotFound) {
		return lookupErr
	}
	var claim orderClaim
	lookup := db.WithContext(ctx).Table("seckill_order_claims").Take(&claim,
		"voucher_id = ? AND user_id = ?", order.VoucherID, order.UserID).Error
	if errors.Is(lookup, gorm.ErrRecordNotFound) {
		if errors.Is(err, errInventoryMismatch) {
			return err
		}
		return errOrderConflict
	}
	if lookup != nil {
		return fmt.Errorf("check order after duplicate key: %w", lookup)
	}
	if claim.OrderID != order.ID {
		return errOrderConflict
	}
	return nil
}

func (s *Service) writeOrder(tx *gorm.DB, order Order, buckets uint8) error {
	if buckets > 0 {
		return s.persistBucketOrder(tx, order, buckets)
	}
	// Take the activity lock first, matching cancellation and the order foreign key.
	started := time.Now()
	update := tx.Table("seckill_activities").Where("id = ? AND remaining_stock > 0", order.VoucherID).
		UpdateColumn("remaining_stock", gorm.Expr("remaining_stock - 1"))
	s.metrics.observeStep(started, "mysql_stock_update", stockUpdateOutcome(update))
	if update.Error != nil {
		return update.Error
	}
	if update.RowsAffected == 0 {
		return errInventoryMismatch
	}
	if err := s.insertOrder(tx, &order); err != nil {
		return err
	}
	// A duplicate claim rolls back the order and stock change above.
	return s.insertOrderClaim(tx, order)
}

func matchFinalOrder(stored, incoming Order) error {
	if stored.VoucherID == incoming.VoucherID && stored.UserID == incoming.UserID &&
		(stored.Status == statusConfirmed || stored.Status == statusCancelled) {
		return nil
	}
	return errOrderConflict
}

func duplicateKey(err error) bool {
	var mysqlError *mysql.MySQLError
	return errors.As(err, &mysqlError) && mysqlError.Number == 1062
}

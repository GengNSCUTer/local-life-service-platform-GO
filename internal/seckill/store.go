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
	growthShopID   uint64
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
	RedemptionStatus        string     `json:"redemptionStatus,omitempty" gorm:"-"`
	PaymentStatus           string     `json:"paymentStatus,omitempty" gorm:"default:(-)"`
	CurrentPaymentID        *string    `json:"-" gorm:"default:(-)"`
	PaymentDueAt            *time.Time `json:"-" gorm:"default:(-)"`
	PaymentCloseRequestedAt *time.Time `json:"-" gorm:"default:(-)"`
	CreatedAt               time.Time  `json:"createdAt"`
	CancelledAt             *time.Time `json:"cancelledAt,omitempty"`
	StockBucket             *uint8     `json:"-"`
	OriginalCents           *uint64    `json:"-" gorm:"->"`
	PayableCents            *uint64    `json:"-" gorm:"->"`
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
	OfferID      string            `json:"offer_id,omitempty" gorm:"-"`
	RuleVersion  uint64            `json:"rule_version,omitempty" gorm:"-"`
}

func (e orderEvent) valid(id string) bool {
	return e.validPrice() && e.validIdentity(id)
}

func (e orderEvent) validIdentity(id string) bool {
	return (e.Version == 1 || experimentMarker(e.ID) != 0) && e.ID == id && orderIDPattern.MatchString(e.ID) && e.VoucherID > 0 && e.UserID > 0 &&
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

// The callback sets started only after all writes succeeded. A failed
// COMMIT can still leave durable rows that replay treats as existing orders.
// Never manufacture a confirmation timestamp from the replay.
func (s *Service) observeOrderCommit(started, confirmedAt time.Time, err error, events ...orderEvent) {
	if started.IsZero() {
		return
	}
	s.metrics.observeStep(started, "mysql_commit", operationOutcome(err))
	if err == nil {
		for _, event := range events {
			s.observeOrderConfirmation(event, confirmedAt)
		}
		return
	}
	if s.feedback == nil || errors.Is(err, sql.ErrTxDone) {
		return
	}
	var mysqlErr *mysql.MySQLError
	if errors.As(err, &mysqlErr) && mysqlErr.Number == 1213 {
		return // InnoDB rolled back the deadlock victim.
	}
	lost := 0
	for _, event := range events {
		if orderShard(event.ID) == s.feedback.shard {
			lost++
		}
	}
	if lost > 0 {
		s.droppedSamples(lost)
	}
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
		return s.matchFinalOrder(ctx, existing, event)
	}
	if !errors.Is(err, ErrOrderNotFound) {
		return err
	}
	activity, err := s.confirmationActivity(ctx, &event)
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return errInventoryMismatch
	}
	if err != nil {
		if errors.Is(err, errUnsafeReservation) {
			// Confirmation can race Redis finalization after our first SQL lookup.
			stored, readErr := loadOrder(ctx, db, event.ID)
			if readErr == nil {
				return s.matchFinalOrder(ctx, stored, event)
			}
			if !errors.Is(readErr, ErrOrderNotFound) {
				return readErr
			}
		}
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
		if activity.growthShopID != 0 {
			if s.experimentEnabled {
				if err := s.bindPrice(tx, event); err != nil {
					return err
				}
			}
			if err := recordClaims(tx, []string{order.ID}); err != nil {
				return err
			}
		}
		// GORM commits immediately after this callback returns successfully.
		commitStarted = time.Now()
		return nil
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	confirmedAt := time.Now()
	s.observeOrderCommit(commitStarted, confirmedAt, err, event)
	if !duplicateKey(err) && !errors.Is(err, errInventoryMismatch) {
		return err
	}

	stored, lookupErr := loadOrder(ctx, db, order.ID)
	if lookupErr == nil {
		return s.matchFinalOrder(ctx, stored, event)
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
	if experimentMarker(event.ID) != 0 {
		// A matching buyer claim alone cannot prove the committed price.
		stored, err := loadOrder(ctx, db, event.ID)
		if errors.Is(err, ErrOrderNotFound) {
			return errUnsafeReservation
		}
		if err != nil {
			return err
		}
		return s.matchFinalOrder(ctx, stored, event)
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

func duplicateKey(err error) bool {
	var mysqlError *mysql.MySQLError
	return errors.As(err, &mysqlError) && mysqlError.Number == 1062
}

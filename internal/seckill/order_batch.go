package seckill

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"slices"
	"time"

	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"gorm.io/gorm"
)

// processMySQLOrderBatch returns false to replay the full window through the
// existing per-order flow, including conflict classification and DLQ routing.
func (s *Service) processMySQLOrderBatch(ctx context.Context, messages []kafka.Message) bool {
	if len(messages) < 2 {
		return false
	}
	events := make([]orderEvent, len(messages))
	for i, message := range messages {
		if err := json.Unmarshal(message.Value, &events[i]); err != nil || !events[i].valid(string(message.Key)) {
			return false
		}
	}
	operation, cancel := context.WithTimeout(ctx, 5*time.Second)
	started := time.Now()
	written, err := s.persistOrderBatch(operation, events)
	confirmedAt := time.Now()
	cancel()
	if !written && err == nil {
		return false
	}
	s.observe(started, "mysql_batch_persist", operationOutcome(err))
	if err != nil {
		return false
	}
	for i, event := range events {
		s.metrics.observeAgeAt(messages[i].Time, started, "kafka_record_to_consumer")
		if ctx.Err() != nil {
			return false
		}
		messageCtx, span := startOrderMessageSpan(ctx, messages[i], trace.WithTimestamp(started))
		span.AddEvent("mysql.confirmed", trace.WithTimestamp(confirmedAt))
		span.SetAttributes(attribute.String("order.id", event.ID), attribute.Int("seckill.mysql_batch_size", len(events)))
		ok := s.retry(messageCtx, "finalize batch order", func(operation context.Context) error {
			return s.finalizeOrderMessage(operation, event.ID)
		})
		if !ok {
			span.SetStatus(codes.Error, "batch order finalization interrupted")
		}
		span.End()
		if !ok {
			return false
		}
	}
	return true
}

// persistOrderBatch covers bucketed orders whose preferred buckets have enough
// stock. Any conflict or empty bucket rolls back all rows and stock updates.
func (s *Service) persistOrderBatch(ctx context.Context, events []orderEvent) (bool, error) {
	type stockKey struct {
		voucherID uint64
		bucket    uint8
	}
	orders := make([]Order, len(events))
	claims := make([]orderClaim, len(events))
	keys := make([]stockKey, 0, len(events))
	counts := make(map[stockKey]int, len(events))
	for i, event := range events {
		activity, err := s.orderInventoryLayout(ctx, event.VoucherID)
		if err != nil || activity.StockBuckets == 0 || !activity.accepts(event) {
			return false, err
		}
		bucket := s.preferredStockBucket(event.UserID, activity.StockBuckets)
		order := event.order(statusConfirmed)
		order.StockBucket = &bucket
		orders[i] = order
		claims[i] = orderClaim{VoucherID: order.VoucherID, UserID: order.UserID, OrderID: order.ID, CreatedAt: order.CreatedAt}
		key := stockKey{voucherID: order.VoucherID, bucket: bucket}
		if counts[key] == 0 {
			keys = append(keys, key)
		}
		counts[key]++
	}
	slices.SortFunc(keys, func(a, b stockKey) int {
		if a.voucherID != b.voucherID {
			return cmp.Compare(a.voucherID, b.voucherID)
		}
		return cmp.Compare(a.bucket, b.bucket)
	})
	var commitStarted time.Time
	started := time.Now()
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		s.metrics.observeStep(started, "mysql_begin", "ok")
		started := time.Now()
		due := s.paymentDeadline(started)
		for i := range orders {
			orders[i].PaymentDueAt = due
		}
		err := tx.Table("seckill_orders").Create(&orders).Error
		s.metrics.observeStep(started, "mysql_order_insert", operationOutcome(err))
		if err != nil {
			return err
		}
		started = time.Now()
		err = tx.Table("seckill_order_claims").Create(&claims).Error
		s.metrics.observeStep(started, "mysql_claim_insert", operationOutcome(err))
		if err != nil {
			return err
		}
		for _, key := range keys {
			started = time.Now()
			quantity := counts[key]
			update := tx.Table("seckill_stock_buckets").Where("voucher_id = ? AND bucket = ? AND remaining_stock >= ?", key.voucherID, key.bucket, quantity).
				UpdateColumn("remaining_stock", gorm.Expr("remaining_stock - ?", quantity))
			s.metrics.observeStep(started, "mysql_stock_update", stockUpdateOutcome(update))
			if update.Error != nil {
				return update.Error
			}
			if update.RowsAffected != 1 {
				return errInventoryMismatch
			}
		}
		commitStarted = time.Now()
		return nil
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if !commitStarted.IsZero() {
		s.metrics.observeStep(commitStarted, "mysql_commit", operationOutcome(err))
	}
	if err != nil {
		return false, err
	}
	confirmedAt := time.Now()
	for _, event := range events {
		s.observeOrderConfirmation(event, confirmedAt)
	}
	return true, nil
}

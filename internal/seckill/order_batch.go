package seckill

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"gorm.io/gorm"
)

type batchDecision string

const (
	batchOK          batchDecision = "batch"
	batchSingle      batchDecision = "singleton"
	batchInterrupted batchDecision = "interrupted"
)

// A rolled back or ambiguous transaction goes through the idempotent single
// order path. Once confirmed, interrupted Redis cleanup requires redelivery.
func batchFallback(err error) batchDecision {
	switch {
	case err == nil:
		return "ineligible"
	case duplicateKey(err):
		return "duplicate_key"
	case errors.Is(err, errInventoryMismatch):
		return "stock_mismatch"
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline"
	default:
		return "persist_error"
	}
}

func (s *Service) processMySQLOrderBatch(ctx context.Context, messages []kafka.Message) batchDecision {
	if len(messages) < 2 {
		return batchSingle
	}
	events := make([]orderEvent, len(messages))
	for i, message := range messages {
		if err := json.Unmarshal(message.Value, &events[i]); err != nil || !events[i].valid(string(message.Key)) {
			return "invalid_event"
		}
	}
	operation, cancel := context.WithTimeout(ctx, 5*time.Second)
	started := time.Now()
	written, err := s.persistOrderBatch(operation, events)
	confirmedAt := time.Now()
	cancel()
	if written || err != nil {
		s.observe(started, "mysql_batch_persist", operationOutcome(err))
	}
	if !written || err != nil {
		if ctx.Err() != nil {
			return batchInterrupted
		}
		return batchFallback(err)
	}
	return s.finalizeOrderBatch(ctx, messages, events, started, confirmedAt, s.finalizeOrderMessage)
}

func (s *Service) finalizeOrderBatch(ctx context.Context, messages []kafka.Message, events []orderEvent,
	started, confirmedAt time.Time, finalize func(context.Context, string) error,
) batchDecision {
	for i, event := range events {
		s.metrics.observeAgeAt(messages[i].Time, started, "kafka_record_to_consumer")
		if ctx.Err() != nil {
			return batchInterrupted
		}
		messageCtx, span := startOrderMessageSpan(ctx, messages[i], trace.WithTimestamp(started))
		span.AddEvent("mysql.confirmed", trace.WithTimestamp(confirmedAt))
		span.SetAttributes(attribute.String("order.id", event.ID), attribute.Int("seckill.mysql_batch_size", len(events)))
		ok := s.retry(messageCtx, "finalize batch order", func(operation context.Context) error {
			return finalize(operation, event.ID)
		})
		if !ok {
			span.SetStatus(codes.Error, "batch order finalization interrupted")
		}
		span.End()
		if !ok {
			return batchInterrupted
		}
	}
	return batchOK
}

// persistOrderBatch covers bucketed orders whose selected buckets have enough
// stock. Any conflict or empty bucket rolls back all rows and stock updates.
func (s *Service) persistOrderBatch(ctx context.Context, events []orderEvent) (bool, error) {
	type stockKey struct {
		voucherID uint64
		bucket    uint8
	}
	var pilotOrders []string
	var priced []orderEvent
	orders := make([]Order, len(events))
	claims := make([]orderClaim, len(events))
	keys := make([]stockKey, 0, len(events))
	counts := make(map[stockKey]int, len(events))
	var hotActivity Activity
	hotOrders := 0
	for i, event := range events {
		activity, err := s.confirmationActivity(ctx, &event)
		if err != nil || activity.StockBuckets == 0 || !activity.accepts(event) {
			return false, err
		}
		if s.admission.HotBatchBucket && event.VoucherID == s.admission.HotVoucher {
			hotActivity = activity
			hotOrders++
		}
		bucket := s.preferredStockBucket(event.UserID, activity.StockBuckets)
		order := event.order(statusConfirmed)
		order.StockBucket = &bucket
		orders[i] = order
		if activity.growthShopID != 0 {
			pilotOrders = append(pilotOrders, order.ID)
			if s.experimentEnabled {
				priced = append(priced, event)
			}
		}
		claims[i] = orderClaim{VoucherID: order.VoucherID, UserID: order.UserID, OrderID: order.ID, CreatedAt: order.CreatedAt}
	}
	combine := hotOrders > 1 && s.canCombineHotOrders(ctx, hotActivity)
	if combine {
		bucket := s.hotBuckets.acquire(hotActivity.StockBuckets, hotOrders)
		defer s.hotBuckets.release(bucket)
		for i := range orders {
			if orders[i].VoucherID == hotActivity.ID {
				*orders[i].StockBucket = bucket
			}
		}
	}
	for _, order := range orders {
		key := stockKey{voucherID: order.VoucherID, bucket: *order.StockBucket}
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
		for _, event := range priced {
			if err := s.bindPrice(tx, event); err != nil {
				return err
			}
		}
		if len(pilotOrders) > 0 {
			if err := recordClaims(tx, pilotOrders); err != nil {
				return err
			}
		}
		commitStarted = time.Now()
		return nil
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	confirmedAt := time.Now()
	s.observeOrderCommit(commitStarted, confirmedAt, err, events...)
	if err != nil {
		return false, err
	}
	if combine && s.metrics != nil && s.metrics.hotBatchOrders != nil {
		s.metrics.hotBatchOrders.Add(float64(hotOrders))
	}
	return true, nil
}

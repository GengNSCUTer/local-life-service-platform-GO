package seckill

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func TestOrderBatchRollbackAndIndividualRecovery(t *testing.T) {
	dsn := os.Getenv("HMDP_SECKILL_TEST_DSN")
	if dsn == "" {
		t.Skip("set HMDP_SECKILL_TEST_DSN to an isolated database with seckill migrations")
	}
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pool.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	now := time.Now().UTC().Truncate(time.Millisecond)
	activity := Activity{ID: uint64(now.UnixNano()), TotalStock: 4, RemainingStock: 4, StockBuckets: 2,
		StartsAt: now, EndsAt: now.Add(time.Minute)}
	activity.RedisShard = activityShard(activity.ID)
	if err := db.WithContext(ctx).Transaction(func(tx *gorm.DB) error { return InsertActivity(tx, activity) }); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		for _, table := range []string{"seckill_order_claims", "seckill_orders", "seckill_stock_buckets", "seckill_activities"} {
			column := "voucher_id"
			if table == "seckill_activities" {
				column = "id"
			}
			if err := db.WithContext(cleanup).Table(table).Where(column+" = ?", activity.ID).Delete(&struct{}{}).Error; err != nil {
				t.Error(err)
			}
		}
	})
	event := func(user uint64) orderEvent {
		return orderEvent{Version: 1, ID: activity.RedisShard.newOrderID(), VoucherID: activity.ID, UserID: user, CreatedAt: now}
	}
	a := admissionFixture()
	a.AdaptiveEnabled, a.HotVoucher = true, activity.ID
	s := &Service{db: db, feedback: newAdmissionFeedback(a, time.Minute)}
	if os.Getenv("HMDP_TEST_PAYMENT_DEADLINES") == "1" {
		if err := s.EnablePayment(ctx, true, 15*time.Minute); err != nil {
			t.Fatal(err)
		}
	}
	assertCounts := func(wantOrders, wantStock int64) {
		t.Helper()
		var orders, claims, stock int64
		queries := []struct {
			destination *int64
			sql         string
		}{
			{&orders, "SELECT COUNT(*) FROM seckill_orders WHERE voucher_id = ?"},
			{&claims, "SELECT COUNT(*) FROM seckill_order_claims WHERE voucher_id = ?"},
			{&stock, "SELECT SUM(remaining_stock) FROM seckill_stock_buckets WHERE voucher_id = ?"},
		}
		for _, query := range queries {
			if err := db.WithContext(ctx).Raw(query.sql, activity.ID).Row().Scan(query.destination); err != nil {
				t.Fatal(err)
			}
		}
		if orders != wantOrders || claims != wantOrders || stock != wantStock {
			t.Fatalf("orders=%d claims=%d stock=%d, want %d/%d/%d", orders, claims, stock, wantOrders, wantOrders, wantStock)
		}
		if got := len(s.feedback.queue); int64(got) != wantOrders || s.feedback.loss.Load() {
			t.Fatalf("feedback samples=%d, want %d, loss=%t", got, wantOrders, s.feedback.loss.Load())
		}
	}

	first, second := event(2), event(4)
	if written, err := s.persistOrderBatch(ctx, []orderEvent{first, second}); !written || err != nil {
		t.Fatalf("valid batch: written=%t err=%v", written, err)
	}
	assertCounts(2, 2)

	third, fourth := event(1), event(6)
	if written, err := s.persistOrderBatch(ctx, []orderEvent{first, third}); written || !duplicateKey(err) {
		t.Fatalf("batch with replay: written=%t err=%v", written, err)
	}
	assertCounts(2, 2)
	if written, err := s.persistOrderBatch(ctx, []orderEvent{third, fourth}); written || !errors.Is(err, errInventoryMismatch) {
		t.Fatalf("batch with empty preferred bucket: written=%t err=%v", written, err)
	}
	assertCounts(2, 2)

	for _, order := range []orderEvent{first, third, fourth, fourth} {
		if err := s.persistOrder(ctx, order); err != nil {
			t.Fatal(err)
		}
	}
	assertCounts(4, 0)
	expected := map[string]bool{first.ID: true, second.ID: true, third.ID: true, fourth.ID: true}
	for range 4 {
		sample := <-s.feedback.queue
		if !expected[sample.id] || sample.committed.IsZero() {
			t.Fatal("duplicate, unexpected or untimed confirmation sample")
		}
		delete(expected, sample.id)
	}
	if s.paymentTimeout > 0 {
		var deadlines int64
		err := db.WithContext(ctx).Table("seckill_orders").
			Where("voucher_id = ? AND payment_due_at BETWEEN ? AND ?", activity.ID,
				now.Add(s.paymentTimeout), time.Now().Add(s.paymentTimeout)).Count(&deadlines).Error
		if err != nil || deadlines != 4 {
			t.Fatalf("payment deadlines on batch and single-order paths: got %d, error %v", deadlines, err)
		}
	}
}

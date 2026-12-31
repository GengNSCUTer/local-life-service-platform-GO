package seckill

import (
	"context"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func newBatchActivity(t *testing.T, stock uint32) (context.Context, *gorm.DB, Activity) {
	t.Helper()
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
	t.Cleanup(cancel)
	now := time.Now().UTC().Truncate(time.Millisecond)
	activity := Activity{ID: uint64(now.UnixNano()), TotalStock: stock, RemainingStock: stock, StockBuckets: 2,
		StartsAt: now, EndsAt: now.Add(time.Minute)}
	activity.RedisShard = activityShard(activity.ID)
	if err := db.WithContext(ctx).Transaction(func(tx *gorm.DB) error { return InsertActivity(tx, activity) }); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if err := db.WithContext(cleanup).Exec("DELETE r FROM seckill_order_resolutions r JOIN seckill_orders o ON o.id = r.order_id WHERE o.voucher_id = ?", activity.ID).Error; err != nil {
			t.Error(err)
		}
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
	return ctx, db, activity
}

func TestOrderBatchRollbackAndIndividualRecovery(t *testing.T) {
	ctx, db, activity := newBatchActivity(t, 4)
	now := activity.StartsAt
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

func TestMySQLHotBatchBuckets(t *testing.T) {
	ctx, db, a := newBatchActivity(t, 6)
	s := hotBatchService()
	s.db = db
	s.admission.HotVoucher = a.ID
	events := make([]orderEvent, 6)
	for i := range events {
		events[i] = orderEvent{Version: 1, ID: a.RedisShard.newOrderID(), VoucherID: a.ID, UserID: uint64(i + 1), CreatedAt: a.StartsAt}
	}
	assertBalance := func(orders, claims, first, second int) {
		t.Helper()
		var n, c, b0, b1 int
		err := db.WithContext(ctx).Raw(`SELECT
            (SELECT COUNT(*) FROM seckill_orders WHERE voucher_id=?),
            (SELECT COUNT(*) FROM seckill_order_claims WHERE voucher_id=?),
            (SELECT remaining_stock FROM seckill_stock_buckets WHERE voucher_id=? AND bucket=0),
            (SELECT remaining_stock FROM seckill_stock_buckets WHERE voucher_id=? AND bucket=1)`,
			a.ID, a.ID, a.ID, a.ID).Row().Scan(&n, &c, &b0, &b1)
		if err != nil || n != orders || c != claims || b0 != first || b1 != second || c+b0+b1 != int(a.TotalStock) {
			t.Fatalf("orders=%d claims=%d stock=(%d,%d) err=%v", n, c, b0, b1, err)
		}
	}
	var wg sync.WaitGroup
	for i := range 2 {
		wg.Go(func() {
			if written, err := s.persistOrderBatch(ctx, events[i*2:i*2+2]); !written || err != nil {
				t.Errorf("window %d: written=%v err=%v", i, written, err)
			}
		})
	}
	wg.Wait()
	assertBalance(4, 4, 1, 1)
	var actual [4]uint8
	for i, e := range events[:4] {
		o, err := loadOrder(ctx, db, e.ID)
		if err != nil || o.StockBucket == nil {
			t.Fatalf("order %d: %v", i, err)
		}
		actual[i] = *o.StockBucket
	}
	if actual[0] != actual[1] || actual[2] != actual[3] || actual[0] == actual[2] {
		t.Fatalf("unexpected batch assignment %v", actual)
	}
	// Each bucket has one unit. The last two buyers can only succeed individually.
	if ok, err := s.persistOrderBatch(ctx, events[4:]); ok || !errors.Is(err, errInventoryMismatch) {
		t.Fatalf("short bucket did not roll back: written=%v err=%v", ok, err)
	}
	if ok, err := s.persistOrderBatch(ctx, events[:2]); ok || !duplicateKey(err) {
		t.Fatalf("replay did not roll back: written=%v err=%v", ok, err)
	}
	assertBalance(4, 4, 1, 1)
	for _, e := range events {
		if err := s.persistOrder(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	assertBalance(6, 6, 0, 0)
	// Pick a buyer whose actual debit differs from the original user routing.
	i := 0
	if actual[i] == s.preferredStockBucket(events[i].UserID, a.StockBuckets) {
		i++
	}
	for range 2 {
		order, err := s.cancelOrder(ctx, events[i], reasonUserCancelled)
		if err != nil || order.Status != statusCancelled || order.StockBucket == nil || *order.StockBucket != actual[i] {
			t.Fatalf("cancel order=%+v err=%v", order, err)
		}
		if err := s.persistOrder(ctx, events[i]); err != nil {
			t.Fatal(err)
		}
		assertBalance(6, 5, 1-int(actual[i]), int(actual[i]))
	}
}

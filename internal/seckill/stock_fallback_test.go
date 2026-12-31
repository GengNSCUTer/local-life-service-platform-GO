package seckill

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"slices"
	"testing"
	"time"

	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func TestStockFallbackRanges(t *testing.T) {
	for _, spread := range []bool{false, true} {
		s := &Service{layout: Layout{StockBucketSpread: spread}}
		for count := uint8(1); count <= 32; count++ {
			for user := uint64(1); user <= 1024; user++ {
				preferred := s.preferredStockBucket(user, count)
				start := preferred
				if spread {
					start = uint8((stockBucketHash(user) >> 32) % uint64(count))
				}
				var want, got []uint8
				for offset := range count {
					if b := (start + offset) % count; b != preferred {
						want = append(want, b)
					}
				}
				for _, r := range s.stockFallbackRanges(user, preferred, count) {
					for b := r.first; b < r.end; b++ {
						if b != preferred {
							got = append(got, b)
						}
					}
				}
				if !slices.Equal(got, want) {
					t.Fatalf("spread=%t count=%d user=%d got %v, want %v", spread, count, user, got, want)
				}
			}
		}
	}
}

func TestMySQLStockFallback(t *testing.T) {
	dsn := os.Getenv("HMDP_SECKILL_TEST_DSN")
	if dsn == "" {
		t.Skip("set HMDP_SECKILL_TEST_DSN to an isolated database with current seckill migrations")
	}
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	now := time.Now().UTC().Truncate(time.Millisecond)
	id := uint64(now.UnixNano())
	other := id - 1
	err = db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		for _, voucher := range []uint64{id, other} {
			if err := InsertActivity(tx, Activity{ID: voucher, TotalStock: 4, RemainingStock: 4, StockBuckets: 4,
				StartsAt: now, EndsAt: now.Add(time.Minute)}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		for _, query := range []string{
			"DELETE r FROM seckill_order_resolutions r JOIN seckill_orders o ON o.id = r.order_id WHERE o.voucher_id IN (?, ?)",
			"DELETE FROM seckill_order_claims WHERE voucher_id IN (?, ?)",
			"DELETE FROM seckill_orders WHERE voucher_id IN (?, ?)",
			"DELETE FROM seckill_stock_buckets WHERE voucher_id IN (?, ?)",
			"DELETE FROM seckill_activities WHERE id IN (?, ?)",
		} {
			if err := db.WithContext(cleanup).Exec(query, id, other).Error; err != nil {
				t.Error(err)
			}
		}
	}()

	s := &Service{db: db}
	event := func(user uint64) orderEvent {
		return orderEvent{Version: 1, ID: redisShard(0).newOrderID(), VoucherID: id, UserID: user, CreatedAt: now}
	}
	assertStock := func(voucher uint64, want ...int) {
		t.Helper()
		var got []int
		err := db.WithContext(ctx).Table("seckill_stock_buckets").Where("voucher_id = ?", voucher).
			Order("bucket").Pluck("remaining_stock", &got).Error
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("stock=%v want %v err=%v", got, want, err)
		}
	}
	assertAbsent := func(e orderEvent) {
		t.Helper()
		var orders, claims int
		err := db.WithContext(ctx).Raw(`SELECT (SELECT COUNT(*) FROM seckill_orders WHERE id = ?),
			(SELECT COUNT(*) FROM seckill_order_claims WHERE voucher_id = ? AND user_id = ?)`,
			e.ID, id, e.UserID).Row().Scan(&orders, &claims)
		if err != nil || orders != 0 || claims != 0 {
			t.Fatalf("rollback left orders=%d claims=%d err=%v", orders, claims, err)
		}
	}
	confirm := func(e orderEvent, want uint8) {
		t.Helper()
		if err := s.persistOrder(ctx, e); err != nil {
			t.Fatal(err)
		}
		o, err := loadOrder(ctx, db, e.ID)
		if err != nil || o.StockBucket == nil || *o.StockBucket != want {
			t.Fatalf("expected recorded bucket %d, err=%v", want, err)
		}
	}

	confirm(event(2), 2)
	// Spread user 3 prefers bucket 2 but retries at 0 instead of 3.
	spread := &Service{db: db, layout: Layout{StockBucketSpread: true}}
	probe := event(3)
	rollback := errors.New("rollback after recording fallback")
	options := &sql.TxOptions{Isolation: sql.LevelReadCommitted}
	err = db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := spread.persistBucketOrder(tx, probe.order(statusConfirmed), 4); err != nil {
			return err
		}
		o, err := loadOrder(ctx, tx, probe.ID)
		if err != nil {
			return err
		}
		if o.StockBucket == nil || *o.StockBucket != 0 {
			return errors.New("spread fallback did not record bucket 0")
		}
		return rollback
	}, options)
	if !errors.Is(err, rollback) {
		t.Fatal(err)
	}
	assertAbsent(probe)
	assertStock(id, 1, 1, 0, 1)

	confirm(event(6), 3)
	confirm(event(10), 0)
	last := event(14)
	t.Run("locked last unit", func(t *testing.T) {
		tx := db.WithContext(ctx).Begin(options)
		if tx.Error != nil {
			t.Fatal(tx.Error)
		}
		defer tx.Rollback()
		order := last.order(statusConfirmed)
		if bucket, err := s.lockFallbackBucket(tx, order, 2, 4); err != nil || bucket != 1 {
			t.Fatalf("locked bucket=%d err=%v", bucket, err)
		}
		// The search passed empty buckets 3 and 0 before finding bucket 1.
		// Another transaction must still be able to lock those rows.
		contender := db.WithContext(ctx).Begin(options)
		if contender.Error != nil {
			t.Fatal(contender.Error)
		}
		defer contender.Rollback()
		var empty []uint8
		err := contender.Raw(`SELECT bucket FROM seckill_stock_buckets
			WHERE voucher_id = ? AND bucket IN (0, 3) FOR UPDATE NOWAIT`, id).Scan(&empty).Error
		if err != nil || len(empty) != 2 {
			t.Fatalf("empty buckets remained locked: %v", err)
		}
		wait, stop := context.WithTimeout(ctx, 250*time.Millisecond)
		defer stop()
		_, err = s.lockFallbackBucket(contender.WithContext(wait), order, 2, 4)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected to wait for last unit, got %v", err)
		}
	})
	confirm(last, 1)
	out := event(18)
	if err := s.persistOrder(ctx, out); !errors.Is(err, errInventoryMismatch) {
		t.Fatalf("empty inventory: %v", err)
	}
	assertAbsent(out)
	assertStock(id, 0, 0, 0, 0)
	assertStock(other, 1, 1, 1, 1)
	if _, err := s.cancelOrder(ctx, last, reasonUserCancelled); err != nil {
		t.Fatal(err)
	}
	assertStock(id, 0, 1, 0, 0)
	confirm(out, 1)
	assertStock(id, 0, 0, 0, 0)
}

package seckill

import (
	"context"
	"fmt"
	"math"
	"os"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// Run on an otherwise idle, disposable MySQL instance. Sequences with 95% of
// IDs congruent modulo 32 reproduce the original preferred-bucket hotspot.
func TestMySQLStockSkew(t *testing.T) {
	dsn := os.Getenv("HMDP_SECKILL_SKEW_DSN")
	if dsn == "" {
		t.Skip("set HMDP_SECKILL_SKEW_DSN to a disposable database with current migrations")
	}
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent), SkipDefaultTransaction: true})
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	parallelism := skewTestInt(t, "HMDP_SECKILL_SKEW_PARALLELISM", 24, 64)
	batchSize := skewTestInt(t, "HMDP_SECKILL_SKEW_BATCH", 4, 4)
	pool.SetMaxOpenConns(parallelism)
	pool.SetMaxIdleConns(parallelism)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	const stock = 8000
	spread := os.Getenv("SECKILL_MYSQL_BUCKET_SPREAD") == "true"
	patterns := []bool{false, true}
	if os.Getenv("HMDP_SECKILL_SKEW_UNIFORM_ONLY") == "true" {
		patterns = patterns[:1]
	}
	for _, skewed := range patterns {
		t.Run(fmt.Sprintf("skew=%t", skewed), func(t *testing.T) {
			now := time.Now().UTC().Truncate(time.Millisecond)
			activity := Activity{ID: uint64(now.UnixNano()) + uint64(time.Now().Nanosecond()), TotalStock: stock,
				RemainingStock: stock, StockBuckets: 32, StartsAt: now.Add(-time.Minute), EndsAt: now.Add(time.Minute)}
			if err := db.WithContext(ctx).Transaction(func(tx *gorm.DB) error { return InsertActivity(tx, activity) }); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				for _, table := range []string{"seckill_order_claims", "seckill_orders", "seckill_stock_buckets", "seckill_activities"} {
					column := "voucher_id"
					if table == "seckill_activities" {
						column = "id"
					}
					if err := db.Exec("DELETE FROM "+table+" WHERE "+column+" = ?", activity.ID).Error; err != nil {
						t.Error(err)
					}
				}
			})
			events := make([]orderEvent, stock)
			for i := range events {
				id := uint64(i + 1)
				if skewed && i%20 != 0 {
					id *= 32
				} else if skewed {
					id = id*32 + uint64(i/20%31+1)
				}
				events[i] = orderEvent{Version: 1, ID: activity.RedisShard.newOrderID(), VoucherID: activity.ID, UserID: id, CreatedAt: now}
			}
			service := &Service{db: db, layout: Layout{StockBucketSpread: spread}}
			if _, err := service.orderInventoryLayout(ctx, activity.ID); err != nil {
				t.Fatal(err)
			}
			var fallbacks, tailFallbacks, cursor atomic.Int64
			var workers sync.WaitGroup
			var errors atomic.Int64
			latencies := make([]time.Duration, stock)
			started := time.Now()
			beforeWaits, beforeWaitMS := mysqlSkewLockStats(t, db)
			for range parallelism {
				workers.Go(func() {
					for end := int(cursor.Add(int64(batchSize))); end <= len(events); end = int(cursor.Add(int64(batchSize))) {
						begin := end - batchSize
						start := time.Now()
						written, err := service.persistOrderBatch(ctx, events[begin:end])
						if !written || err != nil {
							fallbacks.Add(1)
							if begin >= stock*9/10 {
								tailFallbacks.Add(1)
							}
							for _, event := range events[begin:end] {
								for attempt := 0; ; attempt++ {
									err := service.persistOrder(ctx, event)
									if err == nil {
										break
									}
									if attempt == 4 {
										if errors.Add(1) <= 3 {
											t.Errorf("confirm order %s: %v", event.ID, err)
										}
										break
									}
								}
							}
						}
						latency := time.Since(start)
						for i := begin; i < end; i++ {
							latencies[i] = latency
						}
					}
				})
			}
			workers.Wait()
			elapsed := time.Since(started)
			afterWaits, afterWaitMS := mysqlSkewLockStats(t, db)
			var remaining, confirmed, claims int64
			err := db.Raw(`SELECT (SELECT SUM(remaining_stock) FROM seckill_stock_buckets WHERE voucher_id = ?),
                (SELECT COUNT(*) FROM seckill_orders WHERE voucher_id = ? AND status = 'confirmed'),
                (SELECT COUNT(*) FROM seckill_order_claims WHERE voucher_id = ?)`, activity.ID, activity.ID, activity.ID).
				Row().Scan(&remaining, &confirmed, &claims)
			if err != nil || remaining != 0 || confirmed != stock || claims != confirmed || errors.Load() != 0 {
				t.Fatalf("remaining=%d confirmed=%d claims=%d failed=%d error=%v", remaining, confirmed, claims, errors.Load(), err)
			}
			slices.Sort(latencies)
			p99 := latencies[int(math.Ceil(float64(stock)*0.99))-1]
			t.Logf("spread=%t parallel=%d batch=%d confirmed=%d elapsed=%s throughput=%.0f/s window_p99=%s fallbacks=%d/%d tail_fallbacks=%d waits=%d wait_ms=%d",
				spread, parallelism, batchSize, confirmed, elapsed, float64(stock)/elapsed.Seconds(), p99, fallbacks.Load(), stock/batchSize, tailFallbacks.Load(),
				afterWaits-beforeWaits, afterWaitMS-beforeWaitMS)
		})
	}
}

func mysqlSkewLockStats(t *testing.T, db *gorm.DB) (int64, int64) {
	t.Helper()
	var waits, waitMS int64
	if err := db.Raw(`SELECT MAX(IF(VARIABLE_NAME='Innodb_row_lock_waits', CAST(VARIABLE_VALUE AS UNSIGNED), NULL)),
        MAX(IF(VARIABLE_NAME='Innodb_row_lock_time', CAST(VARIABLE_VALUE AS UNSIGNED), NULL))
        FROM performance_schema.global_status WHERE VARIABLE_NAME IN ('Innodb_row_lock_waits','Innodb_row_lock_time')`).Row().Scan(&waits, &waitMS); err != nil {
		t.Fatal(err)
	}
	return waits, waitMS
}

func skewTestInt(t *testing.T, name string, defaultValue, maximum int) int {
	t.Helper()
	value := os.Getenv(name)
	if value == "" {
		return defaultValue
	}
	number, err := strconv.Atoi(value)
	if err != nil || number < 1 || number > maximum {
		t.Fatalf("%s must be between 1 and %d", name, maximum)
	}
	return number
}

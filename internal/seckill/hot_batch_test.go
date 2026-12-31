package seckill

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func hotBatchService() *Service {
	a := admissionFixture()
	a.HotBatchBucket = true
	return New(nil, nil, nil, time.Minute, a, Layout{Sharded: true, Cluster: &redis.ClusterClient{}})
}

func TestHotBatchRouting(t *testing.T) {
	hot := Activity{ID: 9900, RedisShard: activityShard(9900), StockBuckets: 16}
	cases := map[string]func(*Service, *Activity){
		"off":                     func(s *Service, _ *Activity) { s.admission.HotBatchBucket = false },
		"reserve off":             func(s *Service, _ *Activity) { s.admission.ReserveEnabled = false },
		"same shard ordinary":     func(_ *Service, a *Activity) { a.ID = 9916 },
		"one bucket":              func(_ *Service, a *Activity) { a.StockBuckets = 1 },
		"unexpected bucket count": func(_ *Service, a *Activity) { a.StockBuckets = 33 },
		"shared":                  func(_ *Service, a *Activity) { a.RedisShard = 0 },
		"sub-shard":               func(_ *Service, a *Activity) { a.RedisSubShards = 4 },
		"rebalance":               func(_ *Service, a *Activity) { a.RedisRebalance = true },
		"pilot":                   func(_ *Service, a *Activity) { a.growthShopID = 8 },
		"pilot without growth": func(s *Service, a *Activity) {
			s.redemptionSchema = true
			s.redemptionKinds[a.ID%1024].Store(&redemptionKind{ID: a.ID, Pilot: true})
		},
	}
	if !hotBatchService().canCombineHotOrders(t.Context(), hot) {
		t.Fatal("expected eligible hot sale")
	}
	for name, change := range cases {
		t.Run(name, func(t *testing.T) {
			s, a := hotBatchService(), hot
			change(s, &a)
			if s.canCombineHotOrders(t.Context(), a) {
				t.Fatal("unexpected hot routing")
			}
		})
	}
}

func TestHotBatchDistribution(t *testing.T) {
	var b hotBatchBuckets
	var wg sync.WaitGroup
	pending := make(chan uint8, 64)
	for range cap(pending) {
		wg.Go(func() {
			pending <- b.acquire(16, 3)
		})
	}
	wg.Wait()
	close(pending)
	for i := range 16 {
		if b.active[i] != 4 || b.assigned[i] != 12 {
			t.Fatalf("bucket %d: %d active, %d assigned", i, b.active[i], b.assigned[i])
		}
	}
	for bucket := range pending {
		b.release(bucket)
	}
	b.assigned[7]--
	if got := b.acquire(16, 4); got != 7 {
		t.Fatalf("did not break tie by least assigned, got %d", got)
	}
	b.release(7)
}

// Capture the real GORM order rows and conditional stock writes without a DB.
type hotBatchPool struct {
	gorm.ConnPool
	tx *hotBatchTx
}

func (p hotBatchPool) BeginTx(ctx context.Context, _ *sql.TxOptions) (gorm.ConnPool, error) {
	return p.tx, ctx.Err()
}

type hotBatchTx struct {
	gorm.ConnPool
	fail                  string
	updates               [][]any
	committed, rolledBack bool
}

func (tx *hotBatchTx) Commit() error {
	if tx.fail == "commit" {
		return errors.New("commit response lost")
	}
	tx.committed = true
	return nil
}
func (tx *hotBatchTx) Rollback() error { tx.rolledBack = true; return nil }
func (tx *hotBatchTx) ExecContext(_ context.Context, query string, args ...any) (sql.Result, error) {
	if strings.HasPrefix(query, "UPDATE") {
		tx.updates = append(tx.updates, args)
		if tx.fail == "empty" {
			return driver.RowsAffected(0), nil
		}
	}
	if tx.fail == "replay" {
		return nil, &mysqldriver.MySQLError{Number: 1062}
	}
	return driver.RowsAffected(1), nil
}

func TestHotBatchTransaction(t *testing.T) {
	for _, mode := range []string{"combined", "off", "one hot", "empty", "replay", "commit", "canceled"} {
		t.Run(mode, func(t *testing.T) {
			tx := &hotBatchTx{fail: mode}
			db, err := gorm.Open(mysql.New(mysql.Config{Conn: hotBatchPool{tx: tx}, SkipInitializeWithVersion: true}),
				&gorm.Config{DisableAutomaticPing: true, Logger: logger.Discard})
			if err != nil {
				t.Fatal(err)
			}
			var rows []Order
			if err := db.Callback().Create().Before("gorm:create").Register("test:orders", func(q *gorm.DB) {
				if orders, ok := q.Statement.Dest.(*[]Order); ok {
					rows = *orders
				}
			}); err != nil {
				t.Fatal(err)
			}
			s := hotBatchService()
			s.admission.HotBatchBucket = mode != "off"
			s.db = db
			reg := prometheus.NewRegistry()
			s.RegisterMetrics(reg, true)
			var events []orderEvent
			vouchers := []uint64{9900, 9916, 9900}
			if mode == "one hot" {
				vouchers[2] = 9901
			}
			for i, v := range vouchers {
				a := Activity{ID: v, RedisShard: activityShard(v), StockBuckets: 16}
				s.inventoryLayouts[v%1024].Store(&a)
				events = append(events, orderEvent{Version: 1, ID: a.RedisShard.newOrderID(), VoucherID: v, UserID: uint64(i + 1), CreatedAt: time.Now()})
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if mode == "canceled" {
				cancel()
			}
			written, err := s.persistOrderBatch(ctx, events)
			if s.hotBuckets.active != [32]int{} {
				t.Fatal("leaked in-flight transaction")
			}
			if written != tx.committed || written != (err == nil) {
				t.Fatalf("written %v committed %v err %v", written, tx.committed, err)
			}
			var count float64
			families, gatherErr := reg.Gather()
			if gatherErr != nil {
				t.Fatal(gatherErr)
			}
			for _, f := range families {
				if f.GetName() == "hmdp_seckill_mysql_hot_batch_bucket_orders_total" {
					count = f.Metric[0].Counter.GetValue()
				}
			}
			if mode != "combined" && count != 0 {
				t.Fatalf("unexpected combined count %v", count)
			}
			switch mode {
			case "combined":
				if err != nil || count != 2 || len(tx.updates) != 2 || *rows[1].StockBucket != 2 || *rows[0].StockBucket != *rows[2].StockBucket {
					t.Fatalf("count=%v updates=%v err=%v", count, tx.updates, err)
				}
				args := tx.updates[0]
				if args[0] != 2 || args[1] != uint64(9900) || args[2] != *rows[0].StockBucket || args[3] != 2 {
					t.Fatalf("wrong hot debit %v", args)
				}
				if err := db.Transaction(func(q *gorm.DB) error { return restoreOrderStock(q, rows[2]) }); err != nil {
					t.Fatal(err)
				}
				refund := tx.updates[2]
				if refund[0] != uint64(9900) || refund[1] != *rows[2].StockBucket {
					t.Fatalf("wrong bucket restored %v", refund)
				}
			case "off", "one hot":
				if err != nil || len(tx.updates) != 3 || *rows[0].StockBucket != 1 || *rows[2].StockBucket != 3 {
					t.Fatalf("original routing lost: %v %v", tx.updates, err)
				}
			case "canceled":
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("expected cancellation, got %v", err)
				}
			default:
				expected := map[string]batchDecision{"empty": "stock_mismatch", "replay": "duplicate_key", "commit": "persist_error"}
				if !tx.rolledBack || batchFallback(err) != expected[mode] {
					t.Fatalf("rollback=%v failure=%v", tx.rolledBack, err)
				}
			}
		})
	}
}

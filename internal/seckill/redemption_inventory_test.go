package seckill

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/paymentsaga"
	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// Run on isolated Trade and Redis with no background consumer. Deliver the
// actual Redis payload directly to the order consumer, and inject simulated
// payment results at the Trade boundary. Neither step requires a broker.
func TestRedemptionInventoryLifecycle(t *testing.T) {
	dsn := redemptionTestDSN(t)
	addr := os.Getenv("HMDP_SECKILL_TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("set HMDP_SECKILL_TEST_REDIS_ADDR for an isolated Redis without workers")
	}
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{Logger: logger.Discard})
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	cache := redis.NewClient(&redis.Options{Addr: addr, Password: os.Getenv("REDIS_PASSWORD")})
	defer cache.Close()

	for _, tc := range []struct {
		name   string
		layout Layout
	}{
		{"legacy_stock", Layout{}},
		{"bucketed_stock", Layout{Sharded: true, StockBuckets: 2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			f := seedRedemptionInventory(t, db, cache, tc.layout)
			buyer := f.shop + 10
			paused := New(db, cache, slog.Default(), time.Minute, Admission{}, tc.layout)
			f.must(paused.EnablePayment(ctx, true, time.Hour))
			f.must(paused.EnableRedemption(ctx))

			audit := func(confirmed, buyers int64) {
				t.Helper()
				got, err := paused.AuditInventory(ctx, f.voucher)
				f.must(err)
				if got.Status != auditConsistent || got.TotalStock != 2 || got.MySQLRemaining != 2-confirmed ||
					got.ConfirmedOrders != confirmed || got.MySQLClaims != confirmed || got.PendingResolutions != 0 ||
					got.RedisRemaining == nil || *got.RedisRemaining != 2-buyers || got.RedisBuyers == nil || *got.RedisBuyers != buyers {
					t.Fatalf("want %d confirmations, %d Redis buyers and consistent inventory, got %+v", confirmed, buyers, got)
				}
			}
			purchase := func() (orderEvent, Payment) {
				t.Helper()
				submission := f.Submit(ctx, f.voucher, buyer)
				id := submission.OrderID
				if submission.Outcome != "accepted" || !ValidOrderID(id) {
					t.Fatalf("submit: %+v", submission)
				}
				t.Cleanup(func() {
					cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
					defer stop()
					if err := f.finalize(cleanup, id); err != nil {
						t.Error(err)
					}
					if err := cache.Del(cleanup, orderShard(id).prefix()+"resolution:"+id).Err(); err != nil {
						t.Error(err)
					}
				})
				f.check(0, "SELECT COUNT(*) FROM seckill_orders WHERE id=?", id)
				pending, err := paused.FindOrder(ctx, id, buyer)
				f.must(err)
				if pending.Status != statusPending || pending.RedemptionStatus != "" {
					t.Fatalf("Redis-only order %+v", pending)
				}
				if retry := paused.Submit(ctx, f.voucher, buyer); retry.Outcome != "duplicate" || retry.OrderID != id {
					t.Fatalf("paused duplicate: %+v, want %s", retry, id)
				}
				if denied := paused.Submit(ctx, f.voucher, buyer+1); denied.Outcome != "redemption_sales_closed" || denied.OrderID != "" {
					t.Fatalf("new reservation during pause: %+v", denied)
				}
				audit(0, 1)
				event, payload, err := f.reservation(ctx, id)
				f.must(err)
				if event.UserID != buyer || event.VoucherID != f.voucher {
					t.Fatal("wrong buyer or voucher in reservation")
				}
				f.must(paused.processMessage(ctx, &kafka.Writer{}, kafka.Message{Key: []byte(id), Value: payload}))
				p, err := paused.StartPayment(ctx, id, buyer, "")
				f.must(err)
				f.must(db.Transaction(func(tx *gorm.DB) error { return paused.ApplyPaymentResult(tx, p.event(paymentsaga.Capture, id)) }))
				got, err := paused.FindOrder(ctx, id, buyer)
				f.must(err)
				if got.Status != statusConfirmed || got.PaymentStatus != paymentPaid || got.RedemptionStatus != "available" {
					t.Fatalf("captured order %+v", got)
				}
				audit(1, 1)
				return event, p
			}

			first, p := purchase()
			cancelled, err := paused.CancelOrder(ctx, first.ID, buyer)
			f.must(err)
			if cancelled.CompensationPending || cancelled.Order.Status != statusCancelled ||
				cancelled.Order.PaymentStatus != paymentRefunding || cancelled.Order.RedemptionStatus != "void" {
				t.Fatalf("cancel: %+v", cancelled)
			}
			f.check(1, `SELECT COUNT(*) FROM seckill_order_resolutions WHERE order_id=? AND reason='user_cancelled'
				AND redis_synced=TRUE AND attempts=1`, first.ID)
			f.check(1, "SELECT COUNT(*) FROM payment_event_outbox WHERE order_id=? AND event_id=?", first.ID, paymentsaga.Refund+":"+p.PaymentID)
			audit(0, 0)
			f.must(db.Transaction(func(tx *gorm.DB) error { return paused.ApplyPaymentResult(tx, p.event(paymentsaga.Refunded, first.ID)) }))

			// Reuse the released claim. An old cancellation retry cannot
			// replenish this new order or erase its buyer mapping.
			second, _ := purchase()
			if second.ID == first.ID {
				t.Fatal("reused cancelled order ID")
			}
			reason, err := paused.syncResolution(ctx, first)
			f.must(err)
			if reason != reasonUserCancelled {
				t.Fatalf("sync resolution: %s", reason)
			}
			retry, err := paused.CancelOrder(ctx, first.ID, buyer)
			f.must(err)
			if retry.CompensationPending || retry.Order.RedemptionStatus != "void" || retry.Order.PaymentStatus != paymentRefunded {
				t.Fatalf("cancel retry: %+v", retry)
			}
			code, err := paused.IssueVoucherCode(ctx, second.ID, buyer)
			f.must(err)
			_, err = paused.RedeemVoucher(ctx, f.owner, f.shop, code.Code, "inventory")
			f.must(err)
			if _, err = paused.CancelOrder(ctx, second.ID, buyer); !errors.Is(err, ErrOrderState) {
				t.Fatalf("cancel after redemption: %v", err)
			}
			f.check(0, "SELECT COUNT(*) FROM seckill_order_resolutions WHERE order_id=?", second.ID)
			f.check(0, "SELECT COUNT(*) FROM payment_event_outbox WHERE order_id=? AND event_id LIKE 'refund_requested:%'", second.ID)
			f.check(1, "SELECT COUNT(*) FROM voucher_entitlements WHERE order_id=? AND status='redeemed'", second.ID)
			mapping, err := cache.HGet(ctx, orderShard(second.ID).activity(f.voucher)+":buyers", strconv.FormatUint(buyer, 10)).Result()
			f.must(err)
			if mapping != second.ID {
				t.Fatal("compensation removed the new buyer claim")
			}
			audit(1, 1)
		})
	}
}

func seedRedemptionInventory(t *testing.T, db *gorm.DB, cache *redis.Client, layout Layout) *redemptionFixture {
	t.Helper()
	ctx := t.Context()
	shop := uint64(time.Now().UnixNano())
	f := &redemptionFixture{t: t, Service: New(db, cache, slog.Default(), time.Minute, Admission{}, layout), shop: shop, owner: shop + 1}
	f.must(f.EnablePayment(ctx, true, time.Hour))
	f.must(f.EnableRedemption(ctx))
	f.EnableRedemptionSales()
	now := time.Now().UTC().Truncate(time.Millisecond)
	var activity Activity
	f.must(db.Transaction(func(tx *gorm.DB) error {
		f.must(tx.Exec("INSERT INTO merchant_shops (shop_id,owner_id) VALUES (?,?)", shop, f.owner).Error)
		f.must(tx.Exec("INSERT INTO tb_voucher (shop_id,title,type,pay_value) VALUES (?, 'redemption inventory', 1, 500)", shop).Error)
		f.must(tx.Raw("SELECT LAST_INSERT_ID()").Row().Scan(&f.voucher))
		activity = f.ConfigureActivity(Activity{ID: f.voucher, TotalStock: 2, RemainingStock: 2, StartsAt: now.Add(-time.Hour), EndsAt: now.Add(time.Hour)})
		f.must(InsertActivity(tx, activity))
		f.must(tx.Exec("INSERT INTO voucher_seckill_links (voucher_id) VALUES (?)", f.voucher).Error)
		f.must(tx.Exec("INSERT INTO voucher_stock_init_tasks (voucher_id,status,due_at) VALUES (?,'ready',NULL)", f.voucher).Error)
		return tx.Exec("INSERT INTO voucher_redemption_rules (voucher_id,shop_id,valid_from,valid_until) VALUES (?,?,?,?)",
			f.voucher, shop, activity.StartsAt, activity.EndsAt).Error
	}))
	t.Cleanup(func() {
		if err := db.Transaction(func(tx *gorm.DB) error {
			for _, table := range []string{"redemption_receipts", "redemption_codes", "voucher_entitlements", "voucher_redemption_rules"} {
				if err := tx.Exec("DELETE FROM "+table+" WHERE shop_id=?", shop).Error; err != nil {
					return err
				}
			}
			for _, table := range []string{"payment_event_outbox", "trade_payment_attempts", "seckill_order_resolutions", "seckill_order_claims"} {
				if err := tx.Exec("DELETE FROM "+table+" WHERE order_id IN (SELECT id FROM seckill_orders WHERE voucher_id=?)", f.voucher).Error; err != nil {
					return err
				}
			}
			for _, table := range []string{"seckill_inventory_audits", "seckill_orders", "voucher_seckill_links", "seckill_stock_buckets"} {
				if err := tx.Exec("DELETE FROM "+table+" WHERE voucher_id=?", f.voucher).Error; err != nil {
					return err
				}
			}
			for _, table := range []string{"seckill_activities", "tb_voucher"} {
				if err := tx.Exec("DELETE FROM "+table+" WHERE id=?", f.voucher).Error; err != nil {
					return err
				}
			}
			return tx.Exec("DELETE FROM merchant_shops WHERE shop_id=?", shop).Error
		}); err != nil {
			t.Errorf("cleanup inventory fixture: %v", err)
		}
	})
	// Seed an already-open activity; all stock mutations below are performed
	// by the production reservation and compensation scripts.
	key := activity.RedisShard.activity(f.voucher)
	n, err := cache.Exists(ctx, key, key+":buyers").Result()
	f.must(err)
	if n != 0 {
		t.Fatal("Redis activity collision")
	}
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if err := cache.Del(cleanup, key, key+":buyers").Err(); err != nil {
			t.Error(err)
		}
	})
	f.must(cache.HSet(ctx, key, "stock", activity.TotalStock, "starts_at", activity.StartsAt.UnixMilli(), "ends_at", activity.EndsAt.UnixMilli()).Err())
	return f
}

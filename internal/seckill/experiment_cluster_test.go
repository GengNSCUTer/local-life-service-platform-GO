package seckill

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/paymentsaga"
	driver "github.com/go-sql-driver/mysql"
	"gorm.io/gorm"
)

// Run after 035 on P5's worker-free cluster. V3 has its own activity and
// quotas, created before opening the sale. No keys of the V2 sale are reused.
func TestExperimentClusterLifecycle(t *testing.T) {
	dsn := os.Getenv("HMDP_EXPERIMENT_TEST_DSN")
	const nodes = "HMDP_SECKILL_CLUSTER_TEST_ADDRS"
	if dsn == "" || os.Getenv(nodes) == "" {
		t.Skip("set HMDP_EXPERIMENT_TEST_DSN and HMDP_SECKILL_CLUSTER_TEST_ADDRS for isolated Trade 035 and Redis Cluster")
	}
	cfg, err := driver.ParseDSN(dsn)
	if err != nil || cfg.DBName != "p3trade" {
		t.Fatal("experiment cluster fixture requires p3trade")
	}
	t.Setenv("HMDP_REDEMPTION_TEST_DSN", dsn)
	nearbyInventoryEnv(t, nodes)
	for _, version := range []string{"V2", "V3"} {
		t.Run(version, func(t *testing.T) {
			ctx := t.Context()
			p5 := newRestockFixture(t)
			base := p5.redemptionFixture
			if version == "V3" {
				base = seedExperimentSubShards(t, p5)
			}
			t.Cleanup(func() {
				if err := base.db.Exec("DELETE FROM voucher_entitlements WHERE voucher_id=?", base.voucher).Error; err != nil {
					t.Error(err)
				}
			})
			f := initializeExperimentFixture(t, base)
			a, err := f.orderInventoryLayout(ctx, f.voucher)
			f.must(err)
			if version == "V3" {
				if !a.RedisReady || a.RedisSubShards != 4 {
					t.Fatal("V3 activity unprepared")
				}
				var users []uint64
				f.must(f.db.Raw("SELECT user_id FROM growth_assignments WHERE experiment_id=? AND arm='control' ORDER BY user_id", f.shop).Scan(&users).Error)
				for _, id := range users {
					if a.routeFor(id) != a.routeFor(f.buyer) && id%2 != f.buyer%2 {
						f.plain = id
						break
					}
				}
				if a.routeFor(f.plain) == a.routeFor(f.buyer) {
					t.Fatal("missing distinct V3 buyer routes")
				}
			}
			discounted := f.accepted(f.buy())
			plain := f.accepted(f.Submit(ctx, f.voucher, f.plain))
			batch := []orderEvent{discounted, plain}
			for _, e := range batch {
				marker := plainMarker
				if e.UserID == f.buyer {
					marker = offerMarker
				}
				if !strings.HasPrefix(e.ID, version+"-") || !a.accepts(e) || experimentMarker(e.ID) != marker {
					t.Fatal("wrong reservation marker or route")
				}
				pending, err := f.FindOrder(ctx, e.ID, e.UserID)
				f.must(err)
				if pending.Status != statusPending {
					t.Fatal("lost pending reservation")
				}
			}
			if got := f.buy(); got.Outcome != "duplicate" || got.OrderID != discounted.ID {
				t.Fatalf("pending retry: %s", got.Outcome)
			}
			if got := f.Submit(ctx, f.voucher, f.buyer); got.Outcome != "offer_conflict" || got.OrderID != "" {
				t.Fatalf("pending price change: %s", got.Outcome)
			}
			// Commit from backup on the real order route.
			f.must(f.shardRedis.Del(ctx, orderKey(discounted.ID)).Err())
			wrote, err := f.persistOrderBatch(ctx, batch)
			f.must(err)
			if !wrote {
				t.Fatal("mixed cluster batch rejected")
			}
			f.check(int(a.TotalStock)-2, "SELECT SUM(remaining_stock) FROM seckill_stock_buckets WHERE voucher_id=?", f.voucher)
			for _, e := range batch {
				f.must(f.finalize(ctx, e.ID))
				f.must(f.persistOrder(ctx, e))
				want := uint64(1500)
				if e.UserID == f.buyer {
					want = 1000
				}
				p, err := f.StartPayment(ctx, e.ID, e.UserID, "first")
				f.must(err)
				if p.Amount != want {
					t.Fatalf("payment amount %d want %d", p.Amount, want)
				}
				apply := func(kind string) {
					f.must(f.db.Transaction(func(tx *gorm.DB) error { return f.ApplyPaymentResult(tx, p.event(kind, e.ID)) }))
				}
				apply(paymentsaga.Capture)
				cancel, err := f.CancelOrder(ctx, e.ID, e.UserID)
				f.must(err)
				if cancel.CompensationPending || cancel.Order.Status != statusCancelled {
					t.Fatal("incomplete cluster compensation")
				}
				apply(paymentsaga.Refunded)
				f.check(1, "SELECT COUNT(*) FROM trade_payment_attempts WHERE order_id=? AND status='refunded' AND amount=?", e.ID, want)
				t.Logf("order=%s captured=%d refunded=%d", e.ID, p.Amount, want)
			}
			f.check(1, "SELECT COUNT(*) FROM growth_order_bindings WHERE order_id=?", discounted.ID)
			f.check(1, "SELECT COUNT(*) FROM growth_experiments WHERE id=? AND reserved_count=1 AND reserved_cents=500", f.shop)
			f.check(int(a.TotalStock), "SELECT SUM(remaining_stock) FROM seckill_stock_buckets WHERE voucher_id=?", f.voucher)
			for i := range max(a.RedisSubShards, 1) {
				route, quota := a.RedisShard, a.TotalStock
				if a.RedisSubShards > 0 {
					route, quota = a.subShard(i), a.subShardQuota(i)
				}
				key := route.activity(a.ID)
				stock, err := f.shardRedis.HGet(ctx, key, "stock").Int()
				f.must(err)
				buyers, err := f.shardRedis.HLen(ctx, key+":buyers").Result()
				f.must(err)
				if stock != int(quota) || buyers != 0 {
					t.Fatalf("route=%d stock=%d want=%d buyers=%d", route, stock, quota, buyers)
				}
			}
		})
	}
}

func seedExperimentSubShards(t *testing.T, p5 *restockFixture) *redemptionFixture {
	t.Helper()
	ctx := t.Context()
	service := New(p5.db, nil, p5.logger, time.Minute, Admission{}, Layout{Sharded: true, SubShardsEnabled: true, StockBuckets: 2, Cluster: p5.shardRedis})
	f := &redemptionFixture{Service: service, t: t, shop: p5.shop, owner: p5.owner}
	f.must(f.EnablePayment(ctx, true, time.Hour))
	f.must(f.EnableRedemption(ctx))
	f.EnableRedemptionSales()
	now := time.Now().UTC().Truncate(time.Millisecond)
	a := Activity{TotalStock: 8, RemainingStock: 8, StartsAt: now.Add(5 * time.Second), EndsAt: now.Add(time.Hour), RedisSubShards: 4}
	f.must(f.ValidateRedisSubShards(a))
	f.must(f.db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Exec("INSERT INTO tb_voucher(shop_id,title,type,pay_value) VALUES (?,'experiment V3',1,1500)", f.shop).Error; err != nil {
			return err
		}
		if err := tx.Raw("SELECT LAST_INSERT_ID()").Row().Scan(&f.voucher); err != nil {
			return err
		}
		a.ID = f.voucher
		a = f.ConfigureActivity(a)
		if err := InsertActivity(tx, a); err != nil {
			return err
		}
		if err := tx.Exec("INSERT INTO voucher_seckill_links(voucher_id) VALUES (?)", a.ID).Error; err != nil {
			return err
		}
		if err := tx.Exec("INSERT INTO voucher_stock_init_tasks(voucher_id) VALUES (?)", a.ID).Error; err != nil {
			return err
		}
		return tx.Exec("INSERT INTO voucher_redemption_rules(voucher_id,shop_id,valid_from,valid_until) VALUES (?,?,?,?)", a.ID, f.shop, a.StartsAt, a.EndsAt).Error
	}))
	t.Cleanup(func() {
		for _, table := range []string{"payment_event_outbox", "trade_payment_attempts", "seckill_order_resolutions", "seckill_order_claims"} {
			if err := f.db.Exec("DELETE FROM "+table+" WHERE order_id IN (SELECT id FROM seckill_orders WHERE voucher_id=?)", a.ID).Error; err != nil {
				t.Error(err)
			}
		}
		for _, table := range []string{"voucher_redemption_rules", "seckill_orders", "voucher_seckill_links", "seckill_stock_buckets"} {
			if err := f.db.Exec("DELETE FROM "+table+" WHERE voucher_id=?", a.ID).Error; err != nil {
				t.Error(err)
			}
		}
		for _, table := range []string{"seckill_activities", "tb_voucher"} {
			if err := f.db.Exec("DELETE FROM "+table+" WHERE id=?", a.ID).Error; err != nil {
				t.Error(err)
			}
		}
	})
	for i := range a.RedisSubShards {
		key := a.subShard(i).activity(a.ID)
		n, err := f.shardRedis.Exists(ctx, key, key+":buyers").Result()
		f.must(err)
		if n != 0 {
			t.Fatal("V3 activity collision")
		}
		t.Cleanup(func() {
			cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
			defer stop()
			if err := f.shardRedis.Del(cleanup, key, key+":buyers").Err(); err != nil {
				t.Error(err)
			}
		})
	}
	f.must(f.InitializeStock(ctx, a))
	f.must(f.db.Exec("UPDATE voucher_stock_init_tasks SET status='ready',due_at=NULL WHERE voucher_id=?", a.ID).Error)
	// Wait for the persisted window rather than changing Redis or SQL clocks.
	if !wait(ctx, time.Until(a.StartsAt.Add(100*time.Millisecond))) {
		t.Fatal(ctx.Err())
	}
	return f
}

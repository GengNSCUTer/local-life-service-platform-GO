package app

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/config"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/seckill"
	mysqldriver "github.com/go-sql-driver/mysql"
	"gorm.io/gorm"
)

func TestRestockRepairConfig(t *testing.T) {
	cfg := config.Config{TradeRestockEnabled: true}
	if _, err := RepairSeckill(t.Context(), cfg, slog.Default(), "invalid", true); err == nil || !strings.Contains(err.Error(), "TRADE_REDEMPTION_ENABLED") {
		t.Fatalf("apply bypassed Trade validation: %v", err)
	}
	if _, err := RepairSeckill(t.Context(), cfg, slog.Default(), "invalid", false); err == nil || !strings.Contains(err.Error(), "invalid order ID") {
		t.Fatalf("preview required pilot configuration: %v", err)
	}
}

// Exercise the maintenance entry point on a disposable Trade/Cluster pair.
// No other process may consume fixture resolutions during this test.
func TestRestockRepairCluster(t *testing.T) {
	dsn, nodes := os.Getenv("HMDP_REDEMPTION_TEST_DSN"), os.Getenv("HMDP_SECKILL_CLUSTER_TEST_ADDRS")
	if dsn == "" || nodes == "" {
		t.Skip("set HMDP_REDEMPTION_TEST_DSN and HMDP_SECKILL_CLUSTER_TEST_ADDRS")
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	parsed, err := mysqldriver.ParseDSN(dsn)
	if err != nil || parsed.Net != "tcp" {
		t.Fatal("expected an isolated TCP Trade database")
	}
	cfg := config.Config{
		MySQLAddr: parsed.Addr, MySQLUser: parsed.User, MySQLPassword: parsed.Passwd, MySQLDatabase: parsed.DBName,
		SeckillRedisCluster: strings.Split(nodes, ","), SeckillRedisSharded: true,
		TradeSimulatedPayment: true, TradePaymentChannel: "simulated", TradeRedemptionEnabled: true, TradeRestockEnabled: true,
	}
	ctx := t.Context()
	logger := slog.New(slog.DiscardHandler)
	deps, err := openClients(cfg, false)
	must(err)
	t.Cleanup(func() {
		if err := deps.close(); err != nil {
			t.Error(err)
		}
	})
	orders := deps.seckillService(cfg, logger)
	must(configureTradePayment(ctx, cfg, orders, nil))
	now := time.Now().UTC().Truncate(time.Millisecond)
	shop := uint64(time.Now().UnixNano())
	buyer := shop + 2
	var v uint64
	var id, prefix string
	db, cache := deps.mysql, deps.seckillRedis
	must(db.Transaction(func(tx *gorm.DB) error {
		must(tx.Exec("INSERT INTO merchant_shops (shop_id,owner_id) VALUES (?,?)", shop, shop+1).Error)
		must(tx.Exec("INSERT INTO tb_voucher (shop_id,title,type,pay_value) VALUES (?, 'restock repair', 1, 500)", shop).Error)
		must(tx.Raw("SELECT LAST_INSERT_ID()").Row().Scan(&v))
		a := orders.ConfigureActivity(seckill.Activity{ID: v, TotalStock: 1, StartsAt: now.Add(-time.Hour), EndsAt: now.Add(time.Hour)})
		must(seckill.InsertActivity(tx, a))
		must(tx.Exec("INSERT INTO voucher_seckill_links (voucher_id) VALUES (?)", v).Error)
		must(tx.Exec("INSERT INTO voucher_redemption_rules (voucher_id,shop_id,valid_from,valid_until) VALUES (?,?,?,?)", v, shop, a.StartsAt, a.EndsAt).Error)
		prefix = fmt.Sprintf("seckill:{orders:v2:%02d}:", a.RedisShard)
		id = fmt.Sprintf("V2-%02d-%s", a.RedisShard, rand.Text())
		must(tx.Exec("INSERT INTO seckill_orders (id,voucher_id,user_id,status,created_at) VALUES (?,?,?,'confirmed',?)", id, v, buyer, now).Error)
		return tx.Exec("INSERT INTO seckill_order_claims (voucher_id,user_id,order_id) VALUES (?,?,?)", v, buyer, id).Error
	}))
	t.Cleanup(func() {
		if err := db.Transaction(func(tx *gorm.DB) error {
			for _, table := range []string{"seckill_repair_attempts", "restock_events", "seckill_order_resolutions", "seckill_order_claims"} {
				if err := tx.Exec("DELETE FROM "+table+" WHERE order_id=?", id).Error; err != nil {
					return err
				}
			}
			if err := tx.Exec("DELETE FROM seckill_orders WHERE id=?", id).Error; err != nil {
				return err
			}
			for _, table := range []string{"voucher_redemption_rules", "voucher_seckill_links"} {
				if err := tx.Exec("DELETE FROM "+table+" WHERE voucher_id=?", v).Error; err != nil {
					return err
				}
			}
			for _, table := range []string{"seckill_activities", "tb_voucher"} {
				if err := tx.Exec("DELETE FROM "+table+" WHERE id=?", v).Error; err != nil {
					return err
				}
			}
			return tx.Exec("DELETE FROM merchant_shops WHERE shop_id=?", shop).Error
		}); err != nil {
			t.Error(err)
		}
	})
	key := fmt.Sprintf("%sactivity:%d", prefix, v)
	marker := prefix + "resolution:" + id
	n, err := cache.Exists(ctx, key, key+":buyers", marker).Result()
	must(err)
	if n != 0 {
		t.Fatal("Redis fixture collision")
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := cache.Del(cleanup, key, key+":buyers", marker).Err(); err != nil {
			t.Error(err)
		}
	})
	must(cache.HSet(ctx, key, "stock", 0, "starts_at", now.Add(-time.Hour).UnixMilli(), "ends_at", now.Add(time.Hour).UnixMilli()).Err())
	must(cache.HSet(ctx, key+":buyers", fmt.Sprint(buyer), id).Err())

	// Fail the acknowledgement after Redis succeeds, scoped to this GORM
	// instance. RepairSeckill opens its own, unmodified clients.
	must(db.Callback().Raw().Before("gorm:raw").Register("fail_restock_insert", func(tx *gorm.DB) {
		if strings.HasPrefix(strings.TrimSpace(tx.Statement.SQL.String()), "INSERT INTO restock_events") {
			tx.AddError(errors.New("injected restock insert failure"))
		}
	}))
	result, err := orders.CancelOrder(ctx, id, buyer)
	must(err)
	if !result.CompensationPending {
		t.Fatal("expected pending SQL acknowledgement")
	}

	off := cfg
	off.TradeRestockEnabled = false
	preview, err := RepairSeckill(ctx, off, logger, id, false)
	must(err)
	if preview.Status != "ready_to_sync" {
		t.Fatalf("preview: %+v", preview)
	}
	if _, err := RepairSeckill(ctx, off, logger, id, true); err == nil || !strings.Contains(err.Error(), "TRADE_RESTOCK_ENABLED=true") {
		t.Fatalf("unguarded manual repair: %v", err)
	}
	for _, want := range []string{"synced", "already_synced"} {
		repair, err := RepairSeckill(ctx, cfg, logger, id, true)
		must(err)
		if repair.Status != want {
			t.Fatalf("repair: %+v, want %s", repair, want)
		}
	}
	var events int
	must(db.Raw(`SELECT COUNT(*) FROM restock_events e JOIN seckill_order_resolutions r ON r.order_id=e.order_id
        WHERE e.order_id=? AND e.voucher_id=? AND e.cutoff_seq=0 AND r.restock_cutoff=0 AND r.redis_synced=TRUE AND r.attempts=1`, id, v).Row().Scan(&events))
	stock, err := cache.HGet(ctx, key, "stock").Int()
	must(err)
	if events != 1 || stock != 1 {
		t.Fatalf("events=%d stock=%d, want one of each", events, stock)
	}
}

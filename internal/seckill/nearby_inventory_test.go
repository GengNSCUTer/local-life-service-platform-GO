package seckill

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/netip"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	driver "github.com/go-sql-driver/mysql"
	"github.com/redis/go-redis/v9"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// Reuse the worker-free redemption integration fixtures. Only the dedicated
// loopback Trade test databases are supported. Never flush shared keys.
func nearbyInventoryEnv(t *testing.T, redisEnv string) (string, string) {
	t.Helper()
	dsn := redemptionTestDSN(t)
	nodes := os.Getenv(redisEnv)
	if nodes == "" {
		t.Skipf("set %s to isolated worker-free Redis", redisEnv)
	}
	cfg, err := driver.ParseDSN(dsn)
	if err != nil || cfg.Net != "tcp" || (cfg.DBName != "p3trade" && cfg.DBName != "p6trade") ||
		!cfg.ParseTime || cfg.Loc != time.UTC {
		t.Fatal("nearby tests require isolated p3trade or p6trade with parseTime=true in UTC")
	}
	for _, endpoint := range append(strings.Split(nodes, ","), cfg.Addr) {
		addr, err := netip.ParseAddrPort(endpoint)
		if err != nil || !addr.Addr().IsLoopback() || addr.Port() == 0 {
			t.Fatal("nearby fixtures require loopback endpoints")
		}
	}
	return dsn, nodes
}

func TestNearbyInventory(t *testing.T) {
	dsn, addr := nearbyInventoryEnv(t, "HMDP_SECKILL_TEST_REDIS_ADDR")
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{Logger: logger.Discard})
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { pool.Close() })
	cache := redis.NewClient(&redis.Options{Addr: addr, Password: os.Getenv("REDIS_PASSWORD")})
	t.Cleanup(func() { cache.Close() })
	ctx := t.Context()
	a := seedRedemptionInventory(t, db, cache, Layout{})
	b := seedRedemptionInventory(t, db, cache, Layout{Sharded: true, StockBuckets: 2})
	ids := []uint64{a.shop, b.shop}
	var from, until time.Time
	a.must(db.Raw("SELECT valid_from,valid_until FROM voucher_redemption_rules WHERE voucher_id=?", a.voucher).Row().Scan(&from, &until))
	query := func(start, end time.Time, want ...uint64) {
		t.Helper()
		rows, err := a.BatchAvailableVouchers(ctx, ids, start, end)
		a.must(err)
		if len(rows) != len(want) {
			t.Fatalf("got %+v, want vouchers %v", rows, want)
		}
		found := make(map[uint64]bool)
		for _, row := range rows {
			found[row.ID] = row.StockHint == 2
		}
		for _, id := range want {
			if !found[id] {
				t.Fatalf("missing %d in %+v", id, rows)
			}
		}
	}
	a.must(db.Exec("UPDATE voucher_stock_init_tasks SET status='pending' WHERE voucher_id IN ?", []uint64{a.voucher, b.voucher}).Error)
	query(from, until)
	a.must(db.Exec("UPDATE voucher_stock_init_tasks SET status='ready' WHERE voucher_id=?", a.voucher).Error)
	query(from.In(time.FixedZone("UTC+8", 8*3600)), until, a.voucher)
	query(from.Add(-time.Millisecond), until)
	query(from, until.Add(time.Millisecond))
	start, end := time.Now().UTC().Truncate(time.Millisecond), until.Add(-time.Minute)
	a.must(db.Exec("UPDATE voucher_stock_init_tasks SET status='ready' WHERE voucher_id=?", b.voucher).Error)
	query(start, end, a.voucher, b.voucher)
	a.must(db.Exec("UPDATE merchant_shops SET active=FALSE WHERE shop_id=?", b.shop).Error)
	query(start, end, a.voucher)
	a.must(db.Exec("UPDATE tb_voucher SET status=2 WHERE id=?", a.voucher).Error)
	query(start, end)
	a.must(db.Exec("UPDATE tb_voucher SET status=1 WHERE id=?", a.voucher).Error)
	a.must(db.Exec("UPDATE merchant_shops SET active=TRUE WHERE shop_id=?", b.shop).Error)
	key := activityShard(b.voucher).activity(b.voucher)
	b.must(cache.Del(ctx, key).Err())
	if rows, err := a.BatchAvailableVouchers(ctx, ids, start, end); !errors.Is(err, errNearbyInventory) || rows != nil {
		t.Fatalf("missing Redis key yielded partial results: %+v %v", rows, err)
	}
	b.must(db.Exec("UPDATE seckill_activities SET ends_at=? WHERE id=?", start, b.voucher).Error)
	query(start, end, a.voucher)
	b.must(db.Exec("UPDATE seckill_activities SET starts_at=?,ends_at=? WHERE id=?", until, until.Add(time.Hour), b.voucher).Error)
	query(start, end, a.voucher)
}

func TestNearbyInventoryCluster(t *testing.T) {
	nearbyInventoryEnv(t, "HMDP_SECKILL_CLUSTER_TEST_ADDRS")
	f := newRestockFixture(t)
	ctx := t.Context()
	start := time.Now().UTC().Truncate(time.Millisecond)
	end := start.Add(time.Minute)
	check := func(id uint64, hint uint32) {
		t.Helper()
		rows, err := f.BatchAvailableVouchers(ctx, []uint64{f.shop}, start, end)
		f.must(err)
		if hint == 0 && len(rows) == 0 {
			return
		}
		if len(rows) != 1 || rows[0].ID != id || rows[0].StockHint != hint {
			t.Fatalf("expected voucher %d stock %d, got %+v", id, hint, rows)
		}
	}
	check(f.voucher, 2)
	f.reserveBuyer(f.shop+10, false)
	check(f.voucher, 1)
	f.reserveBuyer(f.shop+11, false)
	f.check(2, "SELECT SUM(remaining_stock) FROM seckill_stock_buckets WHERE voucher_id=?", f.voucher)
	check(f.voucher, 0)

	// Add an independent V3 sale in a rolled-back transaction. V2 remains
	// sold out while the V3 aggregate can be available on just one route.
	tx := f.db.Begin()
	f.must(tx.Error)
	defer tx.Rollback()
	f.db = tx
	f.must(tx.Exec("INSERT INTO tb_voucher(shop_id,title,type,pay_value) VALUES (?,'nearby V3',1,500)", f.shop).Error)
	a := Activity{StartsAt: start.Add(-time.Hour), EndsAt: end, TotalStock: 4, RemainingStock: 4, RedisSubShards: 4, RedisReady: true}
	f.must(tx.Raw("SELECT LAST_INSERT_ID()").Row().Scan(&a.ID))
	f.must(InsertActivity(tx, a))
	f.must(tx.Exec("INSERT INTO voucher_seckill_links(voucher_id) VALUES (?)", a.ID).Error)
	f.must(tx.Exec("INSERT INTO voucher_stock_init_tasks(voucher_id,status,due_at) VALUES (?,'ready',NULL)", a.ID).Error)
	f.must(tx.Exec("INSERT INTO voucher_redemption_rules(voucher_id,shop_id,valid_from,valid_until) VALUES (?,?,?,?)", a.ID, f.shop, start, end).Error)
	for i := range a.RedisSubShards {
		key := a.subShard(i).activity(a.ID)
		n, err := f.shardRedis.Exists(ctx, key, key+":buyers").Result()
		f.must(err)
		if n != 0 {
			t.Fatal("Redis V3 fixture collision")
		}
		t.Cleanup(func() {
			cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := f.shardRedis.Del(cleanup, key, key+":buyers").Err(); err != nil {
				t.Error(err)
			}
		})
		stock := 1
		if i > 0 {
			stock = 0
			f.must(f.shardRedis.HSet(ctx, key+":buyers", "1", "reserved").Err())
		}
		f.must(f.shardRedis.HSet(ctx, key, "stock", stock, "quota", 1, "starts_at", a.StartsAt.UnixMilli(), "ends_at", a.EndsAt.UnixMilli()).Err())
	}
	check(a.ID, 1)
	buyer := f.shop + 100
	for a.subShardIndex(buyer) != 0 {
		buyer++
	}
	pending := f.Submit(ctx, a.ID, buyer)
	if pending.Outcome != "accepted" {
		t.Fatalf("V3 submit: %+v", pending)
	}
	t.Cleanup(func() {
		clean, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := f.finalize(clean, pending.OrderID); err != nil {
			t.Error(err)
		}
	})
	f.must(tx.Exec("UPDATE seckill_activities SET redis_rebalance=TRUE WHERE id=?", a.ID).Error)
	// No quota fence on any route. Only the existing Redis mapping can
	// be returned, including when the sale has no confirmed SQL claims.
	if retry := f.Submit(ctx, a.ID, buyer); retry.Outcome != "duplicate" || retry.OrderID != pending.OrderID {
		t.Fatalf("fenced replay: %+v", retry)
	}
	if other := f.Submit(ctx, a.ID, buyer+1); other.Outcome != "stock_fenced" || other.OrderID != "" {
		t.Fatalf("fence bypassed: %+v", other)
	}

	if _, err := f.BatchAvailableVouchers(ctx, []uint64{f.shop}, start, end); !errors.Is(err, errNearbyInventory) {
		t.Fatalf("missing quota fence: %v", err)
	}
}

// Each change happens after discovery, while one reservation is still
// Redis-only. Retrying must return that ID even after turning sales off.
func TestNearbySubmitEligibility(t *testing.T) {
	nearbyInventoryEnv(t, "HMDP_SECKILL_CLUSTER_TEST_ADDRS")
	t.Run("restock", testNearbyRestockEligibility)
	f := newRestockFixture(t)
	ctx := t.Context()
	start := time.Now().UTC().Truncate(time.Millisecond)
	checkList := func(want uint32) {
		t.Helper()
		rows, err := f.BatchAvailableVouchers(ctx, []uint64{f.shop}, start, start.Add(time.Minute))
		f.must(err)
		if want == 0 && len(rows) == 0 {
			return
		}
		if len(rows) != 1 || rows[0].ID != f.voucher || rows[0].StockHint != want {
			t.Fatalf("want stock %d, got %+v", want, rows)
		}
	}
	checkList(2)
	pending := f.reserveBuyer(f.shop+10, false)
	checkClosed := func(s *Service) {
		t.Helper()
		retry := s.Submit(ctx, f.voucher, pending.UserID)
		if retry.Outcome != "duplicate" || retry.OrderID != pending.ID {
			t.Fatalf("lost previous order %+v", retry)
		}
		if got := s.Submit(ctx, f.voucher, pending.UserID+1); got.Outcome != "redemption_sales_closed" || got.OrderID != "" {
			t.Fatalf("stale listing accepted: %+v", got)
		}
		stock, err := f.shardRedis.HGet(ctx, f.key, "stock").Int()
		f.must(err)
		buyers, err := f.shardRedis.HLen(ctx, f.key+":buyers").Result()
		f.must(err)
		if stock != 1 || buyers != 1 {
			t.Fatalf("rejection changed inventory: stock %d, buyers %d", stock, buyers)
		}
	}
	for _, change := range []struct {
		query        string
		id           uint64
		closed, open any
	}{
		{"UPDATE merchant_shops SET active=? WHERE shop_id=?", f.shop, false, true},
		{"UPDATE tb_voucher SET status=? WHERE id=?", f.voucher, 2, 1},
		{"UPDATE voucher_stock_init_tasks SET status=? WHERE voucher_id=?", f.voucher, "pending", "ready"},
		{"UPDATE tb_voucher SET type=? WHERE id=?", f.voucher, 0, 1},
		{"UPDATE tb_voucher SET pay_value=? WHERE id=?", f.voucher, 0, 500},
		{"UPDATE voucher_redemption_rules SET valid_until=? WHERE voucher_id=?", f.voucher, start.Add(-time.Minute), start.Add(time.Hour)},
	} {
		checkList(1)
		f.must(f.db.Exec(change.query, change.closed, change.id).Error)
		checkClosed(f.Service)
		checkList(0)
		f.must(f.db.Exec(change.query, change.open, change.id).Error)
	}
	checkList(1)
	paused := New(f.db, nil, f.logger, time.Minute, Admission{}, f.layout)
	f.must(paused.DetectRedemptionSchema(ctx))
	checkClosed(paused)
	f.must(f.persistOrder(ctx, pending))
	f.must(f.finalize(ctx, pending.ID))
	f.must(f.db.Exec("UPDATE merchant_shops SET active=FALSE WHERE shop_id=?", f.shop).Error)
	checkClosed(f.Service)
	checkClosed(paused)
	// An existing SQL claim remains observable even when Redis is unavailable.
	offline := New(f.db, nil, f.logger, time.Minute, Admission{}, Layout{})
	f.must(offline.EnablePayment(ctx, true, time.Hour))
	f.must(offline.EnableRedemption(ctx))
	offline.EnableRedemptionSales()
	if got := offline.Submit(ctx, f.voucher, pending.UserID); got.Outcome != "duplicate" || got.OrderID != pending.ID {
		t.Fatalf("lost SQL claim %+v", got)
	}
	f.assertInventory(1)
	f.must(f.db.Exec("UPDATE merchant_shops SET active=TRUE WHERE shop_id=?", f.shop).Error)
	checkList(1)
	f.reserveBuyer(pending.UserID+1, true)
	checkList(0)
	if got := f.Submit(ctx, f.voucher, pending.UserID+2); got.Outcome != "sold_out" {
		t.Fatalf("stale stock: %+v", got)
	}
	f.assertInventory(0)
}

// Fifty shops with eleven vouchers each used to fail before any inventory
// read. The first 500 vouchers alone require two 1,000-command pipelines.
func TestNearbyInventoryLarge(t *testing.T) {
	nearbyInventoryEnv(t, "HMDP_SECKILL_CLUSTER_TEST_ADDRS")
	f := newRestockFixture(t)
	ctx := t.Context()
	tx := f.db.Begin()
	f.must(tx.Error)
	defer tx.Rollback()
	f.db = tx
	type merchant struct{ ShopID, OwnerID uint64 }
	type voucher struct {
		ShopID   uint64
		Title    string
		Type     uint8
		PayValue uint64
	}
	var merchants []merchant
	var shops, ids []uint64
	var vouchers []voucher
	for i := range 50 {
		shop := f.shop + uint64(i) + 1000
		shops = append(shops, shop)
		merchants = append(merchants, merchant{shop, f.owner})
		for range 11 {
			vouchers = append(vouchers, voucher{shop, "many", 1, 100})
		}
	}
	f.must(tx.Table("merchant_shops").Create(&merchants).Error)
	f.must(tx.Table("tb_voucher").Create(&vouchers).Error)
	f.must(tx.Table("tb_voucher").Where("shop_id IN ?", shops).Order("id").Pluck("id", &ids).Error)
	if len(ids) != 550 {
		t.Fatalf("seeded %d vouchers", len(ids))
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	start, end := now.Add(-time.Hour), now.Add(time.Hour)
	f.must(tx.Exec(`INSERT INTO seckill_activities(id,total_stock,remaining_stock,starts_at,ends_at,redis_sub_shards,redis_ready)
        SELECT id,4,4,?,?,4,TRUE FROM tb_voucher WHERE shop_id IN ?`, start, end, shops).Error)
	f.must(tx.Exec("INSERT INTO voucher_seckill_links(voucher_id) SELECT id FROM tb_voucher WHERE shop_id IN ?", shops).Error)
	f.must(tx.Exec(`INSERT INTO voucher_stock_init_tasks(voucher_id,status,due_at)
        SELECT id,'ready',NULL FROM tb_voucher WHERE shop_id IN ?`, shops).Error)
	f.must(tx.Exec(`INSERT INTO voucher_redemption_rules(voucher_id,shop_id,valid_from,valid_until)
        SELECT id,shop_id,?,? FROM tb_voucher WHERE shop_id IN ?`, start, end, shops).Error)

	var keys []string
	for _, id := range ids {
		a := Activity{ID: id, RedisSubShards: 4}
		for i := range a.RedisSubShards {
			keys = append(keys, a.subShard(i).activity(id))
		}
	}
	for chunk := range slices.Chunk(keys, 500) {
		pipe := f.shardRedis.Pipeline()
		for _, key := range chunk {
			pipe.Exists(ctx, key, key+":buyers")
		}
		cmds, err := pipe.Exec(ctx)
		f.must(err)
		for _, cmd := range cmds {
			if cmd.(*redis.IntCmd).Val() != 0 {
				t.Fatal("nearby fixture key collision")
			}
		}
		t.Cleanup(func() {
			clean, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			cleanup := f.shardRedis.Pipeline()
			for _, key := range chunk {
				cleanup.Del(clean, key, key+":buyers")
			}
			if _, err := cleanup.Exec(clean); err != nil {
				t.Error(err)
			}
		})
		for _, key := range chunk {
			pipe.HSet(ctx, key, "stock", 1, "quota", 1, "starts_at", start.UnixMilli(), "ends_at", end.UnixMilli())
		}
		_, err = pipe.Exec(ctx)
		f.must(err)
	}
	check := func(want []uint64) {
		t.Helper()
		rows, err := f.BatchAvailableVouchers(ctx, shops, now, end)
		f.must(err)
		if len(rows) != len(want) {
			t.Fatalf("got %d vouchers, want %d", len(rows), len(want))
		}
		for i, row := range rows {
			if row.ID != want[i] || row.StockHint != 4 {
				t.Fatalf("voucher %d: %+v", i, row)
			}
		}
	}
	check(ids)
	for chunk := range slices.Chunk(keys[:500*4], 500) {
		pipe := f.shardRedis.Pipeline()
		for _, key := range chunk {
			pipe.HSet(ctx, key, "stock", 0)
			pipe.HSet(ctx, key+":buyers", "1", "reserved")
		}
		_, err := pipe.Exec(ctx)
		f.must(err)
	}
	check(ids[500:])
	f.must(f.shardRedis.Del(ctx, keys[len(keys)-1]).Err())
	if rows, err := f.BatchAvailableVouchers(ctx, shops, now, end); !errors.Is(err, errNearbyInventory) || rows != nil {
		t.Fatalf("last shard error leaked %d rows, err=%v", len(rows), err)
	}
}

func checkNearbyControlLocks(t *testing.T, f *restockFixture) {
	t.Helper()
	for _, row := range []struct {
		table, key string
		id         uint64
		locked     bool
	}{
		{"merchant_shops", "shop_id", f.shop, true},
		{"tb_voucher", "id", f.voucher, true},
		{"voucher_stock_init_tasks", "voucher_id", f.voucher, true},
		{"seckill_activities", "id", f.voucher, false},
		{"voucher_redemption_rules", "voucher_id", f.voucher, false},
	} {
		tx := f.db.Begin()
		f.must(tx.Error)
		var n uint64
		err := tx.Raw("SELECT "+row.key+" FROM "+row.table+" WHERE "+row.key+"=? FOR UPDATE NOWAIT", row.id).Row().Scan(&n)
		f.must(tx.Rollback().Error)
		var mysqlErr *driver.MySQLError
		if row.locked {
			if !errors.As(err, &mysqlErr) || mysqlErr.Number != 3572 {
				t.Fatalf("%s should be locked, got %v", row.table, err)
			}
		} else if err != nil || n != row.id {
			t.Fatalf("unexpected lock for %s: %v", row.table, err)
		}
	}
}

// Examine the locks from another MySQL connection exactly at the Lua call.
// Caller cancellation cannot invalidate an acknowledged order or release
// locks before the reply is known.
func TestNearbySubmitLockScope(t *testing.T) {
	nearbyInventoryEnv(t, "HMDP_SECKILL_CLUSTER_TEST_ADDRS")
	f := newRestockFixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	client := redis.NewClusterClient(&redis.ClusterOptions{})
	defer client.Close()
	calls := 0
	client.AddHook(reservationTestHook{process: func(redisCtx context.Context, cmd redis.Cmder) error {
		calls++
		if deadline, ok := redisCtx.Deadline(); !ok || time.Until(deadline) > time.Second {
			t.Fatal("unbounded reservation while holding metadata locks")
		}
		cancel()
		checkNearbyControlLocks(t, f)
		cmd.(*redis.Cmd).SetVal([]any{"accepted", "private-order-id"})
		return nil
	}})
	var log bytes.Buffer
	s := New(f.db, nil, slog.New(slog.NewTextHandler(&log, nil)), time.Minute, Admission{}, Layout{Cluster: client, Sharded: true})
	f.must(s.EnablePayment(ctx, true, time.Hour))
	f.must(s.EnableRedemption(ctx))
	s.EnableRedemptionSales()
	got := s.Submit(ctx, f.voucher, f.shop+10)
	if got.Outcome != "accepted" || got.OrderID != "private-order-id" || calls != 1 {
		t.Fatalf("Redis decision lost after cancellation: %+v, calls=%d", got, calls)
	}
	if strings.Contains(log.String(), "transaction failed") || strings.Contains(log.String(), got.OrderID) {
		t.Fatal("caller cancellation aborted SQL or logged the order ID")
	}
}

// Deliver the exact captured Lua command to the isolated cluster after the
// caller disconnects. The transport returned an ambiguous result to Trade.
func TestNearbyCancelledDelivery(t *testing.T) {
	nearbyInventoryEnv(t, "HMDP_SECKILL_CLUSTER_TEST_ADDRS")
	f := newRestockFixture(t)
	ctx := t.Context()
	request, cancel := context.WithCancel(ctx)
	defer cancel()
	client := redis.NewClusterClient(&redis.ClusterOptions{})
	defer client.Close()
	sent := make(chan []any, 1)
	client.AddHook(reservationTestHook{process: func(_ context.Context, cmd redis.Cmder) error {
		cancel()
		sent <- cmd.Args()
		return context.Canceled
	}})
	s := New(f.db, nil, f.logger, time.Minute, Admission{}, Layout{Cluster: client, Sharded: true})
	f.must(s.EnablePayment(ctx, true, time.Hour))
	f.must(s.EnableRedemption(ctx))
	s.EnableRedemptionSales()
	buyer := f.shop + 15
	done := make(chan Submission, 1)
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		done <- s.Submit(request, f.voucher, buyer)
	}()
	defer func() { <-finished }()
	var cmd []any
	select {
	case cmd = <-sent:
	case got := <-done:
		t.Fatalf("submission ended before delivery: %s", got.Outcome)
	case <-time.After(5 * time.Second):
		t.Fatal("reservation was not sent")
	}
	if len(cmd) != 17 || cmd[1] != reservePilotStock.Hash() {
		t.Fatal("unexpected pilot command")
	}
	keys := make([]string, 6)
	for i := range keys {
		keys[i] = cmd[i+3].(string)
	}
	args := slices.Clone(cmd[9:])
	expiry := time.UnixMilli(args[7].(int64))
	id := args[1].(string)
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if err := f.finalize(cleanup, id); err != nil {
			t.Error(err)
		}
	})
	lockProbe := func(blocked bool) {
		t.Helper()
		tx := f.db.Begin()
		f.must(tx.Error)
		var shop uint64
		err := tx.Raw("SELECT shop_id FROM merchant_shops WHERE shop_id=? FOR UPDATE NOWAIT", f.shop).Row().Scan(&shop)
		f.must(tx.Rollback().Error)
		var sqlErr *driver.MySQLError
		if blocked {
			if !errors.As(err, &sqlErr) || sqlErr.Number != 3572 {
				t.Fatalf("authorization lock released early: %v", err)
			}
		} else if err != nil || shop != f.shop {
			t.Fatalf("authorization lock not released: %v", err)
		}
	}
	lockProbe(true)
	run := func(want string, values ...any) {
		t.Helper()
		reply, err := reservePilotStock.Eval(ctx, f.shardRedis, keys, values...).StringSlice()
		f.must(err)
		if len(reply) != 2 || reply[0] != want || (want == "duplicate" && reply[1] != id) {
			t.Fatalf("want %s, got %v", want, reply)
		}
	}
	run("accepted", args...)
	got := <-done
	if got.Outcome != "reservation_unknown" || got.OrderID != "" || got.RetryAfter != 1 || time.Now().Before(expiry.Add(50*time.Millisecond)) {
		t.Fatalf("early or incorrect cancellation result: %+v", got)
	}
	lockProbe(false)
	// A delayed replay must read the existing ID even with expired authority.
	run("duplicate", args...)
	if retry := f.Submit(ctx, f.voucher, buyer); retry.Outcome != "duplicate" || retry.OrderID != id {
		t.Fatalf("lost accepted order: %+v", retry)
	}
	args[0] = buyer + 1
	run("authorization_expired", args...)
	run("authorization_expired", args[:7]...)
	// Shift Trade's clock relative to the local Redis. The first order
	// occupies the outbox, so reaching its limit proves Lua accepted the
	// deadline without creating a second reservation.
	args[4] = 1
	for _, skew := range []time.Duration{-50 * time.Millisecond, 50 * time.Millisecond} {
		now := time.Now().Add(skew)
		later := now.Add(3 * time.Second)
		args[7] = pilotExpiry(ctx, now, later, later).UnixMilli()
		run("overloaded", args...)
		args[7] = pilotExpiry(ctx, now, now, later).UnixMilli()
		run("authorization_expired", args...)
	}
	for _, bad := range []any{"", "-1", "1.0", "NaN", "1e30", "999999999999999"} {
		args[7] = bad
		run("authorization_expired", args...)
	}
	stock, err := f.shardRedis.HGet(ctx, f.key, "stock").Int()
	f.must(err)
	buyers, err := f.shardRedis.HLen(ctx, f.key+":buyers").Result()
	f.must(err)
	if stock != 1 || buyers != 1 {
		t.Fatalf("late command changed stock=%d buyers=%d", stock, buyers)
	}
}

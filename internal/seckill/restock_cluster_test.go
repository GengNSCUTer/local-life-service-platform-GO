package seckill

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// Use a disposable Trade database through 033 and an isolated Redis Cluster
// without workers. Restrict even the worker scans to this fixture's voucher.
type restockFixture struct {
	*redemptionFixture
	key string
}

func newRestockFixture(t *testing.T) *restockFixture {
	t.Helper()
	dsn := redemptionTestDSN(t)
	nodes := os.Getenv("HMDP_SECKILL_CLUSTER_TEST_ADDRS")
	if nodes == "" {
		t.Skip("set HMDP_SECKILL_CLUSTER_TEST_ADDRS to an isolated Redis Cluster")
	}
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{Logger: logger.Discard})
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { pool.Close() })
	cache := redis.NewClusterClient(&redis.ClusterOptions{Addrs: strings.Split(nodes, ","), ContextTimeoutEnabled: true})
	t.Cleanup(func() { cache.Close() })
	ctx := t.Context()
	shop := uint64(time.Now().UnixNano())
	s := New(db, nil, slog.New(slog.DiscardHandler), time.Minute, Admission{}, Layout{Sharded: true, StockBuckets: 2, Cluster: cache})
	f := &restockFixture{redemptionFixture: &redemptionFixture{t: t, Service: s, shop: shop, owner: shop + 1}}
	f.must(s.EnablePayment(ctx, true, time.Hour))
	f.must(s.EnableRedemption(ctx))
	s.EnableRedemptionSales()
	f.must(s.EnableRestock(ctx))
	now := time.Now().UTC().Truncate(time.Millisecond)
	var a Activity
	f.must(db.Transaction(func(tx *gorm.DB) error {
		f.must(tx.Exec("INSERT INTO merchant_shops (shop_id,owner_id) VALUES (?,?)", shop, f.owner).Error)
		f.must(tx.Exec("INSERT INTO tb_voucher (shop_id,title,type,pay_value) VALUES (?, 'restock', 1, 500)", shop).Error)
		f.must(tx.Raw("SELECT LAST_INSERT_ID()").Row().Scan(&f.voucher))
		a = f.ConfigureActivity(Activity{ID: f.voucher, TotalStock: 2, RemainingStock: 2, StartsAt: now.Add(-time.Hour), EndsAt: now.Add(time.Hour)})
		f.must(InsertActivity(tx, a))
		f.must(tx.Exec("INSERT INTO voucher_seckill_links (voucher_id) VALUES (?)", f.voucher).Error)
		f.must(tx.Exec("INSERT INTO voucher_stock_init_tasks (voucher_id,status,due_at) VALUES (?,'ready',NULL)", f.voucher).Error)
		return tx.Exec("INSERT INTO voucher_redemption_rules (voucher_id,shop_id,valid_from,valid_until) VALUES (?,?,?,?)",
			f.voucher, shop, a.StartsAt, a.EndsAt).Error
	}))
	t.Cleanup(func() {
		if err := db.Transaction(func(tx *gorm.DB) error {
			for _, table := range []string{"restock_alerts", "restock_events", "restock_subscriptions", "voucher_redemption_rules"} {
				if err := tx.Exec("DELETE FROM "+table+" WHERE voucher_id=?", f.voucher).Error; err != nil {
					return err
				}
			}
			for _, table := range []string{"payment_event_outbox", "trade_payment_attempts", "seckill_order_resolutions", "seckill_order_claims"} {
				if err := tx.Exec("DELETE FROM "+table+" WHERE order_id IN (SELECT id FROM seckill_orders WHERE voucher_id=?)", f.voucher).Error; err != nil {
					return err
				}
			}
			for _, table := range []string{"seckill_orders", "voucher_seckill_links", "seckill_stock_buckets"} {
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
			t.Error(err)
		}
	})
	f.key = a.RedisShard.activity(a.ID)
	n, err := cache.Exists(ctx, f.key, f.key+":buyers").Result()
	f.must(err)
	if n != 0 {
		t.Fatal("Redis activity collision")
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := cache.Del(ctx, f.key, f.key+":buyers").Err(); err != nil {
			t.Error(err)
		}
	})
	f.must(cache.HSet(ctx, f.key, "stock", a.TotalStock, "starts_at", a.StartsAt.UnixMilli(), "ends_at", a.EndsAt.UnixMilli()).Err())
	return f
}

func (f *restockFixture) reserveBuyer(userID uint64, confirm bool) orderEvent {
	f.t.Helper()
	ctx := f.t.Context()
	got := f.Submit(ctx, f.voucher, userID)
	if got.Outcome != "accepted" || orderShard(got.OrderID) != activityShard(f.voucher) {
		f.t.Fatalf("V2 submit %+v", got)
	}
	id := got.OrderID
	f.t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := f.finalize(ctx, id); err != nil {
			f.t.Error(err)
		}
		if err := f.shardRedis.Del(ctx, orderShard(id).prefix()+"resolution:"+id).Err(); err != nil {
			f.t.Error(err)
		}
	})
	event, _, err := f.reservation(ctx, id)
	f.must(err)
	if confirm {
		f.must(f.persistOrder(ctx, event))
		f.must(f.finalize(ctx, id))
	}
	return event
}

func (f *restockFixture) cancelBuyer(e orderEvent) {
	f.t.Helper()
	result, err := f.CancelOrder(f.t.Context(), e.ID, e.UserID)
	f.must(err)
	if result.CompensationPending || result.Order.Status != statusCancelled {
		f.t.Fatalf("cancel: %+v", result)
	}
}

func (f *restockFixture) assertInventory(stock int) {
	f.t.Helper()
	ctx := f.t.Context()
	remaining, err := f.shardRedis.HGet(ctx, f.key, "stock").Int()
	f.must(err)
	count, err := f.shardRedis.HLen(ctx, f.key+":buyers").Result()
	f.must(err)
	if remaining != stock || count != int64(2-stock) {
		f.t.Fatalf("Redis stock=%d buyers=%d, want %d remaining", remaining, count, stock)
	}
	f.check(stock, "SELECT SUM(remaining_stock) FROM seckill_stock_buckets WHERE voucher_id=?", f.voucher)
	f.check(2-stock, "SELECT COUNT(*) FROM seckill_order_claims WHERE voucher_id=?", f.voucher)
	for _, table := range []string{"trade_payment_attempts", "payment_event_outbox"} {
		f.check(0, "SELECT COUNT(*) FROM "+table+" WHERE order_id IN (SELECT id FROM seckill_orders WHERE voucher_id=?)", f.voucher)
	}
}

func (f *restockFixture) subscribe(id, version uint64) {
	f.t.Helper()
	state, err := f.SubscribeRestock(f.t.Context(), id, f.voucher)
	f.must(err)
	if !state.Active || state.Version != version || state.VoucherID != f.voucher {
		f.t.Fatalf("subscription %+v", state)
	}
}

func (f *restockFixture) dispatch() {
	f.t.Helper()
	claimed, err := f.dispatchRestock(f.t.Context(), f.voucher)
	f.must(err)
	if !claimed {
		f.t.Fatal("no event claimed")
	}
}

func (f *restockFixture) together(run func() error) {
	f.t.Helper()
	var wg sync.WaitGroup
	start := make(chan struct{})
	for range 6 {
		wg.Go(func() {
			<-start
			if err := run(); err != nil {
				f.t.Error(err)
			}
		})
	}
	close(start)
	wg.Wait()
}

// Inject a real SQL error into one statement on this fixture's connection
// pool. No DDL, triggers, global failpoints or other tests' rows are touched.
func (f *restockFixture) failOnce(prefix string) {
	var fired atomic.Bool
	f.must(f.db.Callback().Raw().Before("gorm:raw").Register("restock:"+prefix, func(tx *gorm.DB) {
		stmt := tx.Statement
		if strings.HasPrefix(strings.TrimSpace(stmt.SQL.String()), prefix) && fired.CompareAndSwap(false, true) {
			stmt.SQL.Reset()
			stmt.SQL.WriteString("SELECT unknown_restock_test_column")
			stmt.Vars = nil
		}
	}))
	f.t.Cleanup(func() {
		if !fired.Load() {
			f.t.Errorf("missing failure injection for %s", prefix)
		}
	})
}

func TestRestockClusterRecovery(t *testing.T) {
	f := newRestockFixture(t)
	ctx := t.Context()
	v, u := f.voucher, f.shop+100
	if _, err := f.SubscribeRestock(ctx, u, v); !errors.Is(err, ErrRestockConflict) {
		t.Fatalf("stock available: %v", err)
	}
	a := f.reserveBuyer(f.shop+10, true)
	f.reserveBuyer(f.shop+11, true)
	if _, err := f.SubscribeRestock(ctx, a.UserID, v); !errors.Is(err, ErrRestockConflict) {
		t.Fatalf("buyer rejoined: %v", err)
	}
	f.together(func() error {
		state, err := f.SubscribeRestock(ctx, u, v)
		if err == nil && (!state.Active || state.Version != 1) {
			return fmt.Errorf("duplicate subscription %+v", state)
		}
		return err
	})
	for i := uint64(1); i < 25; i++ {
		f.subscribe(u+i, 1)
	}
	f.assertInventory(0)
	f.failOnce("INSERT INTO restock_events")
	result, err := f.CancelOrder(ctx, a.ID, a.UserID)
	f.must(err)
	if !result.CompensationPending {
		t.Fatal("lost compensation retry")
	}
	f.check(1, "SELECT COUNT(*) FROM seckill_order_resolutions WHERE order_id=? AND redis_synced=FALSE AND attempts=0 AND restock_cutoff=25", a.ID)
	f.check(0, "SELECT COUNT(*) FROM restock_events WHERE voucher_id=?", v)
	f.assertInventory(1)
	// Sell out again before retrying the first acknowledgement. Rejoining
	// after this point must not inherit a position in the old queue.
	c := f.reserveBuyer(f.shop+12, true)
	f.together(func() error {
		state, err := f.UnsubscribeRestock(ctx, u+1, v)
		if err == nil && (state.Active || state.Version != 1) {
			return fmt.Errorf("unsubscribe %+v", state)
		}
		return err
	})
	f.together(func() error {
		state, err := f.SubscribeRestock(ctx, u+1, v)
		if err == nil && (!state.Active || state.Version != 2) {
			return fmt.Errorf("requeue %+v", state)
		}
		return err
	})
	_, err = f.UnsubscribeRestock(ctx, u+2, v)
	f.must(err)
	f.subscribe(u+25, 1)
	state, err := f.GetRestockSubscription(ctx, u+2, v)
	f.must(err)
	if state.Active || state.Version != 1 {
		t.Fatalf("unsubscribed state %+v", state)
	}
	other, err := f.GetRestockSubscription(ctx, u+26, v)
	f.must(err)
	if other.Active || other.Version != 0 {
		t.Fatalf("other user state %+v", other)
	}
	f.check(1, "SELECT COUNT(*) FROM restock_subscriptions WHERE voucher_id=? AND user_id=? AND version=2 AND queue_seq=26", v, u+1)
	scan := &Service{db: f.db.Where("o.voucher_id=?", v)}
	pending, err := scan.pendingResolutions(ctx, 20)
	f.must(err)
	var retry orderEvent
	for _, e := range pending {
		if e.ID == a.ID {
			retry = e
		}
	}
	if retry.ID == "" {
		t.Fatal("missing pending resolution")
	}
	// An ordinary worker restarted without the flag must not extinguish
	// the frozen event before a correctly configured worker can replay it.
	off := New(f.db, nil, f.logger, time.Minute, Admission{}, f.layout)
	if _, err := off.syncResolution(ctx, retry); !errors.Is(err, errPendingRestock) {
		t.Fatalf("missing restock configuration: %v", err)
	}
	f.check(1, "SELECT COUNT(*) FROM seckill_order_resolutions WHERE order_id=? AND redis_synced=FALSE AND attempts=0 AND restock_cutoff=25", a.ID)
	f.check(0, "SELECT COUNT(*) FROM restock_events WHERE order_id=?", a.ID)
	f.together(func() error { _, err := f.syncResolution(ctx, retry); return err })
	f.check(1, "SELECT COUNT(*) FROM seckill_order_resolutions WHERE order_id=? AND redis_synced=TRUE AND attempts=1", a.ID)
	f.check(1, "SELECT COUNT(*) FROM restock_events WHERE order_id=? AND cutoff_seq=25", a.ID)
	_, err = off.syncResolution(ctx, retry)
	f.must(err)
	f.assertInventory(0)
	f.cancelBuyer(c)
	f.failOnce("UPDATE restock_events SET cursor_seq")
	if _, err := f.dispatchRestock(ctx, v); err == nil {
		t.Fatal("interrupted dispatch did not roll back")
	}
	f.check(0, "SELECT COUNT(*) FROM restock_alerts WHERE voucher_id=?", v)
	f.check(0, "SELECT COUNT(*) FROM restock_subscriptions WHERE voucher_id=? AND last_sent_at IS NOT NULL", v)
	f.check(1, "SELECT COUNT(*) FROM restock_events WHERE order_id=? AND status='pending' AND cursor_seq=0", a.ID)
	f.must(f.db.Exec("UPDATE restock_events SET next_attempt_at=created_at WHERE order_id=?", a.ID).Error)

	f.dispatch()
	f.check(1, "SELECT COUNT(*) FROM restock_events WHERE order_id=? AND cursor_seq=22 AND status='pending'", a.ID)
	var ids []uint64
	f.must(f.db.Table("restock_alerts").Where("voucher_id=?", v).Order("id").Pluck("user_id", &ids).Error)
	if len(ids) != 20 || ids[0] != u {
		t.Fatalf("first page: %v", ids)
	}
	for i, id := range ids[1:] {
		if id != u+uint64(i)+3 {
			t.Fatalf("queue order: %v", ids)
		}
	}
	_, err = f.UnsubscribeRestock(ctx, u+22, v)
	f.must(err)
	f.dispatch()
	f.check(22, "SELECT COUNT(*) FROM restock_alerts WHERE voucher_id=?", v)
	f.check(0, "SELECT COUNT(*) FROM restock_alerts WHERE voucher_id=? AND user_id IN ?", v, []uint64{u + 1, u + 2, u + 22, u + 25})
	f.dispatch()
	f.dispatch()
	f.check(24, "SELECT COUNT(*) FROM restock_alerts WHERE voucher_id=?", v)
	f.check(24, "SELECT COUNT(DISTINCT user_id) FROM restock_alerts WHERE voucher_id=?", v)
	f.check(1, "SELECT COUNT(*) FROM restock_alerts WHERE voucher_id=? AND user_id=? AND subscription_version=2", v, u+1)
	f.check(2, "SELECT COUNT(*) FROM restock_events WHERE voucher_id=? AND status='done'", v)
	f.assertInventory(1)
}

func TestRestockClusterDispatchAndClick(t *testing.T) {
	f := newRestockFixture(t)
	ctx := t.Context()
	v, u := f.voucher, f.shop+100
	a := f.reserveBuyer(f.shop+10, true)
	b := f.reserveBuyer(f.shop+11, true)
	f.subscribe(u, 1)
	f.subscribe(u+1, 1)
	// Two real returns compete for the same users across workers.
	f.cancelBuyer(a)
	f.must(f.db.Exec("UPDATE seckill_orders SET payment_due_at=UTC_TIMESTAMP(3)-INTERVAL 1 MINUTE WHERE id=?", b.ID).Error)
	_, err := f.cancelOrder(ctx, b, reasonPaymentTimeout)
	f.must(err)
	_, err = f.syncResolution(ctx, b)
	f.must(err)
	f.together(func() error { _, err := f.dispatchRestock(ctx, v); return err })
	f.check(2, "SELECT COUNT(*) FROM restock_events WHERE voucher_id=? AND status='done'", v)
	f.check(2, "SELECT COUNT(*) FROM restock_alerts WHERE voucher_id=?", v)
	f.assertInventory(2)

	first := func(userID uint64) RestockAlert {
		t.Helper()
		page, err := f.ListRestockAlerts(ctx, userID, 0)
		f.must(err)
		if len(page.Alerts) != 1 || page.NextBeforeID != 0 || page.Alerts[0].VoucherID != v {
			t.Fatalf("inbox %+v", page)
		}
		return page.Alerts[0]
	}
	one, two := first(u), first(u+1)
	if _, err := f.ClickRestockAlert(ctx, u, two.ID); !errors.Is(err, ErrRestockNotFound) {
		t.Fatalf("foreign click: %v", err)
	}
	if one.ClickedAt != nil || one.SoldOutAtClick != nil {
		t.Fatal("unread alert already clicked")
	}
	f.must(f.shardRedis.HDel(ctx, f.key, "stock").Err())
	if _, err := f.ClickRestockAlert(ctx, u, one.ID); err == nil {
		t.Fatal("missing stock treated as sold out")
	}
	if first(u).ClickedAt != nil {
		t.Fatal("failed click marked as complete")
	}
	f.must(f.shardRedis.HSet(ctx, f.key, "stock", 2).Err())
	opened, err := f.ClickRestockAlert(ctx, u, one.ID)
	f.must(err)
	if opened.ClickedAt == nil || opened.SoldOutAtClick == nil || *opened.SoldOutAtClick {
		t.Fatalf("in-stock click: %+v", opened)
	}

	c := f.reserveBuyer(f.shop+12, true)
	d := f.reserveBuyer(f.shop+13, true)
	f.together(func() error {
		alert, err := f.ClickRestockAlert(ctx, u+1, two.ID)
		if err == nil && (alert.SoldOutAtClick == nil || !*alert.SoldOutAtClick) {
			return fmt.Errorf("missed sell-out %+v", alert)
		}
		return err
	})
	duplicate, err := f.ClickRestockAlert(ctx, u, one.ID)
	f.must(err)
	if duplicate.ClickedAt == nil || !duplicate.ClickedAt.Equal(*opened.ClickedAt) || duplicate.SoldOutAtClick == nil || *duplicate.SoldOutAtClick {
		t.Fatal("re-sampled a click")
	}
	f.check(1, "SELECT COUNT(*) FROM restock_alerts WHERE voucher_id=? AND sold_out_at_click=TRUE", v)
	f.assertInventory(0)

	_, err = f.UnsubscribeRestock(ctx, u, v)
	f.must(err)
	f.subscribe(u, 2)
	f.cancelBuyer(c)
	e := f.reserveBuyer(f.shop+14, true)
	f.dispatch()
	f.check(1, "SELECT COUNT(*) FROM restock_events WHERE order_id=? AND status='sold_out'", c.ID)
	f.cancelBuyer(d)
	f.dispatch()
	f.check(2, "SELECT COUNT(*) FROM restock_alerts WHERE voucher_id=?", v)
	f.assertInventory(1)

	// Advance the frequency window for only one user. Derive every inbox
	// row from a distinct order, then insert another between cursor reads.
	more := func() {
		t.Helper()
		f.must(f.db.Exec("UPDATE restock_subscriptions SET last_sent_at=UTC_TIMESTAMP(3)-INTERVAL 61 MINUTE WHERE voucher_id=? AND user_id=?", v, u).Error)
		f.cancelBuyer(f.reserveBuyer(f.shop+15, true))
		f.dispatch()
	}
	for range 20 {
		more()
	}
	page, err := f.ListRestockAlerts(ctx, u, 0)
	f.must(err)
	if len(page.Alerts) != 20 || page.NextBeforeID != page.Alerts[19].ID {
		t.Fatalf("cursor %+v", page)
	}
	for i := 1; i < len(page.Alerts); i++ {
		if page.Alerts[i].ID >= page.Alerts[i-1].ID {
			t.Fatal("unstable sort")
		}
	}
	more()
	tail, err := f.ListRestockAlerts(ctx, u, page.NextBeforeID)
	f.must(err)
	if len(tail.Alerts) != 1 || tail.Alerts[0].ID != one.ID || tail.NextBeforeID != 0 {
		t.Fatalf("tail %+v", tail)
	}
	if first(u+1).ID != two.ID {
		t.Fatal("other user's inbox changed")
	}
	f.assertInventory(1)

	f.cancelBuyer(e)
	f.must(f.db.Exec("UPDATE voucher_redemption_rules SET valid_until=UTC_TIMESTAMP(3)-INTERVAL 1 MINUTE WHERE voucher_id=?", v).Error)
	if _, err := f.SubscribeRestock(ctx, u+2, v); !errors.Is(err, ErrRestockExpired) {
		t.Fatalf("expired sale: %v", err)
	}
	f.dispatch()
	f.check(1, "SELECT COUNT(*) FROM restock_events WHERE order_id=? AND status='expired'", e.ID)
	f.check(23, "SELECT COUNT(*) FROM restock_alerts WHERE voucher_id=?", v)
	f.assertInventory(2)
}

type restockSQLGuard struct {
	logger.Interface
	t *testing.T
}

func (g restockSQLGuard) Trace(_ context.Context, _ time.Time, query func() (string, int64), _ error) {
	if sql, _ := query(); strings.Contains(strings.ToLower(sql), "restock_") {
		g.t.Errorf("disabled restock touched migration 033: %s", sql)
	}
}

func TestRestockClusterDisabledAndPending(t *testing.T) {
	f := newRestockFixture(t)
	ctx := t.Context()
	pending := f.reserveBuyer(f.shop+10, false)
	f.cancelBuyer(pending)
	f.check(1, "SELECT COUNT(*) FROM seckill_order_resolutions WHERE order_id=? AND redis_synced=TRUE AND restock_cutoff IS NULL", pending.ID)
	f.check(0, "SELECT COUNT(*) FROM restock_events WHERE voucher_id=?", f.voucher)

	db := f.db.Session(&gorm.Session{Logger: restockSQLGuard{logger.Discard, t}})
	paused := New(db, nil, f.logger, time.Minute, Admission{}, f.layout)
	f.must(paused.EnablePayment(ctx, true, time.Hour))
	f.must(paused.EnableRedemption(ctx))
	paused.EnableRedemptionSales()
	confirmed := f.reserveBuyer(f.shop+11, true)
	result, err := paused.CancelOrder(ctx, confirmed.ID, confirmed.UserID)
	f.must(err)
	if result.CompensationPending {
		t.Fatal("disabled feature blocked compensation")
	}
	if _, err := paused.GetRestockSubscription(ctx, f.shop+100, f.voucher); !errors.Is(err, ErrRestockDisabled) {
		t.Fatal(err)
	}
	f.check(0, "SELECT COUNT(*) FROM restock_events WHERE voucher_id=?", f.voucher)
	empty := f.reserveBuyer(f.shop+12, true)
	f.cancelBuyer(empty)
	f.dispatch()
	f.check(1, "SELECT COUNT(*) FROM restock_events WHERE order_id=? AND cutoff_seq=0 AND status='done'", empty.ID)
	f.check(0, "SELECT COUNT(*) FROM restock_subscriptions WHERE voucher_id=?", f.voucher)
	f.assertInventory(2)
}

// A full page of frozen resolutions must not hide ordinary cancellations
// from a worker restarted without the feature flag.
func TestRestockClusterPendingProgress(t *testing.T) {
	f := newRestockFixture(t)
	ctx := t.Context()
	off := New(f.db, nil, f.logger, time.Minute, Admission{}, f.layout)
	var frozen []string
	for i := range 20 {
		e := f.reserveBuyer(f.shop+100+uint64(i), true)
		_, err := f.cancelOrder(ctx, e, reasonUserCancelled)
		f.must(err)
		// Simulate interruption between Redis compensation and SQL acknowledgement.
		f.must(f.compensate(ctx, e, "", ""))
		frozen = append(frozen, e.ID)
	}
	ordinary := f.reserveBuyer(f.shop+200, false)
	_, err := f.cancelOrder(ctx, ordinary, reasonPendingTimeout)
	f.must(err)
	// Explicit timestamps and an unchanged error exercise repeat scans
	// without relying on sleeps or implicit ON UPDATE behavior.
	f.must(f.db.Exec(`UPDATE seckill_order_resolutions
        SET updated_at=CURRENT_TIMESTAMP(3)-INTERVAL 2 HOUR,last_error=? WHERE order_id IN ?`,
		errPendingRestock.Error(), frozen).Error)
	f.must(f.db.Exec(`UPDATE seckill_order_resolutions
        SET updated_at=CURRENT_TIMESTAMP(3)-INTERVAL 1 HOUR WHERE order_id=?`, ordinary.ID).Error)
	scan := &Service{db: f.db.Where("o.voucher_id=?", f.voucher)}
	page := func() []orderEvent {
		t.Helper()
		events, err := scan.pendingResolutions(ctx, 20)
		f.must(err)
		if len(events) != 20 {
			t.Fatalf("pending page length %d, want 20", len(events))
		}
		return events
	}
	for _, event := range page() {
		if event.ID == ordinary.ID {
			t.Fatal("ordinary order should be on the second page")
		}
		if err := off.retryPendingResolution(ctx, event); !errors.Is(err, errPendingRestock) {
			t.Fatalf("frozen resolution: %v", err)
		}
	}
	f.check(20, `SELECT COUNT(*) FROM seckill_order_resolutions WHERE order_id IN ? AND redis_synced=FALSE
        AND restock_cutoff=0 AND attempts=0 AND last_error=?`, frozen, errPendingRestock.Error())
	first := page()[0]
	if first.ID != ordinary.ID {
		t.Fatal("blocked resolutions starved an ordinary cancellation")
	}
	f.must(off.retryPendingResolution(ctx, first))
	f.check(1, "SELECT COUNT(*) FROM seckill_order_resolutions WHERE order_id=? AND redis_synced=TRUE AND restock_cutoff IS NULL", first.ID)
	f.check(0, "SELECT COUNT(*) FROM restock_events WHERE voucher_id=?", f.voucher)
	f.assertInventory(2)
	for _, event := range page() {
		f.must(f.retryPendingResolution(ctx, event))
	}
	f.check(20, "SELECT COUNT(*) FROM restock_events WHERE order_id IN ? AND cutoff_seq=0", frozen)
	f.check(20, "SELECT COUNT(*) FROM seckill_order_resolutions WHERE order_id IN ? AND redis_synced=TRUE AND attempts=1 AND last_error IS NULL", frozen)
	f.assertInventory(2)
}

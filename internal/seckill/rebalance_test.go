package seckill

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func TestRedisSubShardRebalance(t *testing.T) {
	dsn, nodes := os.Getenv("HMDP_SECKILL_SKEW_DSN"), os.Getenv("HMDP_SECKILL_CLUSTER_TEST_ADDRS")
	if dsn == "" || nodes == "" {
		t.Skip("set HMDP_SECKILL_SKEW_DSN and HMDP_SECKILL_CLUSTER_TEST_ADDRS to disposable instances")
	}
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	if err != nil {
		t.Fatal(err)
	}
	cache := redis.NewClusterClient(&redis.ClusterOptions{Addrs: strings.Split(nodes, ",")})
	t.Cleanup(func() { _ = cache.Close() })
	service := New(db, nil, slog.New(slog.NewTextHandler(io.Discard, nil)), time.Minute, Admission{},
		Layout{SubShardsEnabled: true, Cluster: cache, RedisRebalance: true, StockBuckets: 4})
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pool.Close() })
	now := time.Now().UTC().Truncate(time.Millisecond)
	activity := Activity{ID: uint64(now.UnixNano()), TotalStock: 40, RedisSubShards: 4,
		StartsAt: now.Add(2 * time.Second), EndsAt: now.Add(time.Minute)}
	if err := service.Prepare(ctx, activity); err != nil {
		t.Fatal(err)
	}
	activity, err = service.orderInventoryLayout(ctx, activity.ID)
	if err != nil || !activity.RedisRebalance || !activity.RedisReady {
		t.Fatalf("read activity: %+v %v", activity, err)
	}
	t.Cleanup(func() {
		if err := db.Exec("DELETE r FROM seckill_order_resolutions r JOIN seckill_orders o ON o.id = r.order_id WHERE o.voucher_id = ?", activity.ID).Error; err != nil {
			t.Error(err)
		}
		for _, table := range []string{"seckill_inventory_audits", "seckill_order_claims", "seckill_orders", transferTable, "seckill_redis_transfers_archive", "seckill_stock_buckets"} {
			if err := db.Exec("DELETE FROM "+table+" WHERE voucher_id = ?", activity.ID).Error; err != nil {
				t.Error(err)
			}
		}
		if err := db.Exec("DELETE FROM seckill_activities WHERE id = ?", activity.ID).Error; err != nil {
			t.Error(err)
		}
	})
	wait(ctx, time.Until(now.Add(2*time.Second)))
	var users []uint64
	limits := [4]int{95, 3, 1, 1}
	for id := uint64(1); len(users) < 100; id++ {
		index := activity.subShardIndex(id)
		if limits[index] > 0 {
			limits[index]--
			users = append(users, id)
		}
	}
	orders := make(map[uint64]string)
	reserve := func(user uint64) []string {
		t.Helper()
		result, err := service.reserve(ctx, activity.ID, user)
		if err != nil || len(result) != 2 {
			t.Fatalf("reserve user %d: %v %v", user, result, err)
		}
		if result[0] == "accepted" {
			if orderShard(result[1]) != activity.routeFor(user) {
				t.Fatalf("reservation moved user %d to another slot", user)
			}
			event, payload, err := service.reservation(ctx, result[1])
			if err != nil || !json.Valid(payload) {
				t.Fatalf("read reservation: %v", err)
			}
			if err := service.persistOrder(ctx, event); err != nil {
				t.Fatal(err)
			}
			if err := service.finalize(ctx, event.ID); err != nil {
				t.Fatal(err)
			}
			orders[user] = event.ID
		}
		return result
	}
	var retry []uint64
	hotAccepted := 0
	for _, user := range users {
		switch result := reserve(user); result[0] {
		case "stock_rebalancing":
			retry = append(retry, user)
		case "accepted":
			if activity.subShardIndex(user) == 0 {
				hotAccepted++
			}
			if activity.subShardIndex(user) == 0 && hotAccepted == 8 {
				key := activity.subShard(0).activity(activity.ID)
				if value, err := cache.HGet(ctx, key, "rebalance_until").Int64(); err != nil || value <= time.Now().UnixMilli() {
					t.Fatalf("low-water signal before sell-out: value=%d err=%v", value, err)
				}
			}
		default:
			t.Fatalf("unexpected response: %v", result)
		}
	}
	if len(orders) != 15 || len(retry) != 85 {
		t.Fatalf("initial confirms=%d retry=%d", len(orders), len(retry))
	}
	job, err := service.planStockTransfer(ctx, activity)
	if err != nil || job.ID == 0 {
		t.Fatalf("plan: %+v %v", job, err)
	}
	donor := activity.subShard(job.Source).activity(activity.ID)
	// Simulate the worker dying after the Lua debit and before advancing the SQL state.
	outcome, err := changeQuota.Run(ctx, cache, []string{donor, donor + ":buyers"}, strconv.FormatUint(job.ID, 10), -int64(job.Quantity)).Text()
	if err != nil || outcome != "applied" {
		t.Fatalf("debit: %s %v", outcome, err)
	}
	if audit, err := service.AuditInventory(ctx, activity.ID); err != nil || audit.Detail != "redis_stock_transfer_in_flight" {
		t.Fatalf("in-flight audit: %+v %v", audit, err)
	}
	var workers sync.WaitGroup
	for range 3 {
		workers.Go(func() {
			if err := service.applyStockTransfer(ctx, job); err != nil {
				t.Errorf("replay transfer %d: %v", job.ID, err)
			}
		})
	}
	workers.Wait()
	if os.Getenv("HMDP_SECKILL_CLUSTER_TEST_FAILOVER") == "true" {
		verifyInFlightQuotaFailover(t, ctx, service, activity, job.Source, job.Destination)
	}
	var jobCursor, activityCursor uint64
	for round := 0; len(orders) < 40 && round < 32; round++ {
		if err := service.pollStockTransfers(ctx, &jobCursor, &activityCursor); err != nil {
			t.Fatal(err)
		}
		remaining := retry[:0]
		for _, user := range retry {
			result := reserve(user)
			if result[0] == "stock_rebalancing" {
				remaining = append(remaining, user)
			} else if result[0] != "accepted" {
				t.Fatalf("unexpected retry response: %v", result)
			}
		}
		retry = remaining
	}
	if len(orders) != 40 {
		t.Fatalf("got %d confirmed orders after rebalancing", len(orders))
	}
	for user, id := range orders {
		if result := reserve(user); result[0] != "duplicate" || result[1] != id {
			t.Fatalf("duplicate request: %v", result)
		}
	}
	assertAudit := func(confirmed int64) {
		t.Helper()
		audit, err := service.AuditInventory(ctx, activity.ID)
		if err != nil || audit.Status != auditConsistent || audit.ConfirmedOrders != confirmed || audit.MySQLRemaining != 40-confirmed ||
			audit.RedisRemaining == nil || *audit.RedisRemaining != 40-confirmed || audit.MySQLClaims != confirmed {
			t.Fatalf("audit: %+v %v", audit, err)
		}
	}
	assertAudit(40)
	orderID := orders[users[0]]
	order, err := loadOrder(ctx, db, orderID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.cancelOrder(ctx, order.event(), reasonUserCancelled); err != nil {
		t.Fatal(err)
	}
	if _, err := service.syncResolutionWithGuard(ctx, order.event(), "dynamic"); err != nil {
		t.Fatal(err)
	}
	assertAudit(39)
	if result := reserve(users[0]); result[0] != "accepted" || result[1] == orderID {
		t.Fatalf("repeat after cancellation: %v", result)
	}
	assertAudit(40)
	if err := service.pollStockTransfers(ctx, &jobCursor, &activityCursor); err != nil {
		t.Fatal(err)
	}
	if len(retry) == 0 || reserve(retry[0])[0] != "sold_out" {
		t.Fatal("confirmed sell-out did not reach caller")
	}
	var done int64
	if err := db.Table(transferTable).Where("voucher_id = ? AND state = ?", activity.ID, transferDone).Count(&done).Error; err != nil {
		t.Fatal(err)
	}
	t.Logf("95/3/1/1: 15 initial confirmations, 40 after %d completed transfers, cancelled order repurchased", done)
	if os.Getenv("HMDP_SECKILL_CLUSTER_TEST_FAILOVER") == "true" {
		verifyQuotaFailover(t, ctx, service, activity, job.Source, users)
		if _, err := service.planStockTransfer(ctx, activity); err != nil {
			t.Fatal(err)
		}
	}
	assertAudit(40)
	verifyQuotaArchive(t, ctx, service, activity, job)
	assertAudit(40)
}

func verifyQuotaFailover(t *testing.T, ctx context.Context, service *Service, activity Activity, index uint8, users []uint64) {
	t.Helper()
	cache := service.shardRedis
	key := activity.subShard(index).activity(activity.ID)
	projection, err := service.readStockTransferProjection(ctx, activity)
	if err != nil || projection.receipts[index] == 0 {
		t.Fatalf("donor has no transfer receipt: %+v %v", projection, err)
	}
	marker := "transfer:" + strconv.FormatUint(projection.receipts[index], 10)
	replica := promoteQuotaReplica(t, ctx, cache, key)
	var user uint64
	for _, id := range users {
		if activity.subShardIndex(id) == index {
			user = id
			break
		}
	}
	if user == 0 {
		t.Fatal("no test user in donor shard")
	}
	assertFenced := func() {
		t.Helper()
		result, err := service.reserve(ctx, activity.ID, user)
		if err != nil || len(result) != 2 || result[0] != "stock_fenced" {
			t.Fatalf("promoted donor must stay fenced: %v %v", result, err)
		}
	}
	assertFenced()
	// Emulate acknowledged donor state missing on the newly promoted replica.
	receipt, err := cache.HGet(ctx, key, marker).Result()
	if err != nil {
		t.Fatal(err)
	}
	stock, err := cache.HGet(ctx, key, "stock").Int64()
	if err != nil {
		t.Fatal(err)
	}
	quota, err := cache.HGet(ctx, key, "quota").Int64()
	if err != nil {
		t.Fatal(err)
	}
	if err := cache.HDel(ctx, key, marker).Err(); err != nil {
		t.Fatal(err)
	}
	if err := cache.HSet(ctx, key, "stock", stock+1, "quota", quota+1).Err(); err != nil {
		t.Fatal(err)
	}
	if err := service.resumeQuotaShards(ctx, activity, []uint8{index}); err != nil {
		t.Fatal(err)
	}
	assertFenced()
	if err := cache.HSet(ctx, key, marker, receipt, "stock", stock, "quota", quota).Err(); err != nil {
		t.Fatal(err)
	}
	if err := service.resumeQuotaShards(ctx, activity, []uint8{index}); err != nil {
		t.Fatal(err)
	}
	result, err := service.reserve(ctx, activity.ID, user)
	if err != nil || len(result) != 2 || result[0] != "duplicate" {
		t.Fatalf("verified donor did not resume: %v %v", result, err)
	}
	t.Logf("replica %s promoted, rolled-back donor stayed fenced, verified donor resumed", replica)
}

func promoteQuotaReplica(t *testing.T, ctx context.Context, cache *redis.ClusterClient, key string) string {
	t.Helper()
	slot, err := cache.ClusterKeySlot(ctx, key).Result()
	if err != nil {
		t.Fatal(err)
	}
	ranges, err := cache.ClusterSlots(ctx).Result()
	if err != nil {
		t.Fatal(err)
	}
	var replica string
	for _, item := range ranges {
		if int(slot) >= item.Start && int(slot) <= item.End && len(item.Nodes) > 1 {
			replica = item.Nodes[1].Addr
			break
		}
	}
	if replica == "" {
		t.Fatal("slot has no replica for failover test")
	}
	replicaClient := redis.NewClient(&redis.Options{Addr: replica})
	defer replicaClient.Close()
	if err := replicaClient.ClusterFailover(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	for {
		owner, err := cache.ClusterSlots(ctx).Result()
		if err != nil {
			t.Fatal(err)
		}
		promoted := false
		for _, item := range owner {
			if int(slot) >= item.Start && int(slot) <= item.End && len(item.Nodes) > 0 && item.Nodes[0].Addr == replica {
				promoted = true
				break
			}
		}
		if promoted {
			cache.ReloadState(ctx)
			break
		}
		if !wait(ctx, 50*time.Millisecond) {
			t.Fatal(ctx.Err())
		}
	}
	return replica
}

func verifyInFlightQuotaFailover(t *testing.T, ctx context.Context, service *Service, activity Activity, source, destination uint8) {
	t.Helper()
	// Use one still-available donor. A completed transfer can drain its donor.
	for i := range activity.RedisSubShards {
		if i == source || i == destination {
			continue
		}
		key := activity.subShard(i).activity(activity.ID)
		stock, err := service.shardRedis.HGet(ctx, key, "stock").Int64()
		if err == nil && stock > 2 {
			source = i
			break
		}
	}
	cache := service.shardRedis
	donor := activity.subShard(source).activity(activity.ID)
	receiver := activity.subShard(destination).activity(activity.ID)
	job := stockTransfer{VoucherID: activity.ID, Source: source, Destination: destination, Quantity: 1, State: transferPending}
	if err := service.db.Table(transferTable).Create(&job).Error; err != nil {
		t.Fatal(err)
	}
	marker := "transfer:" + strconv.FormatUint(job.ID, 10)
	status, err := changeQuota.Run(ctx, cache, []string{donor, donor + ":buyers"}, strconv.FormatUint(job.ID, 10), -1).Text()
	if err != nil || status != "applied" {
		t.Fatalf("initial debit: %s %v", status, err)
	}
	if err := service.db.Table(transferTable).Where("id = ?", job.ID).UpdateColumn("state", transferDebited).Error; err != nil {
		t.Fatal(err)
	}
	replica := promoteQuotaReplica(t, ctx, cache, donor)
	if deleted := cache.HDel(ctx, donor, marker); deleted.Err() != nil || deleted.Val() != 1 {
		t.Fatalf("remove committed receipt: %v", deleted.Err())
	}
	if result, err := service.ReconcileStockTransfers(ctx, activity.ID, true); !errors.Is(err, errTransferReview) || result.Status != "manual_review" {
		t.Fatalf("missing debit must require review: %+v %v", result, err)
	}
	if seen := cache.HExists(ctx, receiver, marker); seen.Err() != nil || seen.Val() {
		t.Fatalf("recipient was credited without verified debit: %v", seen.Err())
	}
	if err := cache.HSet(ctx, donor, marker, "applied").Err(); err != nil {
		t.Fatal(err)
	}
	if result, err := service.ReconcileStockTransfers(ctx, activity.ID, true); err != nil || result.Status != transferDone {
		t.Fatalf("retry after restoring verified receipt: %+v %v", result, err)
	}
	t.Logf("in-flight debit survived coordinated promotion of %s and resumed after verifying its receipt", replica)

	// A promotion with the destination credit already persisted but SQL still
	// in the debited state must replay without granting a second unit.
	job = stockTransfer{VoucherID: activity.ID, Source: source, Destination: destination, Quantity: 1, State: transferPending}
	if err := service.db.Table(transferTable).Create(&job).Error; err != nil {
		t.Fatal(err)
	}
	id := strconv.FormatUint(job.ID, 10)
	for _, step := range []struct {
		key      string
		quantity int
	}{{donor, -1}, {receiver, 1}} {
		if result, err := changeQuota.Run(ctx, cache, []string{step.key, step.key + ":buyers"}, id, step.quantity).Text(); err != nil || result != "applied" {
			t.Fatalf("write Redis stage without SQL acknowledgement: %s %v", result, err)
		}
	}
	if err := service.db.Table(transferTable).Where("id = ?", job.ID).UpdateColumn("state", transferDebited).Error; err != nil {
		t.Fatal(err)
	}
	before := cache.HGet(ctx, receiver, "stock").Val()
	promoteQuotaReplica(t, ctx, cache, receiver)
	if result, err := service.ReconcileStockTransfers(ctx, activity.ID, true); err != nil || result.Status != transferDone {
		t.Fatalf("credit recovery: %+v %v", result, err)
	}
	if after := cache.HGet(ctx, receiver, "stock").Val(); after != before {
		t.Fatalf("destination received duplicate credit: %s -> %s", before, after)
	}
}

func verifyQuotaArchive(t *testing.T, ctx context.Context, service *Service, activity Activity, job stockTransfer) {
	t.Helper()
	db := service.db.WithContext(ctx)
	if preview, err := service.ArchiveStockTransfers(ctx, activity.ID, false); err != nil || preview.Eligible != 0 {
		t.Fatalf("live activity archive preview: %+v %v", preview, err)
	}
	aged := time.Now().UTC().Add(-8 * 24 * time.Hour).Truncate(time.Millisecond)
	if err := db.Exec("UPDATE seckill_activities SET ends_at = ? WHERE id = ?", aged, activity.ID).Error; err != nil {
		t.Fatal(err)
	}
	for index := range activity.RedisSubShards {
		key := activity.subShard(index).activity(activity.ID)
		if err := service.shardRedis.HSet(ctx, key, "ends_at", aged.UTC().Truncate(time.Millisecond).UnixMilli()).Err(); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Exec("UPDATE seckill_redis_transfers SET updated_at = ? WHERE voucher_id = ?", aged, activity.ID).Error; err != nil {
		t.Fatal(err)
	}
	before, err := service.readStockTransferProjection(ctx, activity)
	if err != nil {
		t.Fatal(err)
	}
	preview, err := service.ArchiveStockTransfers(ctx, activity.ID, false)
	if err != nil || preview.Eligible < 2 || preview.Archived != 0 {
		t.Fatalf("archive dry run: %+v %v", preview, err)
	}
	archive, err := service.ArchiveStockTransfers(ctx, activity.ID, true)
	if err != nil || archive.Archived != preview.Eligible {
		t.Fatalf("archive: %+v %v", archive, err)
	}
	if err := service.applyStockTransfer(ctx, job); err != nil {
		t.Fatalf("stale job replay after archive: %v", err)
	}
	after, err := service.readStockTransferProjection(ctx, activity)
	if err != nil || before != after {
		t.Fatalf("archive changed projection: %+v -> %+v (%v)", before, after, err)
	}
	key := activity.subShard(job.Destination).activity(activity.ID)
	result, err := changeQuota.Run(ctx, service.shardRedis, []string{key, key + ":buyers"}, strconv.FormatUint(job.ID, 10), 1).Text()
	if err != nil || result != "archived" {
		t.Fatalf("Redis must reject a stale archived marker: %s %v", result, err)
	}
	if repeat, err := service.ArchiveStockTransfers(ctx, activity.ID, true); err != nil || repeat.Archived != 0 {
		t.Fatalf("archive replay: %+v %v", repeat, err)
	}
}

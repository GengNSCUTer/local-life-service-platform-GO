package seckill

import "testing"

func TestSubShardRoutesAndQuotas(t *testing.T) {
	activity := Activity{ID: 17, TotalStock: 1003, RedisSubShards: 4, RedisReady: true}
	quotas := []uint32{251, 251, 251, 250}
	for i, want := range quotas {
		if got := activity.subShardQuota(uint8(i)); got != want {
			t.Fatalf("sub-shard %d quota = %d, want %d", i, got, want)
		}
	}
	seen := make(map[redisShard]bool)
	for user := uint64(1); user <= 100; user++ {
		shard := activity.routeFor(user)
		id := shard.newOrderID()
		event := orderEvent{ID: id, VoucherID: activity.ID, UserID: user}
		if len(id) != 32 || !orderIDPattern.MatchString(id) || orderShard(id) != shard || !activity.accepts(event) {
			t.Fatalf("invalid routing for user %d at %s", user, id)
		}
		wrong := activity.subShard((activity.subShardIndex(user) + 1) % activity.RedisSubShards)
		event.ID = wrong.newOrderID()
		if activity.accepts(event) {
			t.Fatalf("accepted mismatched route %s for user %d", event.ID, user)
		}
		seen[shard] = true
	}
	if len(seen) != len(quotas) {
		t.Fatalf("only %d sub-shards received users", len(seen))
	}
}

func TestSubShardAuditRejectsOffsettingInventoryErrors(t *testing.T) {
	activity := Activity{ID: 17, TotalStock: 40, RedisSubShards: 4, RedisReady: true}
	audit := InventoryAudit{TotalStock: 40, MySQLRemaining: 38, ConfirmedOrders: 2, MySQLClaims: 2}
	snapshots := []redisInventory{
		{stock: 10, quota: 10, startsAt: 1, endsAt: 2, present: true, valid: true},
		{stock: 8, buyers: 2, quota: 10, startsAt: 1, endsAt: 2, present: true, valid: true},
		{stock: 10, quota: 10, startsAt: 1, endsAt: 2, present: true, valid: true},
		{stock: 10, quota: 10, startsAt: 1, endsAt: 2, present: true, valid: true},
	}
	confirmed := map[redisShard]int64{activity.subShard(0): 1, activity.subShard(1): 1}
	auditSubShardInventory(&audit, activity, snapshots, confirmed, 1, 2, stockTransferProjection{})
	if audit.Status != auditManual || audit.RedisSubShards[0].Status != auditManual {
		t.Fatalf("audit passed despite a confirmed order missing from its own shard: %+v", audit)
	}
}

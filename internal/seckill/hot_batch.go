package seckill

import (
	"context"
	"math/rand/v2"
	"sync"
)

// A hint for one configured voucher in one Worker. Neither the in-flight
// transactions nor the assigned orders represent available stock. MySQL
// still decides the conditional decrement and the whole batch may roll back.
type hotBatchBuckets struct {
	mu       sync.Mutex
	active   [32]int
	assigned [32]uint64
}

func (s *Service) canCombineHotOrders(ctx context.Context, a Activity) bool {
	if !s.admission.HotBatchBucket || !s.hotAdmission(a.RedisShard, a.ID) ||
		a.StockBuckets < 2 || int(a.StockBuckets) > len(s.hotBuckets.active) ||
		a.RedisSubShards != 0 || a.RedisRebalance || a.growthShopID != 0 {
		return false
	}
	// Without growth tracking the layout query does not join redemption
	// rules. A lookup failure must leave the original routing in place.
	if s.redemptionSchema && !s.growthEnabled {
		kind, err := s.redemptionKind(ctx, a.ID)
		return err == nil && kind.ID == a.ID && !kind.Pilot
	}
	return true
}

func (b *hotBatchBuckets) acquire(count uint8, orders int) uint8 {
	// Randomize ties so freshly started Workers need not choose bucket zero.
	start := uint8(rand.IntN(int(count)))
	b.mu.Lock()
	defer b.mu.Unlock()
	best := start
	for i := uint8(1); i < count; i++ {
		k := (start + i) % count
		if b.active[k] < b.active[best] ||
			(b.active[k] == b.active[best] && b.assigned[k] < b.assigned[best]) {
			best = k
		}
	}
	b.active[best]++
	b.assigned[best] += uint64(orders)
	return best
}

func (b *hotBatchBuckets) release(bucket uint8) {
	b.mu.Lock()
	b.active[bucket]--
	b.mu.Unlock()
}

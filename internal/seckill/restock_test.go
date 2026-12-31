package seckill

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/platform/database"
)

func TestRestockAccess(t *testing.T) {
	ctx := t.Context()
	s := &Service{}
	if err := s.EnableRestock(ctx); err == nil {
		t.Fatal("enabled without redemption")
	}
	for _, enabled := range []bool{false, true} {
		s.restockEnabled = enabled
		want := ErrRestockDisabled
		if enabled {
			want = ErrRestockInvalid
		} else if _, err := s.DispatchRestock(ctx); !errors.Is(err, want) {
			t.Fatal("disabled dispatch must avoid storage")
		}
		_, sub := s.SubscribeRestock(ctx, 0, 1)
		_, unsub := s.UnsubscribeRestock(ctx, 1, 0)
		_, get := s.GetRestockSubscription(ctx, 0, 1)
		_, list := s.ListRestockAlerts(ctx, 0, 0)
		_, click := s.ClickRestockAlert(ctx, 1, 0)
		for _, err := range []error{sub, unsub, get, list, click} {
			if !errors.Is(err, want) {
				t.Fatalf("got %v, want %v", err, want)
			}
		}
	}
	if claimed, err := s.DispatchRestock(ctx); err != nil || claimed {
		t.Fatal("paused sales must pause dispatch")
	}
}

func TestRestockWindowAndFrequency(t *testing.T) {
	now := time.UnixMilli(123456789).UTC()
	sale := restockSale{Activity: Activity{StartsAt: now, EndsAt: now.Add(time.Hour)}, ValidUntil: now.Add(2 * time.Hour)}
	if !errors.Is(sale.checkWindow(now.Add(-time.Millisecond)), ErrRestockConflict) || sale.checkWindow(now) != nil ||
		!errors.Is(sale.checkWindow(sale.EndsAt), ErrRestockExpired) {
		t.Fatal("sale window must be left-closed and right-open")
	}
	sale.ValidUntil = now
	if !errors.Is(sale.checkWindow(now), ErrRestockExpired) {
		t.Fatal("cannot sell after use expiry")
	}
	r := restockRecipient{}
	if !r.due(now) {
		t.Fatal("first alert was suppressed")
	}
	r.LastSentAt = &now
	if r.due(now.Add(time.Hour-time.Millisecond)) || !r.due(now.Add(time.Hour)) {
		t.Fatal("frequency is a rolling hour")
	}
}

func TestRestockReturnEligibility(t *testing.T) {
	a := Activity{ID: 15, RedisShard: activityShard(15)}
	o := Order{ID: a.RedisShard.newOrderID(), VoucherID: a.ID, Status: statusConfirmed}
	for _, reason := range []string{reasonUserCancelled, reasonPaymentTimeout, reasonPendingTimeout, reasonOrderConflict, reasonInventoryMismatch, reasonInvalidEvent, reasonRedemptionExpired} {
		if eligibleRestockReturn(a, o, reason) != (reason == reasonUserCancelled || reason == reasonPaymentTimeout) {
			t.Fatalf("unexpected eligibility for %s", reason)
		}
	}
	o.Status = statusPending
	if eligibleRestockReturn(a, o, reasonUserCancelled) {
		t.Fatal("pending reservation treated as a confirmed return")
	}
	o.Status = statusConfirmed
	for _, shard := range []redisShard{0, 1, subShardStart} {
		o.ID = shard.newOrderID()
		if eligibleRestockReturn(a, o, reasonUserCancelled) {
			t.Fatalf("accepted wrong route %d", shard)
		}
	}
	o.ID = a.RedisShard.newOrderID()
	a.RedisSubShards = 4
	if eligibleRestockReturn(a, o, reasonUserCancelled) {
		t.Fatal("accepted multi-shard sale")
	}
}

// A failed schema probe must leave the new worker and API disabled.
func TestRestockSchemaFailure(t *testing.T) {
	db, pool, err := database.Open(database.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if err := pool.Close(); err != nil {
		t.Fatal(err)
	}
	s := &Service{db: db, redemptionEnabled: true}
	if err := s.EnableRestock(t.Context()); err == nil || !strings.Contains(err.Error(), "migration 033") || s.restockEnabled {
		t.Fatalf("startup accepted invalid schema: %v", err)
	}
}

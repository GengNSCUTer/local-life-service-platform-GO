package seckill

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func TestNearbyGuards(t *testing.T) {
	now := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	before, after := now.Add(-time.Millisecond), now.Add(time.Millisecond)
	if !ValidNearbyWindow(before, after, now) || !ValidNearbyWindow(now, after, now) ||
		ValidNearbyWindow(before, now, now) || ValidNearbyWindow(after, after, now) ||
		ValidNearbyWindow(before.Add(time.Nanosecond), after, now) {
		t.Fatal("invalid usage boundary")
	}
	for _, s := range []*Service{{}, {redemptionEnabled: true}, {redemptionSalesEnabled: true}} {
		_, err := s.BatchAvailableVouchers(t.Context(), []uint64{1}, now, time.Now().AddDate(100, 0, 0).Truncate(time.Millisecond))
		if !errors.Is(err, ErrRedemptionDisabled) {
			t.Fatalf("disabled service: %v", err)
		}
	}
}

func TestNearbyStockBatches(t *testing.T) {
	sharded := nearbySale{Activity: Activity{TotalStock: 8, RedisSubShards: 8, RedisReady: true}}
	rows := slices.Repeat([]nearbySale{sharded}, nearbyShardLimit/8*2+1)
	// A partially filled pipeline cannot split a V3 activity's keys.
	rows = append([]nearbySale{{}}, rows...)
	for _, want := range []int{125, 125, 2} {
		n, err := nearbyStockBatch(rows)
		if err != nil || n != want {
			t.Fatalf("batch length %d, want %d, error %v", n, want, err)
		}
		rows = rows[n:]
	}
	if len(rows) != 0 {
		t.Fatalf("unprocessed %d vouchers", len(rows))
	}
	sharded.RedisReady = false
	if _, err := nearbyStockBatch([]nearbySale{sharded}); !errors.Is(err, errNearbyInventory) {
		t.Fatal("V3 stock not ready")
	}
}

func TestNearbyStock(t *testing.T) {
	a := Activity{ID: 1, TotalStock: 8, StartsAt: time.UnixMilli(10), EndsAt: time.UnixMilli(20)}
	read := func(stock any, buyers int64, quota any) *redis.Cmd {
		return redis.NewCmdResult([]any{stock, "10", "20", buyers, quota, int64(0)}, nil)
	}
	check := func(want uint32, invalid bool, reads ...*redis.Cmd) {
		t.Helper()
		got, err := nearbyStockHint(a, reads)
		if got != want || (err != nil) != invalid {
			t.Fatalf("got %d and %v, want %d invalid=%t", got, err, want, invalid)
		}
	}
	check(8, false, read("8", 0, nil))
	check(0, false, read("0", 8, nil))
	check(0, true, read(nil, 8, nil))
	check(0, true, read("0", 0, nil))
	check(0, true, read("-1", 9, nil))
	check(0, true, read("4294967296", 0, nil))
	check(0, true, redis.NewCmdResult([]any{"8", "10", "21", int64(0), nil, int64(0)}, nil))
	a.RedisSubShards = 4
	check(5, false, read("0", 2, "2"), read("2", 0, "2"), read("2", 0, "2"), read("1", 1, "2"))
	moved := []*redis.Cmd{read("0", 1, "1"), read("3", 0, "3"), read("2", 0, "2"), read("1", 1, "2")}
	check(0, true, moved...)
	a.RedisRebalance = true
	check(6, false, moved...)
	moved[0] = read("1", 1, "2")
	check(0, true, moved...)
	moved[0] = redis.NewCmdResult([]any{"0", "10", "20", int64(1), "1", int64(1)}, nil)
	check(0, true, moved...)
}

func TestNearbyLegacyCache(t *testing.T) {
	db, err := gorm.Open(mysql.New(mysql.Config{SkipInitializeWithVersion: true}), &gorm.Config{
		DisableAutomaticPing: true, DryRun: true, Logger: logger.Discard,
	})
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	reads, writes := 0, 0
	if err := db.Callback().Query().After("gorm:query").Register("test:nearby_kind", func(tx *gorm.DB) {
		reads++
		if !strings.Contains(tx.Statement.SQL.String(), "LEFT JOIN voucher_redemption_rules") {
			t.Fatal("wrong classification query")
		}
		// First lookup races a creation. The second sees a committed
		// ordinary activity. Only the latter may be cached.
		if reads > 1 {
			*tx.Statement.Dest.(*redemptionKind) = redemptionKind{ID: 11}
		}
	}); err != nil {
		t.Fatal(err)
	}
	client := redis.NewClient(&redis.Options{})
	defer client.Close()
	client.AddHook(reservationTestHook{process: func(_ context.Context, cmd redis.Cmder) error {
		writes++
		cmd.(*redis.Cmd).SetVal([]any{"accepted", "ordinary-order"})
		return nil
	}})
	s := New(db, client, nil, time.Minute, Admission{}, Layout{})
	if got := s.Submit(t.Context(), 11, 100); got.Outcome != "accepted" || reads != 0 || writes != 1 {
		t.Fatalf("shared library read pilot tables: %+v", got)
	}
	s.redemptionSchema = true
	if got := s.Submit(t.Context(), 11, 101); got.Outcome != "missing" || reads != 1 || writes != 1 {
		t.Fatalf("unknown activity: %+v", got)
	}
	for _, buyer := range []uint64{102, 103} {
		if got := s.Submit(t.Context(), 11, buyer); got.Outcome != "accepted" || reads != 2 {
			t.Fatalf("ordinary activity: %+v, reads %d", got, reads)
		}
	}
}

func TestNearbyPilotClockSkew(t *testing.T) {
	now := time.UnixMilli(1800000000000)
	lockDeadline := now.Add(3 * time.Second)
	for _, until := range []time.Time{now.Add(time.Second), now.Add(250 * time.Millisecond)} {
		expires := pilotExpiry(t.Context(), now, until, lockDeadline)
		for _, skew := range []time.Duration{-50 * time.Millisecond, 50 * time.Millisecond} {
			redisNow := now.Add(skew)
			if !expires.After(redisNow) || expires.After(redisNow.Add(time.Second)) {
				t.Fatalf("invalid initial Redis authority with skew %v", skew)
			}
			if expires.After(until.Add(skew)) || expires.Add(pilotClockSkew).After(until) {
				t.Fatalf("authority or lock hold outlasted cutoff with skew %v", skew)
			}
		}
	}
}

func TestNearbyPilotAuthorization(t *testing.T) {
	ctx := t.Context()
	now := time.Now().Truncate(time.Millisecond).Add(500 * time.Microsecond)
	later := now.Add(3 * time.Second)
	short, cancel := context.WithDeadline(ctx, now.Add(700*time.Millisecond))
	defer cancel()
	for _, tc := range []struct {
		ctx                   context.Context
		validUntil, lockLimit time.Time
		want                  time.Duration
	}{
		{ctx, later, later, 950 * time.Millisecond},
		{ctx, now.Add(250 * time.Millisecond), later, 200 * time.Millisecond},
		{short, later, later, 650 * time.Millisecond},
		{ctx, later, now.Add(400 * time.Millisecond), 250 * time.Millisecond},
		{ctx, now.Add(50 * time.Millisecond), later, 0},
	} {
		got := pilotExpiry(tc.ctx, now, tc.validUntil, tc.lockLimit)
		if want := now.Truncate(time.Millisecond).Add(tc.want); got != want {
			t.Fatalf("deadline %v, want %v", got, want)
		}
	}
	client := redis.NewClusterClient(&redis.ClusterOptions{})
	defer client.Close()
	var calls int
	client.AddHook(reservationTestHook{process: func(_ context.Context, cmd redis.Cmder) error {
		calls++
		args := cmd.Args()
		if args[1] != reservePilotStock.Hash() || args[len(args)-2] != later.UnixMilli() || args[len(args)-1] != "rebalance" {
			t.Fatal("wrong pilot authorization or rebalance arguments")
		}
		return context.DeadlineExceeded
	}})
	s := New(nil, nil, nil, time.Minute, Admission{}, Layout{Cluster: client})
	auth := pilotAuthorization{activity: Activity{ID: 11, RedisReady: true, RedisSubShards: 4, RedisRebalance: true}, expires: later}
	tooShort := auth
	start := time.Now()
	tooShort.expires = pilotExpiry(ctx, start, start.Add(50*time.Millisecond), later)
	s.submitReservation(ctx, 11, 12, &tooShort)
	if calls != 0 || tooShort.attempted {
		t.Fatal("insufficient authorization window attempted to reserve")
	}
	cancel()
	s.submitReservation(short, 11, 12, &auth)
	if calls != 0 || auth.attempted {
		t.Fatal("cancelled request attempted to reserve")
	}
	got := s.submitReservation(ctx, 11, 12, &auth)
	code, msg := got.HTTPStatus()
	if calls != 1 || !auth.attempted || got.Outcome != "reservation_unknown" || got.RetryAfter != 1 || got.OrderID != "" || code != 503 || !strings.Contains(msg, "unknown") {
		t.Fatalf("timeout was not retryable: %+v", got)
	}
}

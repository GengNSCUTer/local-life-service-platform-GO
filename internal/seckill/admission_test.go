package seckill

import (
	"context"
	"net/http"
	"reflect"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
)

func admissionFixture() Admission {
	return Admission{
		PendingLimit: 2048, OutboxLimit: 128, MaxPendingAge: 1500 * time.Millisecond,
		ReserveEnabled: true, HotVoucher: 9900, HotPending: 256, HotOutbox: 96, HotAge: 500 * time.Millisecond,
	}
}

func TestAdmissionRouting(t *testing.T) {
	v2 := activityShard(9900)
	const v3 = subShardStart
	expires := time.Now().Add(time.Minute)
	for _, tc := range []struct {
		name                  string
		id                    uint64
		shard                 redisShard
		off, pilot, rebalance bool
		script                *redis.Script
		suffix                []any
	}{
		{"hot", 9900, v2, false, false, false, reserveHotStock, []any{96, 256, int64(500)}},
		{"same shard", 9916, v2, false, false, false, reserveStock, nil},
		{"other shard", 9901, activityShard(9901), false, false, false, reserveStock, nil},
		{"off", 9900, v2, true, false, false, reserveStock, nil},
		{"legacy", 9900, 0, false, false, false, reserveStock, nil},
		{"V3", 9900, v3, false, false, false, reserveStock, nil},
		{"V3 rebalance", 9900, v3, false, false, true, reserveStock, []any{"rebalance"}},
		{"pilot", 9900, v2, false, true, false, reservePilotStock, []any{expires.UnixMilli()}},
		{"pilot rebalance", 9900, v3, false, true, true, reservePilotStock, []any{expires.UnixMilli(), "rebalance"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			hook := reservationTestHook{process: func(_ context.Context, c redis.Cmder) error {
				calls++
				args := c.Args()
				want := append([]any{int64(60000), 128, 2048, int64(1500)}, tc.suffix...)
				if c.Name() != "evalsha" || args[1] != tc.script.Hash() || !reflect.DeepEqual(args[12:], want) {
					t.Fatalf("unexpected script or ARGV[4:]: %v", args)
				}
				c.(*redis.Cmd).SetVal([]any{"duplicate", "original"})
				return nil
			}}
			cluster := redis.NewClusterClient(&redis.ClusterOptions{})
			single := redis.NewClient(&redis.Options{})
			t.Cleanup(func() { _ = cluster.Close(); _ = single.Close() })
			cluster.AddHook(hook)
			single.AddHook(hook)
			a := admissionFixture()
			a.ReserveEnabled = !tc.off
			s := New(nil, single, nil, time.Minute, a, Layout{Sharded: true, Cluster: cluster})
			var pilot *pilotAuthorization
			if tc.pilot {
				pilot = &pilotAuthorization{expires: expires}
			}
			res, err := s.reserveWithLayout(t.Context(), tc.shard, tc.id, 1, tc.rebalance, pilot)
			if err != nil || calls != 1 || !reflect.DeepEqual(res, []string{"duplicate", "original"}) {
				t.Fatalf("calls=%d response=%v err=%v", calls, res, err)
			}
		})
	}
}

func TestAdmissionMetrics(t *testing.T) {
	cluster := redis.NewClusterClient(&redis.ClusterOptions{})
	t.Cleanup(func() { _ = cluster.Close() })
	var outcome, marker string
	cluster.AddHook(reservationTestHook{process: func(_ context.Context, c redis.Cmder) error {
		c.(*redis.Cmd).SetVal([]any{outcome, marker})
		return nil
	}})
	for _, worker := range []bool{false, true} {
		s := New(nil, nil, nil, time.Minute, admissionFixture(), Layout{Sharded: true, Cluster: cluster})
		reg := prometheus.NewRegistry()
		s.RegisterMetrics(reg, worker)
		wantConfig := map[string]float64{
			"pending": 2048, "outbox": 128, "age_ms": 1500, "hot_voucher": 9900, "hot_pending": 256,
			"hot_outbox": 96, "hot_age_ms": 500, "reserve_enabled": 1, "adaptive_enabled": 0,
		}
		if got := admissionMetric(t, reg, "hmdp_seckill_admission_config"); !reflect.DeepEqual(got, wantConfig) {
			t.Fatalf("worker=%v config=%v", worker, got)
		}
		const rejections = "hmdp_seckill_admission_hot_rejections_total"
		want := map[string]float64{"pending": 0, "outbox": 0, "age": 0}
		if got := admissionMetric(t, reg, rejections); !reflect.DeepEqual(got, want) {
			t.Fatalf("worker=%v initial rejections=%v", worker, got)
		}
		for reason, code := range map[string]string{"outbox": "overloaded", "pending": "pending_overloaded", "age": "pending_age_overloaded"} {
			outcome = code
			for _, marker = range []string{"", "hot"} {
				res := s.Submit(t.Context(), 9900, 1)
				status, _ := res.HTTPStatus()
				if res.Outcome != code || res.OrderID != "" || res.RetryAfter != 1 || status != http.StatusServiceUnavailable {
					t.Fatalf("unexpected backpressure %+v", res)
				}
			}
			want[reason]++
			if got := admissionMetric(t, reg, rejections); !reflect.DeepEqual(got, want) {
				t.Fatalf("worker=%v rejections=%v, want %v", worker, got, want)
			}
		}
	}
}

func admissionMetric(t *testing.T, reg *prometheus.Registry, name string) map[string]float64 {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]float64{}
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, m := range family.Metric {
			if len(m.Label) != 1 {
				t.Fatalf("%s labels: %v", name, m.Label)
			}
			got[m.Label[0].GetValue()] = m.GetGauge().GetValue() + m.GetCounter().GetValue()
		}
	}
	return got
}

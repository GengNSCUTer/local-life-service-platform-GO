package seckill

import (
	"context"
	"errors"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
)

func TestAdmissionBudget(t *testing.T) {
	a := admissionFixture()
	for _, tc := range []struct{ count, age, want int64 }{
		{0, 0, 64}, {1, 499, 64}, {1289, 0, 64}, {1290, 0, 65}, {3000, 250, 236}, {3000, 251, 86},
		{3200, 0, 256}, {65536, 501, 256},
	} {
		if got := a.hotBudget(tc.count, tc.age); got != tc.want {
			t.Fatalf("budget(%d,%d)=%d want %d", tc.count, tc.age, got, tc.want)
		}
	}
	a.HotPending = 257
	if a.hotBudget(0, 0) != 65 {
		t.Fatal("fractional reserve did not round up")
	}
	a.HotAge = time.Duration(math.MaxInt64)
	if a.hotBudget(65536, 0) != 257 {
		t.Fatal("budget overflow")
	}
	a.HotPending = 1
	if a.hotBudget(0, 0) != 1 {
		t.Fatal("missing probe for a single slot")
	}
}

func TestAdmissionAdaptiveRequests(t *testing.T) {
	a := admissionFixture()
	a.AdaptiveEnabled = true
	cluster := redis.NewClusterClient(&redis.ClusterOptions{})
	t.Cleanup(func() { _ = cluster.Close() })
	s := New(nil, nil, nil, time.Minute, a, Layout{Sharded: true, Cluster: cluster})
	reg := prometheus.NewRegistry()
	s.RegisterMetrics(reg, false)
	var calls int
	var reply []any
	cluster.AddHook(reservationTestHook{process: func(_ context.Context, cmd redis.Cmder) error {
		calls++
		args := cmd.Args()
		if cmd.Name() != "evalsha" || args[1] != reserveAdaptiveStock.Hash() ||
			args[9] != s.feedback.budget || !reflect.DeepEqual(args[13:], []any{int64(60000), 128, 2048, int64(1500), 96, 256, int64(500), s.feedback.version}) {
			t.Fatalf("unexpected adaptive request %v", args)
		}
		cmd.(*redis.Cmd).SetVal(reply)
		return nil
	}})
	const prefix = "hmdp_seckill_admission_"
	initial := map[string]float64{"adaptive": 0, "hot_pending": 2048}
	if got := admissionMetric(t, reg, prefix+"budget"); !reflect.DeepEqual(got, initial) {
		t.Fatalf("initial budget %v", got)
	}
	for _, reply = range [][]any{
		{"duplicate", "original"}, {"accepted", "new-order", "0"}, {"overloaded", "", "0"},
		{"pending_overloaded", "hot", "64"}, {"pending_age_overloaded", "", "0"},
	} {
		result := s.Submit(t.Context(), 9900, 1)
		if result.Outcome != reply[0] || (reply[1] != "hot" && result.OrderID != reply[1]) {
			t.Fatalf("submission %+v", result)
		}
	}
	if calls != 5 {
		t.Fatal("unexpected additional Redis calls")
	}
	if got := admissionMetric(t, reg, prefix+"budget_requests_total"); !reflect.DeepEqual(got, map[string]float64{"adaptive": 1, "fixed_fallback": 3}) {
		t.Fatalf("request accounting %v", got)
	}
	if n := admissionCounter(t, reg, prefix+"fallbacks_total"); n != 2 {
		t.Fatalf("fallback transitions %v", n)
	}
	if got := admissionMetric(t, reg, prefix+"budget"); !reflect.DeepEqual(got, initial) {
		t.Fatalf("fallback budget %v", got)
	}
}

func admissionCounter(t *testing.T, reg *prometheus.Registry, name string) float64 {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range families {
		if f.GetName() == name && len(f.Metric) == 1 {
			return f.Metric[0].GetCounter().GetValue()
		}
	}
	t.Fatalf("missing %s", name)
	return 0
}

func TestAdmissionFeedbackQueue(t *testing.T) {
	a := admissionFixture()
	a.AdaptiveEnabled = true
	cluster := redis.NewClusterClient(&redis.ClusterOptions{})
	t.Cleanup(func() { _ = cluster.Close() })
	s := New(nil, nil, nil, time.Minute, a, Layout{Sharded: true, Cluster: cluster})
	reg := prometheus.NewRegistry()
	s.RegisterMetrics(reg, true)
	f := s.feedback
	f.queue = make(chan confirmationSample, 2)
	for _, key := range f.keys {
		if !strings.HasPrefix(key, f.shard.prefix()) {
			t.Fatal("feedback keys use a different slot")
		}
	}
	changed := a
	changed.HotOutbox--
	if newAdmissionFeedback(changed, time.Minute).budget == f.budget || newAdmissionFeedback(a, time.Hour).budget == f.budget {
		t.Fatal("incompatible feedback configurations share a key")
	}
	calls := 0
	cluster.AddHook(reservationTestHook{process: func(_ context.Context, c redis.Cmder) error {
		calls++
		return errors.New("unreachable")
	}})
	for _, id := range []uint64{9901, 9916, 9900, 9900} {
		s.observeOrderConfirmation(orderEvent{ID: activityShard(id).newOrderID(), VoucherID: id}, time.Now())
	}
	s.observeOrderConfirmation(orderEvent{ID: redisShard(subShardStart).newOrderID(), VoucherID: 9900}, time.Now())
	if calls != 0 || len(f.queue) != 2 || !f.loss.Load() {
		t.Fatalf("calls=%d queued=%d loss=%v", calls, len(f.queue), f.loss.Load())
	}
	const prefix = "hmdp_seckill_admission_"
	if got := admissionCounter(t, reg, prefix+"feedback_dropped_total"); got != 1 {
		t.Fatalf("dropped=%v", got)
	}
	s.flushAdmission(t.Context(), cluster, []confirmationSample{<-f.queue, <-f.queue})
	if !f.loss.Load() || admissionCounter(t, reg, prefix+"feedback_dropped_total") != 3 {
		t.Fatal("failed flush lost its failure marker")
	}
	if s.UpdateBudget(t.Context()) == nil || admissionMetric(t, reg, prefix+"feedback_updates_total")["failure"] != 1 {
		t.Fatal("refresh error unreported")
	}
}

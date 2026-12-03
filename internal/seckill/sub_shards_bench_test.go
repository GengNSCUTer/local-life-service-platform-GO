package seckill

import (
	"context"
	"encoding/json"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// TestRedisSubShardCapacity measures only Redis pre-reservation against fresh,
// loopback-only Cluster fixtures provisioned by scripts/seckill-sub-shards-bench.sh.
func TestRedisSubShardCapacity(t *testing.T) {
	seeds := os.Getenv("HMDP_SUBSHARD_BENCH_ADDRS")
	if seeds == "" {
		t.Skip("requires an isolated Redis Cluster fixture")
	}
	addrs := strings.Split(seeds, ",")
	for _, address := range addrs {
		host, _, err := net.SplitHostPort(address)
		if err != nil || !net.ParseIP(host).IsLoopback() {
			t.Fatal("benchmark requires loopback addresses")
		}
	}
	layout := os.Getenv("HMDP_SUBSHARD_BENCH_LAYOUT")
	activity := Activity{ID: 9900, TotalStock: 2_000_000}
	switch layout {
	case "single":
		activity.RedisShard = activityShard(activity.ID)
	case "four-on-one", "four":
		activity.RedisSubShards = 4
	case "eight":
		activity.RedisSubShards = 8
	default:
		t.Fatal("invalid benchmark layout", layout)
	}
	cluster := redis.NewClusterClient(&redis.ClusterOptions{Addrs: addrs, PoolSize: 256, ContextTimeoutEnabled: true})
	t.Cleanup(func() { _ = cluster.Close() })
	svc := New(nil, nil, nil, time.Hour, Admission{}, Layout{Cluster: cluster})
	ctx := t.Context()
	starts, ends := time.Now().Add(3*time.Second), time.Now().Add(10*time.Minute)
	keyCount := max(activity.RedisSubShards, 1)
	for i := range keyCount {
		shard, quota := activity.RedisShard, activity.TotalStock
		if activity.RedisSubShards > 0 {
			shard, quota = activity.subShard(i), activity.subShardQuota(i)
		}
		result, err := initActivity.Run(ctx, cluster, []string{shard.activity(activity.ID)}, quota, starts.UnixMilli(), ends.UnixMilli()).Int()
		if err != nil || result != 1 {
			t.Fatalf("prepare benchmark shard %d: %v (%d)", shard, err, result)
		}
	}
	if delay := time.Until(starts); delay > 0 {
		time.Sleep(delay)
	}
	var nextUser uint64 = 1
	seconds := 15
	if value := os.Getenv("HMDP_SUBSHARD_BENCH_SECONDS"); value != "" {
		var err error
		seconds, err = strconv.Atoi(value)
		if err != nil || seconds < 1 || seconds > 15 {
			t.Fatal("invalid stage duration", value)
		}
	}
	for _, rate := range []int{8000, 12000, 16000, 20000, 24000} {
		cpuStart := benchmarkRedisCPU(t, cluster)
		start := time.Now()
		latencies, rejects := benchmarkReservations(ctx, svc, activity, nextUser, rate, seconds)
		elapsed := time.Since(start).Seconds()
		cpuEnd := benchmarkRedisCPU(t, cluster)
		var observed []time.Duration
		for _, latency := range latencies {
			if latency > 0 {
				observed = append(observed, latency)
			}
		}
		slices.Sort(observed)
		var p99 float64
		if len(observed) > 0 {
			p99 = float64(observed[(len(observed)*99-1)/100]) / float64(time.Millisecond)
		}
		for node, seconds := range cpuEnd {
			cpuEnd[node] = (seconds - cpuStart[node]) / elapsed * 100
		}
		report, err := json.Marshal(map[string]any{
			"layout": layout, "target_rps": rate, "seconds": seconds, "accepted": len(observed),
			"rejected": rejects, "missed": len(latencies) - len(observed) - int(rejects), "p99_ms": p99,
			"accepted_rps": float64(len(observed)) / elapsed, "main_thread_cpu_pct": cpuEnd,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("REDIS_SUB_SHARD_RESULT %s", report)
		nextUser += uint64(rate * seconds)
	}
}

func benchmarkReservations(ctx context.Context, svc *Service, activity Activity, firstUser uint64, rate, seconds int) ([]time.Duration, int64) {
	const workers = 512
	latencies := make([]time.Duration, rate*seconds)
	active := make(chan struct{}, workers)
	var requests sync.WaitGroup
	var rejected atomic.Int64
	start := time.Now()
	for index := range latencies {
		deadline := start.Add(time.Duration(index) * time.Second / time.Duration(rate))
		if delay := time.Until(deadline); delay > 0 {
			time.Sleep(max(time.Millisecond, delay))
		}
		if time.Since(deadline) > 30*time.Millisecond {
			continue
		}
		select {
		case active <- struct{}{}:
			requests.Go(func() {
				defer func() { <-active }()
				user := firstUser + uint64(index)
				operation, cancel := context.WithTimeout(ctx, time.Second)
				defer cancel()
				result, err := svc.reserveOnShard(operation, activity.routeFor(user), activity.ID, user)
				if err != nil || len(result) != 2 || result[0] != "accepted" {
					rejected.Add(1)
					return
				}
				latencies[index] = time.Since(deadline)
			})
		default:
		}
	}
	requests.Wait()
	return latencies, rejected.Load()
}

func benchmarkRedisCPU(t *testing.T, cluster *redis.ClusterClient) map[string]float64 {
	t.Helper()
	result := map[string]float64{}
	var lock sync.Mutex
	err := cluster.ForEachMaster(t.Context(), func(ctx context.Context, client *redis.Client) error {
		info, err := client.Info(ctx, "cpu").Result()
		if err != nil {
			return err
		}
		var seconds float64
		for line := range strings.SplitSeq(info, "\r\n") {
			switch key, value, _ := strings.Cut(line, ":"); key {
			case "used_cpu_user_main_thread", "used_cpu_sys_main_thread":
				cpu, err := strconv.ParseFloat(value, 64)
				if err != nil {
					return err
				}
				seconds += cpu
			}
		}
		lock.Lock()
		result[client.Options().Addr] = seconds
		lock.Unlock()
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return result
}

package seckill

import (
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
)

// The boundary test calls the same reader as reservation Lua, with a fixed
// instant. Actual reservations below still use the Redis primary's TIME.
func TestAdmissionAdaptiveRedis(t *testing.T) {
	client := admissionRedis(t)
	ctx := t.Context()
	const version = "v1:ordinary"
	t.Run("freshness", func(t *testing.T) {
		key := admissionKeys(t, client)[0]
		if err := client.Set(ctx, key, "10000 64 "+version, time.Minute).Err(); err != nil {
			t.Fatal(err)
		}
		reader := redis.NewScript(readBudgetLua + `return read_budget(KEYS[1],ARGV[1],tonumber(ARGV[2]),256) or '0'`)
		for now, want := range map[int]string{9999: "0", 10000: "64", 12000: "64", 12001: "0"} {
			got, err := reader.Run(ctx, client, []string{key}, version, now).Text()
			if err != nil || got != want {
				t.Fatalf("now=%d limit=%s err=%v", now, got, err)
			}
		}
	})
	for _, tc := range []struct {
		name, raw               string
		outbox, pending, age    int
		outcome, marker, budget string
	}{
		{"cold", "", 96, 256, 500, "accepted", "new-order", "0"},
		{"expired", "-3000 64 v1:ordinary", 96, 256, 500, "accepted", "new-order", "0"},
		{"future", "3000 64 v1:ordinary", 96, 256, 500, "accepted", "new-order", "0"},
		{"wrong version", "0 64 v2:ordinary", 96, 256, 500, "accepted", "new-order", "0"},
		{"bad type", "hash", 96, 256, 500, "accepted", "new-order", "0"},
		{"bad fields", "0 xxx v1:ordinary", 96, 256, 500, "accepted", "new-order", "0"},
		{"zero", "0 0 v1:ordinary", 96, 256, 500, "accepted", "new-order", "0"},
		{"over limit", "0 257 v1:ordinary", 96, 256, 500, "accepted", "new-order", "0"},
		{"active pending", "0 64 v1:ordinary", 0, 64, 0, "pending_overloaded", "hot", "64"},
		{"active outbox", "0 64 v1:ordinary", 96, 1, 0, "overloaded", "hot", "64"},
		{"active age", "0 64 v1:ordinary", 0, 1, 500, "pending_age_overloaded", "hot", "64"},
		{"active admit", "0 64 v1:ordinary", 0, 63, 0, "accepted", "new-order", "64"},
		{"active hard first", "0 64 v1:ordinary", 96, 2048, 0, "pending_overloaded", "", "64"},
		{"fallback hard", "", 128, 256, 500, "overloaded", "", "0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			keys := admissionKeys(t, client)
			keys = append(keys, keys[0]+":budget")
			now, err := client.Time(ctx).Result()
			if err != nil {
				t.Fatal(err)
			}
			pipe := client.Pipeline()
			pipe.HSet(ctx, keys[0], "stock", 1, "starts_at", 0, "ends_at", now.Add(time.Hour).UnixMilli())
			pipe.HSet(ctx, keys[1], "old", "original")
			switch tc.raw {
			case "":
			case "hash":
				pipe.HSet(ctx, keys[6], "malformed", 1)
				pipe.Expire(ctx, keys[6], time.Minute)
			default:
				stamp, rest, _ := strings.Cut(tc.raw, " ")
				offset, err := strconv.ParseInt(stamp, 10, 64)
				if err != nil {
					t.Fatal(err)
				}
				pipe.Set(ctx, keys[6], fmt.Sprintf("%d %s", now.UnixMilli()+offset, rest), time.Minute)
			}
			for i, n := range []int{tc.outbox, tc.pending} {
				if n == 0 {
					continue
				}
				values := make([]redis.Z, n)
				for j := range values {
					values[j] = redis.Z{Member: strconv.Itoa(j), Score: float64(now.UnixMilli() + 60000 - int64(tc.age))}
				}
				pipe.ZAdd(ctx, keys[i+3], values...)
			}
			if _, err := pipe.Exec(ctx); err != nil {
				t.Fatal(err)
			}
			run := func(user string, want ...string) {
				t.Helper()
				got, err := reserveAdaptiveStock.Run(ctx, client, keys, user, "new-order", `{"id":"new-order"}`, 60000, 128, 2048, 1500, 96, 256, 500, version).StringSlice()
				if err != nil || !reflect.DeepEqual(got, want) {
					t.Fatalf("response=%v err=%v want=%v", got, err, want)
				}
			}
			run("old", "duplicate", "original")
			run("new", tc.outcome, tc.marker, tc.budget)
			run("old", "duplicate", "original")
			if tc.outcome == "accepted" {
				run("new", "duplicate", "new-order")
			}
			if err := client.Del(ctx, keys[6]).Err(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestAdmissionFeedbackRedis(t *testing.T) {
	ctx := t.Context()
	client, other := admissionRedis(t), admissionRedis(t)
	keys := admissionKeys(t, client)
	a := admissionFixture()
	a.AdaptiveEnabled = true
	newWorker := func() *Service {
		f := newAdmissionFeedback(a, time.Minute)
		f.keys = keys[:4]
		f.budget = keys[1]
		s := &Service{feedback: f, admission: a, pendingTimeout: time.Minute}
		s.RegisterMetrics(prometheus.NewRegistry(), true)
		return s
	}
	one, two := newWorker(), newWorker()
	f := one.feedback
	same := confirmationSample{id: f.shard.newOrderID(), committed: time.Now().Add(-time.Second)}
	one.flushAdmission(ctx, client, []confirmationSample{same})
	score, err := client.ZScore(ctx, keys[0], same.id).Result()
	if err != nil {
		t.Fatal(err)
	}
	same.committed = time.Now()
	two.flushAdmission(ctx, other, []confirmationSample{same, {id: f.shard.newOrderID(), committed: time.Now()}})
	if client.ZCard(ctx, keys[0]).Val() != 2 || client.ZScore(ctx, keys[0], same.id).Val() != score {
		t.Fatal("replay refreshed or duplicated a confirmation")
	}
	now, err := client.Time(ctx).Result()
	if err != nil {
		t.Fatal(err)
	}
	if err := client.ZAdd(ctx, keys[0], redis.Z{Member: "expired", Score: float64(now.UnixMilli() - 5000)}).Err(); err != nil {
		t.Fatal(err)
	}
	if err := one.updateBudget(ctx, client); err != nil {
		t.Fatal(err)
	}
	val, err := client.Get(ctx, keys[1]).Result()
	if err != nil || !strings.HasSuffix(val, " 64 "+f.version) || client.ZCard(ctx, keys[0]).Val() != 2 {
		t.Fatalf("unexpected first budget %q %v", val, err)
	}
	t.Run("concurrent updates", func(t *testing.T) {
		if err := client.Del(ctx, keys[1]).Err(); err != nil {
			t.Fatal(err)
		}
		now, err := client.Time(ctx).Result()
		if err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		var result [2]int
		for i, c := range []redis.UniversalClient{client, other} {
			wg.Go(func() {
				n, err := publishAdmissionBudget.Run(ctx, c, keys[:3], now.UnixMilli(), 64+i, f.version, a.HotPending).Int()
				if err != nil {
					t.Error(err)
				}
				result[i] = n
			})
		}
		wg.Wait()
		if result[0]+result[1] != 1 {
			t.Fatalf("published %v", result)
		}
		winner := client.Get(ctx, keys[1]).Val()
		for _, stamp := range []int64{now.UnixMilli() - 3000, now.UnixMilli() + 3000} {
			if publishAdmissionBudget.Run(ctx, other, keys[:3], stamp, 100, f.version, a.HotPending).Err() == nil || client.Get(ctx, keys[1]).Val() != winner {
				t.Fatal("invalid snapshot replaced a valid budget")
			}
		}
	})
	t.Run("loss and recovery", func(t *testing.T) {
		two.droppedSamples(1)
		two.flushAdmission(ctx, other, nil)
		if client.Exists(ctx, keys[1]).Val() != 0 || client.PTTL(ctx, keys[2]).Val() <= 0 || one.updateBudget(ctx, client) == nil {
			t.Fatal("lost observations did not invalidate the shared budget")
		}
		// Expire the isolated loss marker explicitly, after expiry of the
		// incomplete window no new samples are needed for a probe budget.
		if err := client.Del(ctx, keys[0], keys[2]).Err(); err != nil {
			t.Fatal(err)
		}
		if err := one.updateBudget(ctx, client); err != nil {
			t.Fatal(err)
		}
		if got := client.Get(ctx, keys[1]).Val(); !strings.HasSuffix(got, " 64 "+f.version) {
			t.Fatalf("recovered budget %q", got)
		}
		if err := client.ZAdd(ctx, keys[0], redis.Z{Member: "future", Score: float64(time.Now().Add(time.Minute).UnixMilli())}).Err(); err != nil {
			t.Fatal(err)
		}
		if err := two.updateBudget(ctx, other); err == nil || client.Exists(ctx, keys[1]).Val() != 0 {
			t.Fatal("future confirmation accepted")
		}
	})
	t.Run("clock drift", func(t *testing.T) {
		if err := client.Del(ctx, keys[:3]...).Err(); err != nil {
			t.Fatal(err)
		}
		if err := sampleAdmissionWindow.Run(ctx, other, keys[:4], time.Now().Add(time.Minute).UnixMilli(), 60000).Err(); err == nil || client.Exists(ctx, keys[2]).Val() != 1 {
			t.Fatal("clock drift did not invalidate feedback")
		}
	})
}

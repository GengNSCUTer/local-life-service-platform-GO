package seckill

import (
	"context"
	"crypto/rand"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// Use a dedicated Redis fixture. All test keys share a unique hash tag.
// Neither the production activity keys nor the order queues are touched.
func admissionRedis(t *testing.T) redis.UniversalClient {
	t.Helper()
	nodes, addr := os.Getenv("HMDP_ADMISSION_TEST_CLUSTER_ADDRS"), os.Getenv("HMDP_ADMISSION_TEST_ADDR")
	var client redis.UniversalClient
	switch {
	case nodes != "" && addr != "":
		t.Fatal("choose one admission Redis fixture")
	case nodes != "":
		client = redis.NewClusterClient(&redis.ClusterOptions{Addrs: strings.Split(nodes, ","), Password: os.Getenv("HMDP_ADMISSION_TEST_PASSWORD")})
	case addr != "":
		client = redis.NewClient(&redis.Options{Addr: addr, Password: os.Getenv("HMDP_ADMISSION_TEST_PASSWORD")})
	default:
		t.Skip("set HMDP_ADMISSION_TEST_CLUSTER_ADDRS or HMDP_ADMISSION_TEST_ADDR for isolated Redis")
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func admissionKeys(t *testing.T, client redis.UniversalClient) []string {
	t.Helper()
	prefix := "test:{admission-" + rand.Text() + "}:"
	keys := []string{"activity", "buyers", "order", "outbox", "timeouts", "backup"}
	for i := range keys {
		keys[i] = prefix + keys[i]
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := client.Del(ctx, keys...).Err(); err != nil {
			t.Error(err)
		}
	})
	return keys
}

func TestAdmissionRedis(t *testing.T) {
	client := admissionRedis(t)
	for _, tc := range []struct {
		name                        string
		outbox, pending, age        int
		hotOutcome, ordinaryOutcome string
	}{
		{"below", 95, 255, 0, "accepted", "accepted"},
		{"soft outbox", 96, 1, 0, "overloaded", "accepted"},
		{"soft pending", 0, 256, 0, "pending_overloaded", "accepted"},
		{"soft age", 0, 1, 500, "pending_age_overloaded", "accepted"},
		{"below hard", 127, 2047, 500, "overloaded", "accepted"},
		{"hard outbox", 128, 256, 500, "overloaded", "overloaded"},
		{"hard pending before soft outbox", 96, 2048, 500, "pending_overloaded", "pending_overloaded"},
		{"hard age before soft queue limits", 96, 256, 1500, "pending_age_overloaded", "pending_age_overloaded"},
	} {
		for _, hot := range []bool{true, false} {
			t.Run(tc.name+"/hot="+strconv.FormatBool(hot), func(t *testing.T) {
				ctx := t.Context()
				keys := admissionKeys(t, client)
				now, err := client.Time(ctx).Result()
				if err != nil {
					t.Fatal(err)
				}
				pipe := client.Pipeline()
				pipe.HSet(ctx, keys[0], "stock", 2, "starts_at", 0, "ends_at", now.Add(time.Hour).UnixMilli())
				pipe.HSet(ctx, keys[1], "old", "original")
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
				args := []any{"old", "new-order", `{"id":"new-order"}`, 60000, 128, 2048, 1500}
				script, want, marker := reserveStock, tc.ordinaryOutcome, ""
				if hot {
					script, want = reserveHotStock, tc.hotOutcome
					args = append(args, 96, 256, 500)
					if want != tc.ordinaryOutcome {
						marker = "hot"
					}
				}
				check := func(code, value string) {
					t.Helper()
					res, err := script.Run(ctx, client, keys, args...).StringSlice()
					if err != nil || len(res) != 2 || res[0] != code || res[1] != value {
						t.Fatalf("got %v err=%v, want [%s %s]", res, err, code, value)
					}
				}
				check("duplicate", "original")
				args[0] = "new"
				added := int64(0)
				if want == "accepted" {
					added = 1
					check(want, "new-order")
					check("duplicate", "new-order")
					payload, err := client.Get(ctx, keys[2]).Result()
					if err != nil || !strings.Contains(payload, "accepted_at_ms") || payload != client.Get(ctx, keys[5]).Val() {
						t.Fatalf("invalid reservation or backup: %q %v", payload, err)
					}
				} else {
					check(want, marker)
				}
				stock, err := client.HGet(ctx, keys[0], "stock").Int64()
				if err != nil || stock != 2-added || client.HLen(ctx, keys[1]).Val() != 1+added ||
					client.ZCard(ctx, keys[3]).Val() != int64(tc.outbox)+added ||
					client.ZCard(ctx, keys[4]).Val() != int64(tc.pending)+added ||
					client.Exists(ctx, keys[2], keys[5]).Val() != 2*added {
					t.Fatal("unexpected reservation side effects")
				}
				if err := client.HSet(ctx, keys[0], "stock", 0).Err(); err != nil {
					t.Fatal(err)
				}
				args[0] = "other"
				check("sold_out", "")
				args[0] = "old"
				check("duplicate", "original")
			})
		}
	}
}

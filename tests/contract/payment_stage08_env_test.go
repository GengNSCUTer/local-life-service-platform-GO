package contract

import (
	"os"
	"slices"
	"strings"
	"testing"
)

// Start with an explicit environment. The contract driver alone needs both
// accounts and the simulated channel RPC token.
func stage08Env(names ...string) []string {
	names = append(names, "PATH", "TMPDIR", "TZ", "GOMAXPROCS", "GOMEMLIMIT", "GOGC",
		"MYSQL_ADDR", "MYSQL_MAX_OPEN_CONNS", "KAFKA_BROKERS", "KAFKA_CONSUMER_WORKERS",
		"KAFKA_RELAY_WORKERS", "KAFKA_RELAY_BATCH", "HMDP_KUBERNETES", "WORKER_HEALTH_ADDR")
	env := make([]string, 0, len(names))
	for _, name := range names {
		if value, ok := os.LookupEnv(name); ok {
			env = append(env, name+"="+value)
		}
	}
	return env
}

func stage08TradeEnv() []string {
	return stage08Env("MYSQL_DATABASE", "MYSQL_USER", "MYSQL_PASSWORD", "REDIS_ADDR", "REDIS_PASSWORD",
		"REDIS_POOL_SIZE", "REDIS_POOL_TIMEOUT", "TRADE_SIMULATED_PAYMENT", "TRADE_PAYMENT_CHANNEL",
		"TRADE_PAYMENT_EXPIRY", "TRADE_PAYMENT_TIMEOUT", "TRADE_REDEMPTION_ENABLED", "TRADE_REDEMPTION_SALES",
		"SECKILL_REDIS_SHARDED", "SECKILL_REDIS_CLUSTER_ADDRS", "SECKILL_STOCK_BUCKETS",
		"SECKILL_PENDING_TIMEOUT", "SECKILL_PENDING_LIMIT", "SECKILL_USER_LIMIT", "SECKILL_OUTBOX_LIMIT",
		"KAFKA_ORDER_COMMIT_BATCH", "KAFKA_ORDER_PROCESS_CONCURRENCY", "KAFKA_ORDER_MYSQL_BATCH")
}

func stage08PaymentEnv() []string {
	return append(stage08Env("WECHATPAY_ENABLED"),
		"MYSQL_DATABASE="+os.Getenv("HMDP_STAGE08_PAYMENT_DB"),
		"MYSQL_USER="+os.Getenv("HMDP_STAGE08_PAYMENT_USER"),
		"MYSQL_PASSWORD="+os.Getenv("HMDP_STAGE08_PAYMENT_PASSWORD"))
}

func TestStage08ChildEnvironment(t *testing.T) {
	keys := []string{"MYSQL_DATABASE", "MYSQL_USER", "MYSQL_PASSWORD", "REDIS_PASSWORD", "REDISCLI_AUTH",
		"MYSQL_ADDR", "KAFKA_BROKERS", "TRADE_PAYMENT_EXPIRY", "WORKER_HEALTH_ADDR",
		"HMDP_STAGE08_PAYMENT_DB", "HMDP_STAGE08_PAYMENT_USER", "HMDP_STAGE08_PAYMENT_PASSWORD",
		"HMDP_STAGE08_PAYMENT_ADDR", "HMDP_PAYMENT_RPC_CALLER_TOKEN", "HMDP_JOURNAL_RPC_TLS_DIR",
		"MEDIA_S3_SECRET_KEY", "SOCIAL_NOTIFICATION_REDIS_PASSWORD"}
	for _, key := range keys {
		t.Setenv(key, "fixture-"+key)
	}
	for domain, env := range map[string][]string{"trade": stage08TradeEnv(), "payment": stage08PaymentEnv()} {
		want := []string{"MYSQL_ADDR", "KAFKA_BROKERS", "WORKER_HEALTH_ADDR"}
		if domain == "trade" {
			want = append(want, "TRADE_PAYMENT_EXPIRY", "REDIS_PASSWORD", "MYSQL_DATABASE", "MYSQL_USER", "MYSQL_PASSWORD")
		}
		var expected []string
		for _, key := range want {
			expected = append(expected, key+"=fixture-"+key)
		}
		if domain == "payment" {
			expected = append(expected, "MYSQL_DATABASE=fixture-HMDP_STAGE08_PAYMENT_DB",
				"MYSQL_USER=fixture-HMDP_STAGE08_PAYMENT_USER", "MYSQL_PASSWORD=fixture-HMDP_STAGE08_PAYMENT_PASSWORD")
		}
		for _, item := range env {
			name, _, _ := strings.Cut(item, "=")
			if slices.Contains(keys, name) && !slices.Contains(expected, item) {
				t.Fatalf("unexpected environment variable %s passed to %s", name, domain)
			}
		}
		for _, item := range expected {
			if !slices.Contains(env, item) {
				name, _, _ := strings.Cut(item, "=")
				t.Fatalf("missing or incorrect environment variable %s for %s", name, domain)
			}
		}
	}
}

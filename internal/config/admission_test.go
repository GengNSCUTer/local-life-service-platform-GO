package config

import (
	"os"
	"testing"
	"time"
)

func TestAdmissionConfig(t *testing.T) {
	const reserve = "SECKILL_ADMISSION_RESERVE_ENABLED"
	const adaptive = "SECKILL_ADMISSION_ADAPTIVE_ENABLED"
	const voucher = "SECKILL_ADMISSION_HOT_VOUCHER"
	const pending = "SECKILL_ADMISSION_HOT_PENDING"
	const outbox = "SECKILL_ADMISSION_HOT_OUTBOX"
	const age = "SECKILL_ADMISSION_HOT_AGE"
	for key, value := range map[string]string{
		reserve: "true", adaptive: "false", voucher: "9900", pending: "256", outbox: "96", age: "500ms",
		"SECKILL_OUTBOX_LIMIT": "128", "SECKILL_PENDING_LIMIT": "2048", "SECKILL_MAX_PENDING_AGE": "1500ms",
		"SECKILL_REDIS_SHARDED": "true", "SECKILL_REDIS_CLUSTER_ADDRS": "localhost:7000,[::1]:7001",
		"SECKILL_REDIS_SUBSHARDS_ENABLED": "false", "SECKILL_REDIS_REBALANCE": "false",
	} {
		t.Setenv(key, value)
	}
	cfg := Load()
	want := SeckillAdmission{ReserveEnabled: true, HotVoucher: 9900, HotPending: 256, HotOutbox: 96, HotAge: 500 * time.Millisecond}
	if err := cfg.ValidateSeckillAdmission(); err != nil || cfg.SeckillAdmission != want {
		t.Fatalf("config=%+v err=%v", cfg.SeckillAdmission, err)
	}
	t.Run("adaptive", func(t *testing.T) {
		t.Setenv(adaptive, "true")
		c := Load()
		if err := c.ValidateSeckillAdmission(); err != nil || !c.SeckillAdmission.AdaptiveEnabled {
			t.Fatalf("adaptive config: %v", err)
		}
		c.SeckillAdmission = SeckillAdmission{AdaptiveEnabled: true}
		if c.ValidateSeckillAdmission() == nil {
			t.Fatal("adaptive enabled without reserve")
		}
	})
	for key, values := range map[string][]string{
		reserve: {"", "false", "1", "TRUE"}, adaptive: {"0", "oops"},
		voucher:                           {"", "0", "-1", "foo", "18446744073709551616"},
		pending:                           {"", "0", "-1", "2048", "2049", "18446744073709551616"},
		outbox:                            {"", "0", "-1", "128", "129", "18446744073709551616"},
		age:                               {"", "0", "-1s", "500us", "500001us", "1500ms", "2s", "999999999999h"},
		"SECKILL_PENDING_LIMIT":           {"", "0", "256", "9007199254740992"},
		"SECKILL_OUTBOX_LIMIT":            {"", "0", "96", "9007199254740992"},
		"SECKILL_MAX_PENDING_AGE":         {"", "0s", "500ms", "1500001us"},
		"SECKILL_REDIS_SHARDED":           {"false", "invalid"},
		"SECKILL_REDIS_SUBSHARDS_ENABLED": {"true", "invalid"},
		"SECKILL_REDIS_REBALANCE":         {"true", "invalid"},
		"SECKILL_REDIS_CLUSTER_ADDRS":     {"", ",", "localhost", "localhost:0", "localhost:70000"},
	} {
		for _, value := range values {
			t.Run(key+"="+value, func(t *testing.T) {
				t.Setenv(key, value)
				if Load().ValidateSeckillAdmission() == nil {
					t.Fatal("invalid admission settings accepted")
				}
			})
		}
	}
}

func TestAdmissionDefaultOff(t *testing.T) {
	for _, field := range []string{"RESERVE_ENABLED", "ADAPTIVE_ENABLED", "HOT_VOUCHER", "HOT_PENDING", "HOT_OUTBOX", "HOT_AGE"} {
		t.Setenv("SECKILL_ADMISSION_"+field, "")
		if err := os.Unsetenv("SECKILL_ADMISSION_" + field); err != nil {
			t.Fatal(err)
		}
	}
	// Older deployments need no cluster or hard limits.
	t.Setenv("SECKILL_REDIS_CLUSTER_ADDRS", "")
	t.Setenv("SECKILL_REDIS_SHARDED", "false")
	t.Setenv("SECKILL_PENDING_LIMIT", "0")
	cfg := Load()
	if err := cfg.ValidateSeckillAdmission(); err != nil || cfg.SeckillAdmission != (SeckillAdmission{}) {
		t.Fatalf("config=%+v err=%v", cfg.SeckillAdmission, err)
	}
	t.Setenv("SECKILL_ADMISSION_HOT_PENDING", "0")
	if Load().ValidateSeckillAdmission() == nil {
		t.Fatal("orphaned soft limit accepted")
	}
}

func TestHotBatchBucketConfig(t *testing.T) {
	const flag = "SECKILL_MYSQL_HOT_BATCH_BUCKET"
	t.Setenv(flag, "false")
	if loadSeckillAdmission().HotBatchBucket {
		t.Fatal("enabled despite false flag")
	}
	t.Setenv(flag, "yes")
	if Load().ValidateSeckillAdmission() == nil {
		t.Fatal("non-boolean flag accepted")
	}
	for k, v := range map[string]string{
		flag: "true", "SECKILL_ADMISSION_RESERVE_ENABLED": "true",
		"SECKILL_ADMISSION_HOT_VOUCHER": "9900", "SECKILL_ADMISSION_HOT_PENDING": "256",
		"SECKILL_ADMISSION_HOT_OUTBOX": "96", "SECKILL_ADMISSION_HOT_AGE": "500ms",
		"SECKILL_PENDING_LIMIT": "2048", "SECKILL_OUTBOX_LIMIT": "128", "SECKILL_MAX_PENDING_AGE": "1500ms",
		"SECKILL_REDIS_CLUSTER_ADDRS": "localhost:7000", "SECKILL_REDIS_SHARDED": "true",
		"KAFKA_ORDER_MYSQL_BATCH": "true", "KAFKA_ORDER_PROCESS_CONCURRENCY": "4", "KAFKA_ORDER_WINDOW_SIZE": "0",
	} {
		t.Setenv(k, v)
	}
	cfg := Load()
	if err := cfg.ValidateSeckillAdmission(); err != nil || !cfg.SeckillAdmission.HotBatchBucket {
		t.Fatalf("rejected valid configuration: %v", err)
	}
	for _, change := range []func(*Config){
		func(c *Config) { c.SeckillAdmission = SeckillAdmission{HotBatchBucket: true} },
		func(c *Config) { c.KafkaOrderConcurrency = 1 },
		func(c *Config) { c.KafkaOrderWindowSize = 1 },
		func(c *Config) { c.KafkaOrderMySQLBatch = false },
	} {
		test := cfg
		change(&test)
		if test.ValidateSeckillAdmission() == nil {
			t.Fatal("accepted hot bucket without reserve or batch")
		}
	}
}

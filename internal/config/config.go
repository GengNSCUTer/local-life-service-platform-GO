package config

import (
	"errors"
	"math"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/common/profileevent"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/platform/database"
)

type Config struct {
	HTTPAddr               string
	HTTPIdleTimeout        time.Duration
	WorkerHealthAddr       string
	ExternalTradeWorker    bool
	TradeSimulatedPayment  bool
	TradeRedemptionEnabled bool
	TradeRedemptionSales   bool
	TradeRestockEnabled    bool
	TradeGrowthEnabled     bool
	TradeExperimentEnabled bool
	TradeCampaignEnabled   bool
	TradeAssistantEnabled  bool
	TradePaymentExpiry     bool
	TradePaymentTimeout    time.Duration
	TradePaymentChannel    string
	ExternalSocialWorker   bool
	ObservabilityAddr      string
	PprofEnabled           bool
	InventoryAuditInterval time.Duration
	SeckillOutboxLimit     int
	SeckillPendingLimit    int
	SeckillMaxPendingAge   time.Duration
	SeckillAdmission       SeckillAdmission
	SeckillRedisSharded    bool
	SeckillRedisSubShards  bool
	SeckillRedisCluster    []string
	SeckillStockBuckets    int
	AuthDevLogCodes        bool
	ShopAdminUserID        uint64
	VoucherAdminUserID     uint64
	MediaEndpoint          string
	MediaAccessKey         string
	MediaSecretKey         string
	MediaBucket            string
	MediaPublicURL         string
	SocialPullMinFollowers int
	SocialCounterBuckets   bool
	SocialDetailCache      bool
	SocialWriteLimit       int
	SocialFanoutWorkers    int
	MediaUploadLimit       int
	TraceEndpoint          string
	TraceSampleRatio       float64
	AuthCodeIPLimit        int
	SeckillUserLimit       int
	ShopBreakerEnabled     bool
	MySQLAddr              string
	MySQLUser              string
	MySQLPassword          string
	MySQLDatabase          string
	MySQLMaxOpenConns      int
	RedisPoolSize          int
	RedisPoolTimeout       time.Duration
	RedisAddr              string
	RedisPassword          string
	RedisSentinels         []string
	RedisSentinelPassword  string
	RedisMasterName        string
	KafkaBrokers           []string
	KafkaRelayWorkers      int
	KafkaRelayBatch        int
	KafkaConsumerWorkers   int
	KafkaOrderCommitBatch  int
	KafkaOrderConcurrency  int
	KafkaOrderWindowSize   int
	KafkaOrderMySQLBatch   bool
	SeckillPendingTimeout  time.Duration

	SocialProfileConsumer      bool
	SocialProfileGroup         string
	SocialProfileProjection    bool
	SocialMessageFanoutEnabled bool
	SocialMessageFanoutPacing  bool
	SocialDetailL1             bool
	SocialCounterBucketCount   int
	SocialCounterBucketHash    bool
	SocialBalanceFanout        bool
	SocialOutboxBatch          int

	SeckillRedisRebalance    bool
	SeckillStockBucketSpread bool

	SocialNotificationRedisAddr     string
	SocialNotificationRedisPassword string
}

func Load() Config {
	var brokers []string
	for _, broker := range strings.Split(env("KAFKA_BROKERS", localAddr("KAFKA_PORT", "29092")), ",") {
		if broker := strings.TrimSpace(broker); broker != "" {
			brokers = append(brokers, broker)
		}
	}
	var sentinels []string
	for _, sentinel := range strings.Split(env("REDIS_SENTINEL_ADDRS", ""), ",") {
		if sentinel := strings.TrimSpace(sentinel); sentinel != "" {
			sentinels = append(sentinels, sentinel)
		}
	}

	externalSocialWorker, _ := strconv.ParseBool(env("EXTERNAL_SOCIAL_WORKER", "false"))
	externalTradeWorker, _ := strconv.ParseBool(env("EXTERNAL_TRADE_WORKER", "false"))
	pprofEnabled, _ := strconv.ParseBool(env("PPROF_ENABLED", "false"))
	authDevLogCodes, _ := strconv.ParseBool(env("AUTH_DEV_LOG_CODES", "false"))
	seckillSharded, _ := strconv.ParseBool(env("SECKILL_REDIS_SHARDED", "false"))
	seckillSubShardsEnabled, _ := strconv.ParseBool(env("SECKILL_REDIS_SUBSHARDS_ENABLED", "false"))
	stockBucketSpread, _ := strconv.ParseBool(env("SECKILL_MYSQL_BUCKET_SPREAD", "false"))
	seckillRedisRebalance, _ := strconv.ParseBool(env("SECKILL_REDIS_REBALANCE", "false"))
	orderMySQLBatch, _ := strconv.ParseBool(env("KAFKA_ORDER_MYSQL_BATCH", "false"))
	var seckillCluster []string
	for _, addr := range strings.Split(env("SECKILL_REDIS_CLUSTER_ADDRS", ""), ",") {
		if addr := strings.TrimSpace(addr); addr != "" {
			seckillCluster = append(seckillCluster, addr)
		}
	}
	shopAdminUserID, err := strconv.ParseUint(env("SHOP_ADMIN_USER_ID", "0"), 10, 64)
	voucherAdminUserID, voucherErr := strconv.ParseUint(env("VOUCHER_ADMIN_USER_ID", "0"), 10, 64)
	if err != nil {
		shopAdminUserID = 0
	}
	if voucherErr != nil {
		voucherAdminUserID = 0
	}
	traceRatio, err := strconv.ParseFloat(env("TRACE_SAMPLE_RATIO", "0.01"), 64)
	if err != nil || math.IsNaN(traceRatio) || traceRatio < 0 || traceRatio > 1 {
		traceRatio = 0.01
	}
	shopBreaker, _ := strconv.ParseBool(env("SHOP_MYSQL_BREAKER", "true"))
	socialBuckets, _ := strconv.ParseBool(env("SOCIAL_COUNTER_BUCKETS", "true"))
	socialCache, _ := strconv.ParseBool(env("SOCIAL_DETAIL_CACHE", "true"))
	socialDetailL1, _ := strconv.ParseBool(env("SOCIAL_DETAIL_L1", "false"))
	return Config{
		HTTPAddr:               env("HTTP_ADDR", "127.0.0.1:8080"),
		HTTPIdleTimeout:        durationEnv("HTTP_IDLE_TIMEOUT", time.Minute),
		WorkerHealthAddr:       env("WORKER_HEALTH_ADDR", "127.0.0.1:8081"),
		ExternalTradeWorker:    externalTradeWorker,
		TradeSimulatedPayment:  env("TRADE_SIMULATED_PAYMENT", "false") == "true",
		TradeRedemptionEnabled: env("TRADE_REDEMPTION_ENABLED", "false") == "true",
		TradeRestockEnabled:    env("TRADE_RESTOCK_ENABLED", "false") == "true",
		TradeGrowthEnabled:     env("TRADE_GROWTH_ENABLED", "false") == "true",
		TradeExperimentEnabled: env("TRADE_EXPERIMENT_ENABLED", "false") == "true",
		TradeCampaignEnabled:   env("TRADE_CAMPAIGN_ENABLED", "false") == "true",
		TradeAssistantEnabled:  env("TRADE_ASSISTANT_ENABLED", "false") == "true",
		TradeRedemptionSales:   env("TRADE_REDEMPTION_SALES", "false") == "true",
		TradePaymentExpiry:     env("TRADE_PAYMENT_EXPIRY", "false") == "true",
		TradePaymentChannel:    env("TRADE_PAYMENT_CHANNEL", "simulated"),
		TradePaymentTimeout:    durationEnv("TRADE_PAYMENT_TIMEOUT", 15*time.Minute),
		ExternalSocialWorker:   externalSocialWorker,
		ObservabilityAddr:      env("OBSERVABILITY_ADDR", ""),
		PprofEnabled:           pprofEnabled,
		InventoryAuditInterval: durationEnv("SECKILL_AUDIT_INTERVAL", time.Minute),
		SeckillOutboxLimit:     positiveIntEnv("SECKILL_OUTBOX_LIMIT", 0),
		SeckillPendingLimit:    positiveIntEnv("SECKILL_PENDING_LIMIT", 0),
		SeckillMaxPendingAge:   durationEnv("SECKILL_MAX_PENDING_AGE", 0),
		SeckillAdmission:       loadSeckillAdmission(),
		SeckillRedisSharded:    seckillSharded,
		SeckillRedisSubShards:  seckillSubShardsEnabled,
		SeckillRedisCluster:    seckillCluster,
		SeckillStockBuckets:    positiveIntEnv("SECKILL_STOCK_BUCKETS", 1),
		AuthDevLogCodes:        authDevLogCodes,
		ShopAdminUserID:        shopAdminUserID,
		VoucherAdminUserID:     voucherAdminUserID,
		MediaEndpoint:          env("MEDIA_S3_ENDPOINT", ""),
		MediaAccessKey:         env("MEDIA_S3_ACCESS_KEY", ""),
		MediaSecretKey:         env("MEDIA_S3_SECRET_KEY", ""),
		MediaBucket:            env("MEDIA_S3_BUCKET", ""),
		MediaPublicURL:         env("MEDIA_PUBLIC_URL", ""),
		SocialPullMinFollowers: nonNegativeIntEnv("SOCIAL_PULL_MIN_FOLLOWERS", 10000),
		SocialCounterBuckets:   socialBuckets,
		SocialDetailCache:      socialCache,
		SocialWriteLimit:       nonNegativeIntEnv("SOCIAL_WRITE_CONCURRENCY", 12),
		SocialFanoutWorkers:    min(positiveIntEnv("SOCIAL_FANOUT_WORKERS", 2), 8),
		MediaUploadLimit:       positiveIntEnv("MEDIA_UPLOAD_CONCURRENCY", 2),
		TraceEndpoint:          env("TRACE_OTLP_ENDPOINT", ""),
		TraceSampleRatio:       traceRatio,
		AuthCodeIPLimit:        nonNegativeIntEnv("AUTH_CODE_IP_LIMIT", 20),
		SeckillUserLimit:       nonNegativeIntEnv("SECKILL_USER_LIMIT", 0),
		ShopBreakerEnabled:     shopBreaker,
		MySQLAddr:              env("MYSQL_ADDR", localAddr("MYSQL_PORT", "23306")),
		MySQLUser:              env("MYSQL_USER", "hmdp"),
		MySQLPassword:          env("MYSQL_PASSWORD", "hmdp_dev_mysql"),
		MySQLDatabase:          env("MYSQL_DATABASE", "hmdp"),
		MySQLMaxOpenConns:      positiveIntEnv("MYSQL_MAX_OPEN_CONNS", 20),
		RedisPoolSize:          nonNegativeIntEnv("REDIS_POOL_SIZE", 32),
		RedisPoolTimeout:       positiveDurationEnv("REDIS_POOL_TIMEOUT", 300*time.Millisecond),
		RedisAddr:              env("REDIS_ADDR", localAddr("REDIS_PORT", "26379")),
		RedisPassword:          env("REDIS_PASSWORD", "hmdp_dev_redis"),
		RedisSentinels:         sentinels,
		RedisSentinelPassword:  env("REDIS_SENTINEL_PASSWORD", ""),
		RedisMasterName:        env("REDIS_MASTER_NAME", "hmdp-master"),
		KafkaBrokers:           brokers,
		KafkaRelayWorkers:      positiveIntEnv("KAFKA_RELAY_WORKERS", 4),
		KafkaRelayBatch:        min(positiveIntEnv("KAFKA_RELAY_BATCH", 1), 64),
		KafkaConsumerWorkers:   positiveIntEnv("KAFKA_CONSUMER_WORKERS", 3),
		KafkaOrderCommitBatch:  min(positiveIntEnv("KAFKA_ORDER_COMMIT_BATCH", 1), 64),
		KafkaOrderConcurrency:  min(positiveIntEnv("KAFKA_ORDER_PROCESS_CONCURRENCY", 0), 4),
		KafkaOrderWindowSize:   min(nonNegativeIntEnv("KAFKA_ORDER_WINDOW_SIZE", 0), 8),
		KafkaOrderMySQLBatch:   orderMySQLBatch,
		SeckillPendingTimeout:  durationEnv("SECKILL_PENDING_TIMEOUT", 15*time.Minute),

		SocialProfileConsumer:      env("SOCIAL_PROFILE_CONSUMER", "false") == "true",
		SocialProfileGroup:         env("SOCIAL_PROFILE_GROUP", profileevent.DefaultGroup),
		SocialProfileProjection:    env("SOCIAL_PROFILE_PROJECTION", "false") == "true",
		SocialMessageFanoutEnabled: env("SOCIAL_MESSAGE_FANOUT_ENABLED", "false") == "true",
		SocialMessageFanoutPacing:  env("SOCIAL_MESSAGE_FANOUT_PACING_ENABLED", "false") == "true",
		SocialDetailL1:             socialDetailL1,
		SocialCounterBucketCount:   positiveIntEnv("SOCIAL_COUNTER_BUCKET_COUNT", 16),
		SocialCounterBucketHash:    env("SOCIAL_COUNTER_BUCKET_HASH", "false") == "true",
		SocialBalanceFanout:        env("SOCIAL_BALANCED_FANOUT", "false") == "true",
		SocialOutboxBatch:          positiveIntEnv("SOCIAL_OUTBOX_BATCH", 32),

		SeckillRedisRebalance:    seckillRedisRebalance,
		SeckillStockBucketSpread: stockBucketSpread,

		SocialNotificationRedisAddr:     env("SOCIAL_NOTIFICATION_REDIS_ADDR", ""),
		SocialNotificationRedisPassword: env("SOCIAL_NOTIFICATION_REDIS_PASSWORD", ""),
	}
}

func durationEnv(key string, fallback time.Duration) time.Duration {
	value, err := time.ParseDuration(env(key, fallback.String()))
	if err != nil || value < time.Second {
		return fallback
	}
	return value
}

func localAddr(portKey, fallback string) string {
	return net.JoinHostPort("127.0.0.1", env(portKey, fallback))
}

func env(key, fallback string) string {
	if value, ok := os.LookupEnv(key); ok {
		return value
	}
	return fallback
}

func positiveIntEnv(key string, fallback int) int {
	value, err := strconv.Atoi(env(key, strconv.Itoa(fallback)))
	if err != nil || value < 1 {
		return fallback
	}
	return value
}

func nonNegativeIntEnv(key string, fallback int) int {
	value, err := strconv.Atoi(env(key, strconv.Itoa(fallback)))
	if err != nil || value < 0 {
		return fallback
	}
	return value
}

func (c Config) MySQLConfig() database.Config {
	maxOpen := c.MySQLMaxOpenConns
	if maxOpen < 1 {
		maxOpen = 20
	}
	return database.Config{Addr: c.MySQLAddr, User: c.MySQLUser, Password: c.MySQLPassword,
		Database: c.MySQLDatabase, MaxOpenConns: maxOpen}
}

func positiveDurationEnv(key string, fallback time.Duration) time.Duration {
	value, err := time.ParseDuration(env(key, fallback.String()))
	if err != nil || value <= 0 {
		return fallback
	}
	return value
}

// SeckillAdmission reserves part of the existing shard limits for ordinary sales.
type SeckillAdmission struct {
	ReserveEnabled  bool
	AdaptiveEnabled bool
	HotBatchBucket  bool
	HotVoucher      uint64
	HotPending      int
	HotOutbox       int
	HotAge          time.Duration
	invalidSetting  string
}

func loadSeckillAdmission() SeckillAdmission {
	var a SeckillAdmission
	for _, key := range []string{"SECKILL_ADMISSION_RESERVE_ENABLED", "SECKILL_ADMISSION_ADAPTIVE_ENABLED", "SECKILL_MYSQL_HOT_BATCH_BUCKET"} {
		if value := env(key, "false"); value != "true" && value != "false" {
			a.invalidSetting = key
			return a
		}
	}
	a.ReserveEnabled = env("SECKILL_ADMISSION_RESERVE_ENABLED", "false") == "true"
	a.HotBatchBucket = env("SECKILL_MYSQL_HOT_BATCH_BUCKET", "false") == "true"
	a.AdaptiveEnabled = env("SECKILL_ADMISSION_ADAPTIVE_ENABLED", "false") == "true"
	if !a.ReserveEnabled {
		for _, key := range []string{"SECKILL_ADMISSION_HOT_VOUCHER", "SECKILL_ADMISSION_HOT_PENDING", "SECKILL_ADMISSION_HOT_OUTBOX", "SECKILL_ADMISSION_HOT_AGE"} {
			if os.Getenv(key) != "" {
				a.invalidSetting = key
				break
			}
		}
		return a
	}
	for _, key := range []string{"SECKILL_REDIS_SUBSHARDS_ENABLED", "SECKILL_REDIS_REBALANCE"} {
		if _, err := strconv.ParseBool(env(key, "false")); err != nil {
			a.invalidSetting = key
			return a
		}
	}
	var err error
	a.HotVoucher, err = strconv.ParseUint(os.Getenv("SECKILL_ADMISSION_HOT_VOUCHER"), 10, 64)
	if err != nil {
		a.invalidSetting = "SECKILL_ADMISSION_HOT_VOUCHER"
	}
	a.HotPending = positiveIntEnv("SECKILL_ADMISSION_HOT_PENDING", 0)
	a.HotOutbox = positiveIntEnv("SECKILL_ADMISSION_HOT_OUTBOX", 0)
	a.HotAge = positiveDurationEnv("SECKILL_ADMISSION_HOT_AGE", 0)
	return a
}

func (c Config) ValidateSeckillAdmission() error {
	a := c.SeckillAdmission
	if a.invalidSetting != "" {
		return errors.New("invalid or conflicting setting " + a.invalidSetting)
	}
	if a.HotBatchBucket && (!a.ReserveEnabled || !c.KafkaOrderMySQLBatch ||
		c.KafkaOrderConcurrency < 2 || c.KafkaOrderWindowSize == 1) {
		return errors.New("SECKILL_MYSQL_HOT_BATCH_BUCKET requires V2 admission reserve, MySQL batch and an effective order window of at least two")
	}
	if a.AdaptiveEnabled && !a.ReserveEnabled {
		return errors.New("SECKILL_ADMISSION_ADAPTIVE_ENABLED requires SECKILL_ADMISSION_RESERVE_ENABLED")
	}
	if !a.ReserveEnabled {
		if a.HotVoucher != 0 || a.HotPending != 0 || a.HotOutbox != 0 || a.HotAge != 0 {
			return errors.New("hot voucher limits require SECKILL_ADMISSION_RESERVE_ENABLED=true")
		}
		return nil
	}
	if !c.SeckillRedisSharded || len(c.SeckillRedisCluster) == 0 || c.SeckillRedisSubShards || c.SeckillRedisRebalance {
		return errors.New("seckill admission reserve requires V2 Redis Cluster without sub-shards or rebalancing")
	}
	for _, addr := range c.SeckillRedisCluster {
		host, port, err := net.SplitHostPort(addr)
		n, parseErr := strconv.ParseUint(port, 10, 16)
		if err != nil || host == "" || parseErr != nil || n == 0 {
			return errors.New("invalid SECKILL_REDIS_CLUSTER_ADDRS for seckill admission reserve")
		}
	}
	if a.HotVoucher == 0 {
		return errors.New("SECKILL_ADMISSION_HOT_VOUCHER must be a positive voucher ID")
	}
	// Redis Lua compares queue lengths as doubles, and ages in whole milliseconds.
	const maxExact = 1<<53 - 1
	if a.HotPending <= 0 || a.HotPending >= c.SeckillPendingLimit || int64(c.SeckillPendingLimit) > maxExact {
		return errors.New("require 0 < SECKILL_ADMISSION_HOT_PENDING < SECKILL_PENDING_LIMIT <= 2^53-1")
	}
	if a.HotOutbox <= 0 || a.HotOutbox >= c.SeckillOutboxLimit || int64(c.SeckillOutboxLimit) > maxExact {
		return errors.New("require 0 < SECKILL_ADMISSION_HOT_OUTBOX < SECKILL_OUTBOX_LIMIT <= 2^53-1")
	}
	if a.HotAge <= 0 || a.HotAge >= c.SeckillMaxPendingAge || a.HotAge%time.Millisecond != 0 || c.SeckillMaxPendingAge%time.Millisecond != 0 {
		return errors.New("require 0 < SECKILL_ADMISSION_HOT_AGE < SECKILL_MAX_PENDING_AGE in whole milliseconds")
	}
	return nil
}

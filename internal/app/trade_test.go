package app

import (
	"os"
	"strings"
	"testing"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/config"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/platform/database"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func TestRestockSwitch(t *testing.T) {
	t.Setenv("TRADE_CAMPAIGN_ENABLED", "false")
	t.Setenv("TRADE_ASSISTANT_ENABLED", "false")
	t.Setenv("TRADE_GROWTH_ENABLED", "false")
	t.Setenv("TRADE_EXPERIMENT_ENABLED", "false")
	t.Setenv("TRADE_RESTOCK_ENABLED", "")
	if config.Load().TradeRestockEnabled {
		t.Fatal("restock must default to disabled")
	}
	t.Setenv("TRADE_RESTOCK_ENABLED", "true")
	t.Setenv("TRADE_REDEMPTION_ENABLED", "false")
	cfg := config.Load()
	if !cfg.TradeRestockEnabled || validateTradeRedemption(cfg) == nil {
		t.Fatal("restock without redemption")
	}
	cfg.TradeRedemptionEnabled, cfg.TradeSimulatedPayment, cfg.TradePaymentChannel = true, true, "simulated"
	if err := validateTradeRedemption(cfg); err != nil {
		t.Fatal(err)
	}
}

func TestRedemptionSwitches(t *testing.T) {
	t.Setenv("TRADE_CAMPAIGN_ENABLED", "false")
	t.Setenv("TRADE_ASSISTANT_ENABLED", "false")
	t.Setenv("TRADE_GROWTH_ENABLED", "false")
	t.Setenv("TRADE_EXPERIMENT_ENABLED", "false")
	t.Setenv("TRADE_RESTOCK_ENABLED", "false")
	t.Setenv("TRADE_REDEMPTION_ENABLED", "false")
	t.Setenv("TRADE_REDEMPTION_SALES", "false")
	t.Setenv("TRADE_SIMULATED_PAYMENT", "false")
	t.Setenv("TRADE_PAYMENT_CHANNEL", "simulated")
	cfg := config.Load()
	if cfg.TradeRedemptionEnabled || cfg.TradeRedemptionSales || validateTradeRedemption(cfg) != nil {
		t.Fatal("unexpected pilot configuration")
	}

	t.Setenv("TRADE_REDEMPTION_SALES", "true")
	if validateTradeRedemption(config.Load()) == nil {
		t.Fatal("sales without fulfillment")
	}
	t.Setenv("TRADE_REDEMPTION_ENABLED", "true")
	if validateTradeRedemption(config.Load()) == nil {
		t.Fatal("fulfillment without payment")
	}
	t.Setenv("TRADE_SIMULATED_PAYMENT", "true")
	if err := validateTradeRedemption(config.Load()); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TRADE_REDEMPTION_SALES", "false")
	cfg = config.Load()
	if !cfg.TradeRedemptionEnabled || cfg.TradeRedemptionSales || validateTradeRedemption(cfg) != nil {
		t.Fatal("cannot pause sales independently")
	}
	t.Setenv("TRADE_PAYMENT_CHANNEL", "wechatpay")
	if validateTradeRedemption(config.Load()) == nil {
		t.Fatal("pilot with a real payment channel")
	}
}

// A closed pool exercises detection failure without connecting to a server.
func TestTradeSchemaProbeFailure(t *testing.T) {
	db, pool, err := database.Open(database.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if err := pool.Close(); err != nil {
		t.Fatal(err)
	}
	cfg := config.Config{}
	orders := (&clients{mysql: db}).seckillService(cfg, nil)
	if err := configureTradePayment(t.Context(), cfg, orders, nil); err == nil || !strings.Contains(err.Error(), "detect Trade redemption schema") {
		t.Fatalf("disabled payments bypassed schema detection: %v", err)
	}
}

// These checks are read-only. Use separate Trade databases migrated through
// 031, through only the first few tables of 032, and through all of 032.
func TestTradeRedemptionSchemaLegacy(t *testing.T) {
	checkTradeRedemptionSchema(t, "HMDP_REDEMPTION_LEGACY_DSN", "", "requires Trade migration 032")
}

func TestTradeRedemptionSchemaPartial(t *testing.T) {
	const incomplete = "incomplete Trade migration 032"
	checkTradeRedemptionSchema(t, "HMDP_REDEMPTION_PARTIAL_DSN", incomplete, incomplete)
}

func TestTradeRedemptionSchemaComplete(t *testing.T) {
	checkTradeRedemptionSchema(t, "HMDP_REDEMPTION_TEST_DSN", "", "")
}

func checkTradeRedemptionSchema(t *testing.T, env, disabledError, enabledError string) {
	t.Helper()
	dsn := os.Getenv(env)
	if dsn == "" {
		t.Skipf("set %s to the corresponding isolated Trade database", env)
	}
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	for _, cfg := range []config.Config{
		{},
		{TradeSimulatedPayment: true, TradePaymentChannel: "simulated"},
		{TradeSimulatedPayment: true, TradePaymentChannel: "simulated", TradeRedemptionEnabled: true},
	} {
		want := disabledError
		if cfg.TradeRedemptionEnabled {
			want = enabledError
		}
		orders := (&clients{mysql: db}).seckillService(cfg, nil)
		err := configureTradePayment(t.Context(), cfg, orders, nil)
		if (want == "" && err != nil) || (want != "" && (err == nil || !strings.Contains(err.Error(), want))) {
			t.Fatalf("payment=%v redemption=%v: got %v, want %q", cfg.TradeSimulatedPayment, cfg.TradeRedemptionEnabled, err, want)
		}
	}
}

func TestGrowthSwitch(t *testing.T) {
	cfg := config.Config{TradeGrowthEnabled: true}
	// Invalid split configurations must fail before opening clients.
	if _, _, err := OpenTradeAPI(t.Context(), cfg, nil, nil); err == nil || !strings.Contains(err.Error(), "TRADE_GROWTH_ENABLED") {
		t.Fatal("Trade RPC accepted growth without redemption")
	}
	if err := RunTradeWorker(t.Context(), cfg, nil); err == nil || !strings.Contains(err.Error(), "TRADE_GROWTH_ENABLED") {
		t.Fatal("Worker accepted growth without redemption")
	}
	cfg.TradeRedemptionEnabled = true
	if validateTradeRedemption(cfg) == nil {
		t.Fatal("growth without payment")
	}
	cfg.TradeSimulatedPayment = true
	cfg.TradePaymentChannel = "wechatpay"
	if validateTradeRedemption(cfg) == nil {
		t.Fatal("growth with real payment")
	}
	cfg.TradePaymentChannel = "simulated"
	if err := validateTradeRedemption(cfg); err != nil {
		t.Fatal(err)
	}
}

func TestExperimentSwitch(t *testing.T) {
	cfg := config.Config{TradeExperimentEnabled: true}
	if _, _, err := OpenTradeAPI(t.Context(), cfg, nil, nil); err == nil || !strings.Contains(err.Error(), "TRADE_EXPERIMENT_ENABLED") {
		t.Fatal("Trade RPC accepted experiment without growth")
	}
	if err := RunTradeWorker(t.Context(), cfg, nil); err == nil || !strings.Contains(err.Error(), "TRADE_EXPERIMENT_ENABLED") {
		t.Fatal("Worker accepted experiment without growth")
	}
	cfg.TradeGrowthEnabled = true
	if validateTradeRedemption(cfg) == nil {
		t.Fatal("experiment without redemption")
	}
	cfg.TradeRedemptionEnabled = true
	cfg.TradePaymentChannel = "simulated"
	if validateTradeRedemption(cfg) == nil {
		t.Fatal("experiment without payment")
	}
	cfg.TradeSimulatedPayment = true
	cfg.TradePaymentChannel = "wechatpay"
	if validateTradeRedemption(cfg) == nil {
		t.Fatal("experiment with real payment")
	}
	cfg.TradePaymentChannel = "simulated"
	for _, sales := range []bool{false, true} {
		cfg.TradeRedemptionSales = sales
		if err := validateTradeRedemption(cfg); err != nil {
			t.Fatal(err)
		}
	}
}

func TestCampaignSwitches(t *testing.T) {
	cfg := config.Config{TradeAssistantEnabled: true}
	for _, want := range []string{"TRADE_ASSISTANT_ENABLED", "TRADE_CAMPAIGN_ENABLED"} {
		if _, _, err := OpenTradeAPI(t.Context(), cfg, nil, nil); err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("Trade RPC expected %s prerequisite, got %v", want, err)
		}
		if err := RunTradeWorker(t.Context(), cfg, nil); err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("Trade worker expected %s prerequisite, got %v", want, err)
		}
		cfg.TradeCampaignEnabled = true
	}
	cfg.TradeExperimentEnabled, cfg.TradeGrowthEnabled, cfg.TradeRedemptionEnabled = true, true, true
	cfg.TradeSimulatedPayment, cfg.TradePaymentChannel = true, "wechatpay"
	if err := validateTradeRedemption(cfg); err == nil {
		t.Fatal("campaigns accepted a real payment channel")
	}
	cfg.TradePaymentChannel = "simulated"
	for _, assistant := range []bool{false, true} {
		cfg.TradeAssistantEnabled = assistant
		for _, sales := range []bool{false, true} {
			cfg.TradeRedemptionSales = sales
			if err := validateTradeRedemption(cfg); err != nil {
				t.Fatal(err)
			}
		}
	}
}

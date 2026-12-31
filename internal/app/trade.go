package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/common/journalrpc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/observability"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/config"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/platform/traffic"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/seckill"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/voucher"
)

// TradeAPI owns the storage connections and diagnostics used by Trade RPC.
type TradeAPI struct {
	Orders   *seckill.Service
	Vouchers *voucher.Service
	Limits   traffic.Limiter
}

func OpenTradeAPI(ctx context.Context, cfg config.Config, logger *slog.Logger, registry *observability.Registry) (*TradeAPI, func() error, error) {
	if err := validateTradeRedemption(cfg); err != nil {
		return nil, nil, err
	}
	cfg.SocialNotificationRedisAddr = ""
	deps, err := openClients(cfg, false)
	if err != nil {
		return nil, nil, err
	}
	ready, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	for _, probe := range deps.probes() {
		if err := probe.check(ready); err != nil {
			return nil, nil, errors.Join(fmt.Errorf("Trade %s readiness: %w", probe.name, err), deps.close())
		}
	}
	registerDependencies(registry, deps)
	orders := deps.seckillService(cfg, logger)
	vouchers := voucher.New(deps.mysql, logger, cfg.VoucherAdminUserID, orders)
	if err := configureTradePayment(ready, cfg, orders, vouchers); err != nil {
		return nil, nil, errors.Join(err, deps.close())
	}
	orders.RegisterMetrics(registry, false)
	limits := traffic.NewLimiter(deps.redis, registry)
	api := &TradeAPI{Orders: orders, Vouchers: vouchers, Limits: limits}
	if cfg.TradeRedemptionEnabled {
		client, err := journalrpc.NewClientFromEnv()
		if err != nil {
			return nil, nil, errors.Join(err, deps.close())
		}
		if client != nil {
			orders.SetJournalReader(client)
			return api, func() error { return errors.Join(client.Close(), deps.close()) }, nil
		}
	}
	return api, deps.close, nil
}

func validateTradeRedemption(cfg config.Config) error {
	if cfg.TradeAssistantEnabled && !cfg.TradeCampaignEnabled {
		return errors.New("TRADE_ASSISTANT_ENABLED requires TRADE_CAMPAIGN_ENABLED")
	}
	if cfg.TradeCampaignEnabled && !cfg.TradeExperimentEnabled {
		return errors.New("TRADE_CAMPAIGN_ENABLED requires TRADE_EXPERIMENT_ENABLED")
	}
	if cfg.TradeExperimentEnabled && !cfg.TradeGrowthEnabled {
		return errors.New("TRADE_EXPERIMENT_ENABLED requires TRADE_GROWTH_ENABLED")
	}
	if cfg.TradeGrowthEnabled && !cfg.TradeRedemptionEnabled {
		return errors.New("TRADE_GROWTH_ENABLED requires TRADE_REDEMPTION_ENABLED")
	}
	if cfg.TradeRestockEnabled && !cfg.TradeRedemptionEnabled {
		return errors.New("TRADE_RESTOCK_ENABLED requires TRADE_REDEMPTION_ENABLED")
	}
	if cfg.TradeRedemptionSales && !cfg.TradeRedemptionEnabled {
		return errors.New("TRADE_REDEMPTION_SALES requires TRADE_REDEMPTION_ENABLED")
	}
	if cfg.TradeRedemptionEnabled && (!cfg.TradeSimulatedPayment || cfg.TradePaymentChannel != "simulated") {
		return errors.New("TRADE_REDEMPTION_ENABLED requires TRADE_SIMULATED_PAYMENT=true and TRADE_PAYMENT_CHANNEL=simulated")
	}
	return nil
}

// Both split Trade processes must be able to fulfill and refund existing
// purchases even when new pilot sales are paused.
func configureTradePayment(ctx context.Context, cfg config.Config, orders *seckill.Service, vouchers *voucher.Service) error {
	if cfg.TradeSimulatedPayment {
		if err := orders.EnablePayment(ctx, cfg.TradePaymentExpiry, cfg.TradePaymentTimeout, cfg.TradePaymentChannel); err != nil {
			return err
		}
	}
	if !cfg.TradeRedemptionEnabled {
		return orders.DetectRedemptionSchema(ctx)
	}
	if err := orders.EnableRedemption(ctx); err != nil {
		return err
	}
	if cfg.TradeGrowthEnabled {
		if err := orders.EnableGrowth(ctx); err != nil {
			return err
		}
	}
	if cfg.TradeExperimentEnabled {
		if err := orders.EnableExperiment(ctx); err != nil {
			return err
		}
	}
	if cfg.TradeCampaignEnabled {
		if err := orders.EnableCampaign(ctx, cfg.TradeAssistantEnabled); err != nil {
			return err
		}
	}
	if cfg.TradeRestockEnabled {
		if err := orders.EnableRestock(ctx); err != nil {
			return err
		}
	}
	if cfg.TradeRedemptionSales {
		vouchers.EnableRedemption()
		orders.EnableRedemptionSales()
	}
	return nil
}

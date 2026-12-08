package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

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

func OpenTradeAPI(ctx context.Context, cfg config.Config, logger *slog.Logger) (*TradeAPI, func() error, error) {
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
	registry := diagnosticsRegistry(deps)
	orders := deps.seckillService(cfg, logger)
	if cfg.TradeSimulatedPayment {
		if err := orders.EnablePayment(ready); err != nil {
			return nil, nil, errors.Join(err, deps.close())
		}
	}
	orders.RegisterMetrics(registry, false)
	limits := traffic.NewLimiter(deps.redis, registry)
	stop, err := startDiagnostics(cfg.ObservabilityAddr, cfg.PprofEnabled, registry, logger)
	if err != nil {
		return nil, nil, errors.Join(err, deps.close())
	}
	api := &TradeAPI{Orders: orders, Vouchers: voucher.New(deps.mysql, logger, cfg.VoucherAdminUserID, orders), Limits: limits}
	return api, func() error { return errors.Join(stop(), deps.close()) }, nil
}

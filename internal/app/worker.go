package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/config"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/platform/observe"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/seckill"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/social"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/voucher"
)

const tradeLoops = 3

func RunTradeWorker(ctx context.Context, cfg config.Config, logger *slog.Logger) error {
	cfg.SocialNotificationRedisAddr = ""
	return runWorker(ctx, cfg, logger, "hmdp-trade-worker", true, false)
}

// RunWorker owns the background jobs and serves only health endpoints.
func RunWorker(ctx context.Context, cfg config.Config, logger *slog.Logger) error {
	return runWorker(ctx, cfg, logger, "hmdp-worker", !cfg.ExternalTradeWorker, true)
}

func runWorker(ctx context.Context, cfg config.Config, logger *slog.Logger, name string, tradeEnabled, socialEnabled bool) (runErr error) {
	if !tradeEnabled {
		cfg.SeckillRedisCluster = nil
	}
	stopTracing, err := observe.StartTracing(ctx, name, cfg.TraceEndpoint, cfg.TraceSampleRatio)
	if err != nil {
		return err
	}
	defer func() {
		if err := stopTracing(); err != nil {
			logger.Warn("stop trace exporter", "error", err)
		}
	}()
	deps, err := openClients(cfg, true)
	if err != nil {
		return err
	}
	defer func() { runErr = errors.Join(runErr, deps.close()) }()
	registry := diagnosticsRegistry(deps)
	stopDiagnostics, err := startDiagnostics(cfg.ObservabilityAddr, cfg.PprofEnabled, registry, logger)
	if err != nil {
		return err
	}
	defer func() { runErr = errors.Join(runErr, stopDiagnostics()) }()

	listener, err := net.Listen("tcp", cfg.WorkerHealthAddr)
	if err != nil {
		return fmt.Errorf("listen for worker health: %w", err)
	}
	defer listener.Close()
	var expected int32
	if tradeEnabled {
		expected++
	}
	if socialEnabled {
		expected++
	}
	var ready atomic.Int32
	var draining atomic.Bool
	probes := append(deps.probes(), healthProbe{name: "workers", check: func(context.Context) error {
		if ready.Load() != expected || draining.Load() {
			return errors.New("worker loops are not ready")
		}
		return nil
	}})
	server := &http.Server{
		Handler: newRouter(logger, probes, observe.HTTP(registry)), ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second,
	}
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve(listener) }()

	var service *seckill.Service
	var vouchers *voucher.Service
	if tradeEnabled {
		service = deps.seckillService(cfg, logger)
		service.RegisterMetrics(registry, true)
		vouchers = voucher.New(deps.mysql, logger, cfg.VoucherAdminUserID, service)
	}
	var community *social.Service
	if socialEnabled {
		community = social.New(deps.mysql, deps.redis, logger)
		community.ConfigureNotificationCache(deps.notificationRedis)
		community.ConfigureCapacity(cfg.SocialCounterBuckets, cfg.SocialDetailCache, cfg.SocialBoundedFeed, cfg.SocialWriteLimit, cfg.SocialFanoutWorkers)
		community.ConfigureFanoutBalance(cfg.SocialBalanceFanout)
		community.ConfigureOutboxBatch(cfg.SocialOutboxBatch)
		community.RegisterMetrics(registry, true)
	}
	workerCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	defer cancel()
	done, remaining := startBackground(workerCtx, cfg, deps, service, community, vouchers, func() { ready.Add(1) })
	logger.Info("worker health server listening", "addr", listener.Addr().String())

	select {
	case <-ctx.Done():
	case err := <-serveDone:
		runErr = fmt.Errorf("serve worker health: %w", err)
	case err := <-done:
		remaining--
		if err == nil {
			err = errors.New("returned before shutdown")
		}
		runErr = fmt.Errorf("background task stopped: %w", err)
	}
	draining.Store(true)
	cancel()
	runErr = errors.Join(runErr, waitBackground(done, remaining))
	shutdownCtx, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	if err := server.Shutdown(shutdownCtx); err != nil {
		runErr = errors.Join(runErr, err, server.Close())
	}
	logger.Info("worker stopped")
	return runErr
}

func startBackground(ctx context.Context, cfg config.Config, deps *clients, service *seckill.Service, community *social.Service, vouchers *voucher.Service, ready func()) (<-chan error, int) {
	done := make(chan error, tradeLoops+1)
	count := 0
	if community != nil {
		count++
		go func() { done <- community.RunWorkers(ctx, cfg.KafkaBrokers, deps.kafka, deps.kafkaTransport, ready) }()
	}
	if service == nil {
		return done, count
	}
	go func() {
		done <- service.RunWorkers(ctx, cfg.KafkaBrokers, deps.kafka, deps.kafkaTransport,
			cfg.KafkaRelayWorkers, cfg.KafkaConsumerWorkers, cfg.KafkaRelayBatch, cfg.KafkaOrderCommitBatch, cfg.KafkaOrderConcurrency, cfg.KafkaOrderMySQLBatch, ready)
	}()
	go func() {
		service.RunMonitoring(ctx, deps.kafka, cfg.InventoryAuditInterval)
		done <- nil
	}()
	go func() {
		vouchers.RunStockInitialization(ctx)
		done <- nil
	}()
	return done, count + tradeLoops
}

func waitBackground(done <-chan error, count int) error {
	var result error
	for range count {
		if err := <-done; err != nil {
			result = errors.Join(result, fmt.Errorf("close background task: %w", err))
		}
	}
	return result
}

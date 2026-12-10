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

	"github.com/GengNSCUTer/local-life-service-platform-GO/common/observability"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/config"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/paymentsaga"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/platform/observe"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/platform/outbox"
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
	cfg.SocialProfileConsumer = false
	cfg.TradeSimulatedPayment = false
	if cfg.ExternalTradeWorker && cfg.ExternalSocialWorker {
		return errors.New("legacy worker has no enabled jobs")
	}
	return runWorker(ctx, cfg, logger, "hmdp-worker", !cfg.ExternalTradeWorker, !cfg.ExternalSocialWorker)
}

func RunSocialWorker(ctx context.Context, cfg config.Config, logger *slog.Logger) error {
	if cfg.SocialProfileConsumer && cfg.SocialProfileGroup == "" {
		return errors.New("SOCIAL_PROFILE_GROUP must be set for the profile consumer")
	}
	return runWorker(ctx, cfg, logger, "hmdp-social-worker", false, true)
}

func runWorker(ctx context.Context, cfg config.Config, logger *slog.Logger, name string, tradeEnabled, socialEnabled bool) (runErr error) {
	if !tradeEnabled {
		cfg.SeckillRedisCluster = nil
	}
	stopTracing, err := observability.StartTracing(ctx, name, cfg.TraceEndpoint, cfg.TraceSampleRatio)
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
	if tradeEnabled && cfg.TradeSimulatedPayment {
		paymentsaga.RegisterMetrics(registry, deps.mysql, false)
	}
	if socialEnabled && cfg.SocialProfileConsumer {
		outbox.RegisterGauge(registry, deps.mysql, "hmdp_social_profile_dlq_pending", "Profile failures awaiting DLQ publication.", "SELECT COUNT(*) FROM social_profile_failures WHERE published_at IS NULL")
		outbox.RegisterGauge(registry, deps.mysql, "hmdp_social_profile_failures_open", "Profile failures awaiting review.", "SELECT COUNT(*) FROM social_profile_failures WHERE resolved_at IS NULL")
		outbox.RegisterGauge(registry, deps.mysql, "hmdp_social_profile_reconcile_age_seconds", "Seconds since a profile reconciliation succeeded.", "SELECT COALESCE(TIMESTAMPDIFF(SECOND,MAX(completed_at),UTC_TIMESTAMP(3)),1e9) FROM social_profile_reconciliation_runs")
		outbox.RegisterGauge(registry, deps.mysql, "hmdp_social_profile_apply_delay_seconds", "Source-to-commit delay of the latest applied profile event.", "SELECT COALESCE(MAX(delay_seconds),0) FROM social_profile_apply_delay")
	}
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
		if cfg.TradeSimulatedPayment {
			expected++
		}
	}
	if socialEnabled {
		expected++
		if cfg.SocialProfileConsumer {
			expected += 2
		}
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
		if cfg.TradeSimulatedPayment {
			check, cancel := context.WithTimeout(ctx, 3*time.Second)
			err := service.EnablePayment(check, cfg.TradePaymentExpiry, cfg.TradePaymentTimeout, cfg.TradePaymentChannel)
			cancel()
			if err == nil && cfg.TradePaymentExpiry {
				backfill, stop := context.WithTimeout(ctx, 30*time.Second)
				err = service.BackfillPaymentDeadlines(backfill)
				stop()
			}
			if err != nil {
				return err
			}
		}
		service.RegisterMetrics(registry, true)
		vouchers = voucher.New(deps.mysql, logger, cfg.VoucherAdminUserID, service)
	}
	var community *social.Service
	if socialEnabled {
		community = deps.socialService(cfg, logger)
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
	done := make(chan error, tradeLoops+4)
	count := 0
	if community != nil {
		count++
		go func() { done <- community.RunWorkers(ctx, cfg.KafkaBrokers, deps.kafka, deps.kafkaTransport, ready) }()
		if cfg.SocialProfileConsumer {
			count += 2
			go func() { done <- social.RunProfileDLQ(ctx, deps.mysql, cfg.KafkaBrokers, ready) }()
			go func() {
				done <- social.RunProfileConsumer(ctx, deps.mysql, cfg.KafkaBrokers, cfg.SocialProfileGroup, ready)
			}()
		}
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
	if cfg.TradeSimulatedPayment {
		count++
		go func() {
			done <- paymentsaga.RunVersions(ctx, deps.mysql, cfg.KafkaBrokers, false, service.ApplyPaymentResult, slog.Default(), ready)
		}()
	}
	if cfg.TradeSimulatedPayment && cfg.TradePaymentExpiry {
		count++
		go func() {
			service.RunPaymentExpiration(ctx)
			done <- nil
		}()
	}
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

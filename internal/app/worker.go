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

type workerRole string

const (
	tradeWorker  workerRole = "hmdp-trade-worker"
	socialWorker workerRole = "hmdp-social-worker"
	legacyWorker workerRole = "hmdp-worker"
)

func validateMessageFanoutPacing(cfg config.Config, role workerRole) error {
	if cfg.SocialMessageFanoutPacing && (role != socialWorker || !cfg.SocialMessageFanoutEnabled) {
		return errors.New("SOCIAL_MESSAGE_FANOUT_PACING_ENABLED requires a dedicated Social Worker with SOCIAL_MESSAGE_FANOUT_ENABLED=true")
	}
	return nil
}

func RunTradeWorker(ctx context.Context, cfg config.Config, logger *slog.Logger) error {
	if err := validateMessageFanoutPacing(cfg, tradeWorker); err != nil {
		return err
	}
	if err := validateTradeRedemption(cfg); err != nil {
		return err
	}
	cfg.SocialNotificationRedisAddr = ""
	return runWorker(ctx, cfg, logger, tradeWorker)
}

func validateLegacySocialWorker(cfg config.Config) error {
	if err := validateMessageFanoutPacing(cfg, legacyWorker); err != nil {
		return err
	}
	if cfg.SocialMessageFanoutEnabled && !cfg.ExternalSocialWorker {
		return errors.New("SOCIAL_MESSAGE_FANOUT_ENABLED requires a dedicated Social Worker")
	}
	return nil
}

// RunWorker owns the background jobs and serves only health endpoints.
func RunWorker(ctx context.Context, cfg config.Config, logger *slog.Logger) error {
	if err := validateLegacySocialWorker(cfg); err != nil {
		return err
	}
	cfg.SocialProfileConsumer = false
	cfg.TradeSimulatedPayment = false
	cfg.TradeRedemptionEnabled = false
	cfg.TradeRedemptionSales = false
	cfg.TradeRestockEnabled = false
	cfg.TradeGrowthEnabled = false
	cfg.TradeExperimentEnabled = false
	cfg.TradeCampaignEnabled = false
	cfg.TradeAssistantEnabled = false
	if cfg.ExternalTradeWorker && cfg.ExternalSocialWorker {
		return errors.New("legacy worker has no enabled jobs")
	}
	return runWorker(ctx, cfg, logger, legacyWorker)
}

func RunSocialWorker(ctx context.Context, cfg config.Config, logger *slog.Logger) error {
	if err := validateMessageFanoutPacing(cfg, socialWorker); err != nil {
		return err
	}
	if cfg.SocialMessageFanoutEnabled && !cfg.SocialProfileProjection {
		return errors.New("SOCIAL_MESSAGE_FANOUT_ENABLED requires SOCIAL_PROFILE_PROJECTION=true")
	}
	if cfg.SocialProfileConsumer && cfg.SocialProfileGroup == "" {
		return errors.New("SOCIAL_PROFILE_GROUP must be set for the profile consumer")
	}
	return runWorker(ctx, cfg, logger, socialWorker)
}

func runWorker(ctx context.Context, cfg config.Config, logger *slog.Logger, role workerRole) (runErr error) {
	tradeEnabled := role == tradeWorker || (role == legacyWorker && !cfg.ExternalTradeWorker)
	socialEnabled := role == socialWorker || (role == legacyWorker && !cfg.ExternalSocialWorker)
	if !tradeEnabled {
		cfg = socialOnlyConfig(cfg)
	}
	stopTracing, err := observability.StartTracing(ctx, string(role), cfg.TraceEndpoint, cfg.TraceSampleRatio)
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
	var community *social.Service
	if socialEnabled {
		community = deps.socialService(cfg, logger)
		if role == socialWorker && cfg.SocialMessageFanoutEnabled {
			community.EnableProfileProjection()
			check, cancel := context.WithTimeout(ctx, 5*time.Second)
			err := community.EnableMessageFanoutWithPacing(check, cfg.SocialMessageFanoutPacing)
			cancel()
			if err != nil {
				return fmt.Errorf("enable Social message fanout: %w", err)
			}
			outbox.RegisterGauge(registry, deps.mysql, "hmdp_social_message_fanout_pending_jobs", "Unfinished special post jobs.", "SELECT COUNT(*) FROM social_message_fanout_jobs WHERE completed_at IS NULL")
			outbox.RegisterGauge(registry, deps.mysql, "hmdp_social_message_fanout_pending_shards", "Unfinished special post shards, including retries.", "SELECT COUNT(*) FROM social_message_fanout_shards WHERE due_at IS NOT NULL")
			outbox.RegisterGauge(registry, deps.mysql, "hmdp_social_message_fanout_oldest_seconds", "Age since enqueue of the oldest unfinished special post.", "SELECT COALESCE(GREATEST(0,TIMESTAMPDIFF(MICROSECOND, MIN(created_at), CURRENT_TIMESTAMP(6)))/1000000,0) FROM social_message_fanout_jobs WHERE completed_at IS NULL")
		}
		community.RegisterMetrics(registry, true)
	}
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
		vouchers = voucher.New(deps.mysql, logger, cfg.VoucherAdminUserID, service)
		if role == tradeWorker {
			check, cancel := context.WithTimeout(ctx, 3*time.Second)
			err := configureTradePayment(check, cfg, service, vouchers)
			cancel()
			if err == nil && cfg.TradeSimulatedPayment && cfg.TradePaymentExpiry {
				backfill, stop := context.WithTimeout(ctx, 30*time.Second)
				err = service.BackfillPaymentDeadlines(backfill)
				stop()
			}
			if err != nil {
				return err
			}
		}
		service.RegisterMetrics(registry, true)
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
			cfg.KafkaRelayWorkers, cfg.KafkaConsumerWorkers, cfg.KafkaRelayBatch, cfg.KafkaOrderCommitBatch,
			cfg.KafkaOrderConcurrency, cfg.KafkaOrderWindowSize, cfg.KafkaOrderMySQLBatch, ready)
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

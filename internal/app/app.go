package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/config"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/media"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/platform/observe"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/platform/traffic"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/seckill"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/shop"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/social"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/user"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/voucher"
)

// Run keeps the original single-process mode for local regression tests.
func Run(ctx context.Context, cfg config.Config, logger *slog.Logger) error {
	return runAPI(ctx, cfg, logger, true)
}

// RunAPI starts only the HTTP process. Background workers are owned by RunWorker.
func RunAPI(ctx context.Context, cfg config.Config, logger *slog.Logger) error {
	return runAPI(ctx, cfg, logger, false)
}

func runAPI(ctx context.Context, cfg config.Config, logger *slog.Logger, startWorkers bool) (runErr error) {
	stopTracing, err := observe.StartTracing(ctx, "hmdp-api", cfg.TraceEndpoint, cfg.TraceSampleRatio)
	if err != nil {
		return err
	}
	defer func() {
		if err := stopTracing(); err != nil {
			logger.Warn("stop trace exporter", "error", err)
		}
	}()
	deps, err := openClients(cfg, startWorkers)
	if err != nil {
		return err
	}
	defer func() {
		if err := deps.close(); err != nil {
			runErr = errors.Join(runErr, fmt.Errorf("close clients: %w", err))
		}
	}()

	listener, err := net.Listen("tcp", cfg.HTTPAddr)
	if err != nil {
		return fmt.Errorf("listen for HTTP: %w", err)
	}
	defer listener.Close()
	registry := diagnosticsRegistry(deps)
	stopDiagnostics, err := startDiagnostics(cfg.ObservabilityAddr, cfg.PprofEnabled, registry, logger)
	if err != nil {
		return err
	}
	defer func() { runErr = errors.Join(runErr, stopDiagnostics()) }()

	service := deps.seckillService(cfg, logger)
	service.RegisterMetrics(registry, startWorkers && !cfg.ExternalTradeWorker)
	router := newRouter(logger, deps.probes(), observe.HTTP(registry))
	router.Use(observe.TraceSeckill)
	users := user.New(deps.mysql, deps.redis, logger, cfg.AuthDevLogCodes)
	limits := traffic.NewLimiter(deps.redis, registry)
	users.Register(router, limits.CodeByIP(cfg.AuthCodeIPLimit))
	requireLogin := users.RequireLogin()
	images, err := media.New(cfg.MediaEndpoint, cfg.MediaAccessKey, cfg.MediaSecretKey, cfg.MediaBucket, cfg.MediaPublicURL)
	if err != nil {
		return err
	}
	images.Register(router, requireLogin, logger, cfg.MediaUploadLimit)
	service.Register(router, requireLogin, limits.SeckillByUser(cfg.SeckillUserLimit))
	shops := shop.New(deps.mysql, deps.redis, logger, cfg.ShopAdminUserID)
	if cfg.ShopBreakerEnabled {
		shops.EnableBreaker(registry)
	}
	shops.Register(router, requireLogin, users.VisitorLogin)
	vouchers := voucher.New(deps.mysql, logger, cfg.VoucherAdminUserID, service)
	vouchers.Register(router, requireLogin)
	community := social.New(deps.mysql, deps.redis, logger)
	community.ConfigureNotificationCache(deps.notificationRedis)
	community.ConfigureCapacity(cfg.SocialCounterBuckets, cfg.SocialDetailCache, cfg.SocialBoundedFeed, cfg.SocialWriteLimit, cfg.SocialFanoutWorkers)
	community.ConfigureCounterLayout(cfg.SocialCounterBucketCount, cfg.SocialCounterBucketHash)
	community.ConfigureInboxReads(cfg.SocialInboxReads)
	community.ConfigureInboxClocks(cfg.SocialInboxClocks, cfg.MySQLMaxOpenConns)
	community.ConfigureAdaptiveFeed(cfg.SocialAdaptiveFeed)
	community.ConfigureLocalDetailCache(cfg.SocialDetailL1)
	community.ConfigureFanoutBalance(cfg.SocialBalanceFanout)
	community.ConfigureOutboxBatch(cfg.SocialOutboxBatch)
	community.RegisterMetrics(registry, startWorkers)
	community.ConfigureNotificationPull(cfg.SocialPullMinFollowers)
	community.Register(router, requireLogin, users.OptionalLogin())
	if startWorkers {
		workerCtx, stop := context.WithCancel(context.WithoutCancel(ctx))
		var backgroundTrade *seckill.Service
		if !cfg.ExternalTradeWorker {
			backgroundTrade = service
		}
		done, count := startBackground(workerCtx, cfg, deps, backgroundTrade, community, vouchers, func() {})
		defer func() {
			stop()
			runErr = errors.Join(runErr, waitBackground(done, count))
		}()
	}
	idleTimeout := cfg.HTTPIdleTimeout
	if idleTimeout <= 0 {
		idleTimeout = time.Minute
	}
	server := &http.Server{
		Handler:           router,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       idleTimeout,
	}
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- server.Serve(listener)
	}()
	logger.Info("http server listening", "addr", listener.Addr().String())

	select {
	case err := <-serveDone:
		return fmt.Errorf("serve HTTP: %w", err)
	case <-ctx.Done():
		logger.Info("http server draining")
	}

	// Give active requests a separate deadline after the signal cancels ctx.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		return errors.Join(fmt.Errorf("drain HTTP: %w", err), server.Close())
	}
	if err := <-serveDone; !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("serve HTTP: %w", err)
	}
	logger.Info("http server stopped")
	return nil
}

func PrepareSeckill(ctx context.Context, cfg config.Config, logger *slog.Logger, activity seckill.Activity) (prepareErr error) {
	deps, err := openClients(cfg, true)
	if err != nil {
		return err
	}
	defer func() { prepareErr = errors.Join(prepareErr, deps.close()) }()
	if err := seckill.CreateTopics(ctx, deps.kafka); err != nil {
		return fmt.Errorf("prepare Kafka topics: %w", err)
	}
	return deps.seckillService(cfg, logger).Prepare(ctx, activity)
}

func WarmSocialInbox(ctx context.Context, cfg config.Config, logger *slog.Logger, viewers []uint64) (warmed int, warmErr error) {
	if !cfg.SocialInboxReads || !cfg.SocialInboxClocks {
		return 0, errors.New("enable SOCIAL_INBOX_READS and SOCIAL_INBOX_CLOCKS first")
	}
	deps, err := openClients(cfg, false)
	if err != nil {
		return 0, err
	}
	defer func() { warmErr = errors.Join(warmErr, deps.close()) }()
	community := social.New(deps.mysql, deps.redis, logger)
	community.ConfigureNotificationCache(deps.notificationRedis)
	community.ConfigureInboxClocks(true, cfg.MySQLMaxOpenConns)
	for _, viewer := range viewers {
		operation, cancel := context.WithTimeout(ctx, 3*time.Second)
		err := community.WarmNotificationPage(operation, viewer)
		cancel()
		if err != nil {
			return warmed, fmt.Errorf("warm notification page for user %d: %w", viewer, err)
		}
		warmed++
	}
	return warmed, nil
}

func AuditSeckill(ctx context.Context, cfg config.Config, logger *slog.Logger, voucherID uint64) (_ seckill.InventoryAudit, auditErr error) {
	deps, err := openClients(cfg, false)
	if err != nil {
		return seckill.InventoryAudit{}, err
	}
	defer func() { auditErr = errors.Join(auditErr, deps.close()) }()
	return deps.seckillService(cfg, logger).AuditInventory(ctx, voucherID)
}

func RepairSeckill(ctx context.Context, cfg config.Config, logger *slog.Logger, id string, apply bool) (_ seckill.RepairResult, repairErr error) {
	deps, err := openClients(cfg, false)
	if err != nil {
		return seckill.RepairResult{}, err
	}
	defer func() { repairErr = errors.Join(repairErr, deps.close()) }()
	return deps.seckillService(cfg, logger).RepairCompensation(ctx, id, apply)
}

func ReconcileSeckillTransfers(ctx context.Context, cfg config.Config, logger *slog.Logger, id uint64, apply bool) (_ seckill.StockTransferReconciliation, runErr error) {
	deps, err := openClients(cfg, false)
	if err != nil {
		return seckill.StockTransferReconciliation{}, err
	}
	defer func() { runErr = errors.Join(runErr, deps.close()) }()
	return deps.seckillService(cfg, logger).ReconcileStockTransfers(ctx, id, apply)
}

func ArchiveSeckillTransfers(ctx context.Context, cfg config.Config, logger *slog.Logger, id uint64, apply bool) (_ seckill.StockTransferArchive, runErr error) {
	deps, err := openClients(cfg, false)
	if err != nil {
		return seckill.StockTransferArchive{}, err
	}
	defer func() { runErr = errors.Join(runErr, deps.close()) }()
	return deps.seckillService(cfg, logger).ArchiveStockTransfers(ctx, id, apply)
}

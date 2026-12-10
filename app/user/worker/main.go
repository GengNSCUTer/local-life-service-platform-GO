package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/GengNSCUTer/local-life-service-platform-GO/common/deployment"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/observability"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/profileevent"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/config"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/platform/database"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/platform/outbox"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/user"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, logger); err != nil {
		logger.Error("User worker failed", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, logger *slog.Logger) (runErr error) {
	cfg := config.Load()
	db, pool, err := database.Open(cfg.MySQLConfig())
	if err != nil {
		return err
	}
	registry := observability.NewRegistry()
	registry.Database(pool)
	outbox.RegisterGauge(registry, db, "hmdp_user_profile_outbox_pending", "Unpublished profile events.", "SELECT COUNT(*) FROM user_profile_outbox WHERE published_at IS NULL")
	outbox.RegisterGauge(registry, db, "hmdp_user_profile_outbox_age_seconds", "Oldest unpublished profile event age.", "SELECT COALESCE(TIMESTAMPDIFF(SECOND,MIN(created_at),UTC_TIMESTAMP(3)),0) FROM user_profile_outbox WHERE published_at IS NULL")
	stop, err := registry.Start(ctx, "hmdp-user-worker", cfg.ObservabilityAddr, cfg.TraceEndpoint, cfg.TraceSampleRatio, cfg.PprofEnabled)
	if err != nil {
		return errors.Join(err, pool.Close())
	}
	defer func() { runErr = errors.Join(runErr, stop()) }()
	defer func() { runErr = errors.Join(runErr, pool.Close()) }()
	ready, stopHealth, err := deployment.StartWorkerHealth(ctx, cfg.WorkerHealthAddr, pool, cfg.KafkaBrokers, profileevent.Topic)
	if err != nil {
		return err
	}
	defer func() { runErr = errors.Join(runErr, stopHealth()) }()

	return user.RunProfileRelay(ctx, db, cfg.KafkaBrokers, logger, ready)
}

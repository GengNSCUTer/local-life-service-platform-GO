package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/GengNSCUTer/local-life-service-platform-GO/common/observability"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/config"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/platform/database"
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
	stop, err := registry.Start(ctx, "hmdp-user-worker", cfg.ObservabilityAddr, cfg.TraceEndpoint, cfg.TraceSampleRatio, cfg.PprofEnabled)
	if err != nil {
		return errors.Join(err, pool.Close())
	}
	defer func() { runErr = errors.Join(runErr, stop()) }()

	return errors.Join(user.RunProfileRelay(ctx, db, cfg.KafkaBrokers, logger), pool.Close())
}

package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/common/deployment"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/observability"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/config"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/payment"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/paymentsaga"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/platform/database"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, logger); err != nil {
		logger.Error("Payment worker failed", "error", err)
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
	stop, err := registry.Start(ctx, "hmdp-payment-worker", cfg.ObservabilityAddr, cfg.TraceEndpoint, cfg.TraceSampleRatio, cfg.PprofEnabled)
	if err != nil {
		return errors.Join(err, pool.Close())
	}
	defer func() { runErr = errors.Join(runErr, stop()) }()
	defer func() { runErr = errors.Join(runErr, pool.Close()) }()
	ready, stopHealth, err := deployment.StartWorkerHealth(ctx, cfg.WorkerHealthAddr, pool, cfg.KafkaBrokers,
		paymentsaga.Commands, paymentsaga.Results, paymentsaga.CommandsV2, paymentsaga.ResultsV2)
	if err != nil {
		return err
	}
	defer func() { runErr = errors.Join(runErr, stopHealth()) }()

	service := payment.New(db)
	check, cancel := context.WithTimeout(ctx, 3*time.Second)
	err = service.CheckSchema(check)
	cancel()
	if err != nil {
		return err
	}
	jobsCtx, stopJobs := context.WithCancel(ctx)
	var jobs sync.WaitGroup
	jobs.Go(func() { service.RunDeferredRefunds(jobsCtx, logger) })
	jobs.Go(func() { service.RunChannelReconciliation(jobsCtx, logger) })
	defer func() {
		stopJobs()
		jobs.Wait()
	}()
	return paymentsaga.RunVersions(ctx, db, cfg.KafkaBrokers, true, service.ApplyCommand, logger, func() {
		if ready != nil {
			ready()
		}
		logger.Info("Payment worker started")
	})
}

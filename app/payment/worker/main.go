package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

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
	defer func() { runErr = errors.Join(runErr, pool.Close()) }()
	service := payment.New(db)
	check, cancel := context.WithTimeout(ctx, 3*time.Second)
	err = service.CheckSchema(check)
	cancel()
	if err != nil {
		return err
	}
	return paymentsaga.Run(ctx, db, cfg.KafkaBrokers, paymentsaga.Commands, paymentsaga.Results,
		"hmdp-payment-commands-v1", service.ApplyCommand, logger, func() { logger.Info("Payment worker started") })
}

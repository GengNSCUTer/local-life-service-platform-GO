package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/app"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/config"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, logger, os.Args[1:]); err != nil {
		logger.Error("social worker failed", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, logger *slog.Logger, args []string) error {
	cfg := config.Load()
	if len(args) == 0 {
		return app.RunSocialWorker(ctx, cfg, logger)
	}
	cfg.SeckillRedisCluster = nil
	return app.RunSocialCommand(ctx, cfg, args, logger)
}

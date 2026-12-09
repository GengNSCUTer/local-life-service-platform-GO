package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/app"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/config"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/paymentsaga"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, config.Load(), os.Args[1:], logger); err != nil && !errors.Is(err, flag.ErrHelp) {
		logger.Error("trade worker failed", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, cfg config.Config, args []string, logger *slog.Logger) error {
	if len(args) > 0 {
		if args[0] == "replay-payment" {
			return paymentsaga.RunReplayCommand(ctx, cfg.MySQLConfig(), args[1:], false)
		}
		return app.RunTradeCommand(ctx, cfg, args, logger)
	}
	return app.RunTradeWorker(ctx, cfg, logger)
}

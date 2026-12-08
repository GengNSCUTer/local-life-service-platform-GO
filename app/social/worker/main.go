package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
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
	if args[0] != "warm-social-inbox" || len(args) < 2 || len(args) > 1201 {
		return errors.New("usage: social-worker [warm-social-inbox USER_ID ...] (up to 1200)")
	}
	seen := make(map[uint64]bool, len(args)-1)
	viewers := make([]uint64, 0, len(args)-1)
	for _, raw := range args[1:] {
		id, err := strconv.ParseUint(raw, 10, 64)
		if err != nil || id == 0 {
			return fmt.Errorf("invalid user ID %q", raw)
		}
		if !seen[id] {
			viewers = append(viewers, id)
			seen[id] = true
		}
	}
	cfg.SeckillRedisCluster = nil
	warmed, err := app.WarmSocialInbox(ctx, cfg, logger, viewers)
	logger.Info("warm social inbox", "warmed", warmed, "requested", len(viewers))
	return err
}

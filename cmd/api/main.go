package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/app"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/config"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/seckill"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, os.Args[1:], logger); err != nil && !errors.Is(err, flag.ErrHelp) {
		logger.Error("command failed", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, logger *slog.Logger) error {
	cfg := config.Load()
	if len(args) == 0 {
		return app.RunAPI(ctx, cfg, logger)
	}
	if args[0] == "warm-social-inbox" {
		if len(args) < 2 || len(args) > 1201 {
			return errors.New("usage: api warm-social-inbox USER_ID [USER_ID ...] (up to 1200)")
		}
		viewers := make([]uint64, 0, len(args)-1)
		seen := make(map[uint64]bool, cap(viewers))
		for _, arg := range args[1:] {
			id, err := strconv.ParseUint(arg, 10, 64)
			if err != nil || id == 0 {
				return fmt.Errorf("invalid user ID %q", arg)
			}
			if !seen[id] {
				seen[id] = true
				viewers = append(viewers, id)
			}
		}
		warmed, err := app.WarmSocialInbox(ctx, cfg, logger, viewers)
		logger.Info("warm social inbox", "warmed", warmed, "requested", len(viewers))
		return err
	}
	if args[0] == "audit-seckill" {
		flags := flag.NewFlagSet(args[0], flag.ContinueOnError)
		id := flags.Uint64("voucher-id", 0, "positive activity ID")
		if err := flags.Parse(args[1:]); err != nil {
			return err
		}
		if *id == 0 || flags.NArg() != 0 {
			return errors.New("provide a positive voucher ID")
		}
		ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		audit, err := app.AuditSeckill(ctx, cfg, logger, *id)
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(audit)
	}
	if args[0] == "repair-seckill" {
		flags := flag.NewFlagSet(args[0], flag.ContinueOnError)
		id := flags.String("order-id", "", "cancelled order ID")
		apply := flags.Bool("apply", false, "retry the pending Redis compensation")
		if err := flags.Parse(args[1:]); err != nil {
			return err
		}
		if *id == "" || flags.NArg() != 0 {
			return errors.New("provide an order ID")
		}
		ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
		defer cancel()
		result, err := app.RepairSeckill(ctx, cfg, logger, *id, *apply)
		return errors.Join(err, json.NewEncoder(os.Stdout).Encode(result))
	}
	if args[0] == "reconcile-seckill-transfers" || args[0] == "archive-seckill-transfers" {
		flags := flag.NewFlagSet(args[0], flag.ContinueOnError)
		id := flags.Uint64("voucher-id", 0, "positive activity ID")
		apply := flags.Bool("apply", false, "run the transfer operation")
		if err := flags.Parse(args[1:]); err != nil {
			return err
		}
		if *id == 0 || flags.NArg() != 0 {
			return errors.New("provide a positive voucher ID")
		}
		ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		if args[0] == "reconcile-seckill-transfers" {
			result, err := app.ReconcileSeckillTransfers(ctx, cfg, logger, *id, *apply)
			return errors.Join(err, json.NewEncoder(os.Stdout).Encode(result))
		}
		result, err := app.ArchiveSeckillTransfers(ctx, cfg, logger, *id, *apply)
		return errors.Join(err, json.NewEncoder(os.Stdout).Encode(result))
	}
	if args[0] != "prepare-seckill" {
		return fmt.Errorf("unknown command %q", args[0])
	}
	flags := flag.NewFlagSet(args[0], flag.ContinueOnError)
	id := flags.Uint64("voucher-id", 0, "positive activity ID")
	stock := flags.Uint64("stock", 0, "initial stock")
	subShards := flags.Uint("redis-sub-shards", 0, "Redis sub-shards for a new activity (0, 4, or 8)")
	start := flags.String("starts-at", "", "start time (RFC3339)")
	end := flags.String("ends-at", "", "end time (RFC3339)")
	if err := flags.Parse(args[1:]); err != nil {
		return err
	}
	startsAt, startErr := time.Parse(time.RFC3339, *start)
	endsAt, endErr := time.Parse(time.RFC3339, *end)
	if startErr != nil || endErr != nil || !endsAt.After(startsAt) || *id == 0 || *stock == 0 || *stock > 1<<32-1 || flags.NArg() != 0 {
		return errors.New("provide a positive voucher ID, stock between 1 and 4294967295, and a valid RFC3339 time range")
	}
	if *subShards != 0 && *subShards != 4 && *subShards != 8 {
		return seckill.ErrRedisSubShards
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err := app.PrepareSeckill(ctx, cfg, logger, seckill.Activity{
		ID: *id, TotalStock: uint32(*stock), StartsAt: startsAt, EndsAt: endsAt, RedisSubShards: uint8(*subShards),
	}); err != nil {
		return err
	}
	logger.Info("seckill activity prepared", "voucher_id", *id)
	return nil
}

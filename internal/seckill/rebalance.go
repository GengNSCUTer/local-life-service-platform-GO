package seckill

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const transferTable = "seckill_redis_transfers"

const (
	transferPending = "pending"
	transferDebited = "debited"
	transferDone    = "done"
	transferSkipped = "skipped"
)

var readRebalanceStock = redis.NewScript(redisQuotaFenceLua + redisRebalanceDemandLua + `
local stock = redis.call('HMGET', KEYS[1], 'stock', 'rebalance_until', 'quota_fence', 'quota')
if not stock[1] then return {-1, 0, 0} end
if stock[3] ~= quota_epoch() then return {-1, 1, 0} end
local t = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)
return {tonumber(stock[1]), (tonumber(stock[2]) or 0) > now and 1 or 0, rebalance_watermark(tonumber(stock[4]))}
`)

var markRebalanceSoldOut = redis.NewScript(`
if redis.call('HGET', KEYS[1], 'stock') ~= '0' then return 0 end
local t = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)
redis.call('HSET', KEYS[1], 'sold_out_until', now + 1500)
return 1
`)

// Transfer IDs stay strings so Lua preserves all 64 bits. Each slot commits its
// marker and stock change in the same Redis command.
var changeQuota = redis.NewScript(redisQuotaFenceLua + redisTransferIDLua + `
local key = KEYS[1]
local marker = 'transfer:' .. ARGV[1]
local fields = redis.call('HMGET', key, 'stock', 'quota', 'quota_fence', marker, 'rebalance_until', 'transfer_floor')
if fields[3] ~= quota_epoch() then return 'fenced' end
if fields[4] then return fields[4] end
if fields[6] and id_at_most(ARGV[1], fields[6]) then return 'archived' end
local stock = tonumber(fields[1])
local quota = tonumber(fields[2])
local quantity = tonumber(ARGV[2])
if not stock or not quota or stock < 0 or stock + redis.call('HLEN', KEYS[2]) ~= quota then
    return 'invalid'
end
if quantity < 0 then
    local t = redis.call('TIME')
    local now = t[1] * 1000 + math.floor(t[2] / 1000)
    if stock < -quantity or (tonumber(fields[5]) or 0) > now then
        redis.call('HSET', key, marker, 'skipped')
        return 'skipped'
    end
end
redis.call('HSET', key, 'stock', stock + quantity, 'quota', quota + quantity, marker, 'applied')
if quantity > 0 then redis.call('HDEL', key, 'sold_out_until') end
return 'applied'
`)

var resumeQuota = redis.NewScript(redisQuotaFenceLua + `
local current, previous = quota_epoch()
local fields = redis.call('HMGET', KEYS[1], 'quota_fence', 'stock', 'quota', 'transfer:' .. ARGV[2])
if fields[1] == current then return 1 end
if not fields[1] or string.match(fields[1], ':([0-9a-f]+)$') ~= previous then return 0 end
local stock = tonumber(fields[2])
local buyers = redis.call('HLEN', KEYS[2])
if not stock or stock < 0 or tonumber(fields[3]) ~= tonumber(ARGV[1]) or
   stock + buyers ~= tonumber(ARGV[1]) or buyers < tonumber(ARGV[3]) then return 0 end
if ARGV[2] ~= '0' and fields[4] ~= 'applied' and fields[4] ~= 'skipped' then return 0 end
redis.call('HSET', KEYS[1], 'quota_fence', current)
return 1
`)

type stockTransfer struct {
	ID, VoucherID       uint64
	Source, Destination uint8
	Quantity            uint32
	State               string
}

func (s *Service) rebalanceStock(ctx context.Context) {
	var jobCursor, activityCursor uint64
	for ctx.Err() == nil {
		operation, cancel := context.WithTimeout(ctx, 4*time.Second)
		err := s.pollStockTransfers(operation, &jobCursor, &activityCursor)
		cancel()
		if err != nil && ctx.Err() == nil {
			s.retryMetric("redis_rebalance")
			s.logger.Warn("poll Redis stock transfers", "error", err)
		}
		wait(ctx, 500*time.Millisecond)
	}
}

func (s *Service) pollStockTransfers(ctx context.Context, jobCursor, activityCursor *uint64) error {
	var jobs []stockTransfer
	err := s.db.WithContext(ctx).Table(transferTable).Where("state IN (?, ?) AND id > ?", transferPending, transferDebited, *jobCursor).
		Order("id").Limit(32).Find(&jobs).Error
	if err != nil {
		return err
	}
	if len(jobs) == 0 {
		*jobCursor = 0
	}
	for _, job := range jobs {
		*jobCursor = job.ID
		s.runStockTransfer(ctx, job)
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}

	var activities []Activity
	err = s.db.WithContext(ctx).Table("seckill_activities").
		Where("redis_rebalance = TRUE AND redis_ready AND starts_at <= UTC_TIMESTAMP(3) AND ends_at > UTC_TIMESTAMP(3) AND id > ?", *activityCursor).
		Order("id").Limit(32).Find(&activities).Error
	if err != nil {
		return err
	}
	if len(activities) < 32 {
		*activityCursor = 0
	}
	for _, activity := range activities {
		if len(activities) == 32 {
			*activityCursor = activity.ID
		}
		job, err := s.planStockTransfer(ctx, activity)
		if err != nil {
			s.logger.Warn("plan Redis stock transfer", "voucher_id", activity.ID, "error", err)
		} else if job.ID != 0 {
			s.runStockTransfer(ctx, job)
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
	return nil
}

func (s *Service) planStockTransfer(ctx context.Context, activity Activity) (stockTransfer, error) {
	var source, destination, available int64 = -1, -1, 0
	var fenced, soldOut []uint8
	var destinationStock int64
	allEmpty := true
	for index := range activity.RedisSubShards {
		key := activity.subShard(index).activity(activity.ID)
		fields, err := readRebalanceStock.Run(ctx, s.shardRedis, []string{key}).Int64Slice()
		if err != nil {
			return stockTransfer{}, err
		}
		if len(fields) != 3 {
			return stockTransfer{}, errors.New("unexpected Redis transfer stock snapshot")
		}
		stock, requested := fields[0], fields[1] == 1
		if stock < 0 && requested {
			fenced = append(fenced, index)
		}
		allEmpty = allEmpty && stock == 0
		if stock == 0 && requested {
			soldOut = append(soldOut, index)
		}
		if stock >= 0 && stock <= fields[2] && requested && (destination < 0 || stock < destinationStock) {
			destination, destinationStock = int64(index), stock
		}
		if stock > available && !requested {
			source, available = int64(index), stock
		}
	}
	if len(fenced) > 0 {
		return stockTransfer{}, s.resumeQuotaShards(ctx, activity, fenced)
	}
	if allEmpty && len(soldOut) > 0 {
		return stockTransfer{}, s.markActivitySoldOut(ctx, activity, soldOut)
	}
	if source < 0 || destination < 0 {
		return stockTransfer{}, nil
	}
	quantity := available
	if available > 512 {
		quantity = min(available/2, 8192)
	}
	if destinationStock > 0 {
		if available <= 1 {
			return stockTransfer{}, nil
		}
		quantity = min(quantity, available/2)
	}
	job := stockTransfer{VoucherID: activity.ID, Source: uint8(source), Destination: uint8(destination),
		Quantity: uint32(quantity), State: transferPending}
	err := s.db.WithContext(ctx).Table(transferTable).Create(&job).Error
	if duplicateKey(err) {
		return stockTransfer{}, nil // Another Worker already scheduled this voucher.
	}
	return job, err
}

func (s *Service) runStockTransfer(ctx context.Context, job stockTransfer) {
	started := time.Now()
	operation, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	err := s.applyStockTransfer(operation, job)
	s.observe(started, "redis_stock_transfer", operationOutcome(err))
	if err != nil && ctx.Err() == nil {
		s.logger.Warn("Redis stock transfer awaits retry", "transfer_id", job.ID, "voucher_id", job.VoucherID, "error", err)
	}
}

func (s *Service) applyStockTransfer(ctx context.Context, job stockTransfer) error {
	for range 2 {
		nextStage := false
		err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			var current stockTransfer
			err := tx.Table(transferTable).Clauses(clause.Locking{Strength: "UPDATE"}).Take(&current, "id = ?", job.ID).Error
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return nil // A terminal transfer may have been archived.
			}
			if err != nil || current.State == transferDone || current.State == transferSkipped {
				return err
			}
			state, err := s.applyStockTransferStage(ctx, tx, current)
			if err != nil {
				return err
			}
			nextStage = state == transferDebited
			return tx.Table(transferTable).Where("id = ?", current.ID).UpdateColumn("state", state).Error
		}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		if err != nil || !nextStage {
			return err
		}
	}
	return nil
}

func (s *Service) applyStockTransferStage(ctx context.Context, tx *gorm.DB, job stockTransfer) (string, error) {
	activity := Activity{ID: job.VoucherID}
	apply := func(index uint8, quantity int64) (string, error) {
		key := activity.subShard(index).activity(activity.ID)
		return changeQuota.Run(ctx, s.shardRedis, []string{key, key + ":buyers"}, strconv.FormatUint(job.ID, 10), quantity).Text()
	}
	if job.State == transferPending {
		outcome, err := apply(job.Source, -int64(job.Quantity))
		if err == nil && outcome == "fenced" {
			err = s.recoverTransferShard(ctx, tx, job, job.Source)
			if err == nil {
				outcome, err = apply(job.Source, -int64(job.Quantity))
			}
		}
		if err != nil {
			return "", err
		}
		switch outcome {
		case "skipped":
			return transferSkipped, nil
		case "applied":
			return transferDebited, nil
		default:
			return "", fmt.Errorf("source quota transfer %s", outcome)
		}
	}

	// Recheck the debit on the current primary even when SQL was committed on
	// a previous attempt. A rolled-back debit must never fund a destination.
	source := activity.subShard(job.Source).activity(activity.ID)
	status, err := inspectTransferReceipt.Run(ctx, s.shardRedis, []string{source}, strconv.FormatUint(job.ID, 10)).Text()
	if err != nil {
		return "", err
	}
	if status == "fenced" {
		if err := s.recoverTransferShard(ctx, tx, job, job.Source); err != nil {
			return "", err
		}
		status, err = inspectTransferReceipt.Run(ctx, s.shardRedis, []string{source}, strconv.FormatUint(job.ID, 10)).Text()
		if err != nil {
			return "", err
		}
	}
	if status != "applied" {
		return "", fmt.Errorf("%w: source debit receipt is %s", errTransferReview, status)
	}
	outcome, err := apply(job.Destination, int64(job.Quantity))
	if err == nil && outcome == "fenced" {
		err = s.recoverTransferShard(ctx, tx, job, job.Destination)
		if err == nil {
			outcome, err = apply(job.Destination, int64(job.Quantity))
		}
	}
	if err != nil {
		return "", err
	}
	if outcome != "applied" {
		return "", fmt.Errorf("destination quota transfer %s", outcome)
	}
	return transferDone, nil
}

type stockTransferProjection struct {
	delta    [8]int64
	receipts [8]uint64
	last     uint64
	active   bool
}

func (s *Service) readStockTransferProjection(ctx context.Context, activity Activity) (stockTransferProjection, error) {
	return readStockTransferProjection(ctx, s.db, activity)
}

func readStockTransferProjection(ctx context.Context, db *gorm.DB, activity Activity) (stockTransferProjection, error) {
	var rows []struct {
		Source, Destination                       uint8
		LastID, SourceReceipt, DestinationReceipt uint64
		InFlight, Net                             int64
	}
	err := db.WithContext(ctx).Raw(`SELECT source, destination, MAX(id) AS last_id,
			MAX(IF(state IN ('done', 'skipped'), id, 0)) AS source_receipt,
			MAX(IF(state = 'done', id, 0)) AS destination_receipt,
			SUM(state IN ('pending', 'debited')) AS in_flight, SUM(IF(state = 'done', quantity, 0)) AS net
		FROM (SELECT id, source, destination, state, quantity FROM seckill_redis_transfers WHERE voucher_id = ?
			UNION ALL SELECT id, source, destination, state, quantity FROM seckill_redis_transfers_archive WHERE voucher_id = ?) entries
		GROUP BY source, destination`, activity.ID, activity.ID).Scan(&rows).Error
	var result stockTransferProjection
	if err != nil {
		return result, err
	}
	for _, row := range rows {
		if row.Source >= activity.RedisSubShards || row.Destination >= activity.RedisSubShards {
			return result, errors.New("invalid shard in Redis quota ledger")
		}
		result.last = max(result.last, row.LastID)
		result.active = result.active || row.InFlight > 0
		result.receipts[row.Source] = max(result.receipts[row.Source], row.SourceReceipt)
		result.receipts[row.Destination] = max(result.receipts[row.Destination], row.DestinationReceipt)
		result.delta[row.Source] -= row.Net
		result.delta[row.Destination] += row.Net
	}
	return result, nil
}

// Resume only an accounted-for promotion with no transfer in flight. A stale
// debit, missing receipt, slot migration or unrelated master stays fenced.
func (s *Service) resumeQuotaShards(ctx context.Context, activity Activity, fenced []uint8) error {
	projection, err := s.readStockTransferProjection(ctx, activity)
	if err != nil || projection.active {
		return err
	}
	confirmed, err := s.confirmedSubShards(ctx, activity.ID)
	if err != nil {
		return err
	}
	for _, index := range fenced {
		shard := activity.subShard(index)
		key := shard.activity(activity.ID)
		quota := int64(activity.subShardQuota(index)) + projection.delta[index]
		updated, err := resumeQuota.Run(ctx, s.shardRedis, []string{key, key + ":buyers"}, quota,
			strconv.FormatUint(projection.receipts[index], 10), confirmed[shard]).Int()
		if err != nil {
			return err
		}
		if updated == 1 {
			s.logger.Info("resumed Redis stock after verifying quota", "voucher_id", activity.ID, "route", shard)
		}
	}
	return nil
}

func (s *Service) markActivitySoldOut(ctx context.Context, activity Activity, requested []uint8) error {
	var final bool
	err := s.db.WithContext(ctx).Raw(`SELECT COALESCE(`+BucketRemainingSQL+`, 0) = 0 AND
		NOT EXISTS (SELECT 1 FROM seckill_redis_transfers WHERE active_voucher = a.id)
		FROM seckill_activities a WHERE a.id = ?`, activity.ID).Row().Scan(&final)
	if err != nil || !final {
		return err
	}
	for _, index := range requested {
		key := activity.subShard(index).activity(activity.ID)
		if err := markRebalanceSoldOut.Run(ctx, s.shardRedis, []string{key}).Err(); err != nil {
			return err
		}
	}
	return nil
}

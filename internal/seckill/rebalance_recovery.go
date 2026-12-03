package seckill

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/redis/go-redis/v9"
	"gorm.io/gorm"
)

var errTransferReview = errors.New("Redis stock transfer requires reconciliation")

var inspectTransferReceipt = redis.NewScript(redisQuotaFenceLua + `
local fields = redis.call('HMGET', KEYS[1], 'quota_fence', 'transfer:' .. ARGV[1])
if fields[1] ~= quota_epoch() then return 'fenced' end
return fields[2] or 'missing'
`)

// Only the worker holding the SQL transfer row lock may recover these stages.
// Check the balance belonging to the actual Redis receipt before opening the fence.
var resumeTransferQuota = redis.NewScript(redisQuotaFenceLua + `
local current, previous = quota_epoch()
local fields = redis.call('HMGET', KEYS[1], 'quota_fence', 'stock', 'quota', 'transfer:' .. ARGV[2], 'transfer:' .. ARGV[5])
if fields[1] == current then return 'ready' end
if not fields[1] or string.match(fields[1], ':([0-9a-f]+)$') ~= previous then return 'unverified_lineage' end
if ARGV[5] ~= '0' and fields[5] ~= 'applied' and fields[5] ~= 'skipped' then return 'missing_previous_receipt' end
local expected = tonumber(ARGV[1])
local change = tonumber(ARGV[3])
if fields[4] == 'applied' then
    expected = expected + change
elseif ARGV[4] == 'required' then
    return 'missing_committed_debit'
elseif fields[4] and (fields[4] ~= 'skipped' or change > 0) then
    return 'invalid_receipt'
end
local stock = tonumber(fields[2])
local buyers = redis.call('HLEN', KEYS[2])
if not stock or stock < 0 or tonumber(fields[3]) ~= expected or stock + buyers ~= expected or buyers < tonumber(ARGV[6]) then
    return 'unverified_inventory'
end
redis.call('HSET', KEYS[1], 'quota_fence', current)
return 'ready'
`)

func (s *Service) recoverTransferShard(ctx context.Context, tx *gorm.DB, job stockTransfer, index uint8) error {
	activity, err := findInventoryLayout(ctx, tx, job.VoucherID)
	if err != nil {
		return err
	}
	if !activity.RedisRebalance || index >= activity.RedisSubShards {
		return errTransferReview
	}
	projection, err := readStockTransferProjection(ctx, tx, activity)
	if err != nil {
		return err
	}
	quantity := int64(job.Quantity)
	policy := "optional"
	if index == job.Source {
		quantity = -quantity
		if job.State == transferDebited {
			policy = "required"
		}
	}
	shard := activity.subShard(index)
	var confirmed int64
	err = tx.Table("seckill_orders").Where("voucher_id = ? AND status = ? AND id LIKE ?", activity.ID,
		statusConfirmed, fmt.Sprintf("V3-%02d-%%", shard-shardCount)).Count(&confirmed).Error
	if err != nil {
		return err
	}
	key := shard.activity(activity.ID)
	base := int64(activity.subShardQuota(index)) + projection.delta[index]
	result, err := resumeTransferQuota.Run(ctx, s.shardRedis, []string{key, key + ":buyers"}, base,
		strconv.FormatUint(job.ID, 10), quantity, policy, strconv.FormatUint(projection.receipts[index], 10), confirmed).Text()
	if err != nil {
		return err
	}
	if result != "ready" {
		return fmt.Errorf("%w: shard %d: %s", errTransferReview, shard, result)
	}
	return nil
}

// ReconcileStockTransfers diagnoses one voucher and optionally retries the verified stages.
func (s *Service) ReconcileStockTransfers(ctx context.Context, voucherID uint64, apply bool) (StockTransferReconciliation, error) {
	result := StockTransferReconciliation{VoucherID: voucherID, Status: "idle"}
	activity, err := findInventoryLayout(ctx, s.db, voucherID)
	if err != nil {
		return result, err
	}
	if !activity.RedisRebalance || s.shardRedis == nil {
		return result, errRedisSubShardUnavailable
	}
	var job stockTransfer
	err = s.db.WithContext(ctx).Table(transferTable).Take(&job, "active_voucher = ?", voucherID).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		fenced, err := s.fencedQuotaShards(ctx, activity)
		if err != nil || len(fenced) == 0 {
			return result, err
		}
		if apply {
			if err := s.resumeQuotaShards(ctx, activity, fenced); err != nil {
				return result, err
			}
			fenced, err = s.fencedQuotaShards(ctx, activity)
			if err != nil {
				return result, err
			}
		}
		for _, index := range fenced {
			result.FencedShards = append(result.FencedShards, int(index))
		}
		result.Status = "resumed"
		if len(fenced) > 0 {
			result.Status = "manual_review"
		}
		return result, nil
	}
	if err != nil {
		return result, err
	}
	result.TransferID, result.Status, result.Source, result.Destination, result.Quantity = job.ID, job.State, job.Source, job.Destination, job.Quantity
	if !apply {
		return result, nil
	}
	if err := s.applyStockTransfer(ctx, job); err != nil {
		result.Detail = err.Error()
		if errors.Is(err, errTransferReview) {
			result.Status = "manual_review"
		}
		return result, err
	}
	err = s.db.WithContext(ctx).Table(transferTable).Select("state").Take(&job, "id = ?", job.ID).Error
	result.Status = job.State
	return result, err
}

type StockTransferReconciliation struct {
	VoucherID    uint64 `json:"voucherId"`
	TransferID   uint64 `json:"transferId,omitempty"`
	Status       string `json:"status"`
	Source       uint8  `json:"source"`
	Destination  uint8  `json:"destination"`
	Quantity     uint32 `json:"quantity,omitempty"`
	FencedShards []int  `json:"fencedShards,omitempty"`
	Detail       string `json:"detail,omitempty"`
}

func (s *Service) fencedQuotaShards(ctx context.Context, activity Activity) ([]uint8, error) {
	var fenced []uint8
	for index := range activity.RedisSubShards {
		key := activity.subShard(index).activity(activity.ID)
		status, err := inspectTransferReceipt.Run(ctx, s.shardRedis, []string{key}, "0").Text()
		if err != nil {
			return nil, err
		}
		if status == "fenced" {
			fenced = append(fenced, index)
		}
	}
	return fenced, nil
}

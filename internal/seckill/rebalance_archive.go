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

const stockTransferRetention = 7 * 24 * time.Hour

const redisTransferIDLua = `
local function id_at_most(id, bound)
    return #id < #bound or (#id == #bound and id <= bound)
end
`

var compactQuotaReceipts = redis.NewScript(redisQuotaFenceLua + redisTransferIDLua + `
local fields = redis.call('HMGET', KEYS[1], 'quota_fence', 'transfer_floor', 'transfer:' .. ARGV[2], 'stock', 'quota')
if fields[1] ~= quota_epoch() then return 'fenced' end
if ARGV[2] ~= '0' and fields[3] ~= 'applied' and fields[3] ~= 'skipped' then return 'missing_receipt' end
local stock = tonumber(fields[4])
local quota = tonumber(ARGV[3])
if not stock or stock < 0 or tonumber(fields[5]) ~= quota or stock + redis.call('HLEN', KEYS[2]) ~= quota then
    return 'unverified_inventory'
end
if not fields[2] or id_at_most(fields[2], ARGV[1]) then
    redis.call('HSET', KEYS[1], 'transfer_floor', ARGV[1])
end
for i = 4, #ARGV do
    if ARGV[i] ~= ARGV[2] then redis.call('HDEL', KEYS[1], 'transfer:' .. ARGV[i]) end
end
return 'compacted'
`)

type StockTransferArchive struct {
	VoucherID uint64 `json:"voucherId"`
	Eligible  int    `json:"eligible"`
	Archived  int    `json:"archived"`
	ThroughID uint64 `json:"throughId,omitempty"`
}

// ArchiveStockTransfers moves a bounded terminal prefix while keeping the
// newest proof on each participating shard. Running it again is safe.
func (s *Service) ArchiveStockTransfers(ctx context.Context, voucherID uint64, apply bool) (StockTransferArchive, error) {
	result := StockTransferArchive{VoucherID: voucherID}
	cutoff := time.Now().UTC().Add(-stockTransferRetention)
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var activity Activity
		if err := tx.Table("seckill_activities").Take(&activity, "id = ?", voucherID).Error; err != nil {
			return err
		}
		if !activity.RedisRebalance || activity.EndsAt.After(cutoff) {
			return nil
		}
		projection, err := readStockTransferProjection(ctx, tx, activity)
		if err != nil || projection.active {
			return err
		}
		query := tx.Table(transferTable).Where("voucher_id = ? AND state IN (?, ?) AND updated_at < ?", voucherID, transferDone, transferSkipped, cutoff).
			Order("id").Limit(256)
		if apply {
			query = query.Clauses(clause.Locking{Strength: "UPDATE"})
		}
		var jobs []stockTransfer
		if err := query.Find(&jobs).Error; err != nil || len(jobs) == 0 {
			return err
		}
		result.Eligible, result.ThroughID = len(jobs), jobs[len(jobs)-1].ID
		if !apply {
			return nil
		}
		if s.shardRedis == nil {
			return errRedisSubShardUnavailable
		}
		var receipts [8][]any
		ids := make([]uint64, 0, len(jobs))
		for _, job := range jobs {
			id := strconv.FormatUint(job.ID, 10)
			receipts[job.Source] = append(receipts[job.Source], id)
			if job.State == transferDone {
				receipts[job.Destination] = append(receipts[job.Destination], id)
			}
			ids = append(ids, job.ID)
		}
		for index, old := range receipts {
			if len(old) == 0 {
				continue
			}
			key := activity.subShard(uint8(index)).activity(voucherID)
			quota := int64(activity.subShardQuota(uint8(index))) + projection.delta[index]
			args := []any{strconv.FormatUint(result.ThroughID, 10), strconv.FormatUint(projection.receipts[index], 10), quota}
			outcome, err := compactQuotaReceipts.Run(ctx, s.shardRedis, []string{key, key + ":buyers"}, append(args, old...)...).Text()
			if err != nil {
				return err
			}
			if outcome != "compacted" {
				return fmt.Errorf("%w: archive shard %d: %s", errTransferReview, index, outcome)
			}
		}
		insert := tx.Exec(`INSERT INTO seckill_redis_transfers_archive
			(id, voucher_id, source, destination, quantity, state, created_at, updated_at)
			SELECT id, voucher_id, source, destination, quantity, state, created_at, updated_at
			FROM seckill_redis_transfers WHERE id IN ?`, ids)
		if insert.Error != nil {
			return insert.Error
		}
		if insert.RowsAffected != int64(len(ids)) {
			return errors.New("stock transfer archive count changed")
		}
		return tx.Exec("DELETE FROM seckill_redis_transfers WHERE id IN ?", ids).Error
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err == nil && apply {
		result.Archived = result.Eligible
	}
	return result, err
}

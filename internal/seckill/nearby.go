package seckill

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	NearbyShopLimit    = 50
	nearbyVoucherBatch = 500
	nearbyShardLimit   = 1000
)

var (
	ErrNearbyInvalid   = errors.New("invalid shops or usage interval")
	errNearbyInventory = errors.New("inconsistent nearby inventory")
)

// StockHint is a live estimate across routes. Submit checks the buyer's
// own route, duplicate reservations, sale window and admission limits.
type AvailableVoucher struct {
	ID          uint64    `json:"id"`
	ShopID      uint64    `json:"-"`
	Title       string    `json:"title"`
	PayValue    uint64    `json:"payValue"`
	ActualValue int64     `json:"actualValue"`
	StockHint   uint32    `json:"stockHint"`
	BeginTime   time.Time `json:"beginTime"`
	EndTime     time.Time `json:"endTime"`
	ValidFrom   time.Time `json:"validFrom"`
	ValidUntil  time.Time `json:"validUntil"`
}

func ValidNearbyWindow(from, until, now time.Time) bool {
	return from.UTC().Year() >= 1000 && until.UTC().Year() <= 9999 &&
		from.Nanosecond()%1e6 == 0 && until.Nanosecond()%1e6 == 0 &&
		from.Before(until) && now.Before(until)
}

func validNearbyShops(ids []uint64) bool {
	if len(ids) == 0 || len(ids) > NearbyShopLimit {
		return false
	}
	seen := make(map[uint64]bool, len(ids))
	for _, id := range ids {
		if id == 0 || seen[id] {
			return false
		}
		seen[id] = true
	}
	return true
}

type nearbySale struct {
	Activity
	ShopID                uint64
	Title                 string
	PayValue              uint64
	ActualValue           int64
	ValidFrom, ValidUntil time.Time
}

// BatchAvailableVouchers uses one sale time across all keyset reads. Each
// statement sees current metadata and each Redis sample can change afterwards.
// These are hints only. Submit checks the sale controls again for the buyer.
func (s *Service) BatchAvailableVouchers(ctx context.Context, ids []uint64, from, until time.Time) ([]AvailableVoucher, error) {
	now := time.Now().UTC()
	if !validNearbyShops(ids) || !ValidNearbyWindow(from, until, now) {
		return nil, ErrNearbyInvalid
	}
	if !s.redemptionEnabled || !s.redemptionSalesEnabled {
		return nil, ErrRedemptionDisabled
	}
	var after uint64
	var out []AvailableVoucher
	for {
		// The extra row is a lookahead. The next key follows the last
		// inspected voucher, including when the whole page is sold out.
		var rows []nearbySale
		err := s.db.WithContext(ctx).Raw(`
			SELECT a.id,a.starts_at,a.ends_at,a.total_stock,a.redis_shard,a.redis_sub_shards,a.redis_ready,a.redis_rebalance,
			       r.shop_id,r.valid_from,r.valid_until,v.title,v.pay_value,v.actual_value
			`+activeRedemptionSaleSQL+`
			WHERE r.shop_id IN ? AND r.voucher_id>?
			  AND r.valid_from<=? AND r.valid_until>=? AND a.starts_at<=? AND a.ends_at>?
			ORDER BY r.voucher_id LIMIT ?`, ids, after, from.UTC(), until.UTC(), now, now, nearbyVoucherBatch+1).Scan(&rows).Error
		if err != nil {
			return nil, err
		}
		more := len(rows) > nearbyVoucherBatch
		if more {
			rows = rows[:nearbyVoucherBatch]
		}
		for len(rows) > 0 {
			n, err := nearbyStockBatch(rows)
			if err != nil {
				return nil, err
			}
			batch := rows[:n]
			hints, err := s.nearbyStock(ctx, batch)
			if err != nil {
				return nil, err
			}
			for i, row := range batch {
				if hints[i] > 0 {
					out = append(out, AvailableVoucher{
						ID: row.ID, ShopID: row.ShopID, Title: row.Title, PayValue: row.PayValue, ActualValue: row.ActualValue,
						StockHint: hints[i], BeginTime: row.StartsAt, EndTime: row.EndsAt, ValidFrom: row.ValidFrom, ValidUntil: row.ValidUntil,
					})
				}
			}
			after = batch[n-1].ID
			rows = rows[n:]
		}
		if !more {
			return out, nil
		}
	}
}

// Never split a voucher across pipelines. An entire V3 layout fits even
// when the previous voucher exhausted the current pipeline's command budget.
func nearbyStockBatch(rows []nearbySale) (int, error) {
	shards := 0
	for i, row := range rows {
		switch row.RedisSubShards {
		case 0:
			if row.RedisRebalance || (row.RedisShard != 0 && row.RedisShard != activityShard(row.ID)) {
				return 0, errNearbyInventory
			}
		case 4, 8:
			if !row.RedisReady || row.RedisShard != 0 || row.TotalStock < uint32(row.RedisSubShards) {
				return 0, errNearbyInventory
			}
		default:
			return 0, errNearbyInventory
		}
		shards += max(1, int(row.RedisSubShards))
		if shards > nearbyShardLimit {
			return i, nil
		}
	}
	return len(rows), nil
}

// One pipeline per Redis client. EVAL works on cold primaries too, where
// pipelining Script.Run would miss NOSCRIPT until after Exec.
func (s *Service) nearbyStock(ctx context.Context, rows []nearbySale) ([]uint32, error) {
	pipes := make(map[redis.Cmdable]redis.Pipeliner, 2)
	reads := make([][]*redis.Cmd, len(rows))
	for i, row := range rows {
		if row.RedisSubShards > 0 && s.shardRedis == nil {
			return nil, errRedisSubShardUnavailable
		}
		for index := range max(uint8(1), row.RedisSubShards) {
			shard := row.RedisShard
			if row.RedisSubShards > 0 {
				shard = row.subShard(index)
			}
			if s.redis == nil && (shard == 0 || s.shardRedis == nil) {
				return nil, errNearbyInventory
			}
			client := s.redisFor(shard)
			pipe := pipes[client]
			if pipe == nil {
				pipe = client.Pipeline()
				pipes[client] = pipe
			}
			key := shard.activity(row.ID)
			reads[i] = append(reads[i], redisInventorySnapshot.Eval(ctx, pipe, []string{key, key + ":buyers"}, strconv.FormatBool(row.RedisRebalance)))
		}
	}
	for _, pipe := range pipes {
		if _, err := pipe.Exec(ctx); err != nil {
			return nil, err
		}
	}
	hints := make([]uint32, len(rows))
	for i, row := range rows {
		hint, err := nearbyStockHint(row.Activity, reads[i])
		if err != nil {
			return nil, err
		}
		hints[i] = hint
	}
	return hints, nil
}

// Each Lua read is atomic on one route. During a V3 transfer a cross-route
// sample can miss or double count quota. Reject that sample, including zeros.
func nearbyStockHint(a Activity, reads []*redis.Cmd) (uint32, error) {
	if a.TotalStock == 0 || len(reads) != max(1, int(a.RedisSubShards)) {
		return 0, errNearbyInventory
	}
	var stock, quota uint64
	for index, cmd := range reads {
		fields, err := cmd.Slice()
		if err != nil || len(fields) != 6 || fields[5] != int64(0) ||
			fields[1] != strconv.FormatInt(a.StartsAt.UnixMilli(), 10) || fields[2] != strconv.FormatInt(a.EndsAt.UnixMilli(), 10) {
			return 0, errNearbyInventory
		}
		value, _ := fields[0].(string)
		remaining, err := strconv.ParseUint(value, 10, 32)
		buyers, ok := fields[3].(int64)
		if err != nil || !ok || buyers < 0 {
			return 0, errNearbyInventory
		}
		limit := uint64(a.TotalStock)
		if a.RedisSubShards > 0 {
			value, _ := fields[4].(string)
			limit, err = strconv.ParseUint(value, 10, 32)
			if err != nil || (!a.RedisRebalance && limit != uint64(a.subShardQuota(uint8(index)))) {
				return 0, errNearbyInventory
			}
		}
		if remaining+uint64(buyers) != limit {
			return 0, errNearbyInventory
		}
		stock += remaining
		quota += limit
	}
	if quota != uint64(a.TotalStock) {
		return 0, errNearbyInventory
	}
	return uint32(stock), nil
}

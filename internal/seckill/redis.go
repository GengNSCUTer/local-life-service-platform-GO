package seckill

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

const keyPrefix = "seckill:{orders}:"
const outboxKey = keyPrefix + "outbox"
const timeoutKey = keyPrefix + "timeouts"
const resolutionMarkerTTL = 7 * 24 * time.Hour

var ErrStockWindowStarted = errors.New("Redis stock must be initialized before the activity starts")
var errRedisSubShardUnavailable = errors.New("Redis sub-shard requires a cluster connection")
var errReservationMismatch = errors.New("Redis buyer does not match reservation")
var errUnreadableReservation = errors.New("reservation payload and backup are missing or invalid")

// A restarted or promoted primary may have rolled back a donor debit. Redis
// installs a different replication ID on promotion, even on the same process.
const redisQuotaFenceLua = `
local function quota_epoch()
    local info = redis.call('INFO', 'server', 'replication')
    local run = string.match(info, 'run_id:([0-9a-f]+)')
    local repl = string.match(info, 'master_replid:([0-9a-f]+)')
    if not run or not repl then
        error('Redis quota epoch is unavailable')
    end
    return run .. ':' .. repl, string.match(info, 'master_replid2:([0-9a-f]+)')
end
`

var initActivity = redis.NewScript(redisQuotaFenceLua + `
local t = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)
local existing = redis.call('HMGET', KEYS[1], 'stock', 'starts_at', 'ends_at', 'quota', 'quota_fence')
if existing[1] then
    if existing[2] ~= ARGV[2] or existing[3] ~= ARGV[3] or (ARGV[4] and existing[4] ~= ARGV[1]) then
        return redis.error_reply('existing activity window differs')
    end
    if ARGV[5] and existing[5] ~= quota_epoch() then
        if now >= tonumber(ARGV[2]) or existing[1] ~= ARGV[1] then
            return redis.error_reply('Redis quota is fenced')
        end
        redis.call('HSET', KEYS[1], 'quota_fence', (quota_epoch()))
    end
    return 1
end
if now >= tonumber(ARGV[2]) then
    return 0
end
redis.call('HSET', KEYS[1], 'stock', ARGV[1], 'starts_at', ARGV[2], 'ends_at', ARGV[3])
if ARGV[4] then redis.call('HSET', KEYS[1], 'quota', ARGV[1]) end
if ARGV[5] then redis.call('HSET', KEYS[1], 'quota_fence', (quota_epoch())) end
return 1
`)

const redisRebalanceDemandLua = `
local function rebalance_watermark(quota)
    return math.min(8192, math.max(1, math.floor(quota / 4)))
end
local function request_rebalance(key, now)
    local requested = tonumber(redis.call('HGET', key, 'rebalance_until')) or 0
    if requested < now + 1250 then
        redis.call('HSET', key, 'rebalance_until', now + 2500)
    end
end
`

// Ordinary callers retain the optional eighth rebalance argument. A
// distinct pilot script requires the authorization deadline even on
// unsharded sales. A malformed deadline cannot fall back to ordinary Lua.
var reserveStock = redis.NewScript(redisQuotaFenceLua + redisRebalanceDemandLua +
	"local rebalance = ARGV[8]\n" + reservationReadLua + reservationWriteLua)

// Hot admission is only for ordinary V2 sales. ARGV[8:10] are soft
// limits, never a pilot authorization deadline or a V3 rebalance flag.
var reserveHotStock = redis.NewScript(redisQuotaFenceLua + redisRebalanceDemandLua +
	"local rebalance = false\n" + reservationReadLua + reservationLimitsLua + "local hot_pending = tonumber(ARGV[9])\n" + hotLimitsLua + reservationCommitLua)

var reservePilotStock = redis.NewScript(redisQuotaFenceLua + redisRebalanceDemandLua +
	"local rebalance = ARGV[9]\n" + reservationReadLua + `
local deadline = ARGV[8]
if not deadline or #deadline > 15 or not string.match(deadline, '^[1-9]%d*$') then
    return {'authorization_expired', ''}
end
deadline = tonumber(deadline)
if now >= deadline or deadline > now + 1000 then
    return {'authorization_expired', ''}
end
` + reservationWriteLua)

const reservationReadLua = `
if rebalance and redis.call('HGET', KEYS[1], 'quota_fence') ~= quota_epoch() then
    return {'stock_fenced', ''}
end
local previous = redis.call('HGET', KEYS[2], ARGV[1])
if previous then
    return {'duplicate', previous}
end
local activity = redis.call('HMGET', KEYS[1], 'stock', 'starts_at', 'ends_at', 'quota')
if not activity[1] then
    return {'missing', ''}
end
local t = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)
`

const reservationWriteLua = reservationLimitsLua + reservationCommitLua

const reservationLimitsLua = reservationAvailabilityLua + reservationHardLimitsLua

const reservationAvailabilityLua = `
if now < tonumber(activity[2]) or now >= tonumber(activity[3]) then
    return {'closed', ''}
end
if tonumber(activity[1]) <= 0 then
    if rebalance and (tonumber(redis.call('HGET', KEYS[1], 'sold_out_until')) or 0) <= now then
        request_rebalance(KEYS[1], now)
        return {'stock_rebalancing', ''}
    end
    return {'sold_out', ''}
end
`

const reservationHardLimitsLua = `
local limit = tonumber(ARGV[5]) or 0
local outbox = limit > 0 and redis.call('ZCARD', KEYS[4])
if outbox and outbox >= limit then
    return {'overloaded', ''}
end
local pending_limit = tonumber(ARGV[6]) or 0
local pending = pending_limit > 0 and redis.call('ZCARD', KEYS[5])
if pending and pending >= pending_limit then
    return {'pending_overloaded', ''}
end
local max_pending_age = tonumber(ARGV[7]) or 0
local pending_age
if max_pending_age > 0 then
    -- Until expiration, the score is reservation time plus the pending timeout.
    local oldest = redis.call('ZRANGE', KEYS[5], 0, 0, 'WITHSCORES')
    pending_age = oldest[2] and now + tonumber(ARGV[4]) - tonumber(oldest[2])
    if pending_age and pending_age >= max_pending_age then
        return {'pending_age_overloaded', ''}
    end
end
`

// Only overloads carry a private marker instead of an empty second field.
// All hard checks run first, even when a different soft limit has been hit.
const hotLimitsLua = `
if outbox >= tonumber(ARGV[8]) then
    return {'overloaded', 'hot'}
end
if pending >= hot_pending then
    return {'pending_overloaded', 'hot'}
end
if pending_age and pending_age >= tonumber(ARGV[10]) then
    return {'pending_age_overloaded', 'hot'}
end
`

const reservationCommitLua = `
local payload = string.sub(ARGV[3], 1, -2) .. ',"accepted_at_ms":' .. string.format('%.0f', now) .. '}'
if redis.call('EXISTS', KEYS[3]) == 1 then
    return redis.error_reply('order ID collision')
end
if rebalance then
    local quota = tonumber(activity[4])
    if not quota then return redis.error_reply('Redis activity quota is invalid') end
    if tonumber(activity[1]) - 1 <= rebalance_watermark(quota) then
        request_rebalance(KEYS[1], now)
    end
end
redis.call('HINCRBY', KEYS[1], 'stock', -1)
redis.call('HSET', KEYS[2], ARGV[1], ARGV[2])
redis.call('ZADD', KEYS[4], now, ARGV[2])
redis.call('ZADD', KEYS[5], now + tonumber(ARGV[4]), ARGV[2])
redis.call('MSET', KEYS[3], payload, KEYS[6], payload)
return {'accepted', ARGV[2]}
`

var claimDue = redis.NewScript(`
local t = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now, 'LIMIT', 0, 1)
if #due == 0 then
    return nil
end
redis.call('ZADD', KEYS[1], now + tonumber(ARGV[1]), due[1])
return due[1]
`)

var claimOutbox = redis.NewScript(`
local t = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now, 'LIMIT', 0, ARGV[2])
local updates = {}
for i, id in ipairs(due) do
    updates[2 * i - 1] = now + tonumber(ARGV[1])
    updates[2 * i] = id
end
if #updates > 0 then
    redis.call('ZADD', KEYS[1], unpack(updates))
end
return due
`)

var compensateReservation = redis.NewScript(redisQuotaFenceLua + `
local resolutionKey = KEYS[3]
local total = tonumber(ARGV[5])
if ARGV[5] == 'dynamic' then
    if redis.call('HGET', KEYS[1], 'quota_fence') ~= quota_epoch() then
        return 2
    end
    total = tonumber(redis.call('HGET', KEYS[1], 'quota'))
    if not total then return 2 end
end
if total then
    local stock = tonumber(redis.call('HGET', KEYS[1], 'stock'))
    if not stock or stock < 0 or stock > total then
        return 2
    end
    if stock + redis.call('HLEN', KEYS[2]) ~= total then
        return 2
    end
    for i = 5, 6 do
        local kind = redis.call('TYPE', KEYS[i]).ok
        if kind ~= 'none' and kind ~= 'zset' then
            return 2
        end
    end
end
if redis.call('EXISTS', resolutionKey) == 1 then
    return 0
end
if redis.call('EXISTS', KEYS[1]) == 0 then
    return redis.error_reply('activity is missing')
end
if redis.call('HGET', KEYS[2], ARGV[1]) ~= ARGV[2] then
    return 2
end
if ARGV[4] == '' then
    redis.call('HINCRBY', KEYS[1], 'stock', 1)
else
    local current = tonumber(redis.call('HGET', KEYS[1], 'stock'))
    if not current then
        return redis.error_reply('activity stock is invalid')
    end
    -- The MySQL snapshot can lag behind current Redis reservations.
    redis.call('HSET', KEYS[1], 'stock', math.min(current, tonumber(ARGV[4])))
end
redis.call('HDEL', KEYS[2], ARGV[1])
redis.call('DEL', KEYS[4])
redis.call('ZREM', KEYS[5], ARGV[2])
redis.call('ZREM', KEYS[6], ARGV[2])
redis.call('DEL', KEYS[7])
redis.call('SET', resolutionKey, 'compensated', 'PX', ARGV[3])
return 1
`)

var finalizeReservation = redis.NewScript(`
redis.call('DEL', KEYS[1])
redis.call('ZREM', KEYS[2], ARGV[1])
redis.call('ZREM', KEYS[3], ARGV[1])
redis.call('DEL', KEYS[4])
return 1
`)

func activityKey(id uint64) string {
	return redisShard(0).activity(id)
}

func orderKey(id string) string { return orderShard(id).prefix() + "order:" + id }

func reservationBackupKey(id string) string { return orderShard(id).prefix() + "reservation:" + id }

func (s *Service) reservation(ctx context.Context, id string) (orderEvent, []byte, error) {
	if experimentMarker(id) != 0 {
		return s.checkedReservation(ctx, id)
	}
	if orderShard(id) >= subShardStart && s.shardRedis == nil {
		return orderEvent{}, nil, errRedisSubShardUnavailable
	}
	for _, key := range []string{orderKey(id), reservationBackupKey(id)} {
		payload, err := s.redisFor(orderShard(id)).Get(ctx, key).Bytes()
		if errors.Is(err, redis.Nil) || redis.HasErrorPrefix(err, "WRONGTYPE") {
			continue
		}
		if err != nil {
			return orderEvent{}, nil, err
		}
		var event orderEvent
		if json.Unmarshal(payload, &event) == nil && event.valid(id) {
			return event, payload, nil
		}
	}
	return orderEvent{}, nil, errUnreadableReservation
}

func (s *Service) compensate(ctx context.Context, event orderEvent, stockLimit, totalStock string) error {
	shard := orderShard(event.ID)
	if shard >= subShardStart && s.shardRedis == nil {
		return errRedisSubShardUnavailable
	}
	key := shard.activity(event.VoucherID)
	result, err := compensateReservation.Run(ctx, s.redisFor(shard),
		[]string{key, key + ":buyers", shard.prefix() + "resolution:" + event.ID, orderKey(event.ID), shard.outbox(), shard.timeouts(), reservationBackupKey(event.ID)},
		strconv.FormatUint(event.UserID, 10), event.ID, resolutionMarkerTTL.Milliseconds(), stockLimit, totalStock).Int()
	if err == nil && result == 2 {
		return errReservationMismatch
	}
	return err
}

func (s *Service) finalize(ctx context.Context, id string) error {
	return s.finalizeOnShard(ctx, orderShard(id), id)
}

func (s *Service) finalizeOnShard(ctx context.Context, shard redisShard, id string) error {
	if shard >= subShardStart && s.shardRedis == nil {
		return errRedisSubShardUnavailable
	}
	return finalizeReservation.Run(ctx, s.redisFor(shard),
		[]string{shard.prefix() + "order:" + id, shard.outbox(), shard.timeouts(), shard.prefix() + "reservation:" + id}, id).Err()
}

func (s *Service) Prepare(ctx context.Context, activity Activity) error {
	activity.StartsAt = activity.StartsAt.UTC().Truncate(time.Millisecond)
	activity.EndsAt = activity.EndsAt.UTC().Truncate(time.Millisecond)
	if activity.ID == 0 || activity.TotalStock == 0 || !activity.EndsAt.After(activity.StartsAt) {
		return errors.New("positive voucher ID, positive stock, and a valid activity window are required")
	}
	activity.RemainingStock = activity.TotalStock
	if err := createActivity(ctx, s.db, s.ConfigureActivity(activity), s.ValidateRedisSubShards); err != nil {
		return fmt.Errorf("prepare MySQL activity: %w", err)
	}
	if err := s.db.WithContext(ctx).Table("seckill_activities").Take(&activity, "id = ?", activity.ID).Error; err != nil {
		return err
	}
	return s.InitializeStock(ctx, activity)
}

// InitializeStock prewarms persisted activity stock before sales open.
// An existing Redis activity keeps its current stock.
func (s *Service) InitializeStock(ctx context.Context, activity Activity) error {
	if activity.RedisSubShards > 0 {
		return s.initializeSubShards(ctx, activity)
	}
	shard := activity.RedisShard
	initialized, err := initActivity.Run(ctx, s.redisFor(shard), []string{shard.activity(activity.ID)},
		activity.TotalStock, activity.StartsAt.UnixMilli(), activity.EndsAt.UnixMilli()).Int()
	if err != nil {
		return fmt.Errorf("prepare Redis stock: %w", err)
	}
	if initialized == 0 {
		return ErrStockWindowStarted
	}
	return nil
}

func (s *Service) initializeSubShards(ctx context.Context, activity Activity) error {
	if s.shardRedis == nil {
		return errRedisSubShardUnavailable
	}
	if activity.RedisReady {
		return nil
	}
	for index := range activity.RedisSubShards {
		shard := activity.subShard(index)
		args := []any{activity.subShardQuota(index), activity.StartsAt.UnixMilli(), activity.EndsAt.UnixMilli(), "sub_shard"}
		if activity.RedisRebalance {
			args = append(args, "rebalance")
		}
		initialized, err := initActivity.Run(ctx, s.shardRedis, []string{shard.activity(activity.ID)}, args...).Int()
		if err != nil {
			return fmt.Errorf("prepare Redis sub-shard %d: %w", shard, err)
		}
		if initialized == 0 {
			return ErrStockWindowStarted
		}
	}
	update := s.db.WithContext(ctx).Table("seckill_activities").
		Where("id = ? AND NOT redis_ready AND starts_at > UTC_TIMESTAMP(3)", activity.ID).UpdateColumn("redis_ready", true)
	if update.Error != nil || update.RowsAffected == 1 {
		return update.Error
	}
	layout, err := findInventoryLayout(ctx, s.db, activity.ID)
	if err != nil {
		return err
	}
	if !layout.RedisReady {
		return ErrStockWindowStarted
	}
	return nil
}

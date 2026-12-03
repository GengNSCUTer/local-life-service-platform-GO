package seckill

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	auditConsistent = "consistent"
	auditRepairable = "repairable"
	auditManual     = "manual_review"
	auditBlocked    = "blocked"
)

var redisInventorySnapshot = redis.NewScript(redisQuotaFenceLua + `
local activity = redis.call('HMGET', KEYS[1], 'stock', 'starts_at', 'ends_at', 'quota', 'quota_fence')
local fenced = ARGV[1] == 'true' and activity[5] ~= quota_epoch()
return {activity[1], activity[2], activity[3], redis.call('HLEN', KEYS[2]), activity[4], fenced and 1 or 0}
`)

type InventoryAudit struct {
	VoucherID          uint64          `json:"voucherId"`
	CheckedAt          time.Time       `json:"checkedAt"`
	Status             string          `json:"status"`
	Detail             string          `json:"detail"`
	TotalStock         int64           `json:"totalStock"`
	MySQLRemaining     int64           `json:"mysqlRemaining"`
	ConfirmedOrders    int64           `json:"confirmedOrders"`
	MySQLClaims        int64           `json:"mysqlClaims"`
	PendingResolutions int64           `json:"pendingResolutions"`
	RedisRemaining     *int64          `json:"redisRemaining"`
	RedisBuyers        *int64          `json:"redisBuyers"`
	RedisSubShards     []SubShardAudit `json:"redisSubShards,omitempty"`
}

type SubShardAudit struct {
	Route           uint8  `json:"route"`
	Quota           int64  `json:"quota"`
	RedisRemaining  int64  `json:"redisRemaining"`
	RedisBuyers     int64  `json:"redisBuyers"`
	ConfirmedOrders int64  `json:"confirmedOrders"`
	Status          string `json:"status"`
}

type redisInventory struct {
	stock, buyers, startsAt, endsAt, quota int64
	present, valid, fenced                 bool
}

func (s *Service) readRedisInventory(ctx context.Context, voucherID uint64, shard redisShard, rebalance bool) (redisInventory, error) {
	key := shard.activity(voucherID)
	fields, err := redisInventorySnapshot.Run(ctx, s.redisFor(shard), []string{key, key + ":buyers"}, strconv.FormatBool(rebalance)).Slice()
	if redis.HasErrorPrefix(err, "WRONGTYPE") {
		return redisInventory{present: true}, nil
	}
	if err != nil {
		return redisInventory{}, err
	}
	if len(fields) != 6 {
		return redisInventory{}, errors.New("unexpected Redis inventory snapshot")
	}
	buyers, ok := fields[3].(int64)
	if !ok {
		return redisInventory{}, errors.New("unexpected Redis buyer count")
	}
	if fields[0] == nil && fields[1] == nil && fields[2] == nil {
		return redisInventory{buyers: buyers}, nil
	}
	values := [3]int64{}
	for i := range values {
		field, ok := fields[i].(string)
		if !ok {
			return redisInventory{buyers: buyers, present: true}, nil
		}
		values[i], err = strconv.ParseInt(field, 10, 64)
		if err != nil {
			return redisInventory{buyers: buyers, present: true}, nil
		}
	}
	snapshot := redisInventory{stock: values[0], buyers: buyers, startsAt: values[1], endsAt: values[2], present: true, valid: true, fenced: fields[5] == int64(1)}
	if shard >= subShardStart {
		if quota, ok := fields[4].(string); ok {
			snapshot.quota, err = strconv.ParseInt(quota, 10, 64)
			snapshot.valid = err == nil && snapshot.quota >= 0
		} else {
			snapshot.valid = false
		}
	}
	return snapshot, nil
}

// AuditInventory records the latest observation. The existing resolution worker owns stock repairs.
func (s *Service) AuditInventory(ctx context.Context, voucherID uint64) (InventoryAudit, error) {
	result := InventoryAudit{VoucherID: voucherID, CheckedAt: time.Now().UTC().Truncate(time.Microsecond)}
	activity, err := findInventoryLayout(ctx, s.db, voucherID)
	if err != nil {
		return result, err
	}
	readCache := func() ([]redisInventory, error) {
		redisCtx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
		defer cancel()
		if activity.RedisSubShards == 0 {
			snapshot, err := s.readRedisInventory(redisCtx, voucherID, activity.RedisShard, false)
			return []redisInventory{snapshot}, err
		}
		if s.shardRedis == nil {
			return nil, errRedisSubShardUnavailable
		}
		snapshots := make([]redisInventory, activity.RedisSubShards)
		for index := range activity.RedisSubShards {
			snapshot, err := s.readRedisInventory(redisCtx, voucherID, activity.subShard(index), activity.RedisRebalance)
			if err != nil {
				return nil, err
			}
			snapshots[index] = snapshot
		}
		return snapshots, nil
	}
	var transfers stockTransferProjection
	if activity.RedisRebalance {
		transfers, err = s.readStockTransferProjection(ctx, activity)
		if err != nil {
			return result, err
		}
	}
	before, beforeErr := readCache()
	var row struct {
		TotalStock, MySQLRemaining, ConfirmedOrders, MySQLClaims, PendingResolutions int64
		StartsAt, EndsAt                                                             time.Time
		BucketCount, BucketTotal, InvalidBuckets, InvalidAssignments                 int64
	}
	err = s.db.WithContext(ctx).Raw(`
		SELECT a.total_stock, COALESCE(`+BucketRemainingSQL+`, 0), a.starts_at, a.ends_at,
		       (SELECT COUNT(*) FROM seckill_orders o WHERE o.voucher_id = a.id AND o.status = 'confirmed') AS confirmed_orders,
		       (SELECT COUNT(*) FROM seckill_order_claims c WHERE c.voucher_id = a.id),
		       (SELECT COUNT(*) FROM seckill_orders o JOIN seckill_order_resolutions r ON r.order_id = o.id
		        WHERE o.voucher_id = a.id AND o.status = 'cancelled' AND NOT r.redis_synced) AS pending_resolutions,
		       (SELECT COUNT(*) FROM seckill_stock_buckets b WHERE b.voucher_id = a.id),
		       (SELECT COALESCE(SUM(b.total_stock), 0) FROM seckill_stock_buckets b WHERE b.voucher_id = a.id),
		       (SELECT COUNT(*) FROM seckill_stock_buckets b
		        LEFT JOIN (SELECT stock_bucket, COUNT(*) AS orders FROM seckill_orders
		                   WHERE voucher_id = ? AND status = 'confirmed' GROUP BY stock_bucket) assigned ON assigned.stock_bucket = b.bucket
		        WHERE b.voucher_id = a.id AND (b.bucket >= a.stock_buckets OR b.remaining_stock > b.total_stock OR
		          CAST(b.total_stock AS SIGNED) - CAST(b.remaining_stock AS SIGNED) <> COALESCE(assigned.orders, 0))),
		       (SELECT COUNT(*) FROM seckill_orders o WHERE o.voucher_id = a.id AND o.status = 'confirmed'
		        AND (o.stock_bucket IS NULL OR o.stock_bucket >= a.stock_buckets))
		FROM seckill_activities a WHERE a.id = ?
	`, voucherID, voucherID).Row().Scan(&row.TotalStock, &row.MySQLRemaining, &row.StartsAt, &row.EndsAt,
		&row.ConfirmedOrders, &row.MySQLClaims, &row.PendingResolutions, &row.BucketCount, &row.BucketTotal, &row.InvalidBuckets, &row.InvalidAssignments)
	if err != nil {
		return result, fmt.Errorf("read MySQL activity %d: %w", voucherID, err)
	}
	result.TotalStock, result.MySQLRemaining, result.ConfirmedOrders = row.TotalStock, row.MySQLRemaining, row.ConfirmedOrders
	result.MySQLClaims, result.PendingResolutions = row.MySQLClaims, row.PendingResolutions
	var confirmedByRoute map[redisShard]int64
	if activity.RedisSubShards > 0 && beforeErr == nil {
		confirmedByRoute, err = s.confirmedSubShards(ctx, voucherID)
		if err != nil {
			return result, err
		}
	}
	if activity.StockBuckets > 0 && (row.BucketCount != int64(activity.StockBuckets) || row.BucketTotal != row.TotalStock || row.InvalidBuckets != 0 || row.InvalidAssignments != 0) {
		result.Status, result.Detail = auditManual, "mysql_stock_bucket_mismatch"
	} else if beforeErr != nil {
		result.Status, result.Detail = auditBlocked, "redis_unavailable"
	} else {
		after, afterErr := readCache()
		switch {
		case afterErr != nil:
			result.Status, result.Detail = auditBlocked, "redis_unavailable"
		case !slices.Equal(before, after):
			result.Status, result.Detail = auditBlocked, "redis_changed_during_check"
		default:
			startsAt, endsAt := row.StartsAt.UnixMilli(), row.EndsAt.UnixMilli()
			if activity.RedisSubShards == 0 {
				setInventoryAudit(&result, after[0], startsAt, endsAt)
			} else if activity.RedisRebalance {
				latest, err := s.readStockTransferProjection(ctx, activity)
				if err != nil {
					return result, err
				}
				if latest != transfers || latest.active {
					result.Status, result.Detail = auditBlocked, "redis_stock_transfer_in_flight"
				} else {
					auditSubShardInventory(&result, activity, after, confirmedByRoute, startsAt, endsAt, transfers)
				}
			} else {
				auditSubShardInventory(&result, activity, after, confirmedByRoute, startsAt, endsAt, transfers)
			}
		}
	}
	if err := s.saveInventoryAudit(ctx, result); err != nil {
		return result, err
	}
	if s.metrics != nil {
		s.metrics.audits.WithLabelValues(result.Status).Inc()
	}
	return result, nil
}

func (s *Service) confirmedSubShards(ctx context.Context, voucherID uint64) (map[redisShard]int64, error) {
	var rows []struct {
		Route  string
		Orders int64
	}
	err := s.db.WithContext(ctx).Table("seckill_orders").Select("LEFT(id, 6) AS route, COUNT(*) AS orders").
		Where("voucher_id = ? AND status = ?", voucherID, statusConfirmed).Group("LEFT(id, 6)").Scan(&rows).Error
	if err != nil {
		return nil, err
	}
	counts := make(map[redisShard]int64, len(rows))
	for _, row := range rows {
		decoded := parseOrderRoute(row.Route)
		counts[decoded] += row.Orders
	}
	return counts, nil
}

func setInventoryAudit(result *InventoryAudit, snapshot redisInventory, startsAt, endsAt int64) {
	result.RedisBuyers = &snapshot.buyers
	if snapshot.valid {
		result.RedisRemaining = &snapshot.stock
	}
	result.Status, result.Detail = classifyInventory(*result, snapshot, startsAt, endsAt)
}

func auditSubShardInventory(result *InventoryAudit, activity Activity, snapshots []redisInventory, confirmed map[redisShard]int64, startsAt, endsAt int64, transfers stockTransferProjection) {
	if !activity.RedisReady {
		result.Status, result.Detail = auditBlocked, "redis_sub_shards_not_ready"
		return
	}
	aggregate := redisInventory{startsAt: startsAt, endsAt: endsAt, valid: true, present: true}
	var mismatch, fenced bool
	var routed, confirmedSample int64
	for _, count := range confirmed {
		confirmedSample += count
	}
	for index, snapshot := range snapshots {
		shard := activity.subShard(uint8(index))
		quota := int64(activity.subShardQuota(uint8(index))) + transfers.delta[index]
		part := SubShardAudit{Route: uint8(shard - shardCount), Quota: quota, RedisRemaining: snapshot.stock,
			RedisBuyers: snapshot.buyers, ConfirmedOrders: confirmed[shard], Status: auditConsistent}
		if !snapshot.present || !snapshot.valid || snapshot.quota != quota || snapshot.startsAt != startsAt ||
			snapshot.endsAt != endsAt || snapshot.stock < 0 || snapshot.stock > quota ||
			snapshot.stock+snapshot.buyers != quota || snapshot.buyers < part.ConfirmedOrders {
			part.Status = auditManual
			mismatch = true
		}
		if snapshot.fenced {
			part.Status = auditBlocked
			fenced = true
		}
		aggregate.stock += snapshot.stock
		aggregate.buyers += snapshot.buyers
		aggregate.valid = aggregate.valid && snapshot.valid
		routed += part.ConfirmedOrders
		result.RedisSubShards = append(result.RedisSubShards, part)
	}
	setInventoryAudit(result, aggregate, startsAt, endsAt)
	if fenced {
		result.Status, result.Detail = auditBlocked, "redis_quota_fenced"
	} else if confirmedSample != result.ConfirmedOrders {
		result.Status, result.Detail = auditBlocked, "redis_sub_shard_order_sample_changed"
	} else if mismatch || routed != confirmedSample {
		result.Status, result.Detail = auditManual, "redis_sub_shard_inventory_mismatch"
	}
}

func classifyInventory(audit InventoryAudit, snapshot redisInventory, startsAt, endsAt int64) (string, string) {
	switch {
	case audit.MySQLRemaining > audit.TotalStock || audit.ConfirmedOrders != audit.TotalStock-audit.MySQLRemaining:
		return auditManual, "mysql_stock_mismatch"
	case audit.MySQLClaims != audit.ConfirmedOrders:
		return auditManual, "mysql_claim_count_mismatch"
	case !snapshot.present:
		return auditManual, "redis_activity_missing"
	case !snapshot.valid || snapshot.startsAt != startsAt || snapshot.endsAt != endsAt:
		return auditManual, "redis_activity_invalid"
	case snapshot.stock < 0 || snapshot.stock > audit.TotalStock || snapshot.buyers != audit.TotalStock-snapshot.stock:
		return auditManual, "redis_stock_buyer_mismatch"
	case snapshot.buyers < audit.ConfirmedOrders:
		return auditManual, "redis_confirmed_buyers_missing"
	case audit.PendingResolutions > 0:
		return auditRepairable, "cancellation_resolutions_pending"
	default:
		return auditConsistent, "stock_counts_match"
	}
}

func (s *Service) saveInventoryAudit(ctx context.Context, audit InventoryAudit) error {
	// Compare timestamps before replacing fields so a slower replica cannot overwrite a newer sample.
	return s.db.WithContext(ctx).Exec(`
		INSERT INTO seckill_inventory_audits
		    (voucher_id, checked_at, status, detail, total_stock, mysql_remaining,
		     confirmed_orders, mysql_claims, pending_resolutions, redis_remaining, redis_buyers)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) AS sample
		ON DUPLICATE KEY UPDATE
		    status = IF(sample.checked_at >= seckill_inventory_audits.checked_at, sample.status, seckill_inventory_audits.status),
		    detail = IF(sample.checked_at >= seckill_inventory_audits.checked_at, sample.detail, seckill_inventory_audits.detail),
		    total_stock = IF(sample.checked_at >= seckill_inventory_audits.checked_at, sample.total_stock, seckill_inventory_audits.total_stock),
		    mysql_remaining = IF(sample.checked_at >= seckill_inventory_audits.checked_at, sample.mysql_remaining, seckill_inventory_audits.mysql_remaining),
		    confirmed_orders = IF(sample.checked_at >= seckill_inventory_audits.checked_at, sample.confirmed_orders, seckill_inventory_audits.confirmed_orders),
		    mysql_claims = IF(sample.checked_at >= seckill_inventory_audits.checked_at, sample.mysql_claims, seckill_inventory_audits.mysql_claims),
		    pending_resolutions = IF(sample.checked_at >= seckill_inventory_audits.checked_at, sample.pending_resolutions, seckill_inventory_audits.pending_resolutions),
		    redis_remaining = IF(sample.checked_at >= seckill_inventory_audits.checked_at, sample.redis_remaining, seckill_inventory_audits.redis_remaining),
		    redis_buyers = IF(sample.checked_at >= seckill_inventory_audits.checked_at, sample.redis_buyers, seckill_inventory_audits.redis_buyers),
		    checked_at = GREATEST(sample.checked_at, seckill_inventory_audits.checked_at)
	`, audit.VoucherID, audit.CheckedAt, audit.Status, audit.Detail, audit.TotalStock, audit.MySQLRemaining,
		audit.ConfirmedOrders, audit.MySQLClaims, audit.PendingResolutions, audit.RedisRemaining, audit.RedisBuyers).Error
}

func (s *Service) auditBatch(ctx context.Context, cursor uint64) (uint64, error) {
	const batchSize = 20
	var ids []uint64
	err := s.db.WithContext(ctx).Table("seckill_activities").Where("id > ?", cursor).Order("id").Limit(batchSize).Pluck("id", &ids).Error
	if err != nil {
		return cursor, err
	}
	var firstErr error
	for _, id := range ids {
		if ctx.Err() != nil {
			return cursor, ctx.Err()
		}
		remainingBudget := time.Second
		if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) < remainingBudget {
			return cursor, firstErr
		}
		operation, cancel := context.WithTimeout(ctx, remainingBudget)
		audit, err := s.AuditInventory(operation, id)
		cancel()
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			if firstErr == nil {
				firstErr = err
			}
			s.logger.Warn("inventory check failed", "voucher_id", id, "error", err)
		}
		if audit.Status == auditManual {
			s.logger.Warn("inventory check requires manual review", "voucher_id", id, "detail", audit.Detail)
		}
		cursor = id
	}
	if len(ids) < batchSize {
		cursor = 0
	}
	return cursor, firstErr
}

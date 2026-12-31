package seckill

import (
	"context"
	"errors"
	"time"

	"gorm.io/gorm"
)

// BucketRemainingSQL takes the stock balance from the authoritative layout.
// The outer query must alias seckill_activities as a.
const BucketRemainingSQL = `CASE WHEN a.stock_buckets = 0 THEN a.remaining_stock ELSE
    (SELECT SUM(b.remaining_stock) FROM seckill_stock_buckets b WHERE b.voucher_id = a.id) END`

type stockBucket struct {
	VoucherID      uint64
	Bucket         uint8
	TotalStock     uint32
	RemainingStock uint32
}

var ErrRedisSubShards = errors.New("Redis sub-shards require 4 or 8 shards, enough stock, and an enabled Redis Cluster")

func (s *Service) ValidateRedisSubShards(activity Activity) error {
	count := activity.RedisSubShards
	if count != 0 && ((count != 4 && count != 8) || activity.TotalStock < uint32(count) || !s.layout.SubShardsEnabled || s.shardRedis == nil) {
		return ErrRedisSubShards
	}
	return nil
}

func (s *Service) ConfigureActivity(activity Activity) Activity {
	if s.layout.Sharded && activity.RedisSubShards == 0 {
		activity.RedisShard = activityShard(activity.ID)
	}
	activity.RedisRebalance = activity.RedisSubShards > 0 && s.layout.RedisRebalance
	if s.layout.StockBuckets > 1 && activity.TotalStock > 1 {
		activity.StockBuckets = uint8(min(int(activity.TotalStock), s.layout.StockBuckets, 32))
	}
	return activity
}

// InsertActivity creates the activity and its buckets inside the caller's transaction.
func InsertActivity(tx *gorm.DB, activity Activity) error {
	if err := tx.Table("seckill_activities").Create(&activity).Error; err != nil || activity.StockBuckets == 0 {
		return err
	}
	count := uint32(activity.StockBuckets)
	buckets := make([]stockBucket, activity.StockBuckets)
	for i := range buckets {
		stock := activity.TotalStock / count
		if uint32(i) < activity.TotalStock%count {
			stock++
		}
		buckets[i] = stockBucket{VoucherID: activity.ID, Bucket: uint8(i), TotalStock: stock, RemainingStock: stock}
	}
	return tx.Table("seckill_stock_buckets").Create(&buckets).Error
}

func findInventoryLayout(ctx context.Context, db *gorm.DB, voucherID uint64) (Activity, error) {
	var activity Activity
	err := db.WithContext(ctx).Table("seckill_activities").Select("id, total_stock, redis_shard, stock_buckets, redis_sub_shards, redis_ready, redis_rebalance").Take(&activity, "id = ?", voucherID).Error
	return activity, err
}

func (s *Service) cachedLayout(voucherID uint64) (Activity, bool) {
	entry := s.inventoryLayouts[voucherID%uint64(len(s.inventoryLayouts))].Load()
	if entry != nil && entry.ID == voucherID {
		return *entry, true
	}
	return Activity{}, false
}

// Activity creation persists the layout before publishing Redis stock. Cache only
// immutable layouts, including V3 layouts whose readiness has been recorded.
func (s *Service) orderInventoryLayout(ctx context.Context, voucherID uint64) (Activity, error) {
	if activity, ok := s.cachedLayout(voucherID); ok {
		s.metrics.observeStep(time.Now(), "mysql_layout_lookup", "cached")
		return activity, nil
	}
	started := time.Now()
	var activity Activity
	var err error
	if s.growthEnabled {
		// Pilot membership is immutable from activity creation. Load it only
		// on a layout cache miss, in the same statement as stock routing.
		var row struct {
			Activity
			ShopID uint64
		}
		err = s.db.WithContext(ctx).Table("seckill_activities a").
			Select("a.id,a.total_stock,a.redis_shard,a.stock_buckets,a.redis_sub_shards,a.redis_ready,a.redis_rebalance,r.shop_id").
			Joins("LEFT JOIN voucher_redemption_rules r ON r.voucher_id=a.id").Take(&row, "a.id=?", voucherID).Error
		activity = row.Activity
		activity.growthShopID = row.ShopID
	} else {
		activity, err = findInventoryLayout(ctx, s.db, voucherID)
	}
	s.metrics.observeStep(started, "mysql_layout_lookup", operationOutcome(err))
	if err == nil && (activity.RedisSubShards == 0 || activity.RedisReady) {
		s.inventoryLayouts[voucherID%uint64(len(s.inventoryLayouts))].Store(&activity)
	}
	return activity, err
}

func (s *Service) insertOrder(tx *gorm.DB, order *Order) error {
	started := time.Now()
	order.PaymentDueAt = s.paymentDeadline(started)
	err := tx.Table("seckill_orders").Create(order).Error
	s.metrics.observeStep(started, "mysql_order_insert", operationOutcome(err))
	return err
}

func (s *Service) insertOrderClaim(tx *gorm.DB, order Order) error {
	claim := orderClaim{VoucherID: order.VoucherID, UserID: order.UserID, OrderID: order.ID, CreatedAt: order.CreatedAt}
	started := time.Now()
	err := tx.Table("seckill_order_claims").Create(&claim).Error
	s.metrics.observeStep(started, "mysql_claim_insert", operationOutcome(err))
	return err
}

func stockUpdateOutcome(update *gorm.DB) string {
	if update.Error == nil && update.RowsAffected == 0 {
		return "empty"
	}
	return operationOutcome(update.Error)
}

// Mix both low and high bits so patterned user IDs do not all pick the same
// bucket. The order stores the actual bucket, including after a fallback.
func stockBucketHash(userID uint64) uint64 {
	hash := userID + 0x9e3779b97f4a7c15
	hash = (hash ^ (hash >> 30)) * 0xbf58476d1ce4e5b9
	hash = (hash ^ (hash >> 27)) * 0x94d049bb133111eb
	return hash ^ (hash >> 31)
}

// Each consecutive block of count user IDs visits every bucket once. Mixing
// the block number also disperses IDs that share the same remainder.
func (s *Service) preferredStockBucket(userID uint64, count uint8) uint8 {
	divisor := uint64(count)
	if !s.layout.StockBucketSpread {
		return uint8(userID % divisor)
	}
	rotation := stockBucketHash(userID/divisor) % divisor
	return uint8((userID%divisor + rotation) % divisor)
}

type stockBucketRange struct {
	first, end uint8
}

// Visit the same buckets as the circular fallback, in primary key order
// within each range. The query also excludes preferred when spread puts it
// inside a range.
func (s *Service) stockFallbackRanges(userID uint64, preferred, count uint8) [2]stockBucketRange {
	start := preferred
	if s.layout.StockBucketSpread {
		start = uint8((stockBucketHash(userID) >> 32) % uint64(count))
	}
	ranges := [2]stockBucketRange{{start, count}, {0, start}}
	if start == preferred {
		ranges[0].first++
	}
	return ranges
}

func (s *Service) lockFallbackBucket(tx *gorm.DB, order Order, preferred, count uint8) (uint8, error) {
	// READ COMMITTED releases nonmatching rows. Wait for the first candidate
	// so concurrent confirmations cannot hide the last available unit.
	for _, r := range s.stockFallbackRanges(order.UserID, preferred, count) {
		if r.first == r.end {
			continue
		}
		var bucket uint8
		started := time.Now()
		result := tx.Raw(`SELECT bucket FROM seckill_stock_buckets FORCE INDEX (PRIMARY)
			WHERE voucher_id = ? AND bucket >= ? AND bucket < ? AND bucket <> ? AND remaining_stock > 0
			ORDER BY bucket LIMIT 1 FOR UPDATE`, order.VoucherID, r.first, r.end, preferred).Scan(&bucket)
		s.metrics.observeStep(started, "mysql_bucket_lookup", stockUpdateOutcome(result))
		if result.Error != nil {
			return 0, result.Error
		}
		if result.RowsAffected == 1 {
			return bucket, nil
		}
	}
	return 0, errInventoryMismatch
}

func (s *Service) decrementStockBucket(tx *gorm.DB, voucherID uint64, bucket uint8) (bool, error) {
	started := time.Now()
	update := tx.Table("seckill_stock_buckets").Where("voucher_id = ? AND bucket = ? AND remaining_stock > 0", voucherID, bucket).
		UpdateColumn("remaining_stock", gorm.Expr("remaining_stock - 1"))
	s.metrics.observeStep(started, "mysql_stock_update", stockUpdateOutcome(update))
	return update.RowsAffected == 1, update.Error
}

func (s *Service) persistBucketOrder(tx *gorm.DB, order Order, count uint8) error {
	// Take the order and buyer locks before the inventory lock. Cancellation takes
	// the same order lock, and confirms across buckets share no exclusive activity lock.
	preferred := s.preferredStockBucket(order.UserID, count)
	order.StockBucket = &preferred
	if err := s.insertOrder(tx, &order); err != nil {
		return err
	}
	if err := s.insertOrderClaim(tx, order); err != nil {
		return err
	}
	decremented, err := s.decrementStockBucket(tx, order.VoucherID, preferred)
	if err != nil || decremented {
		return err
	}
	bucket, err := s.lockFallbackBucket(tx, order, preferred, count)
	if err != nil {
		return err
	}
	decremented, err = s.decrementStockBucket(tx, order.VoucherID, bucket)
	if err != nil {
		return err
	}
	if !decremented {
		return errInventoryMismatch
	}
	started := time.Now()
	err = tx.Table("seckill_orders").Where("id = ?", order.ID).UpdateColumn("stock_bucket", bucket).Error
	s.metrics.observeStep(started, "mysql_bucket_record", operationOutcome(err))
	return err
}

func restoreOrderStock(tx *gorm.DB, order Order) error {
	stock := tx.Table("seckill_activities").Where("id = ?", order.VoucherID)
	if order.StockBucket != nil {
		stock = tx.Table("seckill_stock_buckets").Where("voucher_id = ? AND bucket = ?", order.VoucherID, *order.StockBucket)
	}
	update := stock.Where("remaining_stock < total_stock").UpdateColumn("remaining_stock", gorm.Expr("remaining_stock + 1"))
	if update.Error != nil {
		return update.Error
	}
	if update.RowsAffected != 1 {
		return errors.New("confirmed order stock cannot be restored")
	}
	return nil
}

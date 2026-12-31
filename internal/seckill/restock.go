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
)

var (
	ErrRestockInvalid  = errors.New("invalid restock request")
	ErrRestockDisabled = errors.New("restock is disabled")
	ErrRestockNotFound = errors.New("restock not found")
	ErrRestockConflict = errors.New("restock unavailable")
	ErrRestockExpired  = errors.New("restock expired")
)

type RestockSubscription struct {
	VoucherID uint64 `json:"voucherId"`
	Active    bool   `json:"active"`
	Version   uint64 `json:"version"`
}

func (s *Service) EnableRestock(ctx context.Context) error {
	if !s.redemptionEnabled {
		return errors.New("TRADE_RESTOCK_ENABLED requires TRADE_REDEMPTION_ENABLED")
	}
	for _, query := range []string{
		"SELECT restock_cutoff FROM seckill_order_resolutions LIMIT 0",
		"SELECT voucher_id,user_id,active,version,queue_seq,last_sent_at FROM restock_subscriptions LIMIT 0",
		"SELECT id,order_id,voucher_id,cutoff_seq,cursor_seq,created_at,next_attempt_at,status FROM restock_events LIMIT 0",
		"SELECT id,event_id,voucher_id,user_id,subscription_version,sent_at,clicked_at,sold_out_at_click FROM restock_alerts LIMIT 0",
	} {
		rows, err := s.db.WithContext(ctx).Raw(query).Rows()
		if err != nil {
			return fmt.Errorf("TRADE_RESTOCK_ENABLED requires Trade migration 033: %w", err)
		}
		if err := rows.Close(); err != nil {
			return err
		}
	}
	s.restockEnabled = true
	return nil
}

type restockSale struct {
	Activity
	ValidUntil time.Time
}

func loadRestockSale(tx *gorm.DB, voucherID uint64) (restockSale, error) {
	var sale restockSale
	err := tx.Table("seckill_activities a").Select("a.id,a.redis_shard,a.starts_at,a.ends_at,a.total_stock,r.valid_until").
		Joins("JOIN voucher_redemption_rules r ON r.voucher_id=a.id").
		Take(&sale, "a.id=? AND a.redis_shard=? AND a.redis_sub_shards=0", voucherID, activityShard(voucherID)).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return sale, ErrRestockNotFound
	}
	return sale, err
}

// Hold the same mutable controls as Submit through the decision. Do not
// lock activity or rule rows here: cancellation can own the activity while
// waiting for a subscriber's queue lock. Reads and opt-outs remain available
// through loadRestockSale even after the merchant closes the sale.
func activeRestockSale(tx *gorm.DB, voucherID uint64) (restockSale, bool, error) {
	var sale restockSale
	read := tx.Raw(`SELECT a.id,a.redis_shard,a.starts_at,a.ends_at,a.total_stock,r.valid_until
		`+activeRedemptionSaleSQL+`
		WHERE r.voucher_id=? AND a.redis_shard=? AND a.redis_sub_shards=0
		FOR SHARE OF m,v,t`, voucherID, activityShard(voucherID)).Scan(&sale)
	return sale, read.RowsAffected == 1, read.Error
}

func (sale restockSale) checkWindow(now time.Time) error {
	if !now.Before(sale.EndsAt) || !now.Before(sale.ValidUntil) {
		return ErrRestockExpired
	}
	if now.Before(sale.StartsAt) {
		return ErrRestockConflict
	}
	return nil
}

// Sample the same clock, stock and buyer map used by reserveStock atomically.
// Missing or inconsistent stock must never be counted as a sell-out.
var readRestockStock = redis.NewScript(`
local v = redis.call('HMGET', KEYS[1], 'stock', 'starts_at', 'ends_at')
local stock = tonumber(v[1])
if not stock or stock < 0 or stock + redis.call('HLEN', KEYS[2]) ~= tonumber(ARGV[1])
    or v[2] ~= ARGV[2] or v[3] ~= ARGV[3] then
    return redis.error_reply('inconsistent restock inventory')
end
local t = redis.call('TIME')
local result = {v[1], string.format('%.0f', t[1] * 1000 + math.floor(t[2] / 1000))}
for i=4,#ARGV do
    result[#result+1] = tostring(redis.call('HEXISTS', KEYS[2], ARGV[i]))
end
return result
`)

type restockSnapshot struct {
	stock  uint64
	now    time.Time
	buyers []string
}

func (s *Service) restockStock(ctx context.Context, sale restockSale, users []uint64) (restockSnapshot, error) {
	var snap restockSnapshot
	key := sale.RedisShard.activity(sale.ID)
	args := []any{sale.TotalStock, sale.StartsAt.UnixMilli(), sale.EndsAt.UnixMilli()}
	for _, userID := range users {
		args = append(args, userID)
	}
	read, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	values, err := readRestockStock.Run(read, s.redisFor(sale.RedisShard), []string{key, key + ":buyers"}, args...).StringSlice()
	if err != nil {
		return snap, err
	}
	if len(values) != len(users)+2 {
		return snap, errors.New("unexpected restock stock response")
	}
	snap.stock, err = strconv.ParseUint(values[0], 10, 32)
	if err != nil {
		return snap, err
	}
	ms, err := strconv.ParseInt(values[1], 10, 64)
	if err != nil {
		return snap, err
	}
	snap.now, snap.buyers = time.UnixMilli(ms).UTC(), values[2:]
	return snap, nil
}

// Serialize queue assignment and the cancellation cutoff on the immutable
// rule row. Keep the activity read non-locking: cancellation may already own
// the activity lock. READ COMMITTED sees the last queue writer after waiting.
func lockRestockQueue(tx *gorm.DB, voucherID uint64) error {
	err := tx.Raw("SELECT voucher_id FROM voucher_redemption_rules WHERE voucher_id=? FOR UPDATE", voucherID).Row().Scan(&voucherID)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrRestockNotFound
	}
	return err
}

func restockTail(tx *gorm.DB, voucherID uint64) (uint64, error) {
	var seq uint64
	err := tx.Raw("SELECT COALESCE(MAX(queue_seq),0) FROM restock_subscriptions WHERE voucher_id=?", voucherID).Row().Scan(&seq)
	return seq, err
}

func restockSubscription(tx *gorm.DB, userID, voucherID uint64) (RestockSubscription, error) {
	state := RestockSubscription{VoucherID: voucherID}
	err := tx.Table("restock_subscriptions").Select("active,version").Where("voucher_id=? AND user_id=?", voucherID, userID).Find(&state).Error
	return state, err
}

func (s *Service) GetRestockSubscription(ctx context.Context, userID, voucherID uint64) (RestockSubscription, error) {
	if !s.restockEnabled {
		return RestockSubscription{}, ErrRestockDisabled
	}
	if userID == 0 || voucherID == 0 {
		return RestockSubscription{}, ErrRestockInvalid
	}
	tx := s.db.WithContext(ctx)
	if _, err := loadRestockSale(tx, voucherID); err != nil {
		return RestockSubscription{}, err
	}
	return restockSubscription(tx, userID, voucherID)
}

func (s *Service) SubscribeRestock(ctx context.Context, userID, voucherID uint64) (RestockSubscription, error) {
	return s.setRestockSubscription(ctx, userID, voucherID, true)
}

func (s *Service) UnsubscribeRestock(ctx context.Context, userID, voucherID uint64) (RestockSubscription, error) {
	return s.setRestockSubscription(ctx, userID, voucherID, false)
}

func (s *Service) setRestockSubscription(ctx context.Context, userID, voucherID uint64, active bool) (RestockSubscription, error) {
	var state RestockSubscription
	if !s.restockEnabled {
		return state, ErrRestockDisabled
	}
	if userID == 0 || voucherID == 0 {
		return state, ErrRestockInvalid
	}
	err := s.redemptionTransaction(ctx, func(tx *gorm.DB) error {
		if err := lockRestockQueue(tx, voucherID); err != nil {
			return err
		}
		if _, err := loadRestockSale(tx, voucherID); err != nil {
			return err
		}
		var err error
		state, err = restockSubscription(tx, userID, voucherID)
		if err != nil || state.Active == active {
			return err
		}
		state.Active = active
		if !active {
			return tx.Exec("UPDATE restock_subscriptions SET active=FALSE WHERE voucher_id=? AND user_id=?", voucherID, userID).Error
		}
		if !s.redemptionSalesEnabled {
			return ErrRestockConflict
		}
		sale, eligible, err := activeRestockSale(tx, voucherID)
		if err != nil {
			return err
		}
		if !eligible {
			return ErrRestockConflict
		}
		if err := sale.checkWindow(time.Now()); err != nil {
			return err
		}
		snap, err := s.restockStock(ctx, sale, []uint64{userID})
		if err != nil {
			return err
		}
		if err := sale.checkWindow(snap.now); err != nil {
			return err
		}
		if snap.stock != 0 || snap.buyers[0] != "0" {
			return ErrRestockConflict
		}
		tail, err := restockTail(tx, voucherID)
		if err != nil {
			return err
		}
		state.Version++
		if state.Version == 1 {
			return tx.Exec("INSERT INTO restock_subscriptions (voucher_id,user_id,version,queue_seq) VALUES (?,?,1,?)", voucherID, userID, tail+1).Error
		}
		return tx.Exec("UPDATE restock_subscriptions SET active=TRUE,version=?,queue_seq=? WHERE voucher_id=? AND user_id=?", state.Version, tail+1, voucherID, userID).Error
	})
	if err != nil {
		return RestockSubscription{}, err
	}
	return state, nil
}

func eligibleRestockReturn(activity Activity, before Order, reason string) bool {
	return before.Status == statusConfirmed && (reason == reasonUserCancelled || reason == reasonPaymentTimeout) &&
		activity.RedisSubShards == 0 && activity.RedisShard == activityShard(before.VoucherID) && orderShard(before.ID) == activity.RedisShard
}

// Capture eligibility in the stock-return transaction. After Redis succeeds
// another buyer can sell out the voucher and subscribers can requeue before
// the first successful SQL acknowledgement, including on a worker retry.
func freezeRestockCutoff(tx *gorm.DB, before Order) error {
	err := lockRestockQueue(tx, before.VoucherID)
	if errors.Is(err, ErrRestockNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	cutoff, err := restockTail(tx, before.VoucherID)
	if err != nil {
		return err
	}
	return tx.Exec("UPDATE seckill_order_resolutions SET restock_cutoff=? WHERE order_id=?", cutoff, before.ID).Error
}

package seckill

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/growth"
	"github.com/redis/go-redis/v9"
	"gorm.io/gorm"
)

var ErrExperimentDisabled = errors.New("growth experiments disabled")

// EnableExperiment is startup-only for split Trade, after EnableGrowth.
func (s *Service) EnableExperiment(ctx context.Context) error {
	if !s.growthEnabled {
		return errors.New("TRADE_EXPERIMENT_ENABLED requires TRADE_GROWTH_ENABLED")
	}
	for _, query := range []string{
		"SELECT original_cents,payable_cents FROM seckill_orders LIMIT 0",
		"SELECT id,shop_id,voucher_id,rule_version,actor_id,owner_version,request_hash,content_hash,published_at,starts_at,claim_until,observe_until,reserved_count,reserved_cents FROM growth_experiments LIMIT 0",
		"SELECT experiment_id,rule_version,segment,time_zone,treatment_pct,historical_variance,minimum_difference,min_per_arm,original_cents,discount_cents,quota_count,budget_cents FROM growth_rules LIMIT 0",
		"SELECT experiment_id,user_id,rule_version,arm,last_redeemed_at FROM growth_assignments LIMIT 0",
		"SELECT offer_id,experiment_id,user_id,rule_version,discount_cents,claimed_at FROM growth_offers LIMIT 0",
		"SELECT order_id,offer_id,bound_at FROM growth_order_bindings LIMIT 0",
		"SELECT experiment_id,rule_version,shop_id,voucher_id,covered_from,covered_until,affected,evidence_hash,sealed_at FROM growth_inventory_coverage LIMIT 0",
	} {
		rows, err := s.db.WithContext(ctx).Raw(query).Rows()
		if err != nil {
			return fmt.Errorf("TRADE_EXPERIMENT_ENABLED requires Trade migration 035: %w", err)
		}
		if err := rows.Close(); err != nil {
			return err
		}
	}
	s.experimentEnabled = true
	return nil
}

func (s *Service) ClaimOffer(ctx context.Context, buyerID uint64, req growth.ClaimRequest) (growth.Offer, error) {
	if !s.experimentEnabled {
		return growth.Offer{}, ErrExperimentDisabled
	}
	if !s.redemptionSalesEnabled {
		return growth.Offer{}, ErrRedemptionDisabled
	}
	return growth.Claim(ctx, s.db, buyerID, req)
}

type offerRef struct {
	id      string
	version uint64
}

func (s *Service) SubmitWithOffer(ctx context.Context, voucherID, userID uint64, offerID string, ruleVersion uint64) Submission {
	if voucherID == 0 || userID == 0 || !growth.ValidOffer(offerID, ruleVersion) {
		return Submission{Outcome: "offer_invalid"}
	}
	if !s.experimentEnabled {
		return Submission{Outcome: "experiment_disabled"}
	}
	return s.submitRedemption(ctx, voucherID, userID, offerRef{offerID, ruleVersion})
}

func (ref offerRef) deadline(tx *gorm.DB, voucherID, userID uint64, until time.Time) (time.Time, error) {
	if ref.id == "" {
		return until, nil
	}
	expires, err := growth.CheckOfferTx(tx, voucherID, userID, ref.id, ref.version)
	if expires.Before(until) {
		until = expires
	}
	return until, err
}

// The first character of the 26-byte random suffix is outside the legacy
// Base32 alphabet. It survives a stripped event or a disabled worker without
// changing the Redis shard prefix or the size of the database key.
const (
	plainMarker byte = '8'
	offerMarker byte = '9'
)

func experimentMarker(id string) byte {
	if len(id) == 26 || len(id) == 32 {
		if mark := id[len(id)-26]; mark == plainMarker || mark == offerMarker {
			return mark
		}
	}
	return 0
}

func markExperimentID(id string, discounted bool) string {
	mark := plainMarker
	if discounted {
		mark = offerMarker
	}
	n := len(id) - 26
	return id[:n] + string(mark) + id[n+1:]
}

func (e orderEvent) validPrice() bool {
	if experimentMarker(e.ID) == offerMarker {
		return e.Version == 2 && growth.ValidOffer(e.OfferID, e.RuleVersion)
	}
	return e.Version == 1 && e.OfferID == "" && e.RuleVersion == 0
}

var errUnsafeReservation = errors.New("cannot authenticate reservation identity")

// The Lua write produces two identical copies. Allow a missing copy, but a
// disagreement is ambiguous. Require the live buyer mapping as independent
// evidence of both identities, including on the timeout and query paths.
func (s *Service) checkedReservation(ctx context.Context, id string) (orderEvent, []byte, error) {
	shard := orderShard(id)
	if shard >= subShardStart && s.shardRedis == nil {
		return orderEvent{}, nil, errRedisSubShardUnavailable
	}
	if s.redis == nil && (shard == 0 || s.shardRedis == nil) {
		return orderEvent{}, nil, errUnreadableReservation
	}
	client := s.redisFor(shard)
	values, err := client.MGet(ctx, orderKey(id), reservationBackupKey(id)).Result()
	if err != nil {
		return orderEvent{}, nil, err
	}
	var payload string
	for _, value := range values {
		if value == nil {
			continue
		}
		raw, _ := value.(string)
		if raw == "" || (payload != "" && payload != raw) {
			return orderEvent{}, nil, errUnreadableReservation
		}
		payload = raw
	}
	var e orderEvent
	if json.Unmarshal([]byte(payload), &e) != nil || !e.valid(id) {
		return orderEvent{}, nil, errUnreadableReservation
	}
	mapped, err := client.HGet(ctx, shard.activity(e.VoucherID)+":buyers", strconv.FormatUint(e.UserID, 10)).Result()
	if errors.Is(err, redis.Nil) || (err == nil && mapped != id) {
		return orderEvent{}, nil, errUnreadableReservation
	}
	if err != nil {
		return orderEvent{}, nil, err
	}
	return e, []byte(payload), nil
}

// Marked orders must authenticate before any activity lookup. A genuine
// plain reservation from before enablement carries no marker, so only
// after identifying an experiment pilot do we check Redis for that case.
func (s *Service) confirmationActivity(ctx context.Context, e *orderEvent) (Activity, error) {
	marked := experimentMarker(e.ID) != 0
	if marked {
		if err := s.verifyPriceEvent(ctx, e); err != nil {
			return Activity{}, err
		}
	} else if !e.validPrice() {
		return Activity{}, errUnsafeReservation
	}
	a, err := s.orderInventoryLayout(ctx, e.VoucherID)
	if err != nil {
		return Activity{}, err
	}
	if marked && a.growthShopID == 0 {
		return Activity{}, errOrderConflict
	}
	if !marked && s.experimentEnabled && a.growthShopID != 0 {
		if err := s.verifyPriceEvent(ctx, e); err != nil {
			return Activity{}, err
		}
	}
	return a, nil
}

// Wrong identities never authorize a cancellation. Only an authenticated
// reservation with an invalid price choice goes through stock compensation.
func (s *Service) verifyPriceEvent(ctx context.Context, e *orderEvent) error {
	original, _, err := s.checkedReservation(ctx, e.ID)
	if errors.Is(err, errUnreadableReservation) {
		return errUnsafeReservation
	}
	if err != nil {
		return err
	}
	if original.UserID != e.UserID || original.VoucherID != e.VoucherID || !original.CreatedAt.Equal(e.CreatedAt) {
		return errUnsafeReservation
	}
	if !s.experimentEnabled || original.Version != e.Version || original.OfferID != e.OfferID || original.RuleVersion != e.RuleVersion {
		return errOrderConflict
	}
	return nil
}

func (s *Service) bindPrice(tx *gorm.DB, e orderEvent) error {
	if !e.validPrice() {
		return errOrderConflict
	}
	err := growth.BindOfferTx(tx, e.ID, e.VoucherID, e.UserID, e.OfferID, e.RuleVersion)
	if errors.Is(err, growth.ErrIneligible) || errors.Is(err, growth.ErrConflict) {
		return errOrderConflict
	}
	return err
}

// Committed snapshots and bindings stay authoritative after expiry, refund
// or a feature rollback. Only reservations cancelled before confirmation can
// legitimately lack both prices. Never consult the current catalog price.
func storedChoice(db *gorm.DB, o Order) (offerRef, error) {
	mark := experimentMarker(o.ID)
	var ref offerRef
	if mark == 0 {
		return ref, nil
	}
	unconfirmed := o.Status == statusCancelled && o.OriginalCents == nil && o.PayableCents == nil
	if !unconfirmed && (o.OriginalCents == nil || o.PayableCents == nil || *o.PayableCents == 0) {
		return ref, errUnsafeReservation
	}
	if mark == plainMarker || unconfirmed {
		var bound bool
		if err := db.Raw("SELECT EXISTS(SELECT 1 FROM growth_order_bindings WHERE order_id=?)", o.ID).Row().Scan(&bound); err != nil {
			return ref, err
		}
		if bound || (!unconfirmed && *o.OriginalCents != *o.PayableCents) {
			return ref, errUnsafeReservation
		}
		return ref, nil
	}
	if *o.OriginalCents <= growth.DiscountCents || *o.OriginalCents-growth.DiscountCents != *o.PayableCents {
		return ref, errUnsafeReservation
	}
	err := db.Raw(`SELECT b.offer_id,g.rule_version
		FROM growth_order_bindings b JOIN growth_offers g ON g.offer_id=b.offer_id
		JOIN growth_experiments x ON x.id=g.experiment_id AND x.rule_version=g.rule_version
		JOIN growth_rules r ON r.experiment_id=x.id AND r.rule_version=x.rule_version
		WHERE b.order_id=? AND g.user_id=? AND x.voucher_id=?
			AND g.discount_cents=500 AND r.original_cents=?`, o.ID, o.UserID, o.VoucherID, *o.OriginalCents).Row().Scan(&ref.id, &ref.version)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && !growth.ValidOffer(ref.id, ref.version)) {
		return offerRef{}, errUnsafeReservation
	}
	return ref, err
}

func (s *Service) matchFinalOrder(ctx context.Context, stored Order, e orderEvent) error {
	if stored.VoucherID != e.VoucherID || stored.UserID != e.UserID || (stored.Status != statusConfirmed && stored.Status != statusCancelled) {
		if experimentMarker(e.ID) != 0 {
			return errUnsafeReservation
		}
		return errOrderConflict
	}
	if !e.validPrice() {
		return errOrderConflict
	}
	if experimentMarker(e.ID) == 0 {
		return nil
	}
	if stored.Status == statusCancelled && stored.OriginalCents == nil && stored.PayableCents == nil {
		// A cancelled reservation has no committed price. Let the DLQ
		// complete any outstanding stock compensation before Redis cleanup.
		return errOrderConflict
	}
	ref, err := storedChoice(s.db.WithContext(ctx), stored)
	if err != nil {
		return err
	}
	if ref.id != e.OfferID || ref.version != e.RuleVersion {
		return errOrderConflict
	}
	return nil
}

// DLQ and cancellation payloads omit the offer. Recover the authoritative
// buyer and voucher before looking up inventory, even on a disabled worker.
func (s *Service) checkCancellationIdentity(ctx context.Context, e orderEvent) error {
	o, err := loadOrder(ctx, s.db, e.ID)
	if errors.Is(err, ErrOrderNotFound) {
		pending, _, readErr := s.reservation(ctx, e.ID)
		if readErr == nil {
			if e.UserID != pending.UserID || e.VoucherID != pending.VoucherID {
				return errUnsafeReservation
			}
			return nil
		}
		if !errors.Is(readErr, errUnreadableReservation) {
			return readErr
		}
		o, err = loadOrder(ctx, s.db, e.ID)
	}
	if err != nil {
		return err
	}
	if o.UserID != e.UserID || o.VoucherID != e.VoucherID {
		return errUnsafeReservation
	}
	return nil
}

// Never return an order number from a different price choice. SQL may
// already have committed and removed the Redis payload during this lookup.
func (s *Service) matchSubmission(ctx context.Context, result Submission, voucherID, userID uint64, ref offerRef) Submission {
	if result.Outcome != "duplicate" {
		return result
	}
	mark := experimentMarker(result.OrderID)
	conflict := Submission{Outcome: "offer_conflict"}
	if (mark == offerMarker) != (ref.id != "") {
		return conflict
	}
	if mark == 0 {
		return result
	}
	o, err := loadOrder(ctx, s.db, result.OrderID)
	if errors.Is(err, ErrOrderNotFound) {
		e, _, readErr := s.reservation(ctx, result.OrderID)
		if readErr == nil {
			if e.UserID == userID && e.VoucherID == voucherID && e.OfferID == ref.id && e.RuleVersion == ref.version {
				return result
			}
			return conflict
		}
		o, err = loadOrder(ctx, s.db, result.OrderID)
	}
	if err == nil {
		if o.UserID != userID || o.VoucherID != voucherID || o.Status != statusConfirmed {
			return conflict
		}
		actual, err := storedChoice(s.db.WithContext(ctx), o)
		if err == nil {
			if actual != ref {
				return conflict
			}
			return result
		}
	}
	return Submission{Outcome: "reservation_unknown", RetryAfter: 1}
}

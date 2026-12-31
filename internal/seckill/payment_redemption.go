package seckill

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/paymentsaga"
	"gorm.io/gorm"
)

var errRedemptionPayment = errors.New("redemption requires simulated payment")

var redemptionTables = []struct{ name, columns string }{
	{"merchant_shops", "shop_id, owner_id, active, version, updated_at"},
	{"merchant_staff", "shop_id, user_id, active, version, updated_at"},
	{"merchant_authorization_audit", "actor_id, request_id, shop_id, target_user_id, action, version, result, created_at"},
	{"voucher_redemption_rules", "voucher_id, shop_id, valid_from, valid_until, created_at"},
	{"voucher_entitlements", "id, order_id, payment_id, user_id, shop_id, voucher_id, valid_from, valid_until, status, version, issued_at, redeemed_at, voided_at"},
	{"redemption_codes", "code_hash, entitlement_id, shop_id, created_at, expires_at"},
	{"redemption_receipts", "id, entitlement_id, shop_id, actor_id, request_id, authorization_role, authorization_version, redeemed_at"},
}

// DetectRedemptionSchema runs only at split Trade startup. Once migration 032
// exists, existing orders need protection even if all pilot entry points close.
func (s *Service) DetectRedemptionSchema(ctx context.Context) error {
	names := make([]string, len(redemptionTables))
	for i, table := range redemptionTables {
		names[i] = table.name
	}
	var total, tables int
	db := s.db.WithContext(ctx)
	if err := db.Raw(`SELECT COUNT(*), COUNT(CASE WHEN table_type='BASE TABLE' THEN 1 END)
		FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name IN ?`, names).
		Row().Scan(&total, &tables); err != nil {
		return fmt.Errorf("detect Trade redemption schema: %w", err)
	}
	if total == 0 {
		return nil
	}
	if total != len(names) || tables != total {
		return fmt.Errorf("incomplete Trade migration 032: found %d of %d base tables", tables, len(names))
	}
	for _, table := range redemptionTables {
		rows, err := db.Raw("SELECT " + table.columns + " FROM " + table.name + " LIMIT 0").Rows()
		if err != nil {
			return fmt.Errorf("check Trade redemption schema: %w", err)
		}
		if err := rows.Close(); err != nil {
			return err
		}
	}
	s.redemptionSchema = true
	return nil
}

// EnableRedemption opens the code and merchant endpoints after EnablePayment.
func (s *Service) EnableRedemption(ctx context.Context) error {
	if !s.paymentEnabled || s.paymentChannel != "simulated" {
		return errRedemptionPayment
	}
	if err := s.DetectRedemptionSchema(ctx); err != nil {
		return err
	}
	if !s.redemptionSchema {
		return errors.New("TRADE_REDEMPTION_ENABLED requires Trade migration 032")
	}
	s.redemptionEnabled = true
	return nil
}

type redemptionRule struct {
	VoucherID  uint64
	ShopID     uint64
	ValidFrom  time.Time
	ValidUntil time.Time
}

func (r redemptionRule) expired(now time.Time) bool { return !now.Before(r.ValidUntil) }

// A rule exists only for a pilot voucher and is immutable for all attempts.
func (s *Service) setRedemptionPolicy(tx *gorm.DB, voucherID uint64, event *paymentsaga.Event) error {
	if !s.redemptionSchema {
		return nil
	}
	var rule redemptionRule
	result := tx.Table("voucher_redemption_rules").Find(&rule, "voucher_id = ?", voucherID)
	if result.Error != nil || result.RowsAffected == 0 {
		return result.Error
	}
	return rule.applyPolicy(event, s.redemptionEnabled, time.Now())
}

// Closing an existing attempt must preserve its policy during a rollout,
// including after expiry. Only a new attempt requires an open payment entry.
func (r redemptionRule) applyPolicy(event *paymentsaga.Event, enabled bool, now time.Time) error {
	if event.Channel != "" || (event.Kind == paymentsaga.Request && (!enabled || r.expired(now))) {
		return ErrPaymentState
	}
	event.RedemptionPolicy = paymentsaga.SingleShopV1
	return nil
}

type captureRedemption struct {
	rule     redemptionRule
	activity Activity
}

// A first capture after expiry may need to cancel the order. Read immutable
// facts before locking so we can use the same lock order as user cancellation.
func prepareCaptureRedemption(tx *gorm.DB, orderID string) (*captureRedemption, error) {
	var rule redemptionRule
	result := tx.Table("voucher_redemption_rules AS r").Select("r.*").
		Joins("JOIN seckill_orders o ON o.voucher_id = r.voucher_id").
		Find(&rule, "o.id = ?", orderID)
	if result.Error != nil || result.RowsAffected == 0 {
		return nil, result.Error
	}
	activity, err := findInventoryLayout(tx.Statement.Context, tx, rule.VoucherID)
	if err != nil {
		return nil, err
	}
	if err := lockCancellationActivity(tx, activity); err != nil {
		return nil, err
	}
	return &captureRedemption{rule: rule, activity: activity}, nil
}

func (r redemptionRule) issue(tx *gorm.DB, order Order, payment Payment) error {
	return tx.Exec(`INSERT INTO voucher_entitlements
		(order_id, payment_id, user_id, shop_id, voucher_id, valid_from, valid_until)
		VALUES (?, ?, ?, ?, ?, ?, ?)`,
		order.ID, payment.PaymentID, order.UserID, r.ShopID, r.VoucherID, r.ValidFrom, r.ValidUntil).Error
}

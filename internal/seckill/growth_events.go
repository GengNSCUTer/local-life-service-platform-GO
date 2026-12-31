package seckill

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"strconv"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/growth"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func recordClaims(tx *gorm.DB, ids []string) error {
	return growth.RecordEvent(tx, growth.Claimed, ids, nil)
}

type Exposure struct {
	VoucherID  uint64    `json:"voucherId"`
	OccurredAt time.Time `json:"occurredAt"`
}

func (s *Service) RecordExposure(ctx context.Context, buyerID, voucherID uint64, requestID string) (Exposure, error) {
	if !s.growthEnabled {
		return Exposure{}, ErrRedemptionDisabled
	}
	if buyerID == 0 {
		return Exposure{}, ErrRedemptionForbidden
	}
	if voucherID == 0 || !validRedemptionRequestID(requestID) {
		return Exposure{}, ErrRedemptionInvalid
	}
	key := sha256.Sum256([]byte(strconv.FormatUint(buyerID, 10) + ":" + requestID))
	var out Exposure
	err := s.redemptionTransaction(ctx, func(tx *gorm.DB) error {
		tx = tx.Session(&gorm.Session{Logger: logger.Discard})
		read := func() error {
			return tx.Raw("SELECT voucher_id,occurred_at FROM growth_events WHERE source='exposure' AND event_hash=? AND user_id=?", key[:], buyerID).
				Row().Scan(&out.VoucherID, &out.OccurredAt)
		}
		err := read()
		if err == nil {
			if out.VoucherID != voucherID {
				return ErrRedemptionConflict
			}
			return nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		view := growth.View{Hash: key, VoucherID: voucherID, UserID: buyerID}
		err = tx.Raw(`SELECT r.shop_id FROM voucher_redemption_rules r JOIN merchant_shops m ON m.shop_id=r.shop_id
			WHERE r.voucher_id=? AND m.active FOR SHARE`, voucherID).Row().Scan(&view.ShopID)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrRedemptionNotFound
		}
		if err != nil {
			return err
		}
		if err := growth.RecordEvent(tx, growth.Exposure, nil, &view); err != nil {
			return err
		}
		return read()
	})
	if err != nil {
		return Exposure{}, err
	}
	return out, nil
}

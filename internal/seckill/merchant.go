package seckill

import (
	"context"
	"database/sql"
	"errors"

	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// StaffAuthorization is the outcome at the time of the request. A replay
// returns this historical result even if the grant has since been revoked.
type StaffAuthorization struct {
	ShopID    uint64 `json:"shopId"`
	UserID    uint64 `json:"userId"`
	RequestID string `json:"requestId"`
	Active    bool   `json:"active"`
	Version   uint64 `json:"version"`
	Result    string `json:"result"`
}

func ValidStaffRequestID(id string) bool { return validRedemptionRequestID(id) }

func (s *Service) SetMerchantStaff(ctx context.Context, actorID, shopID, userID uint64, active bool, requestID string) (StaffAuthorization, error) {
	if !s.redemptionEnabled {
		return StaffAuthorization{}, ErrRedemptionDisabled
	}
	if actorID == 0 || actorID == userID {
		return StaffAuthorization{}, ErrRedemptionForbidden
	}
	if shopID == 0 || userID == 0 || !ValidStaffRequestID(requestID) {
		return StaffAuthorization{}, ErrRedemptionInvalid
	}
	action := "revoke_staff"
	if active {
		action = "grant_staff"
	}
	var out StaffAuthorization
	err := s.redemptionTransaction(ctx, func(tx *gorm.DB) error {
		// Do not log idempotency keys, even on a duplicate-key race between shops.
		tx = tx.Session(&gorm.Session{Logger: logger.Discard})
		// Serialize grants for this shop, including inserts of a missing staff
		// row. Redeem checks these same rows under FOR SHARE at commit.
		var owner uint64
		err := tx.Raw("SELECT owner_id FROM merchant_shops WHERE shop_id=? AND active FOR UPDATE", shopID).Row().Scan(&owner)
		if errors.Is(err, sql.ErrNoRows) || (err == nil && owner != actorID) {
			return ErrRedemptionForbidden
		}
		if err != nil {
			return err
		}

		out = StaffAuthorization{ShopID: shopID, UserID: userID, RequestID: requestID, Active: active}
		var priorShop, priorUser uint64
		var priorAction string
		err = tx.Raw(`SELECT shop_id, target_user_id, action, version, result FROM merchant_authorization_audit
			WHERE actor_id=? AND request_id=?`, actorID, requestID).
			Row().Scan(&priorShop, &priorUser, &priorAction, &out.Version, &out.Result)
		if err == nil {
			if priorShop != shopID || priorUser != userID || priorAction != action {
				return ErrRedemptionConflict
			}
			return nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if err := out.apply(tx); err != nil {
			return err
		}
		return tx.Exec(`INSERT INTO merchant_authorization_audit
			(actor_id, request_id, shop_id, target_user_id, action, version, result)
			VALUES (?, ?, ?, ?, ?, ?, ?)`, actorID, requestID, shopID, userID, action, out.Version, out.Result).Error
	})
	if err != nil {
		return StaffAuthorization{}, err
	}
	return out, nil
}

func (a *StaffAuthorization) apply(tx *gorm.DB) error {
	var active bool
	err := tx.Raw(`SELECT active, version FROM merchant_staff WHERE shop_id=? AND user_id=? FOR UPDATE`,
		a.ShopID, a.UserID).Row().Scan(&active, &a.Version)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	// Without a previous grant, a DELETE records version zero in the
	// audit only. The first real grant always starts at version one.
	if active == a.Active {
		a.Result = "unchanged"
		return nil
	}
	a.Result = "changed"
	if a.Version == 0 {
		a.Version = 1
		return tx.Exec("INSERT INTO merchant_staff (shop_id, user_id) VALUES (?, ?)", a.ShopID, a.UserID).Error
	}
	a.Version++
	return tx.Exec(`UPDATE merchant_staff SET active=?, version=version+1, updated_at=UTC_TIMESTAMP(3)
		WHERE shop_id=? AND user_id=?`, a.Active, a.ShopID, a.UserID).Error
}

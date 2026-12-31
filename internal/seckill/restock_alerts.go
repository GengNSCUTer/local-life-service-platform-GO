package seckill

import (
	"context"
	"errors"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type RestockAlert struct {
	ID             uint64     `json:"id"`
	VoucherID      uint64     `json:"voucherId"`
	SentAt         time.Time  `json:"sentAt"`
	ClickedAt      *time.Time `json:"clickedAt,omitempty"`
	SoldOutAtClick *bool      `json:"soldOutAtClick,omitempty"`
}

type RestockAlertPage struct {
	Alerts       []RestockAlert `json:"alerts"`
	NextBeforeID uint64         `json:"nextBeforeId"`
}

func restockInbox(tx *gorm.DB, userID uint64) *gorm.DB {
	return tx.Table("restock_alerts").Select("id,voucher_id,sent_at,clicked_at,sold_out_at_click").Where("user_id=?", userID)
}

func (s *Service) ListRestockAlerts(ctx context.Context, userID, beforeID uint64) (RestockAlertPage, error) {
	var page RestockAlertPage
	if !s.restockEnabled {
		return page, ErrRestockDisabled
	}
	if userID == 0 {
		return page, ErrRestockInvalid
	}
	inbox := restockInbox(s.db.WithContext(ctx), userID)
	if beforeID != 0 {
		inbox = inbox.Where("id<?", beforeID)
	}
	if err := inbox.Order("id DESC").Limit(restockBatchSize + 1).Find(&page.Alerts).Error; err != nil {
		return page, err
	}
	if len(page.Alerts) > restockBatchSize {
		page.Alerts = page.Alerts[:restockBatchSize]
		page.NextBeforeID = page.Alerts[restockBatchSize-1].ID
	}
	return page, nil
}

func (s *Service) ClickRestockAlert(ctx context.Context, userID, alertID uint64) (RestockAlert, error) {
	var alert RestockAlert
	if !s.restockEnabled {
		return alert, ErrRestockDisabled
	}
	if userID == 0 || alertID == 0 {
		return alert, ErrRestockInvalid
	}
	err := s.redemptionTransaction(ctx, func(tx *gorm.DB) error {
		alert = RestockAlert{}
		err := restockInbox(tx, userID).Clauses(clause.Locking{Strength: "UPDATE"}).Take(&alert, "id=?", alertID).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return ErrRestockNotFound
		}
		if err != nil || alert.ClickedAt != nil {
			return err
		}
		clicked, soldOut, err := s.restockClickState(ctx, tx, alert.VoucherID)
		if err != nil {
			return err
		}
		alert.ClickedAt, alert.SoldOutAtClick = &clicked, &soldOut
		return tx.Exec(`UPDATE restock_alerts SET clicked_at=?,sold_out_at_click=?
            WHERE id=? AND user_id=? AND clicked_at IS NULL`, clicked, soldOut, alertID, userID).Error
	})
	if err != nil {
		return RestockAlert{}, err
	}
	return alert, nil
}

// A closed sale is not a sell-out. Record the click without needing Redis.
// For a live sale, unavailable inventory still prevents a fabricated result.
func (s *Service) restockClickState(ctx context.Context, tx *gorm.DB, voucherID uint64) (time.Time, bool, error) {
	if !s.redemptionSalesEnabled {
		return time.Now().UTC().Truncate(time.Millisecond), false, nil
	}
	sale, eligible, err := activeRestockSale(tx, voucherID)
	now := time.Now().UTC().Truncate(time.Millisecond)
	if err != nil || !eligible || sale.checkWindow(now) != nil {
		return now, false, err
	}
	snap, err := s.restockStock(ctx, sale, nil)
	if err != nil {
		return time.Time{}, false, err
	}
	return snap.now, snap.stock == 0 && sale.checkWindow(snap.now) == nil, nil
}

package seckill

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const restockBatchSize = 20

type restockEvent struct {
	ID        uint64
	VoucherID uint64
	CursorSeq uint64
	CutoffSeq uint64
}

type restockRecipient struct {
	UserID     uint64
	Version    uint64
	QueueSeq   uint64
	LastSentAt *time.Time
}

func (r restockRecipient) due(now time.Time) bool {
	return r.LastSentAt == nil || !now.Before(r.LastSentAt.Add(time.Hour))
}

type restockDelivery struct {
	EventID             uint64
	VoucherID           uint64
	UserID              uint64
	SubscriptionVersion uint64
	SentAt              time.Time
}

// DispatchRestock commits at most one page and reports whether an event was
// claimed. A crash rolls back the inbox inserts, rate limits and cursor together.
func (s *Service) DispatchRestock(ctx context.Context) (bool, error) {
	return s.dispatchRestock(ctx, 0)
}

func (s *Service) dispatchRestock(ctx context.Context, voucherID uint64) (bool, error) {
	if !s.restockEnabled {
		return false, ErrRestockDisabled
	}
	if !s.redemptionSalesEnabled {
		return false, nil
	}
	var event restockEvent
	db := s.db.WithContext(ctx)
	err := db.Transaction(func(tx *gorm.DB) error {
		pending := tx.Table("restock_events").Where("status='pending' AND next_attempt_at<=UTC_TIMESTAMP(3)")
		if voucherID != 0 {
			pending = pending.Where("voucher_id=?", voucherID)
		}
		if err := pending.Order("next_attempt_at,id").Clauses(clause.Locking{Strength: "UPDATE", Options: "SKIP LOCKED"}).Limit(1).Find(&event).Error; err != nil || event.ID == 0 {
			return err
		}
		return s.sendRestockBatch(ctx, tx, event)
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil && event.ID != 0 {
		// Delay only the failed event. Never overwrite a cursor advanced by
		// another worker after our rollback.
		delay := db.Exec(`UPDATE restock_events SET next_attempt_at=UTC_TIMESTAMP(3)+INTERVAL 2 SECOND
            WHERE id=? AND status='pending' AND cursor_seq=?`, event.ID, event.CursorSeq)
		err = errors.Join(err, delay.Error)
	}
	return event.ID != 0, err
}

func (s *Service) sendRestockBatch(ctx context.Context, tx *gorm.DB, event restockEvent) error {
	finish := func(status string) error {
		return tx.Exec("UPDATE restock_events SET cursor_seq=?,status=? WHERE id=?", event.CursorSeq, status, event.ID).Error
	}
	sale, eligible, err := activeRestockSale(tx, event.VoucherID)
	if err != nil {
		return err
	}
	// A stale return must not revive after the sale is reopened. Only
	// dependency failures stay pending for the retry scheduler.
	if !eligible || sale.checkWindow(time.Now()) != nil {
		return finish("expired")
	}

	// A new version always has a position beyond the frozen cutoff. Lock
	// these exact subscription rows through commit so unsubscribe, requeue
	// and other events for this voucher cannot race the last_sent_at check.
	var recipients []restockRecipient
	if err := tx.Table("restock_subscriptions").Select("user_id,version,queue_seq,last_sent_at").
		Where("voucher_id=? AND active=TRUE AND queue_seq>? AND queue_seq<=?", event.VoucherID, event.CursorSeq, event.CutoffSeq).
		Order("queue_seq").Limit(restockBatchSize).Clauses(clause.Locking{Strength: "UPDATE"}).Find(&recipients).Error; err != nil {
		return err
	}
	if len(recipients) == 0 {
		return finish("done")
	}
	users := make([]uint64, len(recipients))
	for i, r := range recipients {
		users[i] = r.UserID
	}
	snap, err := s.restockStock(ctx, sale, users)
	if err != nil {
		return err
	}
	if sale.checkWindow(snap.now) != nil {
		return finish("expired")
	}
	if snap.stock == 0 {
		return finish("sold_out")
	}

	var alerts []restockDelivery
	sent := users[:0]
	for i, r := range recipients {
		event.CursorSeq = r.QueueSeq
		if snap.buyers[i] != "0" || !r.due(snap.now) {
			continue
		}
		alerts = append(alerts, restockDelivery{EventID: event.ID, VoucherID: event.VoucherID,
			UserID: r.UserID, SubscriptionVersion: r.Version, SentAt: snap.now})
		sent = append(sent, r.UserID)
	}
	if len(alerts) > 0 {
		if err := tx.Table("restock_alerts").Create(&alerts).Error; err != nil {
			return err
		}
		if err := tx.Exec("UPDATE restock_subscriptions SET last_sent_at=? WHERE voucher_id=? AND user_id IN ?", snap.now, event.VoucherID, sent).Error; err != nil {
			return err
		}
	}
	if len(recipients) < restockBatchSize || event.CursorSeq == event.CutoffSeq {
		return finish("done")
	}
	return finish("pending")
}

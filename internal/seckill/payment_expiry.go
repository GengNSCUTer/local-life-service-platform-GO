package seckill

import (
	"context"
	"database/sql"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/paymentsaga"
	"gorm.io/gorm"
)

func (s *Service) paymentDeadline(now time.Time) *time.Time {
	if s.paymentTimeout <= 0 {
		return nil
	}
	due := now.UTC().Add(s.paymentTimeout).Truncate(time.Millisecond)
	return &due
}

func closeOrderPayment(tx *gorm.DB, order Order, closed *paymentsaga.Event) (bool, error) {
	if closed == nil {
		if order.Status != statusConfirmed || order.PaymentStatus != paymentUnpaid ||
			order.PaymentDueAt == nil || order.PaymentDueAt.After(time.Now()) {
			return false, nil
		}
	} else {
		payment, err := loadTradePayment(tx, order.ID)
		if err != nil {
			return false, err
		}
		if payment.PaymentID != closed.PaymentID || payment.Amount != closed.Amount || payment.ProtocolVersion != closed.PaymentVersion() {
			return false, paymentsaga.ErrInvalid
		}
		if order.PaymentStatus == paymentClosed {
			return false, nil
		}
		if order.PaymentStatus != paymentPending || order.PaymentCloseRequestedAt == nil ||
			(order.Status != statusConfirmed && order.Status != statusCancelled) {
			return false, paymentsaga.ErrInvalid
		}
	}
	return true, updatePaymentState(tx, order, paymentClosed, nil)
}

// BackfillPaymentDeadlines starts a single grace window for pre-upgrade payments.
func (s *Service) BackfillPaymentDeadlines(ctx context.Context) error {
	return s.db.WithContext(ctx).Table("seckill_orders").
		Where("payment_status = ? AND payment_due_at IS NULL", paymentPending).
		Update("payment_due_at", gorm.Expr("TIMESTAMPADD(MINUTE, 15, UTC_TIMESTAMP(3))")).Error
}

func (s *Service) RunPaymentExpiration(ctx context.Context) {
	const batchSize = 32
	var after Order
	for ctx.Err() == nil {
		operation, cancel := context.WithTimeout(ctx, 5*time.Second)
		var orders []Order
		query := s.db.WithContext(operation).Table("seckill_orders").
			Where("payment_due_at <= UTC_TIMESTAMP(3) AND payment_close_requested_at IS NULL").
			Where("(status = ? AND payment_status = ?) OR (status IN ? AND payment_status = ?)",
				statusConfirmed, paymentUnpaid, []string{statusConfirmed, statusCancelled}, paymentPending)
		if after.PaymentDueAt != nil {
			query = query.Where("(payment_due_at > ? OR (payment_due_at = ? AND id > ?))", after.PaymentDueAt, after.PaymentDueAt, after.ID)
		}
		if err := query.Order("payment_due_at, id").Limit(batchSize).Find(&orders).Error; err != nil && ctx.Err() == nil {
			s.logger.Warn("scan expiring payments", "error", err)
		}
		for _, order := range orders {
			if err := s.expirePayment(operation, order); err != nil && ctx.Err() == nil {
				s.logger.Warn("expire payment", "order_id", order.ID, "error", err)
			}
		}
		cancel()
		after = Order{}
		if len(orders) == batchSize {
			after = orders[len(orders)-1]
		}
		if !wait(ctx, time.Second) {
			return
		}
	}
}

func (s *Service) expirePayment(ctx context.Context, candidate Order) error {
	if candidate.PaymentStatus == paymentUnpaid {
		_, err := s.cancelOrder(ctx, candidate.event(), reasonPaymentTimeout)
		return err
	}
	return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		order, err := lockPaymentOrder(tx, candidate.ID)
		if err != nil {
			return err
		}
		if order.PaymentStatus != paymentPending || order.PaymentCloseRequestedAt != nil ||
			order.PaymentDueAt == nil || order.PaymentDueAt.After(time.Now()) {
			return nil
		}
		payment, err := loadTradePayment(tx, order.ID)
		if err != nil {
			return err
		}
		if err := paymentsaga.Enqueue(tx, paymentsaga.NewCloseEvent(paymentsaga.Close, order.ID, payment.PaymentID, payment.Amount, payment.ProtocolVersion)); err != nil {
			return err
		}
		return tx.Table("seckill_orders").Where("id = ?", order.ID).Update("payment_close_requested_at", gorm.Expr("UTC_TIMESTAMP(3)")).Error
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
}

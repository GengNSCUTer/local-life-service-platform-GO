package payment

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

var (
	ErrRefundState     = errors.New("payment or refund state does not allow this operation")
	ErrRefundAmount    = errors.New("refund exceeds available balance or has an invalid amount")
	ErrRefundConflict  = errors.New("refund idempotency key is already bound to another amount")
	errRefundsInFlight = errors.New("waiting for partial refund results")
)

const (
	refundUnknown   = "unknown"
	refundSucceeded = "succeeded"
)

type Refund struct {
	RefundID         string
	PaymentID        string
	Amount           uint64
	Status           string
	Purpose          string
	ChannelReference *string
}

// RequestRefund reserves funds under the same payment lock used for full cancellation.
func (s *Service) RequestRefund(ctx context.Context, paymentID, key string, amount uint64) (Refund, error) {
	var refund Refund
	if amount == 0 || !ValidCallbackID(key) {
		return refund, ErrRefundAmount
	}
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		payment, err := get(tx.Clauses(clause.Locking{Strength: "UPDATE"}), paymentID)
		if err != nil {
			return err
		}
		// Pilot orders can only be refunded by Trade's full cancellation command.
		if payment.RedemptionPolicy != "" {
			return ErrRefundState
		}
		err = tx.Table("refunds").Take(&refund, "payment_id = ? AND purpose = 'partial' AND idempotency_key = ?", paymentID, key).Error
		if err == nil {
			if refund.Amount != amount {
				return ErrRefundConflict
			}
			return nil
		}
		if !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		if payment.Status != captured || amount > payment.Amount {
			if payment.Status != captured {
				return ErrRefundState
			}
			return ErrRefundAmount
		}
		var cancelling int64
		if err := tx.Table("payment_deferred_refunds").Where("payment_id = ?", paymentID).Count(&cancelling).Error; err != nil {
			return err
		}
		if cancelling != 0 {
			return ErrRefundState
		}
		available, _, err := refundBalance(tx, payment)
		if err != nil {
			return err
		}
		if amount > available {
			return ErrRefundAmount
		}
		refund = Refund{RefundID: rand.Text(), PaymentID: paymentID, Amount: amount, Status: pending}
		if payment.Channel != "simulated" {
			return reserveProviderRefund(tx, refund, "partial", key)
		}
		return insertRefund(tx, refund, "partial", key)
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	return refund, err
}

// ApplyRefundResult applies an authenticated simulated channel outcome. Unknown outcomes keep their reservation.
func (s *Service) ApplyRefundResult(ctx context.Context, paymentID, refundID, result string) (Refund, error) {
	var refund Refund
	if result != refundUnknown && result != refundSucceeded && result != failed {
		return refund, ErrRefundState
	}
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		payment, err := get(tx.Clauses(clause.Locking{Strength: "UPDATE"}), paymentID)
		if err != nil {
			return err
		}
		if payment.Channel != "simulated" {
			return ErrRefundState
		}
		query := tx.Table("refunds").Where("payment_id = ? AND refund_id = ? AND purpose = 'partial'", paymentID, refundID)
		if err := query.Session(&gorm.Session{}).Take(&refund).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return ErrNotFound
			}
			return err
		}
		if refund.Status == result {
			return nil
		}
		if refund.Status == failed || refund.Status == refundSucceeded {
			return ErrRefundState
		}
		if result == refundSucceeded {
			if err := recordMovement(tx, paymentID, "refund", refundID, refund.Amount); err != nil {
				return err
			}
		}
		refund.Status = result
		if err := query.Update("status", result).Error; err != nil {
			return err
		}
		if result == refundUnknown {
			return nil
		}
		return wakeDeferredRefund(tx, paymentID)
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	return refund, err
}

func refundBalance(tx *gorm.DB, payment Payment) (available uint64, outstanding bool, err error) {
	var used uint64
	if err = tx.Raw(`SELECT COALESCE(SUM(amount), 0), COUNT(CASE WHEN status IN ('pending','unknown') THEN 1 END) > 0
		FROM refunds WHERE payment_id = ? AND status IN ('pending','unknown','succeeded')`, payment.PaymentID).Row().Scan(&used, &outstanding); err != nil {
		return 0, false, err
	}
	if used > payment.Amount {
		return 0, false, ErrRefundAmount
	}
	return payment.Amount - used, outstanding, nil
}

func insertRefund(tx *gorm.DB, refund Refund, purpose, key string) error {
	return tx.Exec(`INSERT INTO refunds (refund_id, payment_id, idempotency_key, purpose, amount, status)
		VALUES (?, ?, ?, ?, ?, ?)`, refund.RefundID, refund.PaymentID, key, purpose, refund.Amount, refund.Status).Error
}

func completeFullRefund(tx *gorm.DB, payment Payment, refundID string) error {
	available, outstanding, err := refundBalance(tx, payment)
	if err != nil {
		return err
	}
	if outstanding {
		return errRefundsInFlight
	}
	refund := Refund{RefundID: refundID, PaymentID: payment.PaymentID, Amount: available, Status: refundSucceeded}
	if err := insertRefund(tx, refund, "full", refundID); err != nil {
		return err
	}
	if available != 0 {
		if err := recordMovement(tx, payment.PaymentID, "refund", refundID, available); err != nil {
			return err
		}
	}
	return nil
}

func wakeDeferredRefund(tx *gorm.DB, paymentID string) error {
	return tx.Table("payment_deferred_refunds").Where("payment_id = ? AND manual_at IS NULL AND attempts = 0", paymentID).
		Update("next_attempt_at", gorm.Expr("UTC_TIMESTAMP(3)")).Error
}

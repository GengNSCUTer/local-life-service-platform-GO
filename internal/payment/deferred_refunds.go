package payment

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"github.com/GengNSCUTer/local-life-service-platform-GO/common/observability"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/paymentsaga"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type deferredRefund struct {
	PaymentID    string
	RefundID     string
	OrderID      string
	Amount       uint64
	TraceHeaders []byte
	RetryTask    `gorm:"embedded"`
}

func deferRefund(tx *gorm.DB, event paymentsaga.Event) error {
	traceHeaders, err := json.Marshal(observability.TraceHeaders(tx.Statement.Context))
	if err != nil {
		return err
	}
	if err := tx.Exec(`INSERT INTO payment_deferred_refunds (payment_id, refund_id, order_id, amount, trace_headers)
		VALUES (?, ?, ?, ?, ?) ON DUPLICATE KEY UPDATE payment_id = payment_deferred_refunds.payment_id`,
		event.PaymentID, event.RefundID, event.OrderID, event.Amount, string(traceHeaders)).Error; err != nil {
		return err
	}
	var row deferredRefund
	if err := tx.Table("payment_deferred_refunds").Take(&row, "payment_id = ?", event.PaymentID).Error; err != nil {
		return err
	}
	if row.RefundID != event.RefundID || row.OrderID != event.OrderID || row.Amount != event.Amount {
		return paymentsaga.ErrInvalid
	}
	return nil
}

func (s *Service) applyDeferredRefund(ctx context.Context, id string) error {
	var applicationErr error
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		payment, err := get(tx.Clauses(clause.Locking{Strength: "UPDATE"}), id)
		if err != nil && !errors.Is(err, ErrNotFound) {
			return err
		}
		var row deferredRefund
		query := tx.Table("payment_deferred_refunds").Where("payment_id = ? AND manual_at IS NULL AND next_attempt_at <= UTC_TIMESTAMP(3)", id)
		if err := query.Session(&gorm.Session{}).Clauses(clause.Locking{Strength: "UPDATE"}).Take(&row).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return nil
			}
			return err
		}
		if row.expired() {
			return failTask(query, "next_attempt_at", row.RetryTask, errors.New("refund review age exceeded"))
		}
		if payment.OrderID != row.OrderID || payment.Amount != row.Amount || payment.Status == pending {
			return nil
		}
		if payment.Status == closed || payment.Status == refunded || payment.Status == failed {
			return tx.Exec("DELETE FROM payment_deferred_refunds WHERE payment_id = ?", id).Error
		}
		var published int64
		if err := tx.Table("payment_event_outbox").Where("event_id = ? AND published_at IS NOT NULL", paymentsaga.Capture+":"+id).Count(&published).Error; err != nil || published == 0 {
			return err
		}
		var traceHeaders map[string]string
		if err := json.Unmarshal(row.TraceHeaders, &traceHeaders); err != nil {
			return failTask(query, "next_attempt_at", row.RetryTask, err)
		}
		if err := tx.SavePoint("payment_refund").Error; err != nil {
			return err
		}
		operation := tx.WithContext(observability.RestoreTrace(ctx, traceHeaders))
		if payment.Channel == "simulated" {
			applicationErr = completeFullRefund(operation, payment, row.RefundID)
		} else {
			applicationErr = requestProviderFullRefund(operation, payment, row.RefundID)
			if applicationErr == nil {
				var reserved int64
				if err := tx.Table("payment_channel_refunds").Where("refund_id=?", row.RefundID).Count(&reserved).Error; err != nil {
					return err
				}
				if reserved != 0 {
					return query.Update("next_attempt_at", gorm.Expr(nextChannelCheck)).Error
				}
			}
		}
		if applicationErr == nil {
			applicationErr = finishFullRefund(operation, payment)
		}
		if applicationErr != nil {
			if err := tx.RollbackTo("payment_refund").Error; err != nil {
				return err
			}
			if errors.Is(applicationErr, errRefundsInFlight) {
				applicationErr = nil
				return query.Update("next_attempt_at", gorm.Expr(nextChannelCheck)).Error
			}
			return failTask(query, "next_attempt_at", row.RetryTask, applicationErr)
		}
		return tx.Exec("DELETE FROM payment_deferred_refunds WHERE payment_id = ?", id).Error
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	return errors.Join(err, applicationErr)
}

func finishFullRefund(tx *gorm.DB, payment Payment) error {
	if err := setPaymentStatus(tx, payment.PaymentID, refunded); err != nil {
		return err
	}
	return paymentsaga.Enqueue(tx, payment.event(paymentsaga.Refunded))
}

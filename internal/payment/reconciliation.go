package payment

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/paymentsaga"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const nextChannelCheck = "TIMESTAMPADD(SECOND, 30, UTC_TIMESTAMP(3))"

func scheduleChannelCheck(tx *gorm.DB, id string, closeRequested bool) error {
	if closeRequested {
		return tx.Exec(`INSERT INTO payment_channel_checks (payment_id, next_check_at, close_requested)
			VALUES (?, UTC_TIMESTAMP(3), TRUE) ON DUPLICATE KEY UPDATE
			next_check_at = IF(close_requested, next_check_at, UTC_TIMESTAMP(3)), close_requested = TRUE`, id).Error
	}
	return tx.Exec(`INSERT INTO payment_channel_checks (payment_id, next_check_at)
		VALUES (?, `+nextChannelCheck+`) ON DUPLICATE KEY UPDATE payment_id = payment_channel_checks.payment_id`, id).Error
}

func removeChannelCheck(tx *gorm.DB, id string) error {
	return tx.Exec("DELETE FROM payment_channel_checks WHERE payment_id = ?", id).Error
}

func applyCapture(tx *gorm.DB, payment *Payment, reference string, occurred time.Time) error {
	if err := recordMovement(tx, payment.PaymentID, "capture", reference, payment.Amount, occurred); err != nil {
		return err
	}
	if err := setPaymentStatus(tx, payment.PaymentID, captured); err != nil {
		return err
	}
	event := payment.event(paymentsaga.Capture)
	if err := paymentsaga.Enqueue(tx, event); err != nil {
		return err
	}
	if err := removeChannelCheck(tx, payment.PaymentID); err != nil {
		return err
	}
	payment.Status = captured
	return nil
}

func (s *Service) reconcileChannel(ctx context.Context, id string) error {
	payment, err := s.Find(ctx, id)
	if err != nil {
		return err
	}
	if payment.Channel != "simulated" {
		return s.reconcileProviderPayment(ctx, payment)
	}
	var applicationErr error
	err = s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		payment, err := get(tx.Clauses(clause.Locking{Strength: "UPDATE"}), id)
		if err != nil {
			return err
		}
		var task struct {
			CloseRequested bool
			RetryTask      `gorm:"embedded"`
		}
		query := tx.Table("payment_channel_checks").Where("payment_id = ? AND next_check_at <= UTC_TIMESTAMP(3) AND manual_at IS NULL", id)
		err = query.Session(&gorm.Session{}).Take(&task).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if payment.Status != pending {
			return removeChannelCheck(tx, id)
		}
		if task.expired() {
			return failTask(query, "next_check_at", task.RetryTask, errors.New("channel review age exceeded"))
		}
		if err := tx.SavePoint("payment_channel_check").Error; err != nil {
			return err
		}
		channel := simulatedChannel{tx: tx}
		result, err := channel.QueryPayment(id)
		switch {
		case err != nil:
			applicationErr = err
		case result.Status == captured:
			applicationErr = applyCapture(tx, &payment, result.CaptureReference, result.CapturedAt.Time)
		case task.CloseRequested:
			applicationErr = channel.ClosePayment(id, result)
			if applicationErr == nil {
				applicationErr = applyClose(tx, payment)
			}
		default:
			return query.Updates(map[string]any{"next_check_at": gorm.Expr(nextChannelCheck), "attempts": 0, "last_error": nil}).Error
		}
		if applicationErr == nil {
			return nil
		}
		if err := tx.RollbackTo("payment_channel_check").Error; err != nil {
			return err
		}
		return failTask(query, "next_check_at", task.RetryTask, applicationErr)
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	return errors.Join(err, applicationErr)
}

func applyClose(tx *gorm.DB, payment Payment) error {
	if err := setPaymentStatus(tx, payment.PaymentID, closed); err != nil {
		return err
	}
	event := paymentsaga.NewCloseEvent(paymentsaga.Closed, payment.OrderID, payment.PaymentID, payment.Amount, payment.ProtocolVersion).WithAttempt(payment.AttemptNo)
	if payment.Channel != "simulated" {
		event.Channel = payment.Channel
	}
	if err := paymentsaga.Enqueue(tx, event); err != nil {
		return err
	}
	return removeChannelCheck(tx, payment.PaymentID)
}

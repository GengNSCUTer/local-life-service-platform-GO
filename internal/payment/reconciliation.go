package payment

import (
	"context"
	"database/sql"
	"errors"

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

func applyCapture(tx *gorm.DB, payment *Payment, reference string) error {
	if err := recordMovement(tx, *payment, "capture", reference, captured); err != nil {
		return err
	}
	event := paymentsaga.NewEvent(paymentsaga.Capture, payment.OrderID, payment.PaymentID, payment.Amount).UseVersion(payment.ProtocolVersion)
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
	var applicationErr error
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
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
			applicationErr = applyCapture(tx, &payment, result.CaptureReference)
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
	if err := tx.Table("simulated_payments").Where("payment_id = ?", payment.PaymentID).Update("status", closed).Error; err != nil {
		return err
	}
	event := paymentsaga.NewCloseEvent(paymentsaga.Closed, payment.OrderID, payment.PaymentID, payment.Amount, payment.ProtocolVersion)
	if err := paymentsaga.Enqueue(tx, event); err != nil {
		return err
	}
	return removeChannelCheck(tx, payment.PaymentID)
}

package payment

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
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
	return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		payment, err := get(tx.Clauses(clause.Locking{Strength: "UPDATE"}), id)
		if err != nil {
			return err
		}
		var task struct{ CloseRequested bool }
		err = tx.Table("payment_channel_checks").Select("close_requested").
			Take(&task, "payment_id = ? AND next_check_at <= UTC_TIMESTAMP(3)", id).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if payment.Status != pending {
			return removeChannelCheck(tx, id)
		}
		channel := simulatedChannel{tx: tx}
		result, err := channel.QueryPayment(id)
		if err == nil && result.Status == captured {
			return applyCapture(tx, &payment, result.CaptureReference)
		}
		if err == nil && task.CloseRequested {
			err = channel.ClosePayment(id, result)
			if err == nil {
				return applyClose(tx, payment)
			}
		}
		if err != nil && !errors.Is(err, errChannelUnknown) {
			return err
		}
		return tx.Table("payment_channel_checks").Where("payment_id = ?", id).
			Update("next_check_at", gorm.Expr(nextChannelCheck)).Error
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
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

func (s *Service) RunChannelReconciliation(ctx context.Context, logger *slog.Logger) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	const batchSize = 32
	var after time.Time
	var afterID string
	for ctx.Err() == nil {
		operation, cancel := context.WithTimeout(ctx, 5*time.Second)
		var tasks []struct {
			PaymentID   string
			NextCheckAt time.Time
		}
		query := s.db.WithContext(operation).Table("payment_channel_checks").Where("next_check_at <= UTC_TIMESTAMP(3)")
		if afterID != "" {
			query = query.Where("(next_check_at > ? OR (next_check_at = ? AND payment_id > ?))", after, after, afterID)
		}
		if err := query.Order("next_check_at, payment_id").Limit(batchSize).Find(&tasks).Error; err != nil && ctx.Err() == nil {
			logger.Warn("scan payment channel checks", "error", err)
		}
		for _, task := range tasks {
			if err := s.reconcileChannel(operation, task.PaymentID); err != nil && ctx.Err() == nil {
				logger.Warn("reconcile payment channel", "payment_id", task.PaymentID, "error", err)
			}
		}
		cancel()
		afterID = ""
		if len(tasks) == batchSize {
			last := tasks[len(tasks)-1]
			after, afterID = last.NextCheckAt, last.PaymentID
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

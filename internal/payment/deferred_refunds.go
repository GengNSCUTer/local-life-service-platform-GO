package payment

import (
	"context"
	"database/sql"
	"encoding/json"
	"log/slog"
	"time"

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

func (s *Service) applyDeferredRefund(ctx context.Context, row deferredRefund) error {
	var traceHeaders map[string]string
	if err := json.Unmarshal(row.TraceHeaders, &traceHeaders); err != nil {
		return err
	}
	ctx = observability.RestoreTrace(ctx, traceHeaders)
	return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		payment, err := get(tx.Clauses(clause.Locking{Strength: "UPDATE"}), row.PaymentID)
		if err != nil {
			return err
		}
		if payment.Status == captured {
			if err := recordMovement(tx, payment, "refund", row.RefundID, refunded); err != nil {
				return err
			}
			event := paymentsaga.NewEvent(paymentsaga.Refunded, payment.OrderID, payment.PaymentID, payment.Amount).UseVersion(payment.ProtocolVersion)
			if err := paymentsaga.Enqueue(tx, event); err != nil {
				return err
			}
		}
		return tx.Exec("DELETE FROM payment_deferred_refunds WHERE payment_id = ?", row.PaymentID).Error
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
}

// RunDeferredRefunds resumes commands after capture and survives worker restarts.
func (s *Service) RunDeferredRefunds(ctx context.Context, logger *slog.Logger) {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	var after string
	for ctx.Err() == nil {
		operation, cancel := context.WithTimeout(ctx, 5*time.Second)
		// Wait for Kafka to acknowledge the capture result before enqueueing a refund result.
		const batchSize = 32
		var rows []deferredRefund
		err := s.db.WithContext(operation).Raw(`SELECT r.payment_id, r.refund_id, r.order_id, r.amount, r.trace_headers
			FROM payment_deferred_refunds r
			JOIN simulated_payments p ON p.payment_id = r.payment_id AND p.order_id = r.order_id AND p.amount = r.amount
			LEFT JOIN payment_event_outbox o ON o.event_id = CONCAT(CONVERT(? USING ascii) COLLATE ascii_bin, p.payment_id)
			WHERE r.payment_id > ? AND (p.status IN (?, ?) OR (p.status = ? AND o.published_at IS NOT NULL))
			ORDER BY r.payment_id LIMIT ?`, paymentsaga.Capture+":", after, refunded, closed, captured, batchSize).Scan(&rows).Error
		if err != nil && ctx.Err() == nil {
			logger.Warn("load deferred refunds", "error", err)
		}
		for _, row := range rows {
			if err := s.applyDeferredRefund(operation, row); err != nil && ctx.Err() == nil {
				logger.Warn("apply deferred refund", "refund_id", row.RefundID, "error", err)
			}
		}
		cancel()
		if len(rows) == batchSize {
			after = rows[len(rows)-1].PaymentID
		} else {
			after = ""
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

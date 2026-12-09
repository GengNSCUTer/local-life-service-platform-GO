package payment

import (
	"context"
	"log/slog"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/paymentsaga"
	"gorm.io/gorm"
)

type RetryTask struct {
	Attempts       int
	FirstAttemptAt time.Time
}

func (task RetryTask) expired() bool {
	return time.Since(task.FirstAttemptAt) >= paymentsaga.ReviewAge
}

func failTask(query *gorm.DB, nextColumn string, task RetryTask, err error) error {
	values := map[string]any{"attempts": task.Attempts + 1, "last_error": paymentsaga.ErrorDetail(err)}
	if task.expired() || task.Attempts+1 >= paymentsaga.MaxAttempts {
		values["manual_at"] = gorm.Expr("UTC_TIMESTAMP(3)")
	} else {
		values[nextColumn] = gorm.Expr("TIMESTAMPADD(MICROSECOND, ?, UTC_TIMESTAMP(3))", paymentsaga.RetryDelay(task.Attempts+1).Microseconds())
	}
	return query.Updates(values).Error
}

// RunTasks processes channel checks and eligible refunds using their durable due times.
func (s *Service) RunTasks(ctx context.Context, logger *slog.Logger) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for ctx.Err() == nil {
		for _, tasks := range []struct {
			name  string
			query string
			apply func(context.Context, string) error
		}{
			{"channel", `SELECT payment_id FROM payment_channel_checks WHERE manual_at IS NULL
				AND next_check_at <= UTC_TIMESTAMP(3) ORDER BY next_check_at, payment_id LIMIT 32`, s.reconcileChannel},
			{"channel refund", `SELECT refund_id FROM payment_channel_refunds WHERE manual_at IS NULL
                AND next_check_at<=UTC_TIMESTAMP(3) ORDER BY next_check_at,refund_id LIMIT 32`, s.reconcileProviderRefund},
			{"refund", `SELECT r.payment_id FROM payment_deferred_refunds r
				LEFT JOIN payment_attempts p ON p.payment_id = r.payment_id AND p.order_id = r.order_id AND p.amount = r.amount
				LEFT JOIN payment_event_outbox o ON o.event_id = CONCAT(CONVERT('payment_captured:' USING ascii) COLLATE ascii_bin, p.payment_id)
				WHERE r.manual_at IS NULL AND r.next_attempt_at <= UTC_TIMESTAMP(3)
				AND (r.first_attempt_at <= TIMESTAMPADD(HOUR, -24, UTC_TIMESTAMP(3)) OR p.status IN ('refunded', 'closed', 'failed')
				    OR (p.status = 'captured' AND o.published_at IS NOT NULL))
				ORDER BY r.next_attempt_at, r.payment_id LIMIT 32`, s.applyDeferredRefund},
		} {
			operation, cancel := context.WithTimeout(ctx, 3*time.Second)
			var ids []string
			err := s.db.WithContext(operation).Raw(tasks.query).Scan(&ids).Error
			cancel()
			if err != nil && ctx.Err() == nil {
				logger.Warn("scan payment tasks", "task", tasks.name, "error", err)
			}
			for _, id := range ids {
				operation, cancel := context.WithTimeout(ctx, 9*time.Second)
				err := tasks.apply(operation, id)
				cancel()
				if err != nil && ctx.Err() == nil {
					logger.Warn("apply payment task", "task", tasks.name, "payment_id", id, "error", err)
				}
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

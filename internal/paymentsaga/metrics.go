package paymentsaga

import (
	"context"
	"math"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"gorm.io/gorm"
)

func RegisterMetrics(registry prometheus.Registerer, db *gorm.DB, paymentDomain bool) {
	type source struct{ task, table, pending, manual string }
	sources := []source{
		{"outbox", "payment_event_outbox", "published_at IS NULL AND protocol_version IN (1,2)", "FALSE"},
		{"inbox", "payment_event_inbox", "state <> 'applied'", "state='manual'"},
	}
	if paymentDomain {
		sources = append(sources, source{"channel", "payment_channel_checks", "TRUE", "manual_at IS NOT NULL"},
			source{"refund", "payment_deferred_refunds", "TRUE", "manual_at IS NOT NULL"},
			source{"channel_refund", "payment_channel_refunds", "TRUE", "manual_at IS NOT NULL"})
	}
	for _, row := range sources {
		labels := prometheus.Labels{"task": row.task}
		paymentGauge(registry, db, labels, "hmdp_payment_backlog_age_seconds", "Age of the oldest unfinished payment task.",
			"SELECT COALESCE(TIMESTAMPDIFF(SECOND,MIN(created_at),UTC_TIMESTAMP(3)),0) FROM "+row.table+" WHERE "+row.pending)
		paymentGauge(registry, db, labels, "hmdp_payment_retry_attempts", "Persisted attempts for unfinished payment tasks.",
			"SELECT COALESCE(SUM(attempts),0) FROM "+row.table+" WHERE "+row.pending)
		paymentGauge(registry, db, labels, "hmdp_payment_manual_tasks", "Payment tasks in manual review.",
			"SELECT COUNT(*) FROM "+row.table+" WHERE "+row.manual)
	}
	paymentGauge(registry, db, nil, "hmdp_payment_dlq_pending", "Payment records awaiting dead letter publication.",
		"SELECT COUNT(*) FROM payment_event_outbox WHERE protocol_version=3 AND published_at IS NULL")
	paymentGauge(registry, db, nil, "hmdp_payment_message_failures", "Unresolved payment message failures.",
		"SELECT COUNT(*) FROM payment_message_failures WHERE resolved_at IS NULL")
}

func paymentGauge(registry prometheus.Registerer, db *gorm.DB, labels prometheus.Labels, name, help, query string) {
	registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: name, Help: help, ConstLabels: labels}, func() float64 {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		var value float64
		if err := db.WithContext(ctx).Raw(query).Row().Scan(&value); err != nil {
			return math.NaN()
		}
		return max(0, value)
	}))
}

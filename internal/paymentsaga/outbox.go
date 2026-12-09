package paymentsaga

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"log/slog"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/common/observability"
	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"gorm.io/gorm"
)

const batchSize = 32
const dlqVersion = 3

type outboxRow struct {
	ID       uint64
	OrderID  string
	Payload  []byte
	Attempts int
}

func claimOutbox(ctx context.Context, db *gorm.DB, version int, token string) ([]outboxRow, error) {
	var rows []outboxRow
	err := db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// DLQ records may publish independently of the payment stream.
		if err := tx.Raw(`SELECT o.id, o.order_id, o.payload, o.attempts FROM payment_event_outbox o
			WHERE o.protocol_version = ? AND o.published_at IS NULL AND o.next_attempt_at <= UTC_TIMESTAMP(3)
			AND (o.lease_until IS NULL OR o.lease_until <= UTC_TIMESTAMP(3))
			AND (? = 3 OR NOT EXISTS (SELECT 1 FROM payment_event_outbox earlier
			    WHERE earlier.order_id = o.order_id AND earlier.published_at IS NULL AND earlier.id < o.id
			    AND earlier.protocol_version IN (1, 2)))
			ORDER BY o.id LIMIT ? FOR UPDATE SKIP LOCKED`, version, version, batchSize).Scan(&rows).Error; err != nil {
			return err
		}
		if len(rows) == 0 {
			return nil
		}
		ids := make([]uint64, 0, len(rows))
		for _, row := range rows {
			ids = append(ids, row.ID)
		}
		return tx.Exec(`UPDATE payment_event_outbox SET lease_until = TIMESTAMPADD(SECOND, 30, UTC_TIMESTAMP(3)),
			lease_token = ?, attempts = attempts + 1 WHERE id IN ?`, token, ids).Error
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	return rows, err
}

func publishBatch(ctx context.Context, db *gorm.DB, topic string, publish func(context.Context, ...kafka.Message) error) (int, error) {
	token := rand.Text()
	claim, cancel := context.WithTimeout(ctx, 3*time.Second)
	rows, err := claimOutbox(claim, db, topicVersion(topic), token)
	cancel()
	if err != nil || len(rows) == 0 {
		return 0, err
	}
	send, cancel := context.WithTimeout(ctx, 5*time.Second)
	messages := make([]kafka.Message, 0, len(rows))
	spans := make([]trace.Span, 0, len(rows))
	for _, row := range rows {
		message := kafka.Message{Key: []byte(row.OrderID), Value: row.Payload}
		producer := send
		if event, err := decode(message, topic); err == nil {
			producer = observability.RestoreTrace(send, event.Trace)
		}
		spans = append(spans, observability.Produce(producer, topic, &message))
		messages = append(messages, message)
	}
	publishErr := publish(send, messages...)
	cancel()
	for _, span := range spans {
		if publishErr != nil {
			span.SetStatus(codes.Error, "publication failed")
		}
		span.End()
	}
	mark, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	return len(rows), errors.Join(publishErr, finishOutbox(mark, db, rows, token, publishErr == nil))
}

func finishOutbox(ctx context.Context, db *gorm.DB, rows []outboxRow, token string, acknowledged bool) error {
	query := db.WithContext(ctx).Table("payment_event_outbox").Where("lease_token = ? AND published_at IS NULL", token)
	if acknowledged {
		return query.Updates(map[string]any{"published_at": gorm.Expr("UTC_TIMESTAMP(3)"), "lease_until": nil, "lease_token": nil}).Error
	}
	for _, row := range rows {
		if err := query.Session(&gorm.Session{}).Where("id = ?", row.ID).Updates(map[string]any{
			"next_attempt_at": gorm.Expr("TIMESTAMPADD(MICROSECOND, ?, UTC_TIMESTAMP(3))", RetryDelay(row.Attempts+1).Microseconds()),
			"lease_until":     nil, "lease_token": nil,
		}).Error; err != nil {
			return err
		}
	}
	return nil
}

func relay(ctx context.Context, db *gorm.DB, writer *kafka.Writer, logger *slog.Logger) {
	for ctx.Err() == nil {
		count, err := publishBatch(ctx, db, writer.Topic, writer.WriteMessages)
		if err != nil && ctx.Err() == nil {
			logger.Warn("publish payment outbox", "topic", writer.Topic, "error", err)
		}
		if count < batchSize || err != nil {
			if !wait(ctx) {
				return
			}
		}
	}
}

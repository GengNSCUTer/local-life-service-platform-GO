package paymentsaga

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/common/observability"
	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel/codes"
	"gorm.io/gorm"
)

func canonicalFingerprint(event Event) ([]byte, error) {
	// Transport tracing and publication time may differ across retries.
	event.Trace = nil
	event.OccurredAt = time.Time{}
	canonical, err := json.Marshal(event)
	hash := sha256.Sum256(canonical)
	return hash[:], err
}

func persistMessage(ctx context.Context, db *gorm.DB, topic string, message kafka.Message) error {
	event, err := decode(message, topic)
	if err != nil {
		return db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			var order any
			if orderIDPattern.Match(message.Key) {
				order = string(message.Key)
			}
			return persistFailure(tx, topic, message, "invalid_payload", nil, order, nil)
		}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	}
	fingerprint, err := canonicalFingerprint(event)
	if err != nil {
		return err
	}
	for _, header := range message.Headers {
		if (header.Key == "traceparent" || header.Key == "tracestate" || header.Key == "x-request-id") && len(header.Value) <= 512 {
			if event.Trace == nil {
				event.Trace = make(map[string]string, 3)
			}
			event.Trace[header.Key] = string(header.Value)
		}
	}
	payload, err := json.Marshal(event)
	if err != nil {
		return err
	}
	return db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Exec(`INSERT INTO payment_event_inbox (event_id, order_id, topic, payload, fingerprint)
			VALUES (?, ?, ?, ?, ?) ON DUPLICATE KEY UPDATE event_id = payment_event_inbox.event_id`,
			event.ID, event.OrderID, topic, string(payload), fingerprint).Error; err != nil {
			return err
		}
		var existing struct {
			Fingerprint []byte
			OrderID     string
		}
		if err := tx.Table("payment_event_inbox").Select("fingerprint, order_id").Take(&existing, "event_id = ?", event.ID).Error; err != nil {
			return err
		}
		if bytes.Equal(fingerprint, existing.Fingerprint) {
			return nil
		}
		return persistFailure(tx, topic, message, "conflicting_event", event.ID, event.OrderID, existing.OrderID)
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
}

func persistFailure(tx *gorm.DB, topic string, message kafka.Message, reason string, event, order, other any) error {
	if err := tx.Exec(`INSERT INTO payment_message_failures
		(topic, kafka_partition, kafka_offset, reason, event_id, order_id, other_order_id, message_key, message_payload)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) ON DUPLICATE KEY UPDATE id = payment_message_failures.id`,
		topic, message.Partition, message.Offset, reason, event, order, other,
		append([]byte{}, message.Key...), append([]byte{}, message.Value...)).Error; err != nil {
		return err
	}
	var id uint64
	if err := tx.Table("payment_message_failures").Select("id").
		Where("topic = ? AND kafka_partition = ? AND kafka_offset = ?", topic, message.Partition, message.Offset).Row().Scan(&id); err != nil {
		return err
	}
	// The original bytes stay in the source domain. The DLQ carries their location.
	payload, err := json.Marshal(map[string]any{"failure_id": id, "topic": topic, "partition": message.Partition,
		"offset": message.Offset, "reason": reason, "event_id": event, "order_id": order})
	if err != nil {
		return err
	}
	key := fmt.Sprintf("failure-%d", id)
	if order != nil {
		key = order.(string)
	}
	return tx.Exec(`INSERT INTO payment_event_outbox (event_id, order_id, payload, protocol_version)
		VALUES (?, ?, ?, ?) ON DUPLICATE KEY UPDATE event_id = payment_event_outbox.event_id`,
		fmt.Sprintf("dlq:%d", id), key, string(payload), dlqVersion).Error
}

type inboxRow struct {
	ID            uint64
	EventID       string
	OrderID       string
	Topic         string
	Payload       []byte
	Attempts      int
	ReviewExpired bool
}

func applyInbox(ctx context.Context, db *gorm.DB, apply func(*gorm.DB, Event) error) (bool, error) {
	var row inboxRow
	var handlingErr error
	err := db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Raw(`SELECT i.id, i.event_id, i.order_id, i.topic, i.payload, i.attempts,
			i.first_attempt_at <= TIMESTAMPADD(HOUR, -24, UTC_TIMESTAMP(3)) AS review_expired
			FROM payment_event_inbox i WHERE i.state = 'pending' AND i.next_attempt_at <= UTC_TIMESTAMP(3)
			AND NOT EXISTS (SELECT 1 FROM payment_event_inbox previous
			    WHERE previous.order_id = i.order_id AND previous.id < i.id AND previous.state <> 'applied')
			AND NOT EXISTS (SELECT 1 FROM payment_message_failures failure WHERE failure.order_id = i.order_id AND failure.resolved_at IS NULL)
			AND NOT EXISTS (SELECT 1 FROM payment_message_failures failure WHERE failure.other_order_id = i.order_id AND failure.resolved_at IS NULL)
			ORDER BY i.next_attempt_at, i.id LIMIT 1 FOR UPDATE SKIP LOCKED`).Scan(&row).Error; err != nil || row.ID == 0 {
			return err
		}
		if row.ReviewExpired {
			return markInboxFailure(tx, row, errors.New("review age exceeded"), true)
		}
		message := kafka.Message{Topic: row.Topic, Key: []byte(row.OrderID), Value: row.Payload}
		event, err := decode(message, row.Topic)
		if err != nil {
			return markInboxFailure(tx, row, err, true)
		}
		operation, span := observability.Consume(observability.RestoreTrace(ctx, event.Trace), message, "kafka apply "+event.Kind)
		defer span.End()
		if err := tx.SavePoint("payment_inbox_apply").Error; err != nil {
			return err
		}
		handlingErr = apply(tx.WithContext(operation), event)
		if handlingErr == nil {
			return tx.Table("payment_event_inbox").Where("id = ?", row.ID).
				Updates(map[string]any{"state": "applied", "last_error": nil}).Error
		}
		span.SetStatus(codes.Error, "application failed")
		if err := tx.RollbackTo("payment_inbox_apply").Error; err != nil {
			return err
		}
		return markInboxFailure(tx, row, handlingErr, errors.Is(handlingErr, ErrInvalid) || row.Attempts+1 >= MaxAttempts)
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil && handlingErr != nil && ctx.Err() == nil {
		// A deadlock can abort the whole transaction and its savepoint.
		fallback := db.WithContext(ctx).Where("state = 'pending' AND attempts = ?", row.Attempts)
		err = errors.Join(err, markInboxFailure(fallback, row, handlingErr, row.Attempts+1 >= MaxAttempts))
	}
	return row.ID != 0, err
}

func markInboxFailure(tx *gorm.DB, row inboxRow, cause error, manual bool) error {
	values := map[string]any{"attempts": row.Attempts + 1, "last_error": ErrorDetail(cause)}
	if manual {
		values["state"] = "manual"
	} else {
		values["next_attempt_at"] = gorm.Expr("TIMESTAMPADD(MICROSECOND, ?, UTC_TIMESTAMP(3))", RetryDelay(row.Attempts+1).Microseconds())
	}
	return tx.Table("payment_event_inbox").Where("id = ?", row.ID).Updates(values).Error
}

func runInbox(ctx context.Context, db *gorm.DB, apply func(*gorm.DB, Event) error, logger *slog.Logger) {
	for ctx.Err() == nil {
		operation, cancel := context.WithTimeout(ctx, 5*time.Second)
		worked, err := applyInbox(operation, db, apply)
		cancel()
		if err != nil && ctx.Err() == nil {
			logger.Warn("apply payment inbox", "error", err)
		}
		if !worked || err != nil {
			if !wait(ctx) {
				return
			}
		}
	}
}

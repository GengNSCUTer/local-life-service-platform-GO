package paymentsaga

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/common/observability"
	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"gorm.io/gorm"
)

func CheckOutbox(ctx context.Context, db *gorm.DB) error {
	rows, err := db.WithContext(ctx).Raw("SELECT event_id, protocol_version FROM payment_event_outbox LIMIT 0").Rows()
	if err != nil {
		return err
	}
	return rows.Close()
}

func Run(ctx context.Context, db *gorm.DB, brokers []string, incoming, outgoing, group string,
	apply func(context.Context, Event) error, logger *slog.Logger, ready func()) error {
	if len(brokers) == 0 {
		return errors.New("payment saga requires Kafka brokers")
	}
	check, cancel := context.WithTimeout(ctx, 3*time.Second)
	err := CheckOutbox(check, db)
	cancel()
	if err != nil {
		return err
	}
	if err := checkTopics(ctx, brokers, incoming, outgoing); err != nil {
		return err
	}
	transport := &kafka.Transport{DialTimeout: 2 * time.Second}
	defer transport.CloseIdleConnections()
	writer := &kafka.Writer{Addr: kafka.TCP(brokers...), Topic: outgoing, Transport: transport,
		Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll, MaxAttempts: 1,
		BatchTimeout: 15 * time.Millisecond, ReadTimeout: 3 * time.Second, WriteTimeout: 3 * time.Second}
	reader := kafka.NewReader(kafka.ReaderConfig{Brokers: brokers, Topic: incoming, GroupID: group,
		StartOffset: kafka.FirstOffset, MaxWait: 500 * time.Millisecond, QueueCapacity: 64})
	operation, stop := context.WithCancel(ctx)
	defer stop()
	done := make(chan error, 1)
	go func() { done <- relay(operation, db, writer, logger) }()
	ready()
	err = consume(operation, reader, incoming, apply, logger)
	stop()
	return errors.Join(err, <-done, reader.Close(), writer.Close())
}

// RunVersions keeps the two topics and group offsets independent during migration.
func RunVersions(ctx context.Context, db *gorm.DB, brokers []string, commands bool,
	apply func(context.Context, Event) error, logger *slog.Logger, ready func()) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var readyCount atomic.Int32
	versionReady := func() {
		if readyCount.Add(1) == 2 {
			ready()
		}
	}
	done := make(chan error, 2)
	for _, stream := range []struct {
		command, result, suffix string
	}{{Commands, Results, "-v1"}, {CommandsV2, ResultsV2, "-v2"}} {
		incoming, outgoing, group := stream.result, stream.command, "hmdp-trade-payment-results"
		if commands {
			incoming, outgoing, group = stream.command, stream.result, "hmdp-payment-commands"
		}
		go func() {
			done <- Run(ctx, db, brokers, incoming, outgoing, group+stream.suffix, apply, logger, versionReady)
		}()
	}
	err := <-done
	cancel()
	return errors.Join(err, <-done)
}

func checkTopics(ctx context.Context, brokers []string, topics ...string) error {
	transport := &kafka.Transport{DialTimeout: 2 * time.Second}
	defer transport.CloseIdleConnections()
	client := &kafka.Client{Addr: kafka.TCP(brokers...), Transport: transport, Timeout: 3 * time.Second}
	response, err := client.Metadata(ctx, &kafka.MetadataRequest{Topics: topics})
	if err != nil {
		return err
	}
	for _, name := range topics {
		found := false
		for _, topic := range response.Topics {
			if topic.Name == name && topic.Error == nil && len(topic.Partitions) > 0 {
				found = true
				break
			}
		}
		if !found {
			return fmt.Errorf("payment topic %s is unavailable", name)
		}
	}
	return nil
}

func relay(ctx context.Context, db *gorm.DB, writer *kafka.Writer, logger *slog.Logger) error {
	for ctx.Err() == nil {
		operation, cancel := context.WithTimeout(ctx, 5*time.Second)
		count, err := publishBatch(operation, db, writer.Topic, writer.WriteMessages)
		cancel()
		if err != nil && ctx.Err() == nil {
			logger.Warn("publish payment outbox", "error", err)
		}
		if count == 32 && err == nil {
			continue
		}
		if !wait(ctx) {
			break
		}
	}
	return nil
}

func publishBatch(ctx context.Context, db *gorm.DB, topic string, publish func(context.Context, ...kafka.Message) error) (int, error) {
	var rows []struct {
		ID      uint64
		OrderID string
		Payload []byte
	}
	err := db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Raw(`SELECT id, order_id, payload FROM payment_event_outbox
			WHERE protocol_version = ? AND published_at IS NULL ORDER BY id LIMIT 32 FOR UPDATE SKIP LOCKED`, topicVersion(topic)).Scan(&rows).Error; err != nil {
			return err
		}
		if len(rows) == 0 {
			return nil
		}
		ids := make([]uint64, 0, len(rows))
		messages := make([]kafka.Message, 0, len(rows))
		spans := make([]trace.Span, 0, len(rows))
		for _, row := range rows {
			ids = append(ids, row.ID)
			message := kafka.Message{Key: []byte(row.OrderID), Value: row.Payload}
			producer := ctx
			if event, err := decode(message, topic); err == nil {
				producer = observability.RestoreTrace(ctx, event.Trace)
			}
			spans = append(spans, observability.Produce(producer, topic, &message))
			messages = append(messages, message)
		}
		err := publish(ctx, messages...)
		for _, span := range spans {
			if err != nil {
				span.SetStatus(codes.Error, "publication failed")
			}
			span.End()
		}
		if err != nil {
			return err
		}
		return tx.Exec("UPDATE payment_event_outbox SET published_at = UTC_TIMESTAMP(3) WHERE id IN ?", ids).Error
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	return len(rows), err
}

func consume(ctx context.Context, reader *kafka.Reader, topic string, apply func(context.Context, Event) error, logger *slog.Logger) error {
	for ctx.Err() == nil {
		message, err := reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() == nil {
				logger.Warn("fetch payment event", "error", err)
			}
			if !wait(ctx) {
				return nil
			}
			continue
		}
		event, err := decode(message, topic)
		if err != nil {
			return fmt.Errorf("%s partition %d offset %d: %w", topic, message.Partition, message.Offset, err)
		}
		for ctx.Err() == nil {
			operation, cancel := context.WithTimeout(ctx, 5*time.Second)
			operation, span := observability.Consume(operation, message, "kafka apply "+event.Kind)
			err := apply(operation, event)
			if err != nil {
				span.SetStatus(codes.Error, "application failed")
			}
			span.End()
			cancel()
			if err == nil {
				break
			}
			if errors.Is(err, ErrInvalid) {
				return fmt.Errorf("payment event %s: %w", event.ID, err)
			}
			if ctx.Err() == nil {
				logger.Warn("apply payment event", "event_id", event.ID, "error", err)
			}
			if !wait(ctx) {
				return nil
			}
		}
		// Rejoin on a commit error. A new reader replays from the last committed offset.
		operation, cancel := context.WithTimeout(ctx, 5*time.Second)
		err = reader.CommitMessages(operation, message)
		cancel()
		if ctx.Err() == nil && err != nil {
			return fmt.Errorf("commit payment event %s: %w", event.ID, err)
		}
	}
	return nil
}

func wait(ctx context.Context) bool {
	timer := time.NewTimer(250 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

package paymentsaga

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/segmentio/kafka-go"
	"gorm.io/gorm"
)

func CheckOutbox(ctx context.Context, db *gorm.DB) error {
	rows, err := db.WithContext(ctx).Raw("SELECT event_id, protocol_version FROM payment_event_outbox LIMIT 0").Rows()
	if err != nil {
		return err
	}
	return rows.Close()
}

func runStream(ctx context.Context, db *gorm.DB, brokers []string, incoming, outgoing, group string, logger *slog.Logger) error {
	transport := &kafka.Transport{DialTimeout: 2 * time.Second}
	defer transport.CloseIdleConnections()
	writer := streamWriter(brokers, outgoing, transport)
	reader := kafka.NewReader(kafka.ReaderConfig{Brokers: brokers, Topic: incoming, GroupID: group,
		StartOffset: kafka.FirstOffset, MaxWait: 500 * time.Millisecond, QueueCapacity: 64})
	operation, stop := context.WithCancel(ctx)
	defer stop()
	done := make(chan struct{})
	go func() {
		defer close(done)
		relay(operation, db, writer, logger)
	}()
	err := consume(operation, db, reader, incoming, logger)
	stop()
	<-done
	return errors.Join(err, reader.Close(), writer.Close())
}

func streamWriter(brokers []string, topic string, transport *kafka.Transport) *kafka.Writer {
	return &kafka.Writer{Addr: kafka.TCP(brokers...), Topic: topic, Transport: transport,
		Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll, MaxAttempts: 1,
		BatchTimeout: 15 * time.Millisecond, ReadTimeout: 3 * time.Second, WriteTimeout: 3 * time.Second}
}

// RunVersions keeps the two topics and group offsets independent during migration.
func RunVersions(ctx context.Context, db *gorm.DB, brokers []string, commands bool,
	apply func(*gorm.DB, Event) error, logger *slog.Logger, ready func()) error {
	if len(brokers) == 0 {
		return errors.New("payment saga requires Kafka brokers")
	}
	dlq, group := ResultsDLQ, "hmdp-trade-payment-results"
	if commands {
		dlq, group = CommandsDLQ, "hmdp-payment-commands"
	}
	check, stopCheck := context.WithTimeout(ctx, 5*time.Second)
	err := checkTopics(check, brokers, Commands, Results, CommandsV2, ResultsV2, dlq)
	if err == nil {
		err = checkDeliverySchema(check, db)
	}
	stopCheck()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var jobs sync.WaitGroup
	transport := &kafka.Transport{DialTimeout: 2 * time.Second}
	defer transport.CloseIdleConnections()
	writer := streamWriter(brokers, dlq, transport)
	jobs.Go(func() { relay(ctx, db, writer, logger) })
	for range 2 {
		jobs.Go(func() { runInbox(ctx, db, apply, logger) })
	}
	done := make(chan error, 2)
	for _, stream := range []struct {
		command, result, suffix string
	}{{Commands, Results, "-v1"}, {CommandsV2, ResultsV2, "-v2"}} {
		incoming, outgoing := stream.result, stream.command
		if commands {
			incoming, outgoing = outgoing, incoming
		}
		jobs.Go(func() { done <- runStream(ctx, db, brokers, incoming, outgoing, group+stream.suffix, logger) })
	}
	ready()
	err = <-done
	cancel()
	jobs.Wait()
	return errors.Join(err, <-done, writer.Close())
}

func checkDeliverySchema(ctx context.Context, db *gorm.DB) error {
	for _, query := range []string{
		"SELECT lease_token, next_attempt_at FROM payment_event_outbox LIMIT 0",
		"SELECT fingerprint, state FROM payment_event_inbox LIMIT 0",
		"SELECT message_payload, resolved_at FROM payment_message_failures LIMIT 0",
		"SELECT operator FROM payment_retry_audit LIMIT 0",
	} {
		rows, err := db.WithContext(ctx).Raw(query).Rows()
		if err != nil {
			return err
		}
		if err := rows.Close(); err != nil {
			return err
		}
	}
	return nil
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

func consume(ctx context.Context, db *gorm.DB, reader *kafka.Reader, topic string, logger *slog.Logger) error {
	for ctx.Err() == nil {
		message, err := reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() == nil {
				logger.Warn("fetch payment event", "topic", topic, "error", err)
			}
			if !wait(ctx) {
				return nil
			}
			continue
		}
		for {
			operation, cancel := context.WithTimeout(ctx, 5*time.Second)
			err = persistMessage(operation, db, topic, message)
			cancel()
			if err == nil {
				break
			}
			if ctx.Err() == nil {
				logger.Warn("persist payment event", "topic", topic, "partition", message.Partition, "offset", message.Offset, "error", err)
			}
			if !wait(ctx) {
				return nil
			}
		}
		operation, cancel := context.WithTimeout(ctx, 5*time.Second)
		err = reader.CommitMessages(operation, message)
		cancel()
		if ctx.Err() == nil && err != nil {
			return fmt.Errorf("commit payment event %s/%d/%d: %w", topic, message.Partition, message.Offset, err)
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

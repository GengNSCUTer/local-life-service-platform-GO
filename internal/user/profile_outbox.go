package user

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/common/observability"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/profileevent"
	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"gorm.io/gorm"
)

func CheckProfileSchema(ctx context.Context, db *gorm.DB) error {
	for _, query := range []string{
		"SELECT profile_version FROM tb_user LIMIT 0",
		"SELECT event_id FROM user_profile_outbox LIMIT 0",
	} {
		rows, err := db.WithContext(ctx).Raw(query).Rows()
		if err != nil {
			return fmt.Errorf("check User profile schema: %w", err)
		}
		if err := rows.Close(); err != nil {
			return err
		}
	}
	return nil
}

func ExportProfiles(ctx context.Context, db *gorm.DB, output io.Writer) (int, error) {
	rows, err := db.WithContext(ctx).Raw(`SELECT id, COALESCE(nick_name, ''), COALESCE(icon, ''), profile_version
		FROM tb_user ORDER BY id`).Rows()
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	encoder := json.NewEncoder(output)
	count := 0
	for rows.Next() {
		var profile profileevent.Profile
		if err := rows.Scan(&profile.ID, &profile.NickName, &profile.Icon, &profile.Version); err != nil {
			return count, err
		}
		if err := profile.Validate(); err != nil {
			return count, fmt.Errorf("user %d: %w", profile.ID, err)
		}
		if err := encoder.Encode(profile); err != nil {
			return count, err
		}
		count++
	}
	return count, rows.Err()
}

func RunProfileRelay(ctx context.Context, db *gorm.DB, brokers []string, logger *slog.Logger, ready func()) error {
	if len(brokers) == 0 {
		return errors.New("profile relay requires Kafka brokers")
	}
	check, cancel := context.WithTimeout(ctx, 3*time.Second)
	err := CheckProfileSchema(check, db)
	cancel()
	if err != nil {
		return err
	}
	transport := &kafka.Transport{DialTimeout: 2 * time.Second}
	defer transport.CloseIdleConnections()
	if ready != nil {
		client := kafka.Client{Addr: kafka.TCP(brokers...), Transport: transport, Timeout: 3 * time.Second}
		metadata, err := client.Metadata(ctx, &kafka.MetadataRequest{Topics: []string{profileevent.Topic}})
		if err != nil {
			return err
		}
		if len(metadata.Topics) != 1 || metadata.Topics[0].Error != nil || len(metadata.Topics[0].Partitions) == 0 {
			return errors.New("User profile Kafka topic is unavailable")
		}
	}
	writer := &kafka.Writer{
		Addr: kafka.TCP(brokers...), Topic: profileevent.Topic, Transport: transport,
		Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll, MaxAttempts: 1,
		BatchTimeout: 10 * time.Millisecond, ReadTimeout: 3 * time.Second, WriteTimeout: 3 * time.Second,
	}
	defer writer.Close()
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	if ready != nil {
		ready()
	}
	for ctx.Err() == nil {
		operation, cancel := context.WithTimeout(ctx, 5*time.Second)
		count, err := publishProfileBatch(operation, db, writer.WriteMessages)
		cancel()
		if err != nil && ctx.Err() == nil {
			logger.Warn("publish User profiles", "error", err)
		}
		if count == 64 && err == nil {
			continue
		}
		select {
		case <-ctx.Done():
		case <-ticker.C:
		}
	}
	return nil
}

func publishProfileBatch(ctx context.Context, db *gorm.DB, publish func(context.Context, ...kafka.Message) error) (int, error) {
	var pending []struct {
		ID      uint64
		UserID  uint64
		Payload []byte
	}
	err := db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Raw(`SELECT id, user_id, payload FROM user_profile_outbox
			WHERE published_at IS NULL ORDER BY id LIMIT 64 FOR UPDATE SKIP LOCKED`).Scan(&pending).Error; err != nil {
			return err
		}
		if len(pending) == 0 {
			return nil
		}
		ids := make([]uint64, 0, len(pending))
		messages := make([]kafka.Message, 0, len(pending))
		spans := make([]trace.Span, 0, len(pending))
		for _, row := range pending {
			ids = append(ids, row.ID)
			message := kafka.Message{Key: profileevent.Key(row.UserID), Value: row.Payload}
			var event profileevent.Event
			producer := ctx
			if err := json.Unmarshal(row.Payload, &event); err == nil {
				producer = observability.RestoreTrace(ctx, event.Trace)
			}
			spans = append(spans, observability.Produce(producer, profileevent.Topic, &message))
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
		return tx.Exec("UPDATE user_profile_outbox SET published_at = UTC_TIMESTAMP(3) WHERE id IN ?", ids).Error
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	return len(pending), err
}

package user

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/observability"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/profileevent"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/platform/outbox"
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
	encoder := json.NewEncoder(output)
	count := 0
	err := db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var after uint64
		for {
			var rows []struct {
				ID             uint64
				NickName       string
				Icon           string
				ProfileVersion uint64
			}
			if err := tx.Raw(`SELECT id, COALESCE(nick_name,'') nick_name, COALESCE(icon,'') icon, profile_version
				FROM tb_user WHERE id>? ORDER BY id LIMIT 1000`, after).Scan(&rows).Error; err != nil {
				return err
			}
			for _, row := range rows {
				profile := profileevent.Profile{Profile: auth.Profile{ID: row.ID, NickName: row.NickName, Icon: row.Icon}, Version: row.ProfileVersion}
				if err := profile.Validate(); err != nil {
					return fmt.Errorf("user %d: %w", row.ID, err)
				}
				if err := encoder.Encode(profile); err != nil {
					return err
				}
				count++
				after = profile.ID
			}
			if len(rows) < 1000 {
				return nil
			}
		}
	}, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	return count, err
}

func ExportProfile(ctx context.Context, db *gorm.DB, output io.Writer, id uint64) error {
	var profile profileevent.Profile
	if err := db.WithContext(ctx).Raw(`SELECT id, COALESCE(nick_name,''), COALESCE(icon,''), profile_version
		FROM tb_user WHERE id=?`, id).Row().Scan(&profile.ID, &profile.NickName, &profile.Icon, &profile.Version); err != nil {
		return err
	}
	if err := profile.Validate(); err != nil {
		return err
	}
	return json.NewEncoder(output).Encode(profile)
}

func RunProfileRelay(ctx context.Context, db *gorm.DB, brokers []string, logger *slog.Logger, ready func()) error {
	if len(brokers) == 0 {
		return errors.New("profile relay requires Kafka brokers")
	}
	check, cancel := context.WithTimeout(ctx, 3*time.Second)
	err := CheckProfileRelaySchema(check, db)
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
		count, err := publishProfileBatch(ctx, db, writer.WriteMessages)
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

type profileOutboxRow struct {
	ID       uint64
	UserID   uint64
	Payload  []byte
	Attempts int
}

func CheckProfileRelaySchema(ctx context.Context, db *gorm.DB) error {
	if err := CheckProfileSchema(ctx, db); err != nil {
		return err
	}
	rows, err := db.WithContext(ctx).Raw("SELECT lease_token, next_attempt_at FROM user_profile_outbox LIMIT 0").Rows()
	if err != nil {
		return err
	}
	return rows.Close()
}

func claimProfileBatch(ctx context.Context, db *gorm.DB, token string) ([]profileOutboxRow, error) {
	var pending []profileOutboxRow
	err := db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Raw(`SELECT o.id, o.user_id, o.payload, o.attempts FROM user_profile_outbox o
			WHERE o.published_at IS NULL AND o.next_attempt_at <= UTC_TIMESTAMP(3)
			AND (o.lease_until IS NULL OR o.lease_until <= UTC_TIMESTAMP(3))
			AND NOT EXISTS (SELECT 1 FROM user_profile_outbox earlier WHERE earlier.user_id=o.user_id
				AND earlier.published_at IS NULL AND earlier.profile_version < o.profile_version)
			ORDER BY o.id LIMIT 64 FOR UPDATE SKIP LOCKED`).Scan(&pending).Error; err != nil || len(pending) == 0 {
			return err
		}
		ids := make([]uint64, 0, len(pending))
		for _, row := range pending {
			ids = append(ids, row.ID)
		}
		return tx.Exec(`UPDATE user_profile_outbox SET lease_until=TIMESTAMPADD(SECOND,30,UTC_TIMESTAMP(3)),
			lease_token=?, attempts=attempts+1 WHERE id IN ?`, token, ids).Error
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	return pending, err
}

func publishProfileBatch(ctx context.Context, db *gorm.DB, publish func(context.Context, ...kafka.Message) error) (int, error) {
	token := rand.Text()
	claim, cancel := context.WithTimeout(ctx, 3*time.Second)
	pending, err := claimProfileBatch(claim, db, token)
	cancel()
	if err != nil || len(pending) == 0 {
		return 0, err
	}
	send, cancel := context.WithTimeout(ctx, 5*time.Second)
	messages := make([]kafka.Message, 0, len(pending))
	spans := make([]trace.Span, 0, len(pending))
	for _, row := range pending {
		message := kafka.Message{Key: profileevent.Key(row.UserID), Value: row.Payload}
		var event profileevent.Event
		producer := send
		if err := json.Unmarshal(row.Payload, &event); err == nil {
			producer = observability.RestoreTrace(send, event.Trace)
		}
		spans = append(spans, observability.Produce(producer, profileevent.Topic, &message))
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
	finish, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	rows := db.WithContext(finish).Table("user_profile_outbox").Where("lease_token=? AND published_at IS NULL", token)
	if publishErr == nil {
		return len(pending), rows.Updates(map[string]any{"published_at": gorm.Expr("UTC_TIMESTAMP(3)"), "lease_until": nil, "lease_token": nil}).Error
	}
	for _, row := range pending {
		err := rows.Session(&gorm.Session{}).Where("id=?", row.ID).Updates(map[string]any{
			"next_attempt_at": gorm.Expr("TIMESTAMPADD(MICROSECOND,?,UTC_TIMESTAMP(3))", outbox.RetryDelay(row.Attempts+1).Microseconds()),
			"lease_until":     nil, "lease_token": nil,
		}).Error
		publishErr = errors.Join(publishErr, err)
	}
	return len(pending), publishErr
}

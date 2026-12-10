package social

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/observability"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/profileevent"
	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel/codes"
	"gorm.io/gorm"
)

const projectionTable = "social_user_profiles"

func CheckProfileProjection(ctx context.Context, db *gorm.DB) error {
	rows, err := db.WithContext(ctx).Raw("SELECT profile_version, profile_deleted FROM social_user_profiles LIMIT 0").Rows()
	if err != nil {
		return fmt.Errorf("check Social profile schema: %w", err)
	}
	return rows.Close()
}

func applyProfile(ctx context.Context, db *gorm.DB, profile profileevent.Profile) *gorm.DB {
	return db.WithContext(ctx).Exec(`INSERT INTO social_user_profiles (id, nick_name, icon, profile_version, profile_deleted)
		VALUES (?, ?, ?, ?, ?) AS incoming
		ON DUPLICATE KEY UPDATE
		    nick_name = IF(incoming.profile_version > social_user_profiles.profile_version, incoming.nick_name, social_user_profiles.nick_name),
		    icon = IF(incoming.profile_version > social_user_profiles.profile_version, incoming.icon, social_user_profiles.icon),
		    profile_deleted = IF(incoming.profile_version > social_user_profiles.profile_version, incoming.profile_deleted, social_user_profiles.profile_deleted),
		    profile_version = GREATEST(social_user_profiles.profile_version, incoming.profile_version)`,
		profile.ID, profile.NickName, profile.Icon, profile.Version, profile.Deleted)
}

func RunProfileConsumer(ctx context.Context, db *gorm.DB, brokers []string, group string, ready func()) error {
	check, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := CheckProfileProjection(check, db); err != nil {
		return err
	}
	rows, err := db.WithContext(check).Raw("SELECT digest, lease_token FROM social_profile_failures LIMIT 0").Rows()
	if err != nil {
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	client := kafka.Client{Addr: kafka.TCP(brokers...)}
	metadata, err := client.Metadata(check, &kafka.MetadataRequest{Topics: []string{profileevent.Topic, profileevent.DLQ}})
	if err != nil {
		return err
	}
	if len(metadata.Topics) != 2 {
		return errors.New("profile Kafka topics unavailable")
	}
	for _, topic := range metadata.Topics {
		if topic.Error != nil || len(topic.Partitions) == 0 {
			return fmt.Errorf("profile Kafka topic %s unavailable", topic.Name)
		}
	}
	ready()
	for ctx.Err() == nil {
		reader := kafka.NewReader(kafka.ReaderConfig{Brokers: brokers, Topic: profileevent.Topic, GroupID: group, StartOffset: kafka.FirstOffset, MaxWait: 500 * time.Millisecond, QueueCapacity: 64})
		consumeProfileStream(ctx, db, reader)
		_ = reader.Close()
		if !waitProfileRetry(ctx, time.Second) {
			break
		}
	}
	return nil
}

func consumeProfileStream(ctx context.Context, db *gorm.DB, reader *kafka.Reader) {
	for ctx.Err() == nil {
		message, err := reader.FetchMessage(ctx)
		if err != nil {
			return
		}
		for {
			if err := consumeProfile(ctx, db, message, nil); err == nil {
				break
			}
			if !waitProfileRetry(ctx, time.Second) {
				return
			}
		}
		commit, cancel := context.WithTimeout(ctx, 5*time.Second)
		err = reader.CommitMessages(commit, message)
		cancel()
		if err != nil {
			return
		}
	}
}

func waitProfileRetry(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func consumeProfile(ctx context.Context, db *gorm.DB, message kafka.Message, commit func(context.Context, ...kafka.Message) error) error {
	profile, decodeErr := profileevent.Decode(message)
	operation, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	operation, span := observability.Consume(operation, message, "kafka apply user profile")
	defer span.End()
	err := db.WithContext(operation).Transaction(func(tx *gorm.DB) error {
		if decodeErr != nil {
			reason := "invalid_payload"
			if errors.Is(decodeErr, profileevent.ErrKeyMismatch) {
				reason = "key_mismatch"
			}
			return recordProfileFailure(tx, message, reason)
		}
		applied := applyProfile(operation, tx, profile)
		if applied.Error != nil {
			return applied.Error
		}
		var actual storedProfile
		if err := tx.Table(projectionTable).Take(&actual, "id=?", profile.ID).Error; err != nil {
			return err
		}
		if actual.ProfileVersion == profile.Version && !actual.matches(profile) {
			return recordProfileFailure(tx, message, "version_conflict")
		}
		if applied.RowsAffected > 0 {
			return tx.Exec(`INSERT INTO social_profile_apply_delay(kafka_partition,delay_seconds)
				VALUES (?,?) AS incoming ON DUPLICATE KEY UPDATE delay_seconds=incoming.delay_seconds`, message.Partition, max(0, time.Since(profile.OccurredAt).Seconds())).Error
		}
		return nil
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		span.SetStatus(codes.Error, "projection failed")
		return err
	}
	if commit != nil {
		return commit(operation, message)
	}
	return nil
}

func (row storedProfile) matches(profile profileevent.Profile) bool {
	return row.Profile == profile.Profile && row.ProfileDeleted == profile.Deleted
}

type storedProfile struct {
	auth.Profile
	ProfileVersion uint64
	ProfileDeleted bool
}

func ImportProfiles(ctx context.Context, db *gorm.DB, input io.Reader) (int, error) {
	return readProfiles(input, func(profile profileevent.Profile) error {
		return applyProfile(ctx, db, profile).Error
	})
}

func CheckProfiles(ctx context.Context, db *gorm.DB, input io.Reader) (int, error) {
	return readProfiles(input, func(expected profileevent.Profile) error {
		var actual storedProfile
		if err := db.WithContext(ctx).Table(projectionTable).Take(&actual, "id = ?", expected.ID).Error; err != nil {
			return err
		}
		if actual.ProfileVersion < expected.Version || (actual.ProfileVersion == expected.Version && !actual.matches(expected)) {
			return fmt.Errorf("projection differs from snapshot version %d (projection version %d)", expected.Version, actual.ProfileVersion)
		}
		return nil
	})
}

func readProfiles(input io.Reader, handle func(profileevent.Profile) error) (int, error) {
	decoder := json.NewDecoder(input)
	count := 0
	for {
		var profile profileevent.Profile
		if err := decoder.Decode(&profile); err != nil {
			if errors.Is(err, io.EOF) {
				return count, nil
			}
			return count, fmt.Errorf("decode snapshot record %d: %w", count+1, err)
		}
		if err := profile.Validate(); err != nil {
			return count, fmt.Errorf("snapshot record %d: %w", count+1, err)
		}
		if err := handle(profile); err != nil {
			return count, fmt.Errorf("snapshot user %d: %w", profile.ID, err)
		}
		count++
	}
}

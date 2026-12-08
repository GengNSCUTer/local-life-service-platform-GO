package social

import (
	"context"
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
	rows, err := db.WithContext(ctx).Raw("SELECT profile_version FROM social_user_profiles LIMIT 0").Rows()
	if err != nil {
		return fmt.Errorf("check Social profile schema: %w", err)
	}
	return rows.Close()
}

func applyProfile(ctx context.Context, db *gorm.DB, profile profileevent.Profile) error {
	return db.WithContext(ctx).Exec(`INSERT INTO social_user_profiles (id, nick_name, icon, profile_version)
		VALUES (?, ?, ?, ?) AS incoming
		ON DUPLICATE KEY UPDATE
		    nick_name = IF(incoming.profile_version > social_user_profiles.profile_version, incoming.nick_name, social_user_profiles.nick_name),
		    icon = IF(incoming.profile_version > social_user_profiles.profile_version, incoming.icon, social_user_profiles.icon),
		    profile_version = GREATEST(social_user_profiles.profile_version, incoming.profile_version)`,
		profile.ID, profile.NickName, profile.Icon, profile.Version).Error
}

func RunProfileConsumer(ctx context.Context, db *gorm.DB, brokers []string, group string, ready func()) (runErr error) {
	check, cancel := context.WithTimeout(ctx, 3*time.Second)
	err := CheckProfileProjection(check, db)
	cancel()
	if err != nil {
		return err
	}
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: brokers, Topic: profileevent.Topic, GroupID: group, StartOffset: kafka.FirstOffset,
		MaxWait: 500 * time.Millisecond, QueueCapacity: 64,
	})
	defer func() { runErr = errors.Join(runErr, reader.Close()) }()
	ready()
	for ctx.Err() == nil {
		message, err := reader.FetchMessage(ctx)
		if err == nil {
			err = consumeProfile(ctx, db, message, reader.CommitMessages)
		}
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("consume User profile at partition %d offset %d: %w", message.Partition, message.Offset, err)
		}
	}
	return nil
}

func consumeProfile(ctx context.Context, db *gorm.DB, message kafka.Message, commit func(context.Context, ...kafka.Message) error) error {
	profile, err := profileevent.Decode(message)
	if err != nil {
		return err
	}
	operation, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	operation, span := observability.Consume(operation, message, "kafka apply user profile")
	defer span.End()
	if err := applyProfile(operation, db, profile); err != nil {
		span.SetStatus(codes.Error, "projection failed")
		return err
	}
	return commit(operation, message)
}

func ImportProfiles(ctx context.Context, db *gorm.DB, input io.Reader) (int, error) {
	return readProfiles(input, func(profile profileevent.Profile) error {
		return applyProfile(ctx, db, profile)
	})
}

func CheckProfiles(ctx context.Context, db *gorm.DB, input io.Reader) (int, error) {
	return readProfiles(input, func(expected profileevent.Profile) error {
		var actual struct {
			auth.Profile
			ProfileVersion uint64
		}
		if err := db.WithContext(ctx).Table(projectionTable).Take(&actual, "id = ?", expected.ID).Error; err != nil {
			return err
		}
		if actual.ProfileVersion < expected.Version || (actual.ProfileVersion == expected.Version && actual.Profile != expected.Profile) {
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

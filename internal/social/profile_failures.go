package social

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/common/profileevent"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/platform/outbox"
	"github.com/segmentio/kafka-go"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type ProfileFailure struct {
	ID             uint64     `json:"id"`
	Topic          string     `json:"topic"`
	KafkaPartition int        `json:"partition"`
	KafkaOffset    int64      `json:"offset"`
	UserID         *uint64    `json:"userId,omitempty"`
	Reason         string     `json:"reason"`
	Digest         []byte     `json:"digest"`
	Attempts       int        `json:"-"`
	ResolvedAt     *time.Time `json:"resolvedAt,omitempty"`
}

func recordProfileFailure(tx *gorm.DB, message kafka.Message, reason string) error {
	digest := sha256.Sum256(message.Value)
	var userID any
	if id, err := strconv.ParseUint(string(message.Key), 10, 64); err == nil && id > 0 && string(profileevent.Key(id)) == string(message.Key) {
		userID = id
	}
	return tx.Exec(`INSERT INTO social_profile_failures(topic,kafka_partition,kafka_offset,user_id,reason,digest)
		VALUES (?,?,?,?,?,?) ON DUPLICATE KEY UPDATE id=social_profile_failures.id`, profileevent.Topic, message.Partition, message.Offset, userID, reason, digest[:]).Error
}

func RunProfileDLQ(ctx context.Context, db *gorm.DB, brokers []string, ready func()) error {
	writer := &kafka.Writer{Addr: kafka.TCP(brokers...), Topic: profileevent.DLQ, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll, MaxAttempts: 1, WriteTimeout: 3 * time.Second, BatchTimeout: 10 * time.Millisecond}
	defer writer.Close()
	ready()
	for ctx.Err() == nil {
		ok, err := publishProfileFailure(ctx, db, writer.WriteMessages)
		if (!ok || err != nil) && !waitProfileRetry(ctx, time.Second) {
			break
		}
	}
	return nil
}

func publishProfileFailure(ctx context.Context, db *gorm.DB, publish func(context.Context, ...kafka.Message) error) (bool, error) {
	var failure ProfileFailure
	token := rand.Text()
	claim, cancel := context.WithTimeout(ctx, 3*time.Second)
	err := db.WithContext(claim).Transaction(func(tx *gorm.DB) error {
		if err := tx.Raw(`SELECT * FROM social_profile_failures WHERE published_at IS NULL AND next_attempt_at<=UTC_TIMESTAMP(3)
			AND (lease_until IS NULL OR lease_until<=UTC_TIMESTAMP(3)) ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED`).Scan(&failure).Error; err != nil || failure.ID == 0 {
			return err
		}
		return tx.Exec(`UPDATE social_profile_failures SET lease_token=?,lease_until=TIMESTAMPADD(SECOND,30,UTC_TIMESTAMP(3)),attempts=attempts+1 WHERE id=?`, token, failure.ID).Error
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	cancel()
	if err != nil || failure.ID == 0 {
		return false, err
	}
	body, err := json.Marshal(failure)
	if err != nil {
		return true, err
	}
	send, cancel := context.WithTimeout(ctx, 5*time.Second)
	publishErr := publish(send, kafka.Message{Key: strconv.AppendUint(nil, failure.ID, 10), Value: body})
	cancel()
	finish, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	update := map[string]any{"lease_until": nil, "lease_token": nil}
	if publishErr == nil {
		update["published_at"] = gorm.Expr("UTC_TIMESTAMP(3)")
	} else {
		update["next_attempt_at"] = gorm.Expr("TIMESTAMPADD(MICROSECOND,?,UTC_TIMESTAMP(3))", outbox.RetryDelay(failure.Attempts+1).Microseconds())
	}
	err = db.WithContext(finish).Table("social_profile_failures").Where("id=? AND lease_token=?", failure.ID, token).Updates(update).Error
	return true, errors.Join(publishErr, err)
}

func GetProfileFailure(ctx context.Context, db *gorm.DB, id uint64) (ProfileFailure, error) {
	var failure ProfileFailure
	err := db.WithContext(ctx).Table("social_profile_failures").Take(&failure, "id=?", id).Error
	return failure, err
}

func validateProfileReview(operator, reason string) error {
	if operator == "" || reason == "" || len(operator) > 96 || len(reason) > 512 {
		return errors.New("operator and reason are required")
	}
	return nil
}

func ReviewProfileFailure(ctx context.Context, db *gorm.DB, id uint64, operator, reason string, authority *profileevent.Profile) error {
	if err := validateProfileReview(operator, reason); err != nil {
		return err
	}
	return db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var failure ProfileFailure
		if err := tx.Table("social_profile_failures").Clauses(clause.Locking{Strength: "UPDATE"}).Take(&failure, "id=? AND resolved_at IS NULL", id).Error; err != nil {
			return err
		}
		var prior any
		outcome := "closed"
		if authority != nil {
			if err := authority.Validate(); err != nil {
				return err
			}
			if failure.UserID == nil || authority.ID != *failure.UserID {
				return fmt.Errorf("authority does not match the affected user")
			}
			version, err := repairReviewedProfile(ctx, tx, *authority)
			if err != nil {
				return err
			}
			prior, outcome = version, "authority_applied"
		}
		if err := tx.Exec("INSERT INTO social_profile_reviews(failure_id,user_id,prior_version,operator,reason,outcome) VALUES (?,?,?,?,?,?)", id, failure.UserID, prior, operator, reason, outcome).Error; err != nil {
			return err
		}
		return tx.Exec("UPDATE social_profile_failures SET resolved_at=UTC_TIMESTAMP(3) WHERE id=?", id).Error
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
}

func repairReviewedProfile(ctx context.Context, tx *gorm.DB, authority profileevent.Profile) (uint64, error) {
	var current storedProfile
	err := tx.Table(projectionTable).Clauses(clause.Locking{Strength: "UPDATE"}).Take(&current, "id=?", authority.ID).Error
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		return 0, err
	}
	if current.ProfileDeleted && !authority.Deleted && current.ProfileVersion >= authority.Version {
		return current.ProfileVersion, errors.New("authority cannot replace the deletion marker")
	}
	if current.ProfileVersion != authority.Version {
		return current.ProfileVersion, applyProfile(ctx, tx, authority).Error
	}
	return current.ProfileVersion, tx.Exec("UPDATE social_user_profiles SET nick_name=?,icon=?,profile_deleted=? WHERE id=? AND profile_version=?", authority.NickName, authority.Icon, authority.Deleted, authority.ID, authority.Version).Error
}

// ReviewProfileDrift repairs a same-version conflict found by reconciliation.
func ReviewProfileDrift(ctx context.Context, db *gorm.DB, authority profileevent.Profile, operator, reason string) error {
	if err := validateProfileReview(operator, reason); err != nil {
		return err
	}
	if err := authority.Validate(); err != nil {
		return err
	}
	return db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var current storedProfile
		if err := tx.Table(projectionTable).Clauses(clause.Locking{Strength: "UPDATE"}).Take(&current, "id=?", authority.ID).Error; err != nil {
			return err
		}
		if current.ProfileVersion != authority.Version || current.matches(authority) {
			return errors.New("projection no longer has the reported same-version conflict")
		}
		if _, err := repairReviewedProfile(ctx, tx, authority); err != nil {
			return err
		}
		return tx.Exec(`INSERT INTO social_profile_reviews(user_id,prior_version,operator,reason,outcome)
			VALUES (?,?,?,?,?)`, authority.ID, current.ProfileVersion, operator, reason, "drift_repaired").Error
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
}

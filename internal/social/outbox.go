package social

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	"github.com/segmentio/kafka-go"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const socialOutboxTable = "social_blog_outbox"

type socialPublisher interface {
	WriteMessages(context.Context, ...kafka.Message) error
}

func (s *Service) claimOutbox(ctx context.Context, limit int) (string, []publishedBlog, error) {
	var events []publishedBlog
	token := rand.Text()
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Table(socialOutboxTable).Where("due_at <= CURRENT_TIMESTAMP(3)").Order("due_at, blog_id").Limit(limit).
			Clauses(clause.Locking{Strength: "UPDATE", Options: "SKIP LOCKED"}).Find(&events).Error; err != nil {
			return err
		}
		if len(events) == 0 {
			return gorm.ErrRecordNotFound
		}
		ids := make([]uint64, len(events))
		for i, event := range events {
			ids[i] = event.BlogID
		}
		return tx.Table(socialOutboxTable).Where("blog_id IN ?", ids).Updates(map[string]any{
			"lease_token": token, "due_at": gorm.Expr("TIMESTAMPADD(SECOND, 10, CURRENT_TIMESTAMP(3))"),
		}).Error
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	return token, events, err
}

func (s *Service) publishNext(ctx context.Context, writer socialPublisher) error {
	started := time.Now()
	token, events, err := s.claimOutbox(ctx, s.outboxBatch)
	if err != nil {
		return err
	}
	if s.metrics != nil {
		s.metrics.outboxClaim.Observe(time.Since(started).Seconds())
	}
	messages := make([]kafka.Message, 0, len(events))
	for _, event := range events {
		payload, err := json.Marshal(event)
		if err != nil {
			return err
		}
		messages = append(messages, kafka.Message{Key: []byte(strconv.FormatUint(event.AuthorID, 10)), Value: payload})
	}
	if s.metrics != nil {
		s.metrics.outboxBatch.Observe(float64(len(messages)))
	}
	sendErr := writer.WriteMessages(ctx, messages...)
	var each kafka.WriteErrors
	if sendErr != nil && (!errors.As(sendErr, &each) || len(each) != len(events)) {
		return sendErr
	}
	confirmed := make([]uint64, 0, len(events))
	for i, event := range events {
		if sendErr == nil || each[i] == nil {
			confirmed = append(confirmed, event.BlogID)
		}
	}
	if len(confirmed) == 0 {
		return sendErr
	}
	deleteCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer cancel()
	return errors.Join(sendErr, s.ackOutbox(deleteCtx, token, confirmed))
}

func (s *Service) ackOutbox(ctx context.Context, token string, ids []uint64) error {
	return s.db.WithContext(ctx).Exec("DELETE FROM social_blog_outbox WHERE lease_token = ? AND blog_id IN ?", token, ids).Error
}

package social

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/segmentio/kafka-go"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const messageBatchSize = 256

type messageEvent struct {
	EventID    string `json:"eventId"`
	SenderID   uint64 `json:"senderId"`
	ReceiverID uint64 `json:"receiverId"`
	TargetID   uint64 `json:"targetId"`
	Type       string `json:"type"`
}

func (e messageEvent) valid() bool {
	if e.SenderID == 0 || e.TargetID == 0 || len(e.EventID) == 0 || len(e.EventID) > 64 {
		return false
	}
	// The unique key is ASCII. Reject controls, spaces (including padding)
	// and non-ASCII before they can reach MySQL.
	for _, c := range e.EventID {
		if c < '!' || c > '~' {
			return false
		}
	}
	switch e.Type {
	case "like", "comment", "reply", "follow", "mention_blog", "mention_comment":
		return e.ReceiverID != 0 && e.ReceiverID != e.SenderID
	case "special_post":
		return e.ReceiverID == 0
	}
	return false
}

func (s *Service) claimMessages(ctx context.Context) (string, []messageEvent, error) {
	token := rand.Text()
	var events []messageEvent
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Table("social_message_outbox").Where("due_at <= CURRENT_TIMESTAMP(3)").
			Order("due_at, event_id").Limit(s.outboxBatch).
			Clauses(clause.Locking{Strength: "UPDATE", Options: "SKIP LOCKED"}).Find(&events).Error; err != nil {
			return err
		}
		if len(events) == 0 {
			return gorm.ErrRecordNotFound
		}
		ids := make([]string, len(events))
		for i, e := range events {
			ids[i] = e.EventID
		}
		return tx.Exec(`UPDATE social_message_outbox SET lease_token = ?, due_at = TIMESTAMPADD(SECOND, 10, CURRENT_TIMESTAMP(3))
			WHERE event_id IN ?`, token, ids).Error
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	return token, events, err
}

// Kafka runs outside the claim transaction. Only acknowledge our own lease,
// including when Kafka confirms just part of the batch.
func (s *Service) publishNextMessages(ctx context.Context, writer socialPublisher) error {
	token, events, err := s.claimMessages(ctx)
	if err != nil {
		return err
	}
	messages := make([]kafka.Message, len(events))
	for i, e := range events {
		payload, err := json.Marshal(e)
		if err != nil {
			return err
		}
		messages[i] = kafka.Message{Key: []byte(e.EventID), Value: payload}
	}
	sendErr := writer.WriteMessages(ctx, messages...)
	var each kafka.WriteErrors
	if sendErr != nil && (!errors.As(sendErr, &each) || len(each) != len(events)) {
		return sendErr
	}
	confirmed := make([]string, 0, len(events))
	for i, e := range events {
		if sendErr == nil || each[i] == nil {
			confirmed = append(confirmed, e.EventID)
		}
	}
	if len(confirmed) == 0 {
		return sendErr
	}
	ackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer cancel()
	err = s.db.WithContext(ackCtx).Exec("DELETE FROM social_message_outbox WHERE lease_token = ? AND event_id IN ?", token, confirmed).Error
	return errors.Join(sendErr, err)
}

func decodeMessageEvent(raw []byte) (messageEvent, bool) {
	// Missing or null receiverId must never imply a broadcast.
	var payload struct {
		messageEvent
		Receiver *uint64 `json:"receiverId"`
	}
	if len(raw) > 2048 || json.Unmarshal(raw, &payload) != nil || payload.Receiver == nil {
		return messageEvent{}, false
	}
	payload.ReceiverID = *payload.Receiver
	return payload.messageEvent, payload.valid()
}

func (s *Service) handleMessage(ctx context.Context, raw []byte) error {
	payload, ok := decodeMessageEvent(raw)
	if !ok {
		return errInvalidSocialEvent
	}
	err := s.deliverMessage(ctx, payload)
	if s.messageFanoutWorkers > 0 && payload.Type == "special_post" {
		// Only a confirmed payload conflict is permanent. Keep storage and
		// job-state failures on the retry path, including SQL conversion errors.
		if err == errMessageFanoutConflict {
			return errInvalidSocialEvent
		}
		return err
	}
	var dbErr *mysql.MySQLError
	if errors.As(err, &dbErr) {
		switch dbErr.Number {
		case 1264, 1265, 1366, 1406: // Out of range, truncated, invalid encoding or too long.
			return errInvalidSocialEvent
		}
	}
	return err
}

func (s *Service) deliverMessage(ctx context.Context, event messageEvent) error {
	if !event.valid() {
		return errInvalidSocialEvent
	}
	if s.messageFanoutWorkers > 0 && event.Type == "special_post" {
		op, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		err := s.EnqueueMessageFanout(op, event)
		traceMessageFanoutEnqueue(ctx, event.EventID, err)
		return err
	}
	// Give each page its own deadline. A large audience can take longer than
	// a single SQL timeout. Replays after a crash use the same receiver/event key.
	var after uint64
	for {
		operation, cancel := context.WithTimeout(ctx, 5*time.Second)
		page := startMessageBenchPage(ctx, after)
		viewers, inserted, err := s.insertMessageBatch(operation, event, after)
		page.sqlDone()
		cancel()
		if err != nil {
			page.finish(viewers, false, err)
			return err
		}
		// An earlier group may have committed before the worker lost its
		// connection or exited. Replay must also remove stale reservations.
		if inserted || (s.messageFanoutWorkers > 0 && event.Type != "special_post") {
			page.startCache()
			s.invalidateDeliveredMessages(ctx, viewers)
		}
		page.finish(viewers, inserted, nil)
		if len(viewers) < messageBatchSize {
			return nil
		}
		after = viewers[len(viewers)-1]
	}
}

const (
	insertMessageSQL = "INSERT INTO social_notifications (receiver_id, sender_id, target_id, type, event_id) "
	// A duplicate must preserve id, created_at and is_read.
	keepMessageSQL     = " ON DUPLICATE KEY UPDATE id = social_notifications.id"
	eligibleSpecialSQL = "follow_user_id = ? AND since_blog_id < ? AND user_id <> ?"
)

func insertOrdinaryMessage(db *gorm.DB, event messageEvent) (bool, error) {
	result := db.Exec(insertMessageSQL+"VALUES (?, ?, ?, ?, ?)"+keepMessageSQL, event.ReceiverID, event.SenderID, event.TargetID, event.Type, event.EventID)
	return result.RowsAffected > 0, result.Error
}

func (s *Service) insertMessageBatch(ctx context.Context, event messageEvent, after uint64) ([]uint64, bool, error) {
	db := s.db.WithContext(ctx)
	if event.Type != "special_post" {
		inserted, err := insertOrdinaryMessage(db, event)
		return []uint64{event.ReceiverID}, inserted, err
	}
	var viewers []uint64
	if err := db.Table("social_special_follows").Where(eligibleSpecialSQL+" AND user_id > ?", event.SenderID, event.TargetID, event.SenderID, after).
		Order("user_id").Limit(messageBatchSize).Pluck("user_id", &viewers).Error; err != nil || len(viewers) == 0 {
		return nil, false, err
	}
	inserted, err := insertSpecialMessages(db, event, viewers)
	return viewers, inserted, err
}

func insertSpecialMessages(db *gorm.DB, event messageEvent, viewers []uint64) (bool, error) {
	// Recheck subscription eligibility at insertion in case a viewer unsubscribed
	// or resubscribed after the cursor query.
	result := db.Exec(insertMessageSQL+"SELECT user_id, follow_user_id, ?, ?, ? FROM social_special_follows WHERE "+eligibleSpecialSQL+
		" AND user_id IN ? ORDER BY user_id"+keepMessageSQL, event.TargetID, event.Type, event.EventID, event.SenderID, event.TargetID, event.SenderID, viewers)
	return result.RowsAffected > 0, result.Error
}

func (s *Service) invalidateDeliveredMessages(ctx context.Context, viewers []uint64) {
	if len(viewers) == 1 {
		s.invalidateMessages(ctx, viewers[0])
		return
	}
	// Bound Redis work per page. MySQL is authoritative and short cache TTLs
	// cover a crash or a cache outage after the insert.
	ctx, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
	defer cancel()
	var wg sync.WaitGroup
	workers := min(8, len(viewers))
	for i := range workers {
		wg.Go(func() {
			for j := i; j < len(viewers) && ctx.Err() == nil; j += workers {
				s.invalidateMessages(ctx, viewers[j])
			}
		})
	}
	wg.Wait()
}

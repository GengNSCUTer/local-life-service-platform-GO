package social

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

func TestMessageEventValidation(t *testing.T) {
	for _, kind := range []string{"like", "comment", "reply", "follow", "mention_blog", "mention_comment", "special_post"} {
		event := messageEvent{EventID: strings.Repeat("x", 64), SenderID: 1, ReceiverID: 2, TargetID: 3, Type: kind}
		if kind == "special_post" {
			event.ReceiverID = 0
		}
		if !event.valid() {
			t.Fatalf("rejected %q", kind)
		}
	}
	s := new(Service)
	for _, event := range []messageEvent{
		{"", 1, 2, 3, "like"}, {strings.Repeat("x", 65), 1, 2, 3, "comment"}, {"é", 1, 2, 3, "follow"},
		{"a\x00b", 1, 2, 3, "like"}, {"id ", 1, 2, 3, "reply"}, {"id", 0, 2, 3, "like"}, {"id", 1, 2, 0, "reply"},
		{"id", 1, 0, 3, "like"}, {"id", 1, 1, 3, "comment"}, {"id", 1, 2, 3, "special_post"}, {"id", 1, 2, 3, "unknown"},
	} {
		raw, err := json.Marshal(event)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.handleMessage(t.Context(), raw); !errors.Is(err, errInvalidSocialEvent) {
			t.Errorf("accepted %s: %v", raw, err)
		}
	}
	for _, raw := range []string{
		"{", `{"eventId":"x","type":"special_post","senderId":1,"targetId":2}`,
		`{"eventId":"x","type":"special_post","senderId":1,"targetId":2,"receiverId":null}`,
		`{"eventId":"x","type":"like","senderId":1,"targetId":2,"receiverId":18446744073709551616}`,
	} {
		if err := s.handleMessage(t.Context(), []byte(raw)); !errors.Is(err, errInvalidSocialEvent) {
			t.Errorf("accepted %s: %v", raw, err)
		}
	}
}

func TestFeedPushRetriesRedisFailure(t *testing.T) {
	s := new(Service)
	event := publishedBlog{BlogID: 1, AuthorID: 2, CreatedAt: time.Now()}
	if err := s.pushFeedEvent(t.Context(), event, []uint64{3}); err == nil {
		t.Fatal("unavailable cache advanced a live shard")
	}
	closed := redis.NewClient(&redis.Options{Addr: "127.0.0.1:0"})
	closed.Close()
	s.ConfigureNotificationCache(closed)
	if err := s.pushFeedEvent(t.Context(), event, []uint64{3}); !errors.Is(err, redis.ErrClosed) {
		t.Fatalf("Redis read error was not returned: %v", err)
	}
	event.CreatedAt = event.CreatedAt.Add(-feedEventTTL)
	if err := s.pushFeedEvent(t.Context(), event, []uint64{3}); err != nil {
		t.Fatal(err)
	}
}

func TestMessageWorkerDelivery(t *testing.T) {
	dsn := os.Getenv("HMDP_SOCIAL_OUTBOX_TEST_DSN")
	if dsn == "" {
		t.Skip("requires a worker-free MySQL database with migration 029")
	}
	db, err := gorm.Open(mysql.Open(dsn))
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	// Publishing must release the claim connection before invoking Kafka.
	pool.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	s := New(db, nil, slog.Default())
	exec := func(query string, args ...any) {
		t.Helper()
		if err := db.WithContext(ctx).Exec(query, args...).Error; err != nil {
			t.Fatal(err)
		}
	}
	count := func(query string, args ...any) int {
		t.Helper()
		var n int
		if err := db.WithContext(ctx).Raw(query, args...).Row().Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if count("SELECT COUNT(*) FROM social_message_outbox") != 0 {
		t.Fatal("message worker test requires an empty message outbox")
	}
	author := uint64(time.Now().UnixNano())
	prefix := rand.Text()
	direct, special := prefix+"-a", prefix+"-b"
	defer db.Exec("DELETE FROM social_special_follows WHERE follow_user_id = ?", author)
	defer db.Exec("DELETE FROM social_message_outbox WHERE event_id IN (?,?)", direct, special)
	defer db.Exec("DELETE FROM social_notifications WHERE event_id IN (?,?)", direct, special)
	exec(`INSERT INTO social_message_outbox (event_id,sender_id,receiver_id,target_id,type)
		VALUES (?, ?, 13, 9, 'like'), (?, ?, 0, 9, 'special_post')`, direct, author, special, author)
	exec(`INSERT INTO social_special_follows (user_id,follow_user_id,since_blog_id)
		WITH RECURSIVE n AS (SELECT 1 AS i UNION ALL SELECT i+1 FROM n WHERE i < ?)
		SELECT 1000 + i * 3, ?, IF(i = 2, 9, 8) FROM n`, messageBatchSize+2, author)
	var batch []kafka.Message
	rejected := errors.New("broker rejected second message")
	err = s.publishNextMessages(ctx, outboxPublisherFunc(func(ctx context.Context, messages ...kafka.Message) error {
		if len(messages) != 2 || string(messages[0].Key) != direct || string(messages[1].Key) != special {
			t.Fatal("incorrect batch")
		}
		if _, _, err := s.claimMessages(ctx); !errors.Is(err, gorm.ErrRecordNotFound) {
			t.Fatalf("reclaimed a live lease: %v", err)
		}
		batch = messages
		return kafka.WriteErrors{nil, rejected}
	}))
	if err == nil || count("SELECT COUNT(*) FROM social_message_outbox WHERE event_id=?", direct) != 0 ||
		count("SELECT COUNT(*) FROM social_message_outbox WHERE event_id=?", special) != 1 {
		t.Fatalf("partial acknowledgement: %v", err)
	}
	exec("UPDATE social_message_outbox SET due_at=NOW(3) WHERE event_id=?", special)
	err = s.publishNextMessages(ctx, outboxPublisherFunc(func(ctx context.Context, messages ...kafka.Message) error {
		exec("UPDATE social_message_outbox SET due_at=NOW(3) WHERE event_id=?", special)
		if _, claimed, err := s.claimMessages(ctx); err != nil || len(claimed) != 1 {
			t.Fatalf("lease recovery: %v %v", claimed, err)
		}
		return nil
	}))
	if err != nil || count("SELECT COUNT(*) FROM social_message_outbox WHERE event_id=?", special) != 1 {
		t.Fatalf("stale acknowledgement: %v", err)
	}
	for i := range 2 {
		for _, m := range batch {
			if err := s.handleMessage(ctx, m.Value); err != nil {
				t.Fatal(err)
			}
		}
		if i == 0 {
			exec("UPDATE social_notifications SET is_read=1 WHERE event_id IN (?,?) AND receiver_id IN (13,1003)", direct, special)
		}
	}
	if count("SELECT COUNT(*) FROM social_notifications WHERE event_id IN (?,?) AND is_read=1", direct, special) != 2 ||
		count("SELECT COUNT(*) FROM social_notifications WHERE event_id=? AND receiver_id=13 AND sender_id=? AND target_id=9 AND type='like'", direct, author) != 1 ||
		count("SELECT COUNT(*) FROM social_notifications WHERE event_id=?", special) != messageBatchSize+1 ||
		count("SELECT COUNT(*) FROM social_notifications WHERE event_id=? AND receiver_id=1006", special) != 0 {
		t.Fatal("duplicate changed read state, delivered to an ineligible viewer or missed a batch")
	}
}

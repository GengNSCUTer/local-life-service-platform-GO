package social

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

func TestMessagePageCursor(t *testing.T) {
	m := Message{ID: math.MaxUint64, ReceiverID: 7, CreatedAt: time.Date(2026, 1, 2, 3, 4, 5, 123000000, time.FixedZone("local", 8*3600))}
	cursor := messageCursor(m)
	stamp, id, err := parseMessageCursor(cursor)
	if err != nil || stamp != "2026-01-02 03:04:05.123" || id != m.ID {
		t.Fatal(stamp, id, err)
	}
	for _, bad := range []string{"", "?", cursor + "\n", cursor + "=", messageCursor(Message{CreatedAt: m.CreatedAt}), messageCursor(Message{ID: 1})} {
		if _, _, err := parseMessageCursor(bad); err == nil {
			t.Fatalf("accepted %q", bad)
		}
	}
	page := MessagePage{List: []Message{m}}
	if !page.validFor(7) || page.validFor(8) {
		t.Fatal("invalid page ownership")
	}
	raw, err := json.Marshal(MessagePage{List: []Message{}})
	if err != nil || string(raw) != `{"list":[],"nextCursor":""}` {
		t.Fatal(string(raw), err)
	}
}

func requireMessageStatus(t *testing.T, err error, status int) {
	t.Helper()
	var issue RequestError
	if !errors.As(err, &issue) || issue.Status != status {
		t.Fatalf("expected %d, got %v", status, err)
	}
}

func TestMessageReadValidation(t *testing.T) {
	s := new(Service)
	ctx := t.Context()
	_, list := s.Messages(ctx, 0, "")
	_, count := s.UnreadMessages(ctx, 0)
	_, updates := s.FeedUpdates(ctx, 0)
	for _, err := range []error{list, count, updates, s.MarkMessageRead(ctx, 0, 1), s.MarkFeedSeen(ctx, 0, 1)} {
		requireMessageStatus(t, err, http.StatusUnauthorized)
	}
	_, cursor := s.Messages(ctx, 1, "bad")
	for _, err := range []error{cursor, s.MarkMessageRead(ctx, 1, 0), s.MarkFeedSeen(ctx, 1, 0)} {
		requireMessageStatus(t, err, http.StatusBadRequest)
	}
}

func TestMessageReadsIntegration(t *testing.T) {
	dsn, addr := os.Getenv("HMDP_SOCIAL_TEST_DSN"), os.Getenv("HMDP_SOCIAL_TEST_REDIS_ADDR")
	if dsn == "" || addr == "" {
		t.Skip("requires isolated social MySQL and Redis")
	}
	ctx := t.Context()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{})
	must(err)
	pool, err := db.DB()
	must(err)
	defer pool.Close()
	index := 0
	if raw := os.Getenv("HMDP_SOCIAL_TEST_REDIS_DB"); raw != "" {
		index, err = strconv.Atoi(raw)
		must(err)
		if index < 0 {
			t.Fatal("invalid Redis DB")
		}
	}
	cache := redis.NewClient(&redis.Options{Addr: addr, Password: os.Getenv("HMDP_SOCIAL_TEST_REDIS_PASSWORD"), DB: index, ContextTimeoutEnabled: true})
	defer cache.Close()
	const viewer, other, author uint64 = 870001, 870002, 870003
	tx := db.Begin()
	must(tx.Error)
	defer tx.Rollback()
	s := New(tx, nil, nil)
	s.ConfigureNotificationCache(cache)
	first, unread := messageCacheKey(viewer, "first"), messageCacheKey(viewer, "unread")
	keys := []string{first, unread, feedWindowKey(viewer), messageCacheKey(other, "first"), messageCacheKey(other, "unread"), feedWindowKey(other)}
	existing, err := cache.Exists(ctx, keys...).Result()
	must(err)
	if existing != 0 {
		t.Fatal("test keys already in use")
	}
	defer cache.Del(ctx, keys...)
	exec := func(query string, args ...any) { t.Helper(); must(tx.Exec(query, args...).Error) }
	// Tie the first 20 timestamps and put a newer ID on an older timestamp.
	for i := range 21 {
		event := "e" + strconv.Itoa(i)
		if i == 1 {
			event = "E0"
		}
		stamp := "2026-01-01 00:00:00.001"
		if i == 20 {
			stamp = "2026-01-01 00:00:00.000"
		}
		exec("INSERT INTO social_notifications(receiver_id,sender_id,target_id,type,event_id,created_at) VALUES(?,?,?,'like',?,?)", viewer, author, i+1, event, stamp)
	}
	exec("INSERT INTO social_notifications(receiver_id,sender_id,target_id,type,event_id) VALUES(?,?,1,'like','e0')", other, author)
	page, err := s.Messages(ctx, viewer, "")
	must(err)
	if len(page.List) != 20 || page.NextCursor == "" || page.List[0].TargetID != 20 || page.List[19].TargetID != 1 {
		t.Fatal(page)
	}
	next, err := s.Messages(ctx, viewer, page.NextCursor)
	must(err)
	if len(next.List) != 1 || next.List[0].TargetID != 21 || next.NextCursor != "" {
		t.Fatal(next)
	}
	count := func(want uint64) {
		t.Helper()
		n, err := s.UnreadMessages(ctx, viewer)
		must(err)
		if n != want {
			t.Fatal(n, want)
		}
	}
	count(21)
	for _, key := range []string{first, unread} {
		ttl, err := cache.TTL(ctx, key).Result()
		must(err)
		if ttl <= 0 || ttl > messageCacheTTL {
			t.Fatal(key, ttl)
		}
	}
	// Simulate a cache payload accidentally copied into another user's key.
	for _, kind := range []string{"first", "unread"} {
		data, err := cache.Get(ctx, messageCacheKey(viewer, kind)).Result()
		must(err)
		must(cache.Set(ctx, messageCacheKey(other, kind), data, time.Second).Err())
	}
	theirs, err := s.Messages(ctx, other, "")
	must(err)
	n, err := s.UnreadMessages(ctx, other)
	must(err)
	if len(theirs.List) != 1 || theirs.List[0].ReceiverID != other || n != 1 {
		t.Fatal(theirs, n)
	}
	id := page.List[0].ID
	requireMessageStatus(t, s.MarkMessageRead(ctx, other, id), 404)
	must(cache.Del(ctx, unread).Err())
	_, pending := s.readMessageCache(ctx, viewer, "unread", &n)
	if pending.token == "" {
		t.Fatal("no fill reservation")
	}
	must(s.MarkMessageRead(ctx, viewer, id))
	if exists, err := cache.Exists(ctx, first, unread).Result(); err != nil || exists != 0 {
		t.Fatal("stale cache after mark", exists, err)
	}
	s.fillMessageCache(ctx, pending, uint64(21))
	count(20)
	must(s.MarkMessageRead(ctx, viewer, id))
	page, err = s.Messages(ctx, viewer, "")
	must(err)
	if !page.List[0].IsRead {
		t.Fatal("stale first page")
	}
	count(20)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	s.invalidateMessages(canceled, viewer)
	remaining, err := cache.Exists(ctx, first, unread).Result()
	must(err)
	if remaining != 0 {
		t.Fatal("invalidation lost after cancellation")
	}
	exec("INSERT INTO social_follows VALUES (?,?)", viewer, author)
	exec("INSERT INTO tb_blog(id,shop_id,user_id,title,images,content) VALUES (870010,1,?,'a','','a'),(870011,1,?,'b','','b')", author, author)
	check := func(want FeedUpdate) {
		t.Helper()
		got, err := s.FeedUpdates(ctx, viewer)
		must(err)
		if got != want {
			t.Fatal(got, want)
		}
	}
	check(FeedUpdate{870011, true})
	requireMessageStatus(t, s.MarkFeedSeen(ctx, other, 870011), 404)
	requireMessageStatus(t, s.MarkFeedSeen(ctx, viewer, math.MaxUint64), 404)
	must(s.MarkFeedSeen(ctx, viewer, 870010))
	check(FeedUpdate{870011, true})
	must(s.MarkFeedSeen(ctx, viewer, 870011))
	must(s.MarkFeedSeen(ctx, viewer, 870010))
	check(FeedUpdate{870011, false})
}

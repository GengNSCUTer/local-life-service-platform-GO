package social

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"os"
	"strconv"
	"testing"

	"github.com/redis/go-redis/v9"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func TestMessageFlow(t *testing.T) {
	dsn, addr := os.Getenv("HMDP_SOCIAL_TEST_DSN"), os.Getenv("HMDP_SOCIAL_TEST_REDIS_ADDR")
	if dsn == "" || addr == "" {
		t.Skip("requires isolated MySQL and Redis")
	}
	ctx := t.Context()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	rejected := func(err error, status int) {
		t.Helper()
		var issue RequestError
		if !errors.As(err, &issue) || issue.Status != status {
			t.Fatalf("expected HTTP %d, got %v", status, err)
		}
	}
	index := 0
	if raw := os.Getenv("HMDP_SOCIAL_TEST_REDIS_DB"); raw != "" {
		n, err := strconv.Atoi(raw)
		must(err)
		index = n
	}
	cache := redis.NewClient(&redis.Options{Addr: addr, Password: os.Getenv("HMDP_SOCIAL_TEST_REDIS_PASSWORD"), DB: index, ContextTimeoutEnabled: true})
	defer cache.Close()
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{Logger: logger.Discard})
	must(err)
	pool, err := db.DB()
	must(err)
	defer pool.Close()
	// Service transactions use savepoints, leaving all SQL fixtures in this transaction.
	tx := db.WithContext(ctx).Begin()
	must(tx.Error)
	defer tx.Rollback()
	author := uint64(1<<50) + rand.Uint64N(1<<49)
	viewer, third := author+1, author+2
	users := []uint64{author, viewer, third}
	var keys []string
	for _, id := range users {
		keys = append(keys, messageCacheKey(id, "first"), messageCacheKey(id, "unread"), feedWindowKey(id))
	}
	n, err := cache.Exists(ctx, keys...).Result()
	must(err)
	if n != 0 {
		t.Fatal("message fixture key collision")
	}
	defer func() {
		if err := cache.Del(context.Background(), keys...).Err(); err != nil {
			t.Error(err)
		}
	}()
	accounts := messageAccounts{author: true, viewer: true, third: true}
	// Keep publication hints out of the shared Redis database. The message
	// reader and delivery path use the real cache.
	writer := New(tx, nil, nil)
	writer.ConfigureAccounts(accounts, accounts.Exists)
	s := New(tx, cache, nil)
	s.ConfigureAccounts(accounts, accounts.Exists)
	post := func(body string) uint64 {
		t.Helper()
		id, err := writer.publish(ctx, author, BlogInput{ShopID: author, Title: "message flow", Content: body})
		must(err)
		return id
	}
	unread := func(user, want uint64) {
		t.Helper()
		got, err := s.UnreadMessages(ctx, user)
		must(err)
		if got != want {
			t.Fatalf("unread for %d: got %d, want %d", user, got, want)
		}
	}
	updates := func(id uint64, has bool) {
		t.Helper()
		got, err := s.FeedUpdates(ctx, viewer)
		must(err)
		if got.LatestID != id || got.HasUpdates != has {
			t.Fatalf("feed update %+v, want %d %t", got, id, has)
		}
	}

	rejected(s.SetSpecialFollow(ctx, 0, author, true), http.StatusUnauthorized)
	rejected(s.SetSpecialFollow(ctx, viewer, author, true), http.StatusBadRequest)
	must(s.Follow(ctx, viewer, author, true))
	must(s.Follow(ctx, viewer, author, true))
	first := post(fmt.Sprintf("@%d @%d @%d", third, author, third))
	updates(first, true)
	rejected(s.MarkFeedSeen(ctx, third, first), http.StatusNotFound)
	must(s.MarkFeedSeen(ctx, viewer, first))
	updates(first, false)
	must(s.SetSpecialFollow(ctx, viewer, author, true))
	push := post("push")
	must(s.SetSpecialFollow(ctx, viewer, author, true))
	writer.ConfigureNotificationPull(1)
	pull := post("pull")
	updates(pull, true)
	must(s.MarkFeedSeen(ctx, viewer, pull))
	must(s.MarkFeedSeen(ctx, viewer, first))
	updates(pull, false)

	// Roll back a real like and its outbox row together, before delivery.
	checkLike := func(want int) {
		t.Helper()
		var likes, messages int
		must(tx.Raw(`SELECT
			(SELECT COUNT(*) FROM social_blog_likes WHERE blog_id=? AND user_id=?),
			(SELECT COUNT(*) FROM social_message_outbox WHERE target_id=? AND sender_id=? AND type='like')`,
			first, third, first, third).Row().Scan(&likes, &messages))
		if likes != want || messages != want {
			t.Fatalf("likes=%d messages=%d want=%d", likes, messages, want)
		}
	}
	must(tx.SavePoint("before_like").Error)
	must(s.Like(ctx, third, first, true))
	checkLike(1)
	must(tx.RollbackTo("before_like").Error)
	checkLike(0)

	must(s.Like(ctx, author, first, true))
	must(s.Like(ctx, viewer, first, true))
	must(s.Like(ctx, viewer, first, true))
	must(s.Like(ctx, viewer, first, false))
	_, err = s.CreateComment(ctx, author, first, nil, "self", "")
	must(err)
	body := fmt.Sprintf("@%d，@%d @%d", third, third, viewer)
	comment, err := s.CreateComment(ctx, viewer, first, nil, body, "retry")
	must(err)
	delete(accounts, third)
	retry, err := s.CreateComment(ctx, viewer, first, nil, body, "retry")
	accounts[third] = true
	must(err)
	if retry != comment {
		t.Fatal("retry returned a different comment")
	}
	_, err = s.CreateComment(ctx, viewer, first, &comment, "self reply", "")
	must(err)
	reply, err := s.CreateComment(ctx, third, first, &comment, "reply", "")
	must(err)
	nested, err := s.CreateComment(ctx, author, first, &reply, "nested", "")
	must(err)
	_, err = s.CreateComment(ctx, viewer, first, nil, "@1", "invalid")
	rejected(err, http.StatusBadRequest)

	type route struct {
		kind             string
		from, to, target uint64
	}
	want := map[route]bool{
		{"follow", viewer, author, author}:          true,
		{"mention_blog", author, third, first}:      true,
		{"special_post", author, 0, push}:           true,
		{"special_post", author, 0, pull}:           true,
		{"like", viewer, author, first}:             true,
		{"comment", viewer, author, comment}:        true,
		{"mention_comment", viewer, third, comment}: true,
		{"reply", third, viewer, reply}:             true,
		{"reply", author, third, nested}:            true,
	}
	var events []messageEvent
	must(tx.Table("social_message_outbox").Where("sender_id IN ?", users).Find(&events).Error)
	// Subscribe after both posts but before delivery. No historical reminders.
	must(s.Follow(ctx, third, author, true))
	must(s.SetSpecialFollow(ctx, third, author, true))
	unread(author, 0)
	for _, event := range events {
		key := route{event.Type, event.SenderID, event.ReceiverID, event.TargetID}
		if event.EventID == "" || !want[key] {
			t.Fatalf("unexpected event %+v", event)
		}
		delete(want, key)
		must(s.deliverMessage(ctx, event))
		must(s.deliverMessage(ctx, event))
	}
	if len(want) != 0 {
		t.Fatalf("missing events %v", want)
	}
	for _, id := range users {
		unread(id, 3)
	}
	page, err := s.Messages(ctx, viewer, "")
	must(err)
	if len(page.List) != 3 || page.NextCursor != "" {
		t.Fatalf("viewer page %+v", page)
	}
	m := page.List[0]
	rejected(s.MarkMessageRead(ctx, third, m.ID), http.StatusNotFound)
	unread(viewer, 3)
	must(s.MarkMessageRead(ctx, viewer, m.ID))
	must(s.MarkMessageRead(ctx, viewer, m.ID))
	for _, event := range events {
		must(s.deliverMessage(ctx, event))
	}
	unread(viewer, 2)
	page, err = s.Messages(ctx, viewer, "")
	must(err)
	if len(page.List) != 3 || page.List[0].ID != m.ID || !page.List[0].IsRead {
		t.Fatal("replay changed read state")
	}
	removed, err := cache.Del(ctx, messageCacheKey(viewer, "first"), messageCacheKey(viewer, "unread")).Result()
	must(err)
	if removed != 2 {
		t.Fatalf("expected populated cache, deleted %d keys", removed)
	}
	must(cache.Del(ctx, feedWindowKey(viewer)).Err())
	unread(viewer, 2)
	page, err = s.Messages(ctx, viewer, "")
	must(err)
	if len(page.List) != 3 || !page.List[0].IsRead {
		t.Fatal("lost read state after cache eviction")
	}
	updates(pull, false)

	// Force a tie at the page boundary and verify the ID tie-breaker.
	for range 18 {
		id, err := writer.CreateComment(ctx, viewer, first, nil, "page", "")
		must(err)
		var event messageEvent
		must(tx.Table("social_message_outbox").Where("sender_id=? AND target_id=? AND type='comment'", viewer, id).Take(&event).Error)
		must(s.deliverMessage(ctx, event))
	}
	must(tx.Exec("UPDATE social_notifications SET created_at=CURRENT_TIMESTAMP(3) WHERE receiver_id=?", author).Error)
	unread(author, 21)
	page, err = s.Messages(ctx, author, "")
	must(err)
	if len(page.List) != 20 || page.NextCursor == "" {
		t.Fatal("missing first page or cursor")
	}
	tail, err := s.Messages(ctx, author, page.NextCursor)
	must(err)
	if len(tail.List) != 1 || tail.NextCursor != "" {
		t.Fatalf("unexpected tail %+v", tail)
	}
	all := append(page.List, tail.List...)
	for i, row := range all {
		if row.ReceiverID != author || row.IsRead || (i > 0 && all[i-1].ID <= row.ID) {
			t.Fatalf("unexpected row %d: %+v", i, row)
		}
	}
	must(s.SetSpecialFollow(ctx, third, author, false))
	must(s.SetSpecialFollow(ctx, third, author, false))
	must(s.Follow(ctx, viewer, author, false))
	must(s.Follow(ctx, viewer, author, false))
	rejected(s.SetSpecialFollow(ctx, viewer, author, true), http.StatusBadRequest)
	last := post("no subscribers")
	var count int64
	must(tx.Table("social_message_outbox").Where("sender_id=? AND target_id=? AND type='special_post'", author, last).Count(&count).Error)
	if count != 0 {
		t.Fatal("reminder queued after unsubscribe")
	}
	updates(0, false)
}

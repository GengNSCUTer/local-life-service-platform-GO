package social

import (
	"context"
	"database/sql"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

func TestFeedServiceDefaults(t *testing.T) {
	s := New(nil, nil, nil)
	if s.fanoutWorkers < 1 || cap(s.notificationReads) != 8 || cap(s.notificationQueue) != 32 {
		t.Fatalf("unexpected defaults: fanout=%d reads=%d queue=%d", s.fanoutWorkers, cap(s.notificationReads), cap(s.notificationQueue))
	}
	s.ConfigureNotificationRebuild(4)
	if cap(s.notificationReads) != 1 || cap(s.notificationQueue) != 4 {
		t.Fatal("notification rebuild limits did not follow connection budget")
	}
}

func TestFeedEventCodec(t *testing.T) {
	var last string
	for _, e := range []feedEvent{{9, 1, 1, 0}, {10, 2, 7, 3}, {1 << 53, 3, 8, 4}, {1<<53 + 1, 3, 9, 8}, {math.MaxUint64, math.MaxUint64, math.MaxUint64, math.MaxUint64 - 1}} {
		raw := e.encode()
		if got, ok := parseFeedEvent(raw); !ok || got != e || raw <= last {
			t.Fatalf("round trip/order %q: %+v %v", raw, got, ok)
		}
		last = raw
	}
	raw := feedEvent{9, 1, 1, 0}.encode()
	if !strings.HasPrefix(raw, "00000000000000000009:") {
		t.Fatal(raw)
	}
	for i := range raw {
		damaged := []byte(raw)
		damaged[i] ^= 1
		if _, ok := parseFeedEvent(string(damaged)); ok {
			t.Fatalf("accepted corruption at %d", i)
		}
	}
	for _, bad := range []string{"", raw[1:], raw + "0", feedEvent{0, 1, 1, 0}.encode(), feedEvent{1, 0, 1, 0}.encode(), feedEvent{1, 1, 0, 0}.encode(), feedEvent{1, 1, 2, 2}.encode(), feedEvent{1, 1, 2, 3}.encode()} {
		if _, ok := parseFeedEvent(bad); ok {
			t.Fatalf("accepted %q", bad)
		}
	}
}

func TestFeedEventCurrentRead(t *testing.T) {
	dsn := os.Getenv("HMDP_SOCIAL_TEST_DSN")
	if dsn == "" {
		t.Skip("requires isolated MySQL with social migrations")
	}
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	const author = 837271
	tx := db.Begin(&sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if tx.Error != nil {
		t.Fatal(tx.Error)
	}
	defer tx.Rollback()
	var before uint64
	if err := tx.Raw("SELECT revision FROM social_publication_clocks WHERE shard = ?", author%publicationShards).Row().Scan(&before); err != nil {
		t.Fatal(err)
	}
	var first, second feedEvent
	if err := db.Transaction(func(other *gorm.DB) error {
		if err := advancePublication(other, author, &first); err != nil {
			return err
		}
		return advancePublication(other, author+publicationShards, &feedEvent{})
	}); err != nil {
		t.Fatal(err)
	}
	if err := advancePublication(tx, author, &second); err != nil {
		t.Fatal(err)
	}
	if first.Revision != before+1 || second.Previous != first.Revision || second.Revision != before+3 {
		t.Fatalf("snapshot %d, first %+v, second %+v", before, first, second)
	}
}

func TestFeedEventConcurrentFirstPublication(t *testing.T) {
	dsn := os.Getenv("HMDP_SOCIAL_TEST_DSN")
	if dsn == "" {
		t.Skip("requires isolated MySQL with social migrations")
	}
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	const workers = 24
	// Consecutive fresh IDs share an index gap but use distinct clock shards.
	base := uint64(time.Now().UnixNano())
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	start := make(chan struct{})
	type result struct {
		author uint64
		event  feedEvent
		err    error
	}
	results := make(chan result, workers)
	for i := range workers {
		go func(author uint64) {
			<-start
			var event feedEvent
			err := db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
				return advancePublication(tx, author, &event)
			}, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
			results <- result{author, event, err}
		}(base + uint64(i))
	}
	close(start)
	for range workers {
		r := <-results
		if r.err != nil || r.event.Previous != 0 || r.event.Revision == 0 {
			t.Errorf("first publication for %d: event %+v, err %v", r.author, r.event, r.err)
		}
	}
	var count int
	if err := db.Raw(`SELECT COUNT(*) FROM social_author_revisions a
		JOIN social_publication_clocks c ON c.shard = a.publication_shard
		WHERE a.user_id >= ? AND a.user_id < ? AND a.revision = 1 AND a.publication_revision = c.revision`,
		base, base+workers).Row().Scan(&count); err != nil || count != workers {
		t.Errorf("correct first publications: %d of %d, err %v", count, workers, err)
	}
	if err := db.Exec("DELETE FROM social_author_revisions WHERE user_id >= ? AND user_id < ?", base, base+workers).Error; err != nil {
		t.Fatal(err)
	}
}

func TestFeedEventRedis(t *testing.T) {
	addr := os.Getenv("HMDP_SOCIAL_TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("requires isolated Redis")
	}
	var redisDB int
	if raw := os.Getenv("HMDP_SOCIAL_TEST_REDIS_DB"); raw != "" {
		var err error
		redisDB, err = strconv.Atoi(raw)
		if err != nil || redisDB < 0 {
			t.Fatalf("invalid HMDP_SOCIAL_TEST_REDIS_DB %q", raw)
		}
	}
	cache := redis.NewClient(&redis.Options{Addr: addr, Password: os.Getenv("HMDP_SOCIAL_TEST_REDIS_PASSWORD"), DB: redisDB, ContextTimeoutEnabled: true})
	defer cache.Close()
	ctx := context.Background()
	s := New(nil, cache, nil)
	e := feedEvent{513, 7, 90, 61}
	blog := publishedBlog{BlogID: e.ID, AuthorID: e.Author}
	viewers := []uint64{8, 9}
	keys := []string{feedPullKey(7), feedPushKey(8), feedPushKey(9), feedEventKey(513), feedEventKey(1)}
	defer cache.Del(ctx, keys...)
	if err := cache.Del(ctx, keys...).Err(); err != nil {
		t.Fatal(err)
	}
	s.pushFeedEvent(ctx, blog, viewers)
	for _, bad := range []string{"bad", feedEvent{512, 7, 90, 61}.encode(), feedEvent{513, 6, 90, 61}.encode()} {
		if err := cache.Set(ctx, keys[3], bad, feedEventTTL).Err(); err != nil {
			t.Fatal(err)
		}
		s.pushFeedEvent(ctx, blog, viewers)
	}
	if n, err := cache.Exists(ctx, keys[:3]...).Result(); err != nil || n != 0 {
		t.Fatalf("unexpected delivery %d %v", n, err)
	}
	var seed []redis.Z
	for i := uint64(1); i <= 512; i++ {
		seed = append(seed, redis.Z{Member: feedEvent{i, 7, i, i - 1}.encode()})
	}
	for _, key := range keys[:3] {
		if err := cache.ZAdd(ctx, key, seed...).Err(); err != nil {
			t.Fatal(err)
		}
	}
	// Before the first write, both readers must ignore the legacy tail.
	chain := s.feedChains(ctx, viewers[0], []feedChange{{UserID: e.Author, PublicationRevision: 512}})[e.Author]
	if len(chain) != 64 {
		t.Fatalf("read %d historical revisions, want 64", len(chain))
	}
	for rev := uint64(449); rev <= 512; rev++ {
		if link := chain[rev]; link.event.ID != rev || link.sources != feedFromPush|feedFromPull {
			t.Fatalf("revision %d missing from push or pull: %+v", rev, link)
		}
	}

	assertSets := func(want []redis.Z) {
		t.Helper()
		for _, key := range keys[:3] {
			rows, err := cache.ZRangeWithScores(ctx, key, 0, -1).Result()
			if err != nil || !slices.Equal(rows, want) {
				t.Fatalf("%s expected highest 64 IDs, got %d rows, err %v", key, len(rows), err)
			}
		}
	}
	s.cachePublication(ctx, e, true)
	s.cachePublication(ctx, e, false)
	s.pushFeedEvent(ctx, blog, viewers)
	want := append(slices.Clone(seed[449:]), redis.Z{Member: e.encode()})
	assertSets(want)

	// Replay both the head and an evicted low ID out of order.
	s.cachePublication(ctx, e, true)
	s.pushFeedEvent(ctx, blog, viewers)
	low := feedEvent{1, e.Author, 1, 0}
	s.cachePublication(ctx, low, false)
	for range 2 {
		s.cachePublication(ctx, low, true)
		s.pushFeedEvent(ctx, publishedBlog{BlogID: low.ID, AuthorID: low.Author}, viewers)
		assertSets(want)
	}
	for _, key := range keys {
		if ttl, err := cache.TTL(ctx, key).Result(); err != nil || ttl < feedEventTTL-time.Minute || ttl > feedEventTTL {
			t.Fatalf("%s ttl %v %v", key, ttl, err)
		}
	}
}

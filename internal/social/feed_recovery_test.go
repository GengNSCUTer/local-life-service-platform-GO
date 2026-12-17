package social

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

type feedRecoveryAccounts struct{}

func (feedRecoveryAccounts) Exists(context.Context, uint64) (bool, error) { return true, nil }
func (feedRecoveryAccounts) Batch(context.Context, []uint64) (map[uint64]profile, error) {
	return nil, nil
}

type feedRecoverySQL struct {
	logger.Interface
	selects, probes int
}

func (l *feedRecoverySQL) Trace(_ context.Context, _ time.Time, fc func() (string, int64), _ error) {
	query, _ := fc()
	query = strings.ToLower(strings.TrimSpace(query))
	if strings.HasPrefix(query, "select") {
		l.selects++
		if strings.Contains(query, "idx_blog_author") {
			l.probes++
		}
	}
}

func TestFeedRecovery(t *testing.T) {
	dsn, addr := os.Getenv("HMDP_FEED_TEST_DSN"), os.Getenv("HMDP_SOCIAL_TEST_REDIS_ADDR")
	if dsn == "" || addr == "" {
		t.Skip("set HMDP_FEED_TEST_DSN and HMDP_SOCIAL_TEST_REDIS_ADDR for isolated Feed recovery")
	}
	ctx := t.Context()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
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
	// The stage7 harness creates and removes this database with its own MySQL instance.
	var database string
	must(db.Raw("SELECT DATABASE()").Row().Scan(&database))
	if database != "hmdp_stage7_feed_tests" {
		t.Fatalf("expected dedicated Feed test database, got %q", database)
	}
	const viewer, author uint64 = 850001, 850002
	const firstID uint64 = 850001000001
	const pagePosts = 57
	const total = pagePosts + 2 // uncached post followed by a pull publication
	must(db.Exec(fmt.Sprintf("ALTER TABLE tb_blog AUTO_INCREMENT = %d", firstID)).Error)
	keys := []string{feedWindowKey(viewer), feedPushKey(viewer), feedPullKey(author), notificationKey(viewer)}
	for id := firstID; id < firstID+total; id++ {
		key, lease := detailCacheKeys(id)
		keys = append(keys, key, lease, feedEventKey(id))
	}
	n, err := cache.Exists(ctx, keys...).Result()
	must(err)
	if n != 0 {
		t.Fatalf("fixture key collision: %d existing Redis keys", n)
	}
	defer func() {
		if err := cache.Del(context.Background(), keys...).Err(); err != nil {
			t.Error(err)
		}
	}()

	trace := &feedRecoverySQL{Interface: logger.Discard}
	s := New(db.Session(&gorm.Session{Logger: trace}), cache, slog.Default())
	accounts := feedRecoveryAccounts{}
	s.ConfigureAccounts(accounts, accounts.Exists)
	s.ConfigureCapacity(false, true, 0, 1)
	s.ConfigureLocalDetailCache(true)
	must(s.Follow(ctx, viewer, author, true))
	count := 0
	publish := func(writer *Service) uint64 {
		t.Helper()
		count++
		label := strconv.Itoa(count)
		id, err := writer.publish(ctx, author, BlogInput{ShopID: 850003, Title: "title " + label, Images: "image " + label, Content: "body " + label})
		must(err)
		if id != firstID+uint64(count-1) {
			t.Fatalf("unexpected fixture id %d", id)
		}
		return id
	}
	post := func() uint64 { return publish(s) }
	deliver := func(ids ...uint64) {
		t.Helper()
		for _, id := range ids {
			followers, err := s.notifyBatch(ctx, publishedBlog{BlogID: id, AuthorID: author, CreatedAt: time.Now()}, viewer-1, viewer)
			must(err)
			if len(followers) != 1 || followers[0] != viewer {
				t.Fatalf("delivery %d: %v", id, followers)
			}
		}
	}
	// The oracle and setup use a separate GORM logger from the public Feed call.
	check := func(stage string, before uint64, probes, selects int) uint64 {
		t.Helper()
		var want []blogView
		must(db.Raw(`SELECT b.id,b.user_id,b.title,b.images,b.content,b.liked,
 EXISTS(SELECT 1 FROM social_blog_likes l WHERE l.blog_id=b.id AND l.user_id=?) AS is_like
 FROM tb_blog b JOIN social_follows f ON f.follow_user_id=b.user_id
 WHERE f.user_id=? AND (?=0 OR b.id<?) ORDER BY b.id DESC LIMIT 11`, viewer, viewer, before, before).Scan(&want).Error)
		trace.selects, trace.probes = 0, 0
		page, err := s.Feed(ctx, viewer, before)
		must(err)
		if trace.probes != probes || (selects != 0 && trace.selects != selects) {
			t.Fatalf("%s before=%d: SELECT=%d author probes=%d, want probes=%d SELECT=%d (0=unchecked)", stage, before, trace.selects, trace.probes, probes, selects)
		}
		t.Logf("%s before=%d SELECT=%d author probes=%d", stage, before, trace.selects, trace.probes)
		next := ""
		var cursor uint64
		if len(want) > 10 {
			want = want[:10]
			cursor = want[9].ID
			next = strconv.FormatUint(cursor, 10)
		}
		if len(page.List) != len(want) || page.NextCursor != next {
			t.Fatalf("%s before=%d: got %d rows cursor %q, want %d cursor %q", stage, before, len(page.List), page.NextCursor, len(want), next)
		}
		for i, w := range want {
			b := page.List[i]
			if b.ID != w.ID || b.UserID != w.UserID || b.Title != w.Title || b.Images != w.Images || b.Content != w.Content || b.IsLike != w.IsLike || b.Liked != w.Liked {
				t.Fatalf("%s before=%d row %d: got %+v, want %+v", stage, before, i, b, w)
			}
		}
		return cursor
	}
	check("empty", 0, 1, 0)
	a, b := post(), post()
	deliver(b, a, b)
	check("reordered duplicate", 0, 0, 0)
	_, err = s.loadDetail(ctx, b, viewer)
	must(err)
	for _, liked := range []bool{true, false} {
		must(s.Like(ctx, viewer, b, liked))
		check("warm likes", 0, 0, 2)
	}

	older, late, newer := post(), post(), post()
	deliver(newer, older)
	check("missing middle", 0, 1, 0)
	deliver(late)
	check("late delivery", 0, 0, 2)
	deliver(post())
	must(cache.Del(ctx, feedPushKey(viewer)).Err())
	check("lost push set", 0, 1, 0)
	s.ConfigureNotificationPull(1)
	post()
	s.ConfigureNotificationPull(0)
	deliver(post())
	check("push/pull chain", 0, 0, 0)
	must(cache.Set(ctx, feedWindowKey(viewer), "{broken", time.Minute).Err())
	check("corrupt window", 0, 1, 0)
	must(s.Follow(ctx, viewer, author, false))
	check("unfollow", 0, 0, 0)
	post()
	must(s.Follow(ctx, viewer, author, true))
	check("refollow", 0, 1, 0)

	s.ConfigureNotificationPull(1)
	for count < pagePosts {
		post()
	}
	check("long pull chain", 0, 0, 0)
	var before uint64
	for page := 1; page <= 5; page++ {
		before = check("covered cursor", before, 0, 2)
		if before == 0 {
			t.Fatalf("page %d ended early", page)
		}
	}
	if check("outside window", before, 1, 0) != 0 {
		t.Fatal("unexpected extra page")
	}
	check("empty tail", firstID, 1, 0)

	closed := redis.NewClient(&redis.Options{Addr: addr})
	must(closed.Close())
	s.ConfigureNotificationCache(closed)
	cursor := check("closed cache head", 0, 1, 4)
	check("closed cache cursor", cursor, 1, 4)
	s.ConfigureNotificationCache(cache)
	check("restored window", 0, 0, 2)

	// A cache outage must not prevent the publication clock from advancing.
	authorRevision := func() uint64 {
		t.Helper()
		var revision uint64
		must(db.Raw("SELECT publication_revision FROM social_author_revisions WHERE user_id = ?", author).Row().Scan(&revision))
		return revision
	}
	previous := authorRevision()
	uncached := New(db, nil, slog.Default())
	uncached.ConfigureAccounts(accounts, accounts.Exists)
	publish(uncached)
	revision := authorRevision()
	if revision <= previous {
		t.Fatalf("uncached publication did not advance revision: %d -> %d", previous, revision)
	}
	head := post()
	entries, err := cache.ZRevRange(ctx, feedPullKey(author), 0, 0).Result()
	must(err)
	if len(entries) != 1 {
		t.Fatal("missing pull head")
	}
	if event, ok := parseFeedEvent(entries[0]); !ok || event.ID != head || event.Previous != revision {
		t.Fatalf("pull head %+v does not link to uncached revision %d", event, revision)
	}
	check("uncached publication gap", 0, 1, 4)
	check("recovered window", 0, 0, 2)
}

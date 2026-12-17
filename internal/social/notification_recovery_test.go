package social

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/user"
	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func TestNotificationRecovery(t *testing.T) {
	dsn, addr := os.Getenv("HMDP_SOCIAL_TEST_DSN"), os.Getenv("HMDP_SOCIAL_TEST_REDIS_ADDR")
	if dsn == "" || addr == "" {
		t.Skip("set isolated MySQL and Redis addresses with current social migrations")
	}
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	redisDB, err := strconv.Atoi(os.Getenv("HMDP_SOCIAL_TEST_REDIS_DB"))
	if err != nil && os.Getenv("HMDP_SOCIAL_TEST_REDIS_DB") != "" {
		t.Fatal(err)
	}
	cache := redis.NewClient(&redis.Options{Addr: addr, Password: os.Getenv("HMDP_SOCIAL_TEST_REDIS_PASSWORD"), DB: redisDB, ContextTimeoutEnabled: true})
	defer cache.Close()
	ctx := t.Context()
	s := New(db, cache, slog.Default())
	s.ConfigureInboxReads(true)
	s.ConfigureInboxClocks(true, 32)
	s.ConfigureAdaptiveFeed(true)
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
	const viewer, ordinary, removed, popular = 7001, 7002, 7003, 7004
	const firstPush, lastPush, pullPost, pastPost = 8001, 8100, 8301, 8302
	const fanoutPost, expiredPost = 8303, 8304
	exec("INSERT INTO social_follows (user_id, follow_user_id) VALUES (?, ?), (?, ?)", viewer, ordinary, viewer, removed)
	posts := make([]Blog, 0, 205)
	for i := range 100 {
		posts = append(posts, Blog{ID: uint64(firstPush + i), UserID: ordinary}, Blog{ID: uint64(8200 + i), UserID: removed})
	}
	posts = append(posts, Blog{ID: pullPost, UserID: popular, NotificationMode: notificationPull}, Blog{ID: pastPost, UserID: ordinary}, Blog{ID: fanoutPost, UserID: 7005}, Blog{ID: expiredPost, UserID: 7005})
	if err := db.WithContext(ctx).Table("tb_blog").CreateInBatches(posts, 100).Error; err != nil {
		t.Fatal(err)
	}
	exec("UPDATE tb_blog SET create_time = CURRENT_TIMESTAMP - INTERVAL 40 DAY WHERE id IN (?, ?)", pastPost, expiredPost)
	exec("DELETE FROM social_follows WHERE user_id = ? AND follow_user_id = ?", viewer, removed)
	exec("INSERT INTO social_follows (user_id, follow_user_id) VALUES (?, ?)", viewer, popular)
	key := notificationKey(viewer)
	stale := make([]redis.Z, 100)
	for i := range stale {
		stale[i] = redis.Z{Score: float64(time.Now().UnixMilli()), Member: fmt.Sprint(8200 + i)}
	}
	if err := cache.ZAdd(ctx, key, stale...).Err(); err != nil {
		t.Fatal(err)
	}
	token := rand.Text()
	if err := cache.HSet(ctx, "login:token:"+token, "id", viewer).Err(); err != nil {
		t.Fatal(err)
	}
	router := gin.New()
	users := user.New(db, cache, slog.Default(), false)
	s.Register(router, users.RequireLogin(), users.OptionalLogin())
	read := func() []blogView {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, "/blog/notifications", nil)
		req.Header.Set("Authorization", "Bearer "+token)
		res := httptest.NewRecorder()
		router.ServeHTTP(res, req)
		var payload struct{ Data []blogView }
		err := json.Unmarshal(res.Body.Bytes(), &payload)
		if res.Code != 200 || err != nil {
			t.Fatalf("notification read: status=%d error=%v", res.Code, err)
		}
		want, err := s.loadNotifications(ctx, viewer)
		if err != nil || !slices.EqualFunc(payload.Data, want, func(a, b blogView) bool { return a.ID == b.ID }) {
			t.Fatalf("notification page disagrees with SQL: status=%d len=%d expected=%d error=%v", res.Code, len(payload.Data), len(want), err)
		}
		return payload.Data
	}
	if items := read(); len(items) != 100 || items[0].ID != pullPost || items[1].ID != lastPush || items[99].ID != firstPush+1 {
		t.Fatalf("unexpected initial notification page: %+v", items)
	}
	if proof, err := cache.Exists(ctx, s.inboxProofKey(viewer, true)).Result(); err != nil || proof != 1 {
		t.Fatalf("notification proof missing after authority query: %d %v", proof, err)
	}
	read()
	if err := cache.Del(ctx, key).Err(); err != nil {
		t.Fatal(err)
	}
	read()
	if n, err := cache.ZCard(ctx, key).Result(); err != nil || n != 99 {
		t.Fatalf("rebuilt cache: %d, %v", n, err)
	}
	if err := cache.ZRem(ctx, key, fmt.Sprint(lastPush)).Err(); err != nil {
		t.Fatal(err)
	}
	read()
	if err := cache.ZScore(ctx, key, fmt.Sprint(lastPush)).Err(); err != nil {
		t.Fatalf("read repair did not restore a missing member: %v", err)
	}
	closedCache := redis.NewClient(&redis.Options{Addr: addr})
	closedCache.Close()
	s.ConfigureNotificationCache(closedCache)
	read()
	s.ConfigureNotificationCache(cache)
	assertFeed := func(expected uint64) {
		t.Helper()
		items, err := s.feedRows(ctx, viewer, 0)
		if err != nil || len(items) != pageSize+1 || items[0].ID != expected {
			t.Fatalf("feed page: expected %d first: %+v %v", expected, items, err)
		}
	}
	if err := cache.Del(ctx, key).Err(); err != nil {
		t.Fatal(err)
	}
	assertNoNotificationRepair := func() {
		t.Helper()
		if n, err := cache.Exists(ctx, key).Result(); err != nil || n != 0 {
			t.Fatalf("feed read restored notification cache: exists=%d err=%v", n, err)
		}
	}
	// The legacy feed proof must remain independent of notification members.
	s.ConfigureInboxClocks(false, 32)
	assertFeed(pastPost)
	if proof := s.readInboxProof(ctx, s.inboxProofKey(viewer, false), viewer, false); proof.Version == "" || len(proof.Push) == 0 || proof.missing {
		t.Fatal("legacy feed proof depends on missing notification members")
	}
	assertNoNotificationRepair()
	s.ConfigureInboxClocks(true, 32)

	windowKey := feedWindowKey(viewer)
	readWindow := func(expected uint64) (feedWindow, string) {
		t.Helper()
		raw, err := cache.Get(ctx, windowKey).Result()
		if err != nil {
			t.Fatal(err)
		}
		window := decodeFeedWindow(viewer, raw)
		if window.Clock == nil || len(window.IDs) == 0 || window.IDs[0] != expected {
			t.Fatalf("expected feed window headed by %d, got %+v", expected, window)
		}
		return window, raw
	}
	assertFeed(pastPost)
	readWindow(pastPost)
	assertNoNotificationRepair()
	assertFeed(pastPost)
	assertNoNotificationRepair()
	if err := s.changeFollow(ctx, viewer, ordinary, false); err != nil {
		t.Fatal(err)
	}
	empty, err := s.feedRows(ctx, viewer, 0)
	if err != nil || len(empty) != 1 || empty[0].ID != pullPost {
		t.Fatalf("unfollowed authors still visible: %+v %v", empty, err)
	}
	readWindow(pullPost)
	exec("INSERT INTO tb_user (id, phone) VALUES (?, '19900007002')", ordinary)
	if err := s.changeFollow(ctx, viewer, ordinary, true); err != nil {
		t.Fatal(err)
	}
	assertFeed(pastPost)

	exec("ALTER TABLE tb_blog AUTO_INCREMENT = 9000")
	exec("INSERT INTO tb_shop_type (id, name) VALUES (71, 'Social fixture')")
	exec("INSERT INTO tb_shop (id, name, type_id, images, address, x, y) VALUES (71, 'Social fixture', 71, '', '', 0, 0)")
	window, payload := readWindow(pastPost)
	input := BlogInput{ShopID: 71, Title: "new post", Content: "outbox pending"}
	// An unfollowed author in the same shard should keep the window valid.
	if _, err := s.publish(ctx, ordinary+publicationShards, input); err != nil {
		t.Fatal(err)
	}
	clock, err := loadInboxClock(db.WithContext(ctx), viewer)
	if err != nil {
		t.Fatal(err)
	}
	if changed, hit, err := clock.feedChanges(db.WithContext(ctx), viewer, window.Clock); err != nil || !hit || len(changed) != 0 {
		t.Fatalf("unrelated publication invalidated the page: %v %v %v", changed, hit, err)
	}
	assertFeed(pastPost)
	advanced, _ := readWindow(pastPost)
	shard := ordinary % publicationShards
	if advanced.Clock.Revision[shard] <= window.Clock.Revision[shard] || *advanced.Clock != *clock || !slices.Equal(advanced.IDs, window.IDs) {
		t.Fatalf("unrelated publication did not advance the cached window: %+v", advanced.Clock)
	}
	// An older concurrent reader must not replace the new window.
	if err := replaceInboxProof.Run(ctx, cache, []string{windowKey}, payload, payload, 60000).Err(); !errors.Is(err, redis.Nil) {
		t.Fatalf("outdated window could replace a newer snapshot: %v", err)
	}
	newPost, err := s.publish(ctx, ordinary, input)
	if err != nil {
		t.Fatal(err)
	}
	if n := count("SELECT COUNT(*) FROM social_blog_outbox WHERE blog_id = ?", newPost); n != 1 {
		t.Fatal("push publication has no pending event")
	}
	assertFeed(newPost)
	readWindow(newPost)
	assertNoNotificationRepair()
	if items := read(); items[0].ID != newPost {
		t.Fatal("notifications omitted a committed publication awaiting fanout")
	}
	assertFeed(newPost)
	if err := cache.Del(ctx, key, windowKey, s.inboxProofKey(viewer, true)).Err(); err != nil {
		t.Fatal(err)
	}
	for range cap(s.notificationReads) {
		s.notificationReads <- struct{}{}
	}
	busyRequest := httptest.NewRequest(http.MethodGet, "/blog/notifications", nil)
	busyRequest.Header.Set("Authorization", "Bearer "+token)
	busyResponse := httptest.NewRecorder()
	router.ServeHTTP(busyResponse, busyRequest)
	if busyResponse.Code != http.StatusServiceUnavailable || busyResponse.Header().Get("Retry-After") != "1" {
		t.Fatalf("notification rebuild overload: status=%d retry=%q", busyResponse.Code, busyResponse.Header().Get("Retry-After"))
	}
	assertFeed(newPost)
	readWindow(newPost)
	for range cap(s.notificationReads) {
		<-s.notificationReads
	}
	if items := read(); items[0].ID != newPost {
		t.Fatal("the repaired notification page omitted the latest publication")
	}

	// Seed 4,096 followers in ID order, then prove every shard can make independent progress.
	exec(`INSERT INTO social_follows (user_id, follow_user_id)
		WITH RECURSIVE n AS (SELECT 0 AS i UNION ALL SELECT i+1 FROM n WHERE i<63)
		SELECT 10000 + a.i*64 + b.i, 7005 FROM n a CROSS JOIN n b`)
	event := publishedBlog{BlogID: fanoutPost, AuthorID: 7005, CreatedAt: time.Now()}
	for range 2 {
		if err := s.enqueueFanout(ctx, event); err != nil {
			t.Fatal(err)
		}
	}
	if n := count("SELECT COUNT(*) FROM social_fanout_shards WHERE blog_id = ?", fanoutPost); n != 8 {
		t.Fatalf("got %d fanout shards", n)
	}
	s.ConfigureNotificationCache(closedCache)
	exec("UPDATE social_fanout_shards SET due_at = CURRENT_TIMESTAMP(3) + INTERVAL 1 HOUR WHERE blog_id = ?", fanoutPost)
	for attempt := 1; attempt <= fanoutMaxAttempts; attempt++ {
		exec("UPDATE social_fanout_shards SET due_at = CURRENT_TIMESTAMP(3) WHERE blog_id = ? AND shard = 0", fanoutPost)
		outcome, err := s.fanoutStep(ctx)
		want := "retry"
		if attempt == fanoutMaxAttempts {
			want = "failed"
		}
		if err != nil || outcome != want {
			t.Fatalf("attempt %d: %q, %v; want %q", attempt, outcome, err, want)
		}
	}
	if n := count("SELECT COUNT(*) FROM social_fanout_shards WHERE blog_id = ? AND failed_at IS NOT NULL AND due_at IS NULL AND last_follower = 9999", fanoutPost); n != 1 {
		t.Fatal("failed shard did not retain its cursor")
	}
	s.ConfigureNotificationCache(cache)
	exec("UPDATE social_fanout_shards SET failed_at = NULL, attempts = 0, due_at = CURRENT_TIMESTAMP(3) WHERE blog_id = ?", fanoutPost)
	var workers sync.WaitGroup
	for range 4 {
		workers.Go(func() {
			for {
				_, err := s.fanoutStep(ctx)
				if errors.Is(err, gorm.ErrRecordNotFound) {
					return
				}
				if err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	workers.Wait()
	if n := count("SELECT COUNT(*) FROM social_fanout_shards WHERE blog_id = ? AND (due_at IS NOT NULL OR failed_at IS NOT NULL)", fanoutPost); n != 0 {
		t.Fatalf("%d unfinished shards", n)
	}
	pipe := cache.Pipeline()
	for id := 10000; id < 14096; id++ {
		pipe.ZScore(ctx, notificationKey(uint64(id)), fmt.Sprint(fanoutPost))
	}
	if _, err := pipe.Exec(ctx); err != nil {
		t.Fatalf("missing notification in a fanout shard: %v", err)
	}
	const skewPost, skewAuthor = 8305, 7006
	// Give one follower a distant ID so equal ID ranges create seven empty shards.
	exec(`INSERT INTO social_follows (user_id, follow_user_id)
		SELECT IF(user_id = 14095, 1000000000, user_id), 7006 FROM social_follows WHERE follow_user_id = 7005`)
	exec("INSERT INTO tb_blog (id, shop_id, user_id, title, images, content) VALUES (?, 71, ?, '', '', '')", skewPost, skewAuthor)
	s.ConfigureFanoutBalance(true)
	if err := s.enqueueFanout(ctx, publishedBlog{BlogID: skewPost, AuthorID: skewAuthor, CreatedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	if n := count(`SELECT COUNT(*) FROM social_fanout_shards AS s
		WHERE s.blog_id = ? AND (SELECT COUNT(*) FROM social_follows AS f
		WHERE f.follow_user_id = ? AND f.user_id > s.last_follower AND f.user_id <= s.end_follower) = 512`, skewPost, skewAuthor); n != 8 {
		t.Fatalf("want 8 balanced shards, got %d", n)
	}
	for range 8 {
		if outcome, err := s.fanoutStep(ctx); err != nil || outcome != "success" {
			t.Fatalf("balanced shard processing: %q, %v", outcome, err)
		}
	}
	if n := count("SELECT COUNT(*) FROM social_fanout_shards WHERE blog_id = ? AND due_at IS NOT NULL", skewPost); n != 0 {
		t.Fatalf("unfinished balanced shards: %d", n)
	}
	pipe = cache.Pipeline()
	for id := uint64(10000); id < 14095; id++ {
		pipe.ZScore(ctx, notificationKey(id), fmt.Sprint(skewPost))
	}
	pipe.ZScore(ctx, notificationKey(1000000000), fmt.Sprint(skewPost))
	if _, err := pipe.Exec(ctx); err != nil {
		t.Fatalf("missing notification after balanced fanout: %v", err)
	}
	// Exercise both the paged endpoint and the bounded legacy response.
	exec(`INSERT INTO tb_user (id, phone, nick_name)
		SELECT user_id, CONCAT('31', LPAD(user_id,9,'0')), 'Fixture' FROM social_follows
		WHERE follow_user_id = 7005 ORDER BY user_id LIMIT 2001`)
	exec(`INSERT INTO social_follows (user_id, follow_user_id)
		SELECT 7001, id FROM tb_user WHERE id BETWEEN 10000 AND 12000`)
	exec(`INSERT INTO social_follows (user_id, follow_user_id)
		SELECT 7002, id FROM tb_user WHERE id BETWEEN 10000 AND 12000`)
	commonRequest := func(query string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, "/follow/common/7002"+query, nil)
		req.Header.Set("Authorization", "Bearer "+token)
		res := httptest.NewRecorder()
		router.ServeHTTP(res, req)
		return res
	}
	if res := commonRequest(""); res.Code != http.StatusBadRequest {
		t.Fatalf("large common follows should require a cursor: %d", res.Code)
	}
	var commonPage struct {
		Data struct {
			List        []profile
			NextAfterID uint64
		}
	}
	res := commonRequest("?afterId=11999&limit=1")
	if err := json.Unmarshal(res.Body.Bytes(), &commonPage); err != nil || res.Code != http.StatusOK || len(commonPage.Data.List) != 1 || commonPage.Data.List[0].ID != 12000 || commonPage.Data.NextAfterID != 0 {
		t.Fatalf("invalid last common-follows page: %d %+v %v", res.Code, commonPage.Data, err)
	}
	if err := s.enqueueFanout(ctx, publishedBlog{BlogID: expiredPost, AuthorID: 7005, CreatedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	if n := count("SELECT COUNT(*) FROM social_fanout_jobs WHERE blog_id = ?", expiredPost); n != 0 {
		t.Fatal("expired event recreated a job")
	}
	exec("UPDATE social_fanout_jobs SET created_at = CURRENT_TIMESTAMP - INTERVAL 38 DAY WHERE blog_id = ?", fanoutPost)
	maintenance, stop := context.WithCancel(ctx)
	var janitor sync.WaitGroup
	janitor.Go(func() { s.pruneFanout(maintenance) })
	defer func() { stop(); janitor.Wait() }()
	deadline := time.Now().Add(3 * time.Second)
	for count("SELECT COUNT(*) FROM social_fanout_jobs WHERE blog_id = ?", fanoutPost) != 0 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if n := count("SELECT COUNT(*) FROM social_fanout_shards WHERE blog_id = ?", fanoutPost); n != 0 {
		t.Fatalf("cleanup left %d expired shards", n)
	}
}

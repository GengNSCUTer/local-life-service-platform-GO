package social

import (
	"context"
	"os"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/common/profileevent"
	"github.com/redis/go-redis/v9"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

type feedDetailProfiles struct {
	ProfileSource
	calls    [][]uint64
	deadline time.Time
}

func (p *feedDetailProfiles) Batch(ctx context.Context, ids []uint64) (map[uint64]profile, error) {
	p.calls = append(p.calls, ids)
	p.deadline, _ = ctx.Deadline()
	return map[uint64]profile{7: {NickName: "remote", Icon: "icon"}}, nil
}

func TestFeedDetailProfiles(t *testing.T) {
	p := &feedDetailProfiles{}
	s := Service{profiles: p, profileProjection: true}
	rows := []blogView{
		{Blog: Blog{UserID: 8}, windowRow: true, Name: "local"},
		{Blog: Blog{UserID: 7}, windowRow: true, missingProfile: true},
		{Blog: Blog{UserID: 7}, windowRow: true, missingProfile: true},
	}
	if err := s.finishFeed(t.Context(), rows[:1]); err != nil || len(p.calls) != 0 {
		t.Fatal(err, p.calls)
	}
	if err := s.finishFeed(t.Context(), rows); err != nil {
		t.Fatal(err)
	}
	if len(p.calls) != 1 || !slices.Equal(p.calls[0], []uint64{7}) || p.deadline.IsZero() || time.Until(p.deadline) > 600*time.Millisecond || rows[0].Name != "local" || rows[1].Name != "remote" || rows[2].Icon != "icon" {
		t.Fatal(rows, p.calls, p.deadline)
	}
	s.profileProjection = false
	legacy := []blogView{{Blog: Blog{UserID: 7}}}
	if err := s.finishFeed(t.Context(), legacy); err != nil || legacy[0].Name != "remote" || len(p.calls) != 2 {
		t.Fatal(err, legacy, p.calls)
	}
}

func TestFeedDetailL1(t *testing.T) {
	s := Service{detailCache: true, detailL1: &detailLocalCache{}}
	slot := &s.detailL1[1]
	slot.item = blogView{Blog: Blog{ID: 1, UserID: 7, Title: "one", Images: "img", Content: "body", Liked: 42}, IsLike: true, Name: "stale"}
	slot.expires = time.Now().Add(time.Minute)
	ids := []uint64{1, 1 + uint64(len(s.detailL1))}
	if got := s.feedBodies(t.Context(), ids); len(got) != 1 || got[1] != (feedBody{1, 7, "one", "img", "body"}) {
		t.Fatal(got)
	}
	slot.expires = time.Time{}
	if got := s.feedBodies(t.Context(), ids); len(got) != 0 {
		t.Fatal(got)
	}
}

func TestFeedDetailWindow(t *testing.T) {
	dsn, addr := os.Getenv("HMDP_SOCIAL_TEST_DSN"), os.Getenv("HMDP_SOCIAL_TEST_REDIS_ADDR")
	if dsn == "" || addr == "" {
		t.Skip("requires isolated MySQL and Redis")
	}
	var redisDB int
	if raw := os.Getenv("HMDP_SOCIAL_TEST_REDIS_DB"); raw != "" {
		var err error
		redisDB, err = strconv.Atoi(raw)
		if err != nil || redisDB < 0 {
			t.Fatalf("invalid HMDP_SOCIAL_TEST_REDIS_DB %q", raw)
		}
	}
	ctx := t.Context()
	db, err := gorm.Open(mysql.Open(dsn))
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	pool.SetMaxOpenConns(1)
	for _, stmt := range []string{
		"CREATE TEMPORARY TABLE tb_blog SELECT 837291 id, 1 shop_id, 7 user_id, 'db' title, 'img' images, 'text' content, 3 liked, 2 comments, NOW() create_time, 1 notification_mode",
		"INSERT INTO tb_blog VALUES (837292,1,8,'db','img','text',3,2,NOW(),1),(837293,1,9,'db','img','text',3,2,NOW(),1),(837294,1,10,'db','img','text',3,2,NOW(),1)",
		"CREATE TEMPORARY TABLE social_follows SELECT 5 user_id, 7 follow_user_id UNION ALL SELECT 5,8 UNION ALL SELECT 5,9",
		"CREATE TEMPORARY TABLE social_blog_likes SELECT 5 user_id, 837291 blog_id",
		"CREATE TEMPORARY TABLE social_user_profiles SELECT 8 id,'old' nick_name,'stale' icon,1 profile_deleted UNION ALL SELECT 9,'live','new',0",
	} {
		if err := db.Exec(stmt).Error; err != nil {
			t.Fatal(err)
		}
	}
	cache := redis.NewClient(&redis.Options{Addr: addr, Password: os.Getenv("HMDP_SOCIAL_TEST_REDIS_PASSWORD"), DB: redisDB, ContextTimeoutEnabled: true})
	defer cache.Close()
	k1, _ := detailCacheKeys(837291)
	k2, _ := detailCacheKeys(837292)
	k3, _ := detailCacheKeys(837293)
	keys := []string{k1, k2, k3, k2 + ":feed", k3 + ":feed"}
	if n, err := cache.Exists(ctx, keys...).Result(); err != nil || n != 0 {
		t.Fatalf("expected unused fixture keys, got %d, %v", n, err)
	}
	defer cache.Del(ctx, keys...)
	if err := cache.MSet(ctx, k1, `{"id":837291,"userId":7,"title":"hit","images":"pic","content":"cached","liked":99}`, k2, `{"id":837292,"userId":7,"title":"wrong","images":"pic","content":"bad"}`, k3, "null").Err(); err != nil {
		t.Fatal(err)
	}
	p := &feedDetailProfiles{}
	s := Service{profiles: p, profileProjection: true, detailCache: true, cache: cache}
	var rows []blogView
	err = db.Transaction(func(tx *gorm.DB) error {
		var queryErr error
		rows, queryErr = s.windowRows(tx, 5, []uint64{837291, 837292, 837293, 837294})
		return queryErr
	})
	if err != nil || len(rows) != 3 || len(p.calls) != 0 {
		t.Fatal(err, rows, p.calls)
	}
	if rows[0].ID != 837293 || rows[0].Name != "live" || rows[0].Content != "text" || rows[1].Name != profileevent.DeletedName || rows[1].Icon != "" || rows[1].Title != "db" || rows[1].IsLike {
		t.Fatal(rows)
	}
	b := rows[2]
	if b.Title != "hit" || b.Content != "cached" || !b.IsLike || b.Liked != 3 || b.Comments != 2 || b.NotificationMode != 1 || b.CreatedAt.IsZero() {
		t.Fatal(b)
	}
	if err := s.finishFeed(ctx, rows); err != nil || rows[2].Name != "remote" || len(p.calls) != 1 || !slices.Equal(p.calls[0], []uint64{7}) {
		t.Fatal(err, rows, p.calls)
	}
	if cache.Get(ctx, k3).Val() != "null" || cache.TTL(ctx, k3+":feed").Val() <= 0 {
		t.Fatal("unexpected cache fill")
	}
	if err := cache.Del(ctx, k3).Err(); err != nil {
		t.Fatal(err)
	}
	if got := s.feedBodies(ctx, []uint64{837293}); got[837293].Content != "text" {
		t.Fatal(got)
	}
}

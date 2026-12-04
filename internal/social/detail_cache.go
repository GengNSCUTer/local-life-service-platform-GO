package social

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"strconv"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"gorm.io/gorm"
)

var finishBlogFill = redis.NewScript(`
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
if ARGV[2] ~= '' then redis.call('SET', KEYS[2], ARGV[2], 'PX', ARGV[3]) end
return redis.call('DEL', KEYS[1])`)

func detailCacheKeys(id uint64) (key, lease string) {
	prefix := "social:blog:{" + strconv.FormatUint(id, 10) + "}:"
	return prefix + "detail", prefix + "fill"
}

func (s *Service) clearDetailCache(ctx context.Context, id uint64) {
	operation, cancel := context.WithTimeout(context.WithoutCancel(ctx), 75*time.Millisecond)
	defer cancel()
	key, lease := detailCacheKeys(id)
	// Revoking the lease also fences a reader that began before the publish committed.
	_ = s.cache.Del(operation, key, lease).Err()
}

func (s *Service) loadDetail(ctx context.Context, id, viewer uint64) (blogView, error) {
	var item blogView
	if !s.detailCache {
		err := s.blogs(ctx, viewer).Take(&item, "b.id = ?", id).Error
		return item, err
	}
	item, err := s.cachedPublicDetail(ctx, id)
	if err != nil || viewer == 0 {
		return item, err
	}
	item.IsLike, err = s.viewerLike(ctx, id, viewer)
	return item, err
}

func (s *Service) publicDetail(ctx context.Context, id uint64) (blogView, error) {
	var item blogView
	key, lease := detailCacheKeys(id)
	token := rand.Text()
	for ctx.Err() == nil {
		lookup, cancel := context.WithTimeout(ctx, 75*time.Millisecond)
		value, err := s.cache.Get(lookup, key).Bytes()
		if err == nil && string(value) == "null" {
			s.cacheMetric("negative_hit")
			cancel()
			return item, gorm.ErrRecordNotFound
		}
		if err == nil && json.Unmarshal(value, &item) == nil && item.ID == id {
			s.cacheMetric("hit")
			cancel()
			return item, nil
		}
		if err != nil && !errors.Is(err, redis.Nil) {
			cancel()
			return s.queryPublicDetail(ctx, id)
		}
		locked, err := s.cache.SetNX(lookup, lease, token, time.Second).Result()
		cancel()
		if err != nil {
			return s.queryPublicDetail(ctx, id)
		}
		if locked {
			// Recheck after acquiring the lease in case the previous owner just filled it.
			lookup, cancel := context.WithTimeout(ctx, 75*time.Millisecond)
			cached, _ := s.cache.Get(lookup, key).Bytes()
			cancel()
			var payload []byte
			var loadErr error
			switch {
			case string(cached) == "null":
				loadErr = gorm.ErrRecordNotFound
			case len(cached) > 0 && json.Unmarshal(cached, &item) == nil && item.ID == id:
			default:
				item, loadErr = s.queryPublicDetail(ctx, id)
				if errors.Is(loadErr, gorm.ErrRecordNotFound) {
					payload = []byte("null")
				} else if loadErr == nil {
					payload, _ = json.Marshal(item)
				}
			}
			finish, cancel := context.WithTimeout(context.WithoutCancel(ctx), 75*time.Millisecond)
			_ = finishBlogFill.Run(finish, s.cache, []string{lease, key}, token, string(payload), 3000).Err()
			cancel()
			return item, loadErr
		}
		if !wait(ctx, 20*time.Millisecond) {
			break
		}
	}
	return item, ctx.Err()
}

func (s *Service) queryPublicDetail(ctx context.Context, id uint64) (blogView, error) {
	var item blogView
	operation, cancel := context.WithTimeout(ctx, 700*time.Millisecond)
	defer cancel()
	select {
	case s.detailReads <- struct{}{}:
		defer func() { <-s.detailReads }()
	case <-operation.Done():
		return item, operation.Err()
	}
	s.cacheMetric("mysql")
	err := s.blogs(operation, 0).Take(&item, "b.id = ?", id).Error
	if err == nil {
		item.IsLike = false
	}
	return item, err
}

const detailL1TTL = 500 * time.Millisecond

// Direct-mapped slots bound the heap even when every request uses a new ID.
// A slot carries one fill, so distinct colliding IDs never share a response.
type detailLocalCache [2048]detailLocalSlot

type detailLocalSlot struct {
	mu      sync.Mutex
	item    blogView
	expires time.Time
	fill    *detailLocalFill
}

type detailLocalFill struct {
	id   uint64
	done chan struct{}
	item blogView
	err  error
}

func (s *Service) cachedPublicDetail(ctx context.Context, id uint64) (blogView, error) {
	if s.detailL1 == nil {
		return s.publicDetail(ctx, id)
	}
	slot := &s.detailL1[id%uint64(len(s.detailL1))]
	slot.mu.Lock()
	if slot.item.ID == id && time.Now().Before(slot.expires) {
		item := slot.item
		slot.mu.Unlock()
		s.cacheMetric("l1_hit")
		return item, nil
	}
	if fill := slot.fill; fill != nil {
		slot.mu.Unlock()
		if fill.id != id {
			return s.publicDetail(ctx, id)
		}
		select {
		case <-fill.done:
			if errors.Is(fill.err, context.Canceled) && ctx.Err() == nil {
				return s.publicDetail(ctx, id)
			}
			s.cacheMetric("l1_coalesced")
			return fill.item, fill.err
		case <-ctx.Done():
			return blogView{}, ctx.Err()
		}
	}
	fill := &detailLocalFill{id: id, done: make(chan struct{})}
	slot.fill = fill
	slot.mu.Unlock()
	fill.item, fill.err = s.publicDetail(ctx, id)
	slot.mu.Lock()
	if fill.err == nil {
		slot.item, slot.expires = fill.item, time.Now().Add(detailL1TTL)
	}
	slot.fill = nil
	close(fill.done)
	slot.mu.Unlock()
	return fill.item, fill.err
}

func likeCacheKeys(id, viewer uint64) (value, lease string) {
	prefix := "social:blog:{" + strconv.FormatUint(id, 10) + "}:like:" + strconv.FormatUint(viewer, 10)
	return prefix, prefix + ":fill"
}

func (s *Service) viewerLike(ctx context.Context, id, viewer uint64) (bool, error) {
	query := func() (bool, error) {
		var liked int64
		err := s.db.WithContext(ctx).Table("social_blog_likes").Where("blog_id = ? AND user_id = ?", id, viewer).Count(&liked).Error
		return liked != 0, err
	}
	if !s.personalLikeCache {
		return query()
	}
	lookup, cancel := context.WithTimeout(ctx, 75*time.Millisecond)
	key, lease := likeCacheKeys(id, viewer)
	value, err := s.cache.Get(lookup, key).Result()
	if err == nil && (value == "0" || value == "1") {
		cancel()
		s.cacheMetric("like_hit")
		return value == "1", nil
	}
	if err != nil && !errors.Is(err, redis.Nil) {
		cancel()
		return query()
	}
	token := rand.Text()
	locked, lockErr := s.cache.SetNX(lookup, lease, token, time.Second).Result()
	cancel()
	liked, queryErr := query()
	s.cacheMetric("like_mysql")
	if locked && lockErr == nil {
		payload := ""
		if queryErr == nil {
			payload = "0"
			if liked {
				payload = "1"
			}
		}
		finish, cancel := context.WithTimeout(context.WithoutCancel(ctx), 75*time.Millisecond)
		_ = finishBlogFill.Run(finish, s.cache, []string{lease, key}, token, payload, 1000).Err()
		cancel()
	}
	return liked, queryErr
}

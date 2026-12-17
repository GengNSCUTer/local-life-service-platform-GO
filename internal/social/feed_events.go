package social

import (
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	feedEventLimit   = 64
	feedEventTTL     = 24 * time.Hour
	feedEventTimeout = 50 * time.Millisecond
)

type feedEvent struct{ ID, Author, Revision, Previous uint64 }

func feedPushKey(viewer uint64) string { return "social:feed:push:" + strconv.FormatUint(viewer, 10) }
func feedPullKey(author uint64) string { return "social:feed:pull:" + strconv.FormatUint(author, 10) }
func feedEventKey(id uint64) string    { return "social:feed:event:" + strconv.FormatUint(id, 10) }

// Equal scores let Redis order the full uint64 ID range lexicographically.
func (e feedEvent) encode() string {
	body := fmt.Sprintf("%020d:%020d:%020d:%020d", e.ID, e.Author, e.Revision, e.Previous)
	return fmt.Sprintf("%s:%08x", body, crc32.ChecksumIEEE([]byte(body)))
}

func parseFeedEvent(raw string) (feedEvent, bool) {
	var e feedEvent
	const width = 20
	if len(raw) != 4*(width+1)+8 {
		return feedEvent{}, false
	}
	for i, field := range []*uint64{&e.ID, &e.Author, &e.Revision, &e.Previous} {
		start := i * (width + 1)
		n, err := strconv.ParseUint(raw[start:start+width], 10, 64)
		if err != nil {
			return feedEvent{}, false
		}
		*field = n
	}
	// Canonical encoding also verifies separators and checksum.
	if e.ID == 0 || e.Author == 0 || e.Previous >= e.Revision || e.encode() != raw {
		return feedEvent{}, false
	}
	return e, true
}

// The inclusive stop rank leaves the highest IDs, even on the first write to a larger legacy set.
var storeFeedEvent = redis.NewScript(fmt.Sprintf(`
redis.call('ZADD', KEYS[1], 0, ARGV[1])
redis.call('ZREMRANGEBYRANK', KEYS[1], 0, -%d)
return redis.call('EXPIRE', KEYS[1], ARGV[2])
`, feedEventLimit+1))

func (s *Service) cachePublication(ctx context.Context, e feedEvent, pull bool) {
	if s.notificationCache == nil {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, feedEventTimeout)
	defer cancel()
	if pull {
		storeFeedEvent.Eval(ctx, s.notificationCache, []string{feedPullKey(e.Author)}, e.encode(), int(feedEventTTL/time.Second))
		return
	}
	s.notificationCache.Set(ctx, feedEventKey(e.ID), e.encode(), feedEventTTL)
}

// Missing or expired hints are covered by the SQL delta fallback. Redis
// transport and pipeline failures must leave the shard cursor retryable.
func (s *Service) pushFeedEvent(ctx context.Context, blog publishedBlog, followers []uint64) error {
	if !blog.CreatedAt.IsZero() && time.Since(blog.CreatedAt) >= feedEventTTL {
		return nil
	}
	if s.notificationCache == nil {
		return errors.New("feed cache unavailable")
	}
	raw, err := s.notificationCache.Get(ctx, feedEventKey(blog.BlogID)).Result()
	if errors.Is(err, redis.Nil) {
		return nil
	}
	if err != nil {
		return err
	}
	e, ok := parseFeedEvent(raw)
	if !ok || e.ID != blog.BlogID || e.Author != blog.AuthorID {
		return nil
	}
	_, err = s.notificationCache.Pipelined(ctx, func(pipe redis.Pipeliner) error {
		for _, viewer := range followers {
			storeFeedEvent.Eval(ctx, pipe, []string{feedPushKey(viewer)}, raw, int(feedEventTTL/time.Second))
		}
		return nil
	})
	return err
}

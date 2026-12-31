package social

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

const messageCacheTTL = 10 * time.Second
const messageCacheTimeout = 75 * time.Millisecond

func messageCacheKey(viewer uint64, kind string) string {
	return "social:messages:{" + strconv.FormatUint(viewer, 10) + "}:" + kind
}

type messageFill struct {
	key, token string
	viewer     uint64
}

type messageCacheEntry struct {
	Viewer uint64          `json:"viewer"`
	Data   json.RawMessage `json:"data"`
}

// Reserve a miss before reading MySQL. DEL also removes pending reservations,
// so a read begun before a commit cannot refill either key after invalidation.
func (s *Service) readMessageCache(ctx context.Context, viewer uint64, kind string, dst any) (bool, messageFill) {
	if s.notificationCache == nil {
		return false, messageFill{}
	}
	op, cancel := context.WithTimeout(ctx, messageCacheTimeout)
	defer cancel()
	key := messageCacheKey(viewer, kind)
	started := time.Now()
	raw, err := s.notificationCache.Get(op, key).Bytes()
	s.observeInboxRedis("message_get", started, err)
	if err == redis.Nil {
		token := rand.Text()
		started = time.Now()
		ok, reserveErr := s.notificationCache.SetNX(op, key, token, 2*time.Second).Result()
		s.observeInboxRedis("message_reserve", started, reserveErr)
		if reserveErr == nil && ok {
			return false, messageFill{key, token, viewer}
		}
	}
	var entry messageCacheEntry
	hit := err == nil && json.Unmarshal(raw, &entry) == nil && entry.Viewer == viewer && len(entry.Data) > 0 && string(entry.Data) != "null" && json.Unmarshal(entry.Data, dst) == nil
	return hit, messageFill{}
}

func (s *Service) fillMessageCache(ctx context.Context, fill messageFill, value any) {
	if fill.token == "" {
		return
	}
	data, err := json.Marshal(value)
	if err != nil {
		return
	}
	payload, err := json.Marshal(messageCacheEntry{Viewer: fill.viewer, Data: data})
	if err != nil {
		return
	}
	op, cancel := context.WithTimeout(ctx, messageCacheTimeout)
	defer cancel()
	started := time.Now()
	err = replaceCacheIfUnchanged.Run(op, s.notificationCache, []string{fill.key}, fill.token, payload, messageCacheTTL.Milliseconds()).Err()
	s.observeInboxRedis("message_fill", started, err)
}

func (s *Service) invalidateMessages(ctx context.Context, viewer uint64) {
	if s.notificationCache == nil {
		return
	}
	// The write already committed. Finish invalidation even if the caller left.
	ctx = context.WithoutCancel(ctx)
	for attempt := 0; attempt < 2; attempt++ {
		op, cancel := context.WithTimeout(ctx, messageCacheTimeout)
		err := s.notificationCache.Del(op, messageCacheKey(viewer, "first"), messageCacheKey(viewer, "unread")).Err()
		cancel()
		if err == nil {
			return
		}
		if attempt == 1 && s.logger != nil {
			s.logger.Warn("message cache invalidation failed", "viewer", viewer, "error", err)
		}
	}
}

// One cluster-slot-safe DEL per candidate, at most one page per pipeline.
// Replaying a DEL removes any in-flight miss reservations as well. If both
// attempts fail, the short TTL still bounds stale reads after the SQL commit.
func (s *Service) invalidateMessagePage(ctx context.Context, viewers []uint64) error {
	return s.invalidateMessagePageTraced(ctx, viewers, nil)
}

func (s *Service) invalidateMessagePageTraced(ctx context.Context, viewers []uint64, page *messageFanoutPage) error {
	if s.notificationCache == nil || len(viewers) == 0 {
		return nil
	}
	ctx = context.WithoutCancel(ctx)
	var err error
	for range 2 {
		op, cancel := context.WithTimeout(ctx, messageCacheTimeout)
		pipe := s.notificationCache.Pipeline()
		for _, id := range viewers {
			pipe.Del(op, messageCacheKey(id, "first"), messageCacheKey(id, "unread"))
		}
		var cmds []redis.Cmder
		cmds, err = pipe.Exec(op)
		cancel()
		if messageBenchEnabled && page != nil {
			page.recordInvalidation(cmds, err)
		}
		if err == nil {
			return nil
		}
	}
	if s.logger != nil {
		s.logger.Warn("message page cache invalidation failed", "viewers", len(viewers), "error", err)
	}
	return err
}

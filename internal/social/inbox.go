package social

import (
	"context"
	"errors"

	"github.com/redis/go-redis/v9"
)

// A late Feed snapshot or message fill must not overwrite a newer cache value.
var replaceCacheIfUnchanged = redis.NewScript(`
local current = redis.call('GET', KEYS[1]) or ''
if current == ARGV[1] then
    return redis.call('SET', KEYS[1], ARGV[2], 'PX', ARGV[3])
end
return false
`)

// WarmMessageInbox primes both keys through the same reads used by clients.
func (s *Service) WarmMessageInbox(ctx context.Context, viewer uint64) error {
	if _, err := s.Messages(ctx, viewer, ""); err != nil {
		return err
	}
	if _, err := s.UnreadMessages(ctx, viewer); err != nil {
		return err
	}
	if s.notificationCache == nil {
		return errors.New("message cache unavailable")
	}
	n, err := s.notificationCache.Exists(ctx, messageCacheKey(viewer, "first"), messageCacheKey(viewer, "unread")).Result()
	if err != nil {
		return err
	}
	if n != 2 {
		return errors.New("message inbox was not cached")
	}
	return nil
}

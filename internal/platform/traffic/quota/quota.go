package quota

import (
	"context"
	"crypto/sha256"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

var takeRequest = redis.NewScript(`
local current = tonumber(redis.call('GET', KEYS[1])) or 0
if current >= tonumber(ARGV[1]) then
    return math.max(1, redis.call('TTL', KEYS[1]))
end
if redis.call('INCR', KEYS[1]) == 1 then
    redis.call('EXPIRE', KEYS[1], ARGV[2])
end
return 0`)

// Take returns the seconds before the caller can retry, or zero when admitted.
func Take(ctx context.Context, cache *redis.Client, policy, identity string, limit int) (int, error) {
	if limit <= 0 {
		return 0, nil
	}
	key := fmt.Sprintf("traffic:limit:%s:%x", policy, sha256.Sum256([]byte(identity)))
	ctx, cancel := context.WithTimeout(ctx, 75*time.Millisecond)
	defer cancel()
	return takeRequest.Run(ctx, cache, []string{key}, limit, 60).Int()
}

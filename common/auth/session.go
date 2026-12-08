package auth

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	sessionTTL   = 30 * time.Minute
	sessionRenew = 15 * time.Minute
)

var ErrInvalidSession = errors.New("valid session required")

type Profile struct {
	ID       uint64 `json:"id"`
	NickName string `json:"nickName"`
	Icon     string `json:"icon"`
}

type Session struct {
	Profile
	Token string
}

func sessionKey(token string) string { return "login:token:" + token }

// Renew only managed sessions close to expiry, in the same operation as the read.
var readSession = redis.NewScript(`
local fields = redis.call('HMGET', KEYS[1], 'id', 'nickName', 'icon', 'renew')
if not fields[1] then
    return {}
end
if fields[4] == '1' then
    local ttl = redis.call('PTTL', KEYS[1])
    if ttl <= 0 then
        return {}
    end
    if ttl <= tonumber(ARGV[1]) then
        redis.call('PEXPIRE', KEYS[1], ARGV[2])
    end
end
return {fields[1], fields[2] or '', fields[3] or ''}
`)

// Resolve preserves the legacy Authorization formats and atomically refreshes managed sessions.
func Resolve(ctx context.Context, cache *redis.Client, header string) (Session, error) {
	token := authorizationToken(header)
	if token == "" || len(token) > 256 {
		return Session{}, ErrInvalidSession
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	values, err := readSession.Run(ctx, cache, []string{sessionKey(token)}, sessionRenew.Milliseconds(), sessionTTL.Milliseconds()).StringSlice()
	if err != nil {
		return Session{}, err
	}
	if len(values) != 3 {
		return Session{}, ErrInvalidSession
	}
	id, err := strconv.ParseUint(values[0], 10, 64)
	if err != nil || id == 0 {
		return Session{}, ErrInvalidSession
	}
	return Session{Profile: Profile{ID: id, NickName: values[1], Icon: values[2]}, Token: token}, nil
}

// Visitor makes a bounded read without renewing the session.
func Visitor(ctx context.Context, cache *redis.Client, header string) (uint64, error) {
	token := authorizationToken(header)
	if token == "" || len(token) > 256 {
		return 0, nil
	}
	ctx, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
	defer cancel()
	value, err := cache.HGet(ctx, sessionKey(token), "id").Result()
	if errors.Is(err, redis.Nil) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	id, err := strconv.ParseUint(value, 10, 64)
	if err != nil {
		return 0, nil
	}
	return id, nil
}

func authorizationToken(header string) string {
	header = strings.TrimSpace(header)
	if scheme, credential, ok := strings.Cut(header, " "); ok && strings.EqualFold(scheme, "Bearer") {
		return strings.TrimSpace(credential)
	}
	return header
}

func Save(ctx context.Context, cache *redis.Client, token string, profile Profile) error {
	key := sessionKey(token)
	_, err := cache.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
		pipe.HSet(ctx, key, "id", profile.ID, "nickName", profile.NickName, "icon", profile.Icon, "renew", "1")
		pipe.Expire(ctx, key, sessionTTL)
		return nil
	})
	return err
}

func Delete(ctx context.Context, cache *redis.Client, token string) error {
	return cache.Del(ctx, sessionKey(token)).Err()
}

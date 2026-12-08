package auth

import (
	"github.com/redis/go-redis/v9"
	"time"
)

type RedisConfig struct {
	Addr             string        `json:",default=127.0.0.1:26379"`
	Username         string        `json:",optional"`
	Password         string        `json:",optional"`
	MasterName       string        `json:",default=hmdp-master"`
	SentinelAddrs    []string      `json:",optional"`
	PoolSize         int           `json:",default=32,range=[1:]"`
	PoolTimeout      time.Duration `json:",default=300ms"`
	SentinelPassword string        `json:",optional"`
}

func (c RedisConfig) NewClient() *redis.Client {
	if len(c.SentinelAddrs) > 0 {
		return redis.NewFailoverClient(&redis.FailoverOptions{
			MasterName: c.MasterName, SentinelAddrs: c.SentinelAddrs, SentinelPassword: c.SentinelPassword,
			Username: c.Username, Password: c.Password, ContextTimeoutEnabled: true, PoolSize: c.PoolSize, MaxActiveConns: c.PoolSize, PoolTimeout: c.PoolTimeout,
		})
	}
	return redis.NewClient(&redis.Options{
		Addr: c.Addr, Username: c.Username, Password: c.Password, ContextTimeoutEnabled: true, PoolSize: c.PoolSize, MaxActiveConns: c.PoolSize, PoolTimeout: c.PoolTimeout,
	})
}

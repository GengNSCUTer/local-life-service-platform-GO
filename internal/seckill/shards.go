package seckill

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

const shardCount = 16
const subShardStart = shardCount + 1

type redisShard uint8

func activityShard(id uint64) redisShard { return redisShard(id%shardCount + 1) }

func (shard redisShard) prefix() string {
	if shard == 0 {
		return keyPrefix
	}
	if shard >= subShardStart {
		return fmt.Sprintf("seckill:{orders:v3:%02d}:", shard-shardCount)
	}
	return fmt.Sprintf("seckill:{orders:v2:%02d}:", shard)
}

func (shard redisShard) activity(id uint64) string {
	return shard.prefix() + "activity:" + strconv.FormatUint(id, 10)
}

func (shard redisShard) outbox() string   { return shard.prefix() + "outbox" }
func (shard redisShard) timeouts() string { return shard.prefix() + "timeouts" }

func (shard redisShard) newOrderID() string {
	if shard == 0 {
		return rand.Text()
	}
	if shard >= subShardStart {
		return fmt.Sprintf("V3-%02d-%s", shard-shardCount, rand.Text())
	}
	return fmt.Sprintf("V2-%02d-%s", shard, rand.Text())
}

func orderShard(id string) redisShard {
	if len(id) != 32 {
		return 0
	}
	return parseOrderRoute(id[:6])
}

func parseOrderRoute(prefix string) redisShard {
	if len(prefix) != 6 || prefix[5] != '-' {
		return 0
	}
	n, err := strconv.ParseUint(prefix[3:5], 10, 8)
	if err != nil || n == 0 || n > shardCount {
		return 0
	}
	switch prefix[:3] {
	case "V2-":
		return redisShard(n)
	case "V3-":
		return redisShard(shardCount + n)
	}
	return 0
}

func (a Activity) subShard(index uint8) redisShard {
	return subShardStart + redisShard((a.ID%shardCount+uint64(index))%shardCount)
}

func (a Activity) routeFor(userID uint64) redisShard {
	if a.RedisSubShards == 0 {
		return a.RedisShard
	}
	return a.subShard(a.subShardIndex(userID))
}

func (a Activity) subShardIndex(userID uint64) uint8 {
	var user [8]byte
	binary.BigEndian.PutUint64(user[:], userID)
	hash := sha256.Sum256(user[:])
	return uint8(binary.BigEndian.Uint64(hash[:8]) % uint64(a.RedisSubShards))
}

func (a Activity) accepts(event orderEvent) bool {
	return (a.RedisSubShards == 0 || a.RedisReady) && a.routeFor(event.UserID) == orderShard(event.ID)
}

func (a Activity) subShardQuota(index uint8) uint32 {
	count := uint32(a.RedisSubShards)
	quota := a.TotalStock / count
	if uint32(index) < a.TotalStock%count {
		quota++
	}
	return quota
}

func (a Activity) quotaFor(userID uint64) uint32 {
	if a.RedisSubShards == 0 {
		return a.TotalStock
	}
	return a.subShardQuota(a.subShardIndex(userID))
}

func (s *Service) redisFor(shard redisShard) redis.Cmdable {
	if shard != 0 && s.shardRedis != nil {
		return s.shardRedis
	}
	return s.redis
}

func (s *Service) routes() []redisShard {
	if routes := s.queueShards.Load(); routes != nil {
		return *routes
	}
	return []redisShard{0}
}

func (s *Service) refreshRoutes(ctx context.Context) {
	operation, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var shards []redisShard
	if err := s.db.WithContext(operation).Table("seckill_activities").Distinct().
		Where("redis_shard BETWEEN 1 AND ?", shardCount).Pluck("redis_shard", &shards).Error; err != nil {
		if ctx.Err() == nil {
			s.logger.Warn("refresh seckill queue routes", "error", err)
		}
		return
	}
	var layouts []struct {
		Base           uint64
		RedisSubShards uint8
	}
	if err := s.db.WithContext(operation).Table("seckill_activities").Distinct("MOD(id, 16) AS base, redis_sub_shards").
		Where("redis_sub_shards IN (4, 8)").Find(&layouts).Error; err != nil {
		if ctx.Err() == nil {
			s.logger.Warn("refresh seckill sub-shard routes", "error", err)
		}
		return
	}
	routes := append([]redisShard{0}, shards...)
	var enabled [shardCount]bool
	for _, row := range layouts {
		a := Activity{ID: row.Base, RedisSubShards: row.RedisSubShards}
		for index := range row.RedisSubShards {
			enabled[a.subShard(index)-subShardStart] = true
		}
	}
	for i, active := range enabled {
		if active {
			routes = append(routes, subShardStart+redisShard(i))
		}
	}
	s.queueShards.Store(&routes)
}

func (s *Service) watchRoutes(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.refreshRoutes(ctx)
		}
	}
}

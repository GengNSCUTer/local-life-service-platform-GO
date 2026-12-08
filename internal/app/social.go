package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/config"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/social"
)

func (c *clients) socialService(cfg config.Config, logger *slog.Logger) *social.Service {
	s := social.New(c.mysql, c.redis, logger)
	s.ConfigureNotificationCache(c.notificationRedis)
	s.ConfigureCapacity(cfg.SocialCounterBuckets, cfg.SocialDetailCache, cfg.SocialBoundedFeed, cfg.SocialWriteLimit, cfg.SocialFanoutWorkers)
	s.ConfigureCounterLayout(cfg.SocialCounterBucketCount, cfg.SocialCounterBucketHash)
	s.ConfigureInboxReads(cfg.SocialInboxReads)
	s.ConfigureInboxClocks(cfg.SocialInboxClocks, cfg.MySQLMaxOpenConns)
	s.ConfigureAdaptiveFeed(cfg.SocialAdaptiveFeed)
	s.ConfigureLocalDetailCache(cfg.SocialDetailL1)
	s.ConfigureFanoutBalance(cfg.SocialBalanceFanout)
	s.ConfigureOutboxBatch(cfg.SocialOutboxBatch)
	s.ConfigureNotificationPull(cfg.SocialPullMinFollowers)
	return s
}

func OpenSocialAPI(ctx context.Context, cfg config.Config, logger *slog.Logger) (*social.Service, func() error, error) {
	cfg.SeckillRedisCluster = nil
	deps, err := openClients(cfg, false)
	if err != nil {
		return nil, nil, err
	}
	ready, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	for _, probe := range deps.probes() {
		if err := probe.check(ready); err != nil {
			return nil, nil, errors.Join(fmt.Errorf("Social %s readiness: %w", probe.name, err), deps.close())
		}
	}
	if deps.notificationRedis != nil {
		if err := deps.notificationRedis.Ping(ready).Err(); err != nil {
			return nil, nil, errors.Join(err, deps.close())
		}
	}
	if cfg.SocialProfileProjection {
		if err := social.CheckProfileProjection(ready, deps.mysql); err != nil {
			return nil, nil, errors.Join(err, deps.close())
		}
	}
	registry := diagnosticsRegistry(deps)
	service := deps.socialService(cfg, logger)
	service.RegisterMetrics(registry, false)
	if cfg.SocialProfileProjection {
		service.EnableProfileProjection()
	}
	stop, err := startDiagnostics(cfg.ObservabilityAddr, cfg.PprofEnabled, registry, logger)
	if err != nil {
		return nil, nil, errors.Join(err, deps.close())
	}
	return service, func() error { return errors.Join(stop(), deps.close()) }, nil
}

package app

import (
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/observability"
	"log/slog"
)

func startDiagnostics(addr string, profiling bool, registry *observability.Registry, logger *slog.Logger) (func() error, error) {
	return observability.StartDiagnostics(addr, profiling, registry.Registry, logger)
}

func diagnosticsRegistry(deps *clients) *observability.Registry {
	registry := observability.NewRegistry()
	registerDependencies(registry, deps)
	return registry
}

func registerDependencies(registry *observability.Registry, deps *clients) {
	if pool, err := deps.mysql.DB(); err == nil {
		registry.Database(pool)
	}
	registry.Redis("primary", deps.redis)
	if deps.notificationRedis != nil {
		registry.Redis("notification", deps.notificationRedis)
	}
	if deps.seckillRedis != nil {
		registry.Redis("seckill_cluster", deps.seckillRedis)
	}
}

package svc

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/shop/rpc/internal/config"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/observability"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/platform/database"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/shop"
)

type ServiceContext struct {
	Shops   *shop.Service
	AdminID uint64
}

func NewServiceContext(c config.Config, registry *observability.Registry) (*ServiceContext, func() error, error) {
	db, pool, err := database.Open(c.MySQL)
	if err != nil {
		return nil, nil, err
	}
	cache := c.StoreRedis.NewClient()
	registry.Database(pool)
	registry.Redis("primary", cache)
	closeClients := func() error { return errors.Join(pool.Close(), cache.Close()) }
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := pool.PingContext(ctx); err != nil {
		return nil, nil, errors.Join(fmt.Errorf("Shop MySQL readiness: %w", err), closeClients())
	}
	if err := cache.Ping(ctx).Err(); err != nil {
		return nil, nil, errors.Join(fmt.Errorf("Shop Redis readiness: %w", err), closeClients())
	}
	shops := shop.New(db, cache, slog.Default(), c.AdminID)
	if c.BreakerEnabled {
		shops.EnableBreaker(registry)
	}
	return &ServiceContext{Shops: shops, AdminID: c.AdminID}, closeClients, nil
}

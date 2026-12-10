package svc

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/user/rpc/internal/config"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/observability"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/platform/database"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/user"
)

type ServiceContext struct {
	Users *user.Service
}

func NewServiceContext(c config.Config, registry *observability.Registry) (*ServiceContext, func() error, error) {
	db, pool, err := database.Open(c.MySQL)
	if err != nil {
		return nil, nil, err
	}
	if c.ProfileOutbox {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := user.CheckProfileSchema(ctx, db); err != nil {
			return nil, nil, errors.Join(err, pool.Close())
		}
	}
	cache := c.StoreRedis.NewClient()
	registry.Database(pool)
	registry.Redis("primary", cache)
	users := user.New(db, cache, slog.New(slog.DiscardHandler), c.DevCodes)
	if c.ProfileOutbox {
		users.EnableProfileOutbox()
		if os.Getenv("USER_PROFILE_MUTATIONS") == "true" {
			users.EnableProfileMutations()
		}
	}
	return &ServiceContext{Users: users}, func() error {
		return errors.Join(cache.Close(), pool.Close())
	}, nil
}

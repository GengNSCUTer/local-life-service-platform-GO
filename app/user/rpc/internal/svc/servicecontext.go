package svc

import (
	"errors"
	"log/slog"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/user/rpc/internal/config"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/platform/database"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/user"
)

type ServiceContext struct {
	Users *user.Service
}

func NewServiceContext(c config.Config) (*ServiceContext, func() error, error) {
	db, pool, err := database.Open(c.MySQL)
	if err != nil {
		return nil, nil, err
	}
	cache := c.StoreRedis.NewClient()
	users := user.New(db, cache, slog.New(slog.DiscardHandler), c.DevCodes)
	return &ServiceContext{Users: users}, func() error {
		return errors.Join(cache.Close(), pool.Close())
	}, nil
}

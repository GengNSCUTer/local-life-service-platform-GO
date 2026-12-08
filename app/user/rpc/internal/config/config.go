package config

import (
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/platform/database"
	"github.com/zeromicro/go-zero/zrpc"
)

type Config struct {
	zrpc.RpcServerConf
	CallerToken   string
	StoreRedis    auth.RedisConfig
	MySQL         database.Config
	DevCodes      bool `json:",default=false"`
	ProfileOutbox bool `json:",default=false"`
}

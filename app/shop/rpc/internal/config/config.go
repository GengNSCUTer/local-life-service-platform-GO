package config

import (
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/platform/database"
	"github.com/zeromicro/go-zero/zrpc"
)

type Config struct {
	zrpc.RpcServerConf
	CallerToken    string
	MySQL          database.Config
	StoreRedis     auth.RedisConfig
	AdminID        uint64 `json:",default=0"`
	BreakerEnabled bool   `json:",default=true"`
}

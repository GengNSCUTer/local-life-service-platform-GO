package config

import (
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	"github.com/zeromicro/go-zero/rest"
	"github.com/zeromicro/go-zero/zrpc"
)

type Config struct {
	rest.RestConf
	UserRPC            zrpc.RpcClientConf
	ShopRPC            *zrpc.RpcClientConf `json:",optional"`
	TradeRPC           *zrpc.RpcClientConf `json:",optional"`
	SocialRPC          *zrpc.RpcClientConf `json:",optional"`
	MediaLocal         bool                `json:",default=false"`
	DisableLegacyProxy bool                `json:",default=false"`
	VoucherAdminID     uint64              `json:",default=0"`
	ShopAdminID        uint64              `json:",default=0"`
	CallerToken        string
	Redis              auth.RedisConfig
	LegacyAPI          string `json:",default=http://127.0.0.1:8080"`
	AuthCodeIPLimit    int    `json:",default=20"`
}

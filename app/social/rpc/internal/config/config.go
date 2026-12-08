package config

import "github.com/zeromicro/go-zero/zrpc"

type Config struct {
	zrpc.RpcServerConf
	CallerToken string
	UserRPC     zrpc.RpcClientConf
	ShopRPC     zrpc.RpcClientConf
}

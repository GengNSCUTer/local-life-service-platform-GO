package main

import (
	"context"
	"crypto/subtle"
	"errors"
	"flag"
	"os"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/shop/rpc/internal/config"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/shop/rpc/internal/server"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/shop/rpc/internal/svc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/shop/rpc/shoppb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/deployment"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/observability"
	platform "github.com/GengNSCUTer/local-life-service-platform-GO/internal/config"
	"github.com/zeromicro/go-zero/core/conf"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/zrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func main() {
	file := flag.String("f", "app/shop/rpc/etc/shop.yaml", "the config file")
	flag.Parse()
	deployment.Prepare()
	var c config.Config
	conf.MustLoad(*file, &c, conf.UseEnv())
	if user := os.Getenv("HMDP_SHOP_MYSQL_USER"); user != "" {
		c.MySQL.User = user
	}
	if deployment.Kubernetes() {
		c.CallerToken = os.Getenv("HMDP_USER_RPC_CALLER_TOKEN")
	}
	logx.Must(deployment.ValidateRPC(c.RpcServerConf, true))
	if len(c.CallerToken) < 32 {
		logx.Must(errors.New("Shop RPC caller token must be at least 32 bytes"))
	}
	if deployment.Kubernetes() {
		settings := platform.Load()
		c.MySQL = settings.MySQLConfig()
		c.StoreRedis.Password = settings.RedisPassword
	}
	c.Middlewares.Stat = false
	settings := platform.Load()
	c.Telemetry.Disabled = true
	c.Middlewares.Trace = false
	registry := observability.NewRegistry()
	stopObservability, err := registry.Start(context.Background(), "hmdp-shop-rpc", settings.ObservabilityAddr, settings.TraceEndpoint, settings.TraceSampleRatio, settings.PprofEnabled)
	logx.Must(err)
	defer stopObservability()

	ctx, closeClients, err := svc.NewServiceContext(c, registry)
	logx.Must(err)
	defer closeClients()
	rpcServer := zrpc.MustNewServer(c.RpcServerConf, func(g *grpc.Server) { shoppb.RegisterShopServer(g, server.NewShopServer(ctx)) })
	defer rpcServer.Stop()
	logx.Must(deployment.ConfigureRPCServer(rpcServer))
	rpcServer.AddUnaryInterceptors(registry.Server, func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		if deployment.KubernetesHealthCheck(info.FullMethod) {
			return next(ctx, req)
		}
		if values := metadata.ValueFromIncomingContext(ctx, auth.CallerTokenMetadata); len(values) != 1 || subtle.ConstantTimeCompare([]byte(values[0]), []byte(c.CallerToken)) != 1 {
			return nil, status.Error(codes.PermissionDenied, "trusted shop caller required")
		}
		return next(ctx, req)
	})
	logx.Infof("starting Shop RPC at %s", c.ListenOn)
	rpcServer.Start()
}

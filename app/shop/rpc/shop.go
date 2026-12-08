package main

import (
	"context"
	"crypto/subtle"
	"errors"
	"flag"
	"net/netip"
	"os"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/shop/rpc/internal/config"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/shop/rpc/internal/server"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/shop/rpc/internal/svc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/shop/rpc/shoppb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/observability"
	platform "github.com/GengNSCUTer/local-life-service-platform-GO/internal/config"
	"github.com/zeromicro/go-zero/core/conf"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/service"
	"github.com/zeromicro/go-zero/zrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func main() {
	file := flag.String("f", "app/shop/rpc/etc/shop.yaml", "the config file")
	flag.Parse()
	var c config.Config
	conf.MustLoad(*file, &c, conf.UseEnv())
	if user := os.Getenv("HMDP_SHOP_MYSQL_USER"); user != "" {
		c.MySQL.User = user
	}
	addr, err := netip.ParseAddrPort(c.ListenOn)
	if err != nil || !addr.Addr().Is4() || !addr.Addr().IsLoopback() || addr.Port() == 0 || !c.HasEtcd() || (c.Mode != service.DevMode && c.Mode != service.TestMode) || len(c.CallerToken) < 32 {
		logx.Must(errors.New("Shop RPC requires dev/test mode, loopback, etcd and a caller token"))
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
	rpcServer.AddUnaryInterceptors(registry.Server, func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		if values := metadata.ValueFromIncomingContext(ctx, auth.CallerTokenMetadata); len(values) != 1 || subtle.ConstantTimeCompare([]byte(values[0]), []byte(c.CallerToken)) != 1 {
			return nil, status.Error(codes.PermissionDenied, "trusted shop caller required")
		}
		return next(ctx, req)
	})
	logx.Infof("starting Shop RPC at %s", c.ListenOn)
	rpcServer.Start()
}

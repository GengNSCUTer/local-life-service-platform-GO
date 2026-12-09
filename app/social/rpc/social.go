package main

import (
	"context"
	"crypto/subtle"
	"errors"
	"flag"
	"log/slog"
	"os"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/shop/rpc/shop"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/shop/rpc/shoppb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/social/rpc/internal/config"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/social/rpc/internal/server"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/social/rpc/internal/svc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/social/rpc/socialpb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/user/rpc/user"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/user/rpc/userpb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/deployment"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/observability"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/app"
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
	file := flag.String("f", "app/social/rpc/etc/social.yaml", "the config file")
	flag.Parse()
	deployment.Prepare()
	var c config.Config
	conf.MustLoad(*file, &c, conf.UseEnv())
	if deployment.Kubernetes() {
		c.CallerToken = os.Getenv("HMDP_USER_RPC_CALLER_TOKEN")
	}
	logx.Must(deployment.ValidateRPC(c.RpcServerConf, false))
	if len(c.CallerToken) < 32 {
		logx.Must(errors.New("Social RPC caller token must be at least 32 bytes"))
	}
	c.Middlewares.Stat = false
	settings := platform.Load()
	c.Telemetry.Disabled = true
	c.Middlewares.Trace = false
	registry := observability.NewRegistry()
	stopObservability, err := registry.Start(context.Background(), "hmdp-social-rpc", settings.ObservabilityAddr, settings.TraceEndpoint, settings.TraceSampleRatio, settings.PprofEnabled)
	logx.Must(err)
	defer stopObservability()

	users, err := registry.NewRPCClient(c.UserRPC, userpb.User_Exists_FullMethodName, userpb.User_BatchGetPublicProfiles_FullMethodName)
	logx.Must(err)
	defer users.Conn().Close()
	shops, err := registry.NewRPCClient(c.ShopRPC, shoppb.Shop_Exists_FullMethodName)
	logx.Must(err)
	defer shops.Conn().Close()
	service, closeAPI, err := app.OpenSocialAPI(context.Background(), settings, slog.Default(), registry)
	logx.Must(err)
	defer closeAPI()
	accounts := svc.Accounts{User: user.NewUser(users), Shop: shop.NewShop(shops), Token: c.CallerToken}
	service.ConfigureAccounts(accounts, accounts.ShopExists)
	rpc := zrpc.MustNewServer(c.RpcServerConf, func(g *grpc.Server) {
		socialpb.RegisterSocialServer(g, server.NewSocialServer(&svc.ServiceContext{Social: service}))
	})
	defer rpc.Stop()
	logx.Must(deployment.ConfigureRPCServer(rpc))
	rpc.AddUnaryInterceptors(registry.Server, func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		if deployment.KubernetesHealthCheck(info.FullMethod) {
			return next(ctx, req)
		}
		values := metadata.ValueFromIncomingContext(ctx, auth.CallerTokenMetadata)
		if len(values) != 1 || subtle.ConstantTimeCompare([]byte(values[0]), []byte(c.CallerToken)) != 1 {
			return nil, status.Error(codes.PermissionDenied, "trusted social caller required")
		}
		return next(ctx, req)
	})
	logx.Infof("starting Social RPC at %s", c.ListenOn)
	rpc.Start()
}

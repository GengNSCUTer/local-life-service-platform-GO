package main

import (
	"context"
	"crypto/subtle"
	"errors"
	"flag"
	"log/slog"
	"net/netip"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/shop/rpc/shop"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/social/rpc/internal/config"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/social/rpc/internal/server"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/social/rpc/internal/svc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/social/rpc/socialpb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/user/rpc/user"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/app"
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
	file := flag.String("f", "app/social/rpc/etc/social.yaml", "the config file")
	flag.Parse()
	var c config.Config
	conf.MustLoad(*file, &c, conf.UseEnv())
	addr, err := netip.ParseAddrPort(c.ListenOn)
	if err != nil || !addr.Addr().IsLoopback() || addr.Port() == 0 || len(c.CallerToken) < 32 || (c.Mode != service.DevMode && c.Mode != service.TestMode) {
		logx.Must(errors.New("Social RPC requires dev/test mode, loopback and a caller token"))
	}
	c.Middlewares.Stat = false
	users, err := zrpc.NewClient(c.UserRPC)
	logx.Must(err)
	defer users.Conn().Close()
	shops, err := zrpc.NewClient(c.ShopRPC)
	logx.Must(err)
	defer shops.Conn().Close()
	service, closeAPI, err := app.OpenSocialAPI(context.Background(), platform.Load(), slog.Default())
	logx.Must(err)
	defer closeAPI()
	accounts := svc.Accounts{User: user.NewUser(users), Shop: shop.NewShop(shops), Token: c.CallerToken}
	service.ConfigureAccounts(accounts, accounts.ShopExists)
	rpc := zrpc.MustNewServer(c.RpcServerConf, func(g *grpc.Server) {
		socialpb.RegisterSocialServer(g, server.NewSocialServer(&svc.ServiceContext{Social: service}))
	})
	defer rpc.Stop()
	rpc.AddUnaryInterceptors(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		values := metadata.ValueFromIncomingContext(ctx, auth.CallerTokenMetadata)
		if len(values) != 1 || subtle.ConstantTimeCompare([]byte(values[0]), []byte(c.CallerToken)) != 1 {
			return nil, status.Error(codes.PermissionDenied, "trusted social caller required")
		}
		if ids := metadata.ValueFromIncomingContext(ctx, auth.RequestIDMetadata); len(ids) == 1 {
			ctx = logx.WithFields(ctx, logx.Field("request_id", ids[0]))
		}
		return next(ctx, req)
	})
	logx.Infof("starting Social RPC at %s", c.ListenOn)
	rpc.Start()
}

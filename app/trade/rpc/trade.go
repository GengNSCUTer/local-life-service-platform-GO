package main

import (
	"context"
	"crypto/subtle"
	"errors"
	"flag"
	"log/slog"
	"net/netip"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/shop/rpc/shop"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/shop/rpc/shoppb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/internal/config"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/internal/server"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/internal/svc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/tradepb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/observability"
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
	file := flag.String("f", "app/trade/rpc/etc/trade.yaml", "the config file")
	flag.Parse()
	var c config.Config
	conf.MustLoad(*file, &c, conf.UseEnv())
	addr, err := netip.ParseAddrPort(c.ListenOn)
	if err != nil || !addr.Addr().IsLoopback() || addr.Port() == 0 || len(c.CallerToken) < 32 || (c.Mode != service.DevMode && c.Mode != service.TestMode) {
		logx.Must(errors.New("Trade RPC requires dev/test mode, loopback and a caller token"))
	}
	c.Middlewares.Stat = false
	cfg := platform.Load()
	c.Telemetry.Disabled = true
	c.Middlewares.Trace = false
	registry := observability.NewRegistry()
	stopObservability, err := registry.Start(context.Background(), "hmdp-trade-rpc", cfg.ObservabilityAddr, cfg.TraceEndpoint, cfg.TraceSampleRatio, cfg.PprofEnabled)
	logx.Must(err)
	defer stopObservability()

	api, closeAPI, err := app.OpenTradeAPI(context.Background(), cfg, slog.Default(), registry)
	logx.Must(err)
	defer closeAPI()
	shops, err := registry.NewRPCClient(c.ShopRPC, shoppb.Shop_Exists_FullMethodName)
	logx.Must(err)
	defer shops.Conn().Close()
	services := &svc.ServiceContext{TradeAPI: api, Shop: shop.NewShop(shops), CallerToken: c.CallerToken, AdminID: cfg.VoucherAdminUserID, UserLimit: cfg.SeckillUserLimit}
	rpc := zrpc.MustNewServer(c.RpcServerConf, func(g *grpc.Server) { tradepb.RegisterTradeServer(g, server.NewTradeServer(services)) })
	defer rpc.Stop()
	rpc.AddUnaryInterceptors(registry.Server, func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		if values := metadata.ValueFromIncomingContext(ctx, auth.CallerTokenMetadata); len(values) != 1 || subtle.ConstantTimeCompare([]byte(values[0]), []byte(c.CallerToken)) != 1 {
			return nil, status.Error(codes.PermissionDenied, "trusted trade caller required")
		}
		return next(ctx, req)
	})
	logx.Infof("starting Trade RPC at %s", c.ListenOn)
	rpc.Start()
}

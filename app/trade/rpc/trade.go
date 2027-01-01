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
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/internal/config"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/internal/server"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/internal/svc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/tradepb"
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
	file := flag.String("f", "app/trade/rpc/etc/trade.yaml", "the config file")
	flag.Parse()
	deployment.Prepare()
	var c config.Config
	conf.MustLoad(*file, &c, conf.UseEnv())
	if deployment.Kubernetes() {
		c.CallerToken = os.Getenv("HMDP_USER_RPC_CALLER_TOKEN")
	}
	logx.Must(deployment.ValidateRPC(c.RpcServerConf, false))
	if len(c.CallerToken) < 32 {
		logx.Must(errors.New("Trade RPC caller token must be at least 32 bytes"))
	}
	c.Middlewares.Stat = false
	cfg := platform.Load()
	analysisEnabled, reviewer, err := loadAnalysis(cfg.TradeGrowthEnabled)
	logx.Must(err)
	interpreter, err := loadQuestionInterpreter(reviewer)
	logx.Must(err)
	zrpc.DontLogContentForMethod(tradepb.Trade_InterpretShopQuestion_FullMethodName)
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
	services.AnalysisEnabled, services.AnalysisReviewer = analysisEnabled, reviewer
	services.QuestionInterpreter = interpreter
	rpc := zrpc.MustNewServer(c.RpcServerConf, func(g *grpc.Server) { tradepb.RegisterTradeServer(g, server.NewTradeServer(services)) })
	defer rpc.Stop()
	logx.Must(deployment.ConfigureRPCServer(rpc))
	rpc.AddUnaryInterceptors(registry.Server, func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		if deployment.KubernetesHealthCheck(info.FullMethod) {
			return next(ctx, req)
		}
		if values := metadata.ValueFromIncomingContext(ctx, auth.CallerTokenMetadata); len(values) != 1 || subtle.ConstantTimeCompare([]byte(values[0]), []byte(c.CallerToken)) != 1 {
			return nil, status.Error(codes.PermissionDenied, "trusted trade caller required")
		}
		return next(ctx, req)
	})
	logx.Infof("starting Trade RPC at %s", c.ListenOn)
	rpc.Start()
}

package main

import (
	"context"
	"crypto/subtle"
	"errors"
	"flag"
	"os"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/payment/rpc/internal/config"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/payment/rpc/internal/server"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/payment/rpc/internal/svc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/payment/rpc/paymentpb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/deployment"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/observability"
	platform "github.com/GengNSCUTer/local-life-service-platform-GO/internal/config"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/payment"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/platform/database"
	"github.com/zeromicro/go-zero/core/conf"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/zrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func main() {
	file := flag.String("f", "app/payment/rpc/etc/payment.yaml", "the config file")
	flag.Parse()
	deployment.Prepare()
	var cfg config.Config
	conf.MustLoad(*file, &cfg, conf.UseEnv())
	if deployment.Kubernetes() {
		cfg.CallerToken = os.Getenv("HMDP_PAYMENT_RPC_CALLER_TOKEN")
	}
	logx.Must(deployment.ValidateRPC(cfg.RpcServerConf, false))
	if len(cfg.CallerToken) < 32 {
		logx.Must(errors.New("Payment RPC caller token must be at least 32 bytes"))
	}
	cfg.Middlewares.Stat = false
	settings := platform.Load()
	cfg.Telemetry.Disabled = true
	cfg.Middlewares.Trace = false
	registry := observability.NewRegistry()
	stopObservability, err := registry.Start(context.Background(), "hmdp-payment-rpc", settings.ObservabilityAddr, settings.TraceEndpoint, settings.TraceSampleRatio, settings.PprofEnabled)
	logx.Must(err)
	defer stopObservability()

	db, pool, err := database.Open(settings.MySQLConfig())
	logx.Must(err)
	defer pool.Close()
	registry.Database(pool)
	payments := payment.New(db)
	check, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	err = payments.CheckSchema(check)
	cancel()
	logx.Must(err)
	rpc := zrpc.MustNewServer(cfg.RpcServerConf, func(g *grpc.Server) {
		paymentpb.RegisterPaymentServer(g, server.NewPaymentServer(&svc.ServiceContext{Payments: payments}))
	})
	defer rpc.Stop()
	logx.Must(deployment.ConfigureRPCServer(rpc))
	rpc.AddUnaryInterceptors(registry.Server, simulationAuth(cfg.CallerToken))

	stopJournals, err := startJournalServer(payments, registry)
	logx.Must(err)
	defer stopJournals()
	logx.Infof("starting simulated Payment RPC at %s", cfg.ListenOn)
	rpc.Start()
}

func simulationAuth(token string) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		if info.FullMethod == paymentpb.Payment_BatchGetJournals_FullMethodName {
			return nil, status.Error(codes.PermissionDenied, "journal listener required")
		}
		if deployment.KubernetesHealthCheck(info.FullMethod) {
			return next(ctx, req)
		}
		values := metadata.ValueFromIncomingContext(ctx, auth.CallerTokenMetadata)
		if len(values) != 1 || subtle.ConstantTimeCompare([]byte(values[0]), []byte(token)) != 1 {
			return nil, status.Error(codes.PermissionDenied, "simulation caller required")
		}
		return next(ctx, req)
	}
}

package main

import (
	"context"
	"crypto/subtle"
	"errors"
	"flag"
	"os"
	"strconv"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/user/rpc/internal/config"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/user/rpc/internal/server"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/user/rpc/internal/svc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/user/rpc/userpb"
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
	file := flag.String("f", "app/user/rpc/etc/user.yaml", "the config file")
	flag.Parse()
	deployment.Prepare()

	var c config.Config
	conf.MustLoad(*file, &c, conf.UseEnv())
	if deployment.Kubernetes() {
		c.CallerToken = os.Getenv("HMDP_USER_RPC_CALLER_TOKEN")
	}
	logx.Must(deployment.ValidateRPC(c.RpcServerConf, false))
	if len(c.CallerToken) < 32 {
		logx.Must(errors.New("User RPC caller token must be at least 32 bytes"))
	}
	if deployment.Kubernetes() {
		settings := platform.Load()
		c.MySQL = settings.MySQLConfig()
		c.StoreRedis.Password = settings.RedisPassword
	}
	// Login and logout carry credentials in the protobuf body.
	c.Middlewares.Stat = false
	settings := platform.Load()
	c.Telemetry.Disabled = true
	c.Middlewares.Trace = false
	registry := observability.NewRegistry()
	stopObservability, err := registry.Start(context.Background(), "hmdp-user-rpc", settings.ObservabilityAddr, settings.TraceEndpoint, settings.TraceSampleRatio, settings.PprofEnabled)
	logx.Must(err)
	defer stopObservability()

	ctx, closeClients, err := svc.NewServiceContext(c, registry)
	logx.Must(err)
	defer func() {
		if err := closeClients(); err != nil {
			logx.Error("close User clients")
		}
	}()
	rpcServer := zrpc.MustNewServer(c.RpcServerConf, func(grpcServer *grpc.Server) {
		userpb.RegisterUserServer(grpcServer, server.NewUserServer(ctx))
	})
	defer rpcServer.Stop()
	logx.Must(deployment.ConfigureRPCServer(rpcServer))
	rpcServer.AddUnaryInterceptors(registry.Server, verifyGateway(c.CallerToken))
	logx.Infof("starting User RPC at %s", c.ListenOn)
	rpcServer.Start()
}

func verifyGateway(token string) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		if deployment.KubernetesHealthCheck(info.FullMethod) {
			return next(ctx, req)
		}
		credentials := metadata.ValueFromIncomingContext(ctx, auth.CallerTokenMetadata)
		if len(credentials) != 1 || subtle.ConstantTimeCompare([]byte(credentials[0]), []byte(token)) != 1 {
			return nil, status.Error(codes.PermissionDenied, "gateway caller required")
		}
		switch info.FullMethod {
		case userpb.User_SendCode_FullMethodName, userpb.User_Login_FullMethodName,
			userpb.User_Exists_FullMethodName, userpb.User_BatchGetPublicProfiles_FullMethodName:
		case userpb.User_GetMyPublicProfile_FullMethodName, userpb.User_UpdatePublicProfile_FullMethodName, userpb.User_DeletePublicProfile_FullMethodName,
			userpb.User_GetProfile_FullMethodName, userpb.User_Logout_FullMethodName, userpb.User_Sign_FullMethodName, userpb.User_SignCount_FullMethodName:
			ids := metadata.ValueFromIncomingContext(ctx, auth.UserIDMetadata)
			if len(ids) != 1 {
				return nil, status.Error(codes.Unauthenticated, auth.ErrInvalidSession.Error())
			}
			id, err := strconv.ParseUint(ids[0], 10, 64)
			if err != nil || id == 0 {
				return nil, status.Error(codes.Unauthenticated, auth.ErrInvalidSession.Error())
			}
		default:
			return nil, status.Error(codes.PermissionDenied, "gateway method not allowed")
		}
		return next(ctx, req)
	}
}

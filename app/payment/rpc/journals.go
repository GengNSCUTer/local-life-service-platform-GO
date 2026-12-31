package main

import (
	"context"
	"crypto/tls"
	"net"
	"os"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/payment/rpc/internal/server"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/payment/rpc/internal/svc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/payment/rpc/paymentpb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/journalrpc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/observability"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/payment"
	"github.com/zeromicro/go-zero/core/logx"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

func startJournalServer(reader *payment.Service, registry *observability.Registry) (func(), error) {
	addr := os.Getenv("HMDP_JOURNAL_RPC_LISTEN")
	if addr == "" {
		return func() {}, nil
	}
	cfg, err := journalrpc.ServerTLSFromEnv()
	if err != nil {
		return nil, err
	}
	check, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := reader.CheckJournalSchema(check); err != nil {
		return nil, err
	}
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	s := newJournalServer(cfg, reader, registry)
	go func() {
		if err := s.Serve(lis); err != nil && err != grpc.ErrServerStopped {
			logx.Must(err)
		}
	}()
	logx.Infof("starting read-only Payment journal RPC at %s", lis.Addr())
	return s.GracefulStop, nil
}

func newJournalServer(cfg *tls.Config, reader journalrpc.Reader, registry *observability.Registry) *grpc.Server {
	s := grpc.NewServer(grpc.Creds(credentials.NewTLS(cfg)), grpc.ChainUnaryInterceptor(registry.Server, journalAuth))
	// The simulation service is intentionally absent from this listener.
	paymentpb.RegisterPaymentServer(s, server.NewPaymentServer(&svc.ServiceContext{Journals: reader}))
	return s
}

func journalAuth(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
	if info.FullMethod != paymentpb.Payment_BatchGetJournals_FullMethodName {
		return nil, status.Error(codes.PermissionDenied, "read-only journal listener")
	}
	// The TLS handshake checks the Trade DNS identity before this interceptor.
	p, ok := peer.FromContext(ctx)
	if !ok {
		return nil, status.Error(codes.Unauthenticated, "Trade mTLS required")
	}
	auth, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok || len(auth.State.VerifiedChains) == 0 {
		return nil, status.Error(codes.Unauthenticated, "Trade mTLS required")
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	return next(ctx, req)
}

package observability

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zeromicro/go-zero/zrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

type healthServer struct {
	grpc_health_v1.UnimplementedHealthServer
	attempts atomic.Int32
}

func (s *healthServer) Check(ctx context.Context, req *grpc_health_v1.HealthCheckRequest) (*grpc_health_v1.HealthCheckResponse, error) {
	if req.Service == "cancel" {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if s.attempts.Add(1) == 1 {
		return nil, status.Error(codes.Unavailable, "temporary")
	}
	return &grpc_health_v1.HealthCheckResponse{Status: grpc_health_v1.HealthCheckResponse_SERVING}, nil
}

func TestRPCReadRetryAndParentBudget(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	registry := NewRegistry()
	rpc := grpc.NewServer(grpc.UnaryInterceptor(registry.Server))
	service := &healthServer{}
	grpc_health_v1.RegisterHealthServer(rpc, service)
	go func() { _ = rpc.Serve(listener) }()
	defer rpc.Stop()

	c := zrpc.RpcClientConf{Endpoints: []string{listener.Addr().String()}, NonBlock: true, Timeout: 500,
		Middlewares: zrpc.ClientMiddlewaresConf{Timeout: true}}
	for _, item := range []struct {
		label   string
		allow   []string
		want    codes.Code
		attempt int32
	}{
		{"write semantics", nil, codes.Unavailable, 1},
		{"explicit read", []string{grpc_health_v1.Health_Check_FullMethodName}, codes.OK, 2},
	} {
		t.Run(item.label, func(t *testing.T) {
			service.attempts.Store(0)
			client, err := registry.NewRPCClient(c, item.allow...)
			if err != nil {
				t.Fatal(err)
			}
			defer client.Conn().Close()
			ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
			defer cancel()
			_, err = grpc_health_v1.NewHealthClient(client.Conn()).Check(ctx, &grpc_health_v1.HealthCheckRequest{}, grpc.WaitForReady(true))
			if status.Code(err) != item.want || service.attempts.Load() != item.attempt {
				t.Fatalf("attempts=%d err=%v", service.attempts.Load(), err)
			}
			ctx, cancel = context.WithTimeout(t.Context(), 25*time.Millisecond)
			defer cancel()
			_, err = grpc_health_v1.NewHealthClient(client.Conn()).Check(ctx, &grpc_health_v1.HealthCheckRequest{Service: "cancel"})
			if status.Code(err) != codes.DeadlineExceeded {
				t.Fatalf("parent deadline: %v", err)
			}
		})
	}
}

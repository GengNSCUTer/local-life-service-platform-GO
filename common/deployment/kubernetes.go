package deployment

import (
	"context"
	"errors"
	"net/netip"
	"os"
	"time"

	"github.com/zeromicro/go-zero/core/service"
	"github.com/zeromicro/go-zero/zrpc"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/resolver"
	"google.golang.org/grpc/resolver/dns"
)

func Kubernetes() bool { return os.Getenv("HMDP_KUBERNETES") == "true" }

func LocalMode(mode string) bool { return mode == service.DevMode || mode == service.TestMode }

// Prepare runs during startup, before the first gRPC client or server exists.
func Prepare() {
	if !Kubernetes() {
		return
	}
	dns.SetMinResolutionInterval(5 * time.Second)
	dns.SetResolvingTimeout(3 * time.Second)
	resolver.Register(pollingDNS{Builder: resolver.Get("dns")})
}

func ValidateRPC(conf zrpc.RpcServerConf, localEtcd bool) error {
	addr, err := netip.ParseAddrPort(conf.ListenOn)
	if err != nil || addr.Port() == 0 {
		return errors.New("invalid RPC listener")
	}
	if Kubernetes() {
		if conf.Mode == service.ProMode && addr.Addr() == netip.IPv4Unspecified() && !conf.HasEtcd() && conf.Health {
			return nil
		}
		return errors.New("Kubernetes RPC requires pro mode, a Pod listener, DNS discovery and gRPC health")
	}
	if !LocalMode(conf.Mode) || !addr.Addr().IsLoopback() || conf.HasEtcd() != localEtcd || (localEtcd && !addr.Addr().Is4()) {
		return errors.New("RPC requires dev/test mode, a loopback listener and the configured local discovery mode")
	}
	return nil
}

func KubernetesHealthCheck(method string) bool {
	return method == grpc_health_v1.Health_Check_FullMethodName && Kubernetes()
}

// Refresh even while current backends are healthy so a long-lived channel sees scale-out.
type pollingDNS struct{ resolver.Builder }

func (b pollingDNS) Build(target resolver.Target, cc resolver.ClientConn, opts resolver.BuildOptions) (resolver.Resolver, error) {
	r, err := b.Builder.Build(target, cc, opts)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				r.ResolveNow(resolver.ResolveNowOptions{})
			}
		}
	}()
	return &polledResolver{Resolver: r, cancel: cancel, finished: finished}, nil
}

type polledResolver struct {
	resolver.Resolver
	cancel   context.CancelFunc
	finished <-chan struct{}
}

func (r *polledResolver) Close() {
	r.cancel()
	<-r.finished
	r.Resolver.Close()
}

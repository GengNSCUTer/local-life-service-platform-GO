package main

import (
	"errors"
	"flag"
	"net/http"
	"net/http/httputil"
	"net/netip"
	"net/url"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/gateway/api/internal/config"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/gateway/api/internal/handler"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/gateway/api/internal/svc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	platformerrors "github.com/GengNSCUTer/local-life-service-platform-GO/common/errors"
	"github.com/zeromicro/go-zero/core/conf"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/service"
	"github.com/zeromicro/go-zero/rest"
	"github.com/zeromicro/go-zero/rest/httpx"
	"github.com/zeromicro/go-zero/rest/router"
)

func main() {
	file := flag.String("f", "app/gateway/api/etc/gateway-api.yaml", "the config file")
	flag.Parse()

	var c config.Config
	conf.MustLoad(*file, &c, conf.UseEnv())
	if (c.Mode != service.DevMode && c.Mode != service.TestMode) || c.Host != "127.0.0.1" {
		logx.Must(errors.New("gateway requires dev or test mode on 127.0.0.1"))
	}
	if len(c.UserRPC.Endpoints) != 1 || !localEndpoint(c.UserRPC.Endpoints[0]) {
		logx.Must(errors.New("gateway requires one loopback User RPC endpoint"))
	}
	if len(c.CallerToken) < 32 {
		logx.Must(errors.New("User RPC caller token must be at least 32 bytes"))
	}
	target, err := url.Parse(c.LegacyAPI)
	if err != nil || target.Scheme != "http" || !localEndpoint(target.Host) || target.User != nil || target.Path != "" || target.RawQuery != "" || target.Fragment != "" {
		logx.Must(errors.New("legacy API requires a loopback HTTP origin"))
	}
	if target.Hostname() == c.Host && target.Port() == strconv.Itoa(c.Port) {
		logx.Must(errors.New("legacy API port must differ from the gateway port"))
	}

	// Framework request dumps include login bodies and the phone query.
	c.Middlewares.Log = false
	c.Middlewares.Breaker = false
	c.Middlewares.Shedding = false

	proxy := legacyProxy(target)
	server := rest.MustNewServer(c.RestConf,
		rest.WithRouter(&compatRouter{Router: router.NewRouter(), legacy: proxy, shopEnabled: c.ShopRPC != nil, tradeEnabled: c.TradeRPC != nil}),
		rest.WithNotFoundHandler(proxy), rest.WithNotAllowedHandler(proxy),
	)
	defer server.Stop()
	ctx, closeClients, err := svc.NewServiceContext(c)
	logx.Must(err)
	defer func() {
		if err := closeClients(); err != nil {
			logx.Error("close Gateway clients")
		}
	}()
	handler.RegisterHandlers(server, ctx)
	logx.Infof("starting gateway at %s:%d", c.Host, c.Port)
	// Match the old Gin transport budgets while it owns fallback routes.
	server.StartWithOpts(func(s *http.Server) {
		s.ReadHeaderTimeout = 5 * time.Second
		s.ReadTimeout = 10 * time.Second
		s.WriteTimeout = max(15*time.Second, time.Duration(c.Timeout)*time.Millisecond)
		s.IdleTimeout = time.Minute
	})
}

func localEndpoint(endpoint string) bool {
	addr, err := netip.ParseAddrPort(endpoint)
	return err == nil && addr.Addr().IsLoopback() && addr.Port() != 0
}

// Gin owns redirect and wrong-method behavior during the migration.
type compatRouter struct {
	httpx.Router
	legacy       http.Handler
	shopEnabled  bool
	tradeEnabled bool
}

func (r *compatRouter) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	requestPath := req.URL.Path
	shopRoute := requestPath == "/shop" || strings.HasPrefix(requestPath, "/shop/") || requestPath == "/shop-type/list"
	tradeRoute := requestPath == "/voucher" || strings.HasPrefix(requestPath, "/voucher/") || requestPath == "/voucher-order" || strings.HasPrefix(requestPath, "/voucher-order/")
	if requestPath != path.Clean(requestPath) || (!r.shopEnabled && shopRoute) || (!r.tradeEnabled && tradeRoute) {
		r.legacy.ServeHTTP(w, req)
		return
	}
	r.Router.ServeHTTP(w, req)
}

func legacyProxy(target *url.URL) *httputil.ReverseProxy {
	return &httputil.ReverseProxy{
		Rewrite: func(req *httputil.ProxyRequest) {
			req.SetURL(target)
			req.Out.Host = req.In.Host
			req.Out.URL.RawQuery = req.In.URL.RawQuery
			req.Out.Header.Del(auth.CallerTokenMetadata)
			req.Out.Header.Del(auth.UserIDMetadata)
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, _ error) {
			platformerrors.WriteHTTP(r.Context(), w, http.StatusServiceUnavailable, "legacy service temporarily unavailable")
		},
	}
}

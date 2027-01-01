package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"net/http"
	"net/http/httputil"
	"net/netip"
	"net/url"
	"os"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/gateway/api/internal/config"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/gateway/api/internal/handler"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/gateway/api/internal/svc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/deployment"
	platformerrors "github.com/GengNSCUTer/local-life-service-platform-GO/common/errors"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/observability"
	platform "github.com/GengNSCUTer/local-life-service-platform-GO/internal/config"
	"github.com/zeromicro/go-zero/core/conf"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/search"
	"github.com/zeromicro/go-zero/rest"
	frameworkhandler "github.com/zeromicro/go-zero/rest/handler"
	"github.com/zeromicro/go-zero/rest/httpx"
	"github.com/zeromicro/go-zero/rest/router"
)

func main() {
	file := flag.String("f", "app/gateway/api/etc/gateway-api.yaml", "the config file")
	flag.Parse()
	deployment.Prepare()

	var c config.Config
	conf.MustLoad(*file, &c, conf.UseEnv())
	if deployment.Kubernetes() {
		if c.Mode != "pro" || c.Host != "0.0.0.0" || !c.DisableLegacyProxy {
			logx.Must(errors.New("Kubernetes Gateway requires pro mode, a Pod listener and local routes"))
		}
		c.CallerToken = os.Getenv("HMDP_USER_RPC_CALLER_TOKEN")
		c.Redis.Password = os.Getenv("HMDP_GATEWAY_REDIS_PASSWORD")
	} else {
		if !deployment.LocalMode(c.Mode) || c.Host != "127.0.0.1" {
			logx.Must(errors.New("gateway requires dev or test mode on 127.0.0.1"))
		}
		if len(c.UserRPC.Endpoints) != 1 || !localEndpoint(c.UserRPC.Endpoints[0]) {
			logx.Must(errors.New("gateway requires one loopback User RPC endpoint"))
		}
	}
	if len(c.CallerToken) < 32 {
		logx.Must(errors.New("User RPC caller token must be at least 32 bytes"))
	}
	settings := platform.Load()
	registry := observability.NewRegistry()
	registry.EnableHTTPMetrics()
	stopObservability, err := registry.Start(context.Background(), "hmdp-gateway", settings.ObservabilityAddr, settings.TraceEndpoint, settings.TraceSampleRatio, settings.PprofEnabled)
	logx.Must(err)
	defer stopObservability()
	c.Telemetry.Disabled = true
	c.Middlewares.Trace = false
	var proxy http.Handler
	if !c.DisableLegacyProxy {
		target, err := url.Parse(c.LegacyAPI)
		if err != nil || target.Scheme != "http" || !localEndpoint(target.Host) || target.User != nil || target.Path != "" || target.RawQuery != "" || target.Fragment != "" {
			logx.Must(errors.New("legacy API requires a loopback HTTP origin"))
		}
		if target.Hostname() == c.Host && target.Port() == strconv.Itoa(c.Port) {
			logx.Must(errors.New("legacy API port must differ from the gateway port"))
		}
		proxy = registry.HTTP("legacy", observability.WithHTTPBudget(10*time.Second, legacyFallback(legacyProxy(target))))
	} else if c.ShopRPC == nil || c.TradeRPC == nil || c.SocialRPC == nil || !c.MediaLocal {
		logx.Must(errors.New("Gateway without a legacy proxy requires Shop, Trade, Social and local media"))
	}

	// Framework request dumps include login bodies and the phone query.
	c.Middlewares.Log = false
	c.Middlewares.Breaker = false
	c.Middlewares.Shedding = false

	limitBody := c.Middlewares.MaxBytes && c.MediaLocal
	if limitBody {
		c.Middlewares.MaxBytes = false
	}
	notFound := proxy
	notAllowed := proxy
	if proxy == nil {
		notFound = publicError(http.StatusNotFound, "route not found")
		notAllowed = publicError(http.StatusMethodNotAllowed, "method not allowed")
	}
	server := rest.MustNewServer(c.RestConf,
		rest.WithRouter(&compatRouter{Router: router.NewRouter(), legacy: proxy, methods: make(map[string]*search.Tree), shopEnabled: c.ShopRPC != nil,
			tradeEnabled: c.TradeRPC != nil, socialEnabled: c.SocialRPC != nil, mediaEnabled: c.MediaLocal, registry: registry}),
		rest.WithNotFoundHandler(notFound), rest.WithNotAllowedHandler(notAllowed),
	)
	defer server.Stop()
	if limitBody {
		server.Use(func(next http.HandlerFunc) http.HandlerFunc {
			limited := frameworkhandler.MaxBytesHandler(c.MaxBytes)(next)
			return func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost && r.URL.Path == "/media/images" {
					next(w, r)
					return
				}
				limited.ServeHTTP(w, r)
			}
		})
	}
	ctx, closeClients, err := svc.NewServiceContext(c, registry)
	logx.Must(err)
	defer func() {
		if err := closeClients(); err != nil {
			logx.Error("close Gateway clients")
		}
	}()
	handler.RegisterHandlers(server, ctx)
	if proxy == nil {
		handler.RegisterHealth(server, ctx)
	}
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
	legacy        http.Handler
	shopEnabled   bool
	tradeEnabled  bool
	socialEnabled bool
	mediaEnabled  bool
	methods       map[string]*search.Tree
	registry      *observability.Registry
}

func (r *compatRouter) Handle(method, route string, handler http.Handler) error {
	if err := r.Router.Handle(method, route, r.registry.HTTP(route, handler)); err != nil {
		return err
	}
	if r.legacy != nil {
		return nil
	}
	if r.methods[method] == nil {
		r.methods[method] = search.NewTree()
	}
	return r.methods[method].Add(route, true)
}

func (r *compatRouter) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	requestPath := req.URL.Path
	nearbyRoute := requestPath == "/nearby-vouchers"
	shopRoute := nearbyRoute || requestPath == "/shop" || strings.HasPrefix(requestPath, "/shop/") || requestPath == "/shop-type/list"
	tradeRoute := nearbyRoute || requestPath == "/voucher" || strings.HasPrefix(requestPath, "/voucher/") || requestPath == "/voucher-order" || strings.HasPrefix(requestPath, "/voucher-order/") ||
		strings.HasPrefix(requestPath, "/experiments/") || (strings.HasPrefix(requestPath, "/merchant/") && requestPath != "/merchant/assistant") || requestPath == "/restock-alerts" || strings.HasPrefix(requestPath, "/restock-alerts/")
	socialRoute := requestPath == "/blog" || strings.HasPrefix(requestPath, "/blog/") || strings.HasPrefix(requestPath, "/follow/") ||
		requestPath == "/messages" || strings.HasPrefix(requestPath, "/messages/")
	mediaRoute := requestPath == "/media/images"
	if r.legacy != nil && (requestPath != path.Clean(requestPath) || (!r.shopEnabled && shopRoute) || (!r.tradeEnabled && tradeRoute) || (!r.socialEnabled && socialRoute) || (!r.mediaEnabled && mediaRoute)) {
		r.legacy.ServeHTTP(w, req)
		return
	}
	if r.legacy == nil && requestPath != path.Clean(requestPath) {
		target := strings.TrimSuffix(requestPath, "/")
		if tree := r.methods[req.Method]; tree != nil && requestPath != target && target == path.Clean(requestPath) {
			if _, matched := tree.Search(target); matched {
				location := *req.URL
				location.Path, location.RawPath = target, strings.TrimSuffix(req.URL.RawPath, "/")
				code := http.StatusTemporaryRedirect
				if req.Method == http.MethodGet {
					code = http.StatusMovedPermanently
				}
				http.Redirect(w, req, location.RequestURI(), code)
				return
			}
		}
		publicError(http.StatusNotFound, "route not found").ServeHTTP(w, req)
		return
	}
	r.Router.ServeHTTP(w, req)
}

func publicError(code int, message string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) { platformerrors.WriteHTTP(r.Context(), w, code, message) }
}

// Block both normal fallback and the router's unknown-path/wrong-method
// handlers from forwarding RPC-only routes to the legacy application.
func legacyFallback(proxy http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		clean := path.Clean(r.URL.Path)
		// Only a bodyless purchase with no query can go to legacy Gin.
		if strings.HasPrefix(clean, "/experiments/") ||
			(strings.HasPrefix(clean, "/voucher-order/seckill/") && (r.ContentLength != 0 || len(r.TransferEncoding) != 0 || r.URL.RawQuery != "")) ||
			clean == "/nearby-vouchers" || strings.HasPrefix(clean, "/nearby-vouchers/") ||
			strings.HasPrefix(clean, "/merchant/") || (strings.HasPrefix(clean, "/voucher-order/") && (strings.HasSuffix(clean, "/code") || strings.HasSuffix(clean, "/review"))) ||
			clean == "/restock-alerts" || strings.HasPrefix(clean, "/restock-alerts/") ||
			(strings.HasPrefix(clean, "/voucher/") && (strings.HasSuffix(clean, "/restock") || strings.HasSuffix(clean, "/exposure"))) {
			w.Header().Set("Cache-Control", "no-store")
			platformerrors.WriteHTTP(r.Context(), w, http.StatusServiceUnavailable, "trade service temporarily unavailable")
			return
		}
		// An old Gin service may silently discard the redemption field. Only
		// inspect voucher writes that would actually be sent to that service.
		if r.Method == http.MethodPost && (clean == "/voucher" || clean == "/voucher/seckill") {
			defer r.Body.Close()
			body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 16*1024))
			var fields struct {
				Redemption *json.RawMessage `json:"redemption"`
			}
			if err != nil || json.Unmarshal(body, &fields) != nil {
				platformerrors.WriteHTTP(r.Context(), w, http.StatusBadRequest, "invalid voucher fields")
				return
			}
			if fields.Redemption != nil {
				platformerrors.WriteHTTP(r.Context(), w, http.StatusServiceUnavailable, "trade service temporarily unavailable")
				return
			}
			r.Body = io.NopCloser(bytes.NewReader(body))
		}
		proxy.ServeHTTP(w, r)
	})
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

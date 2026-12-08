package observability

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/redis/go-redis/v9"
)

var latencyBuckets = []float64{.0001, .00025, .0005, .001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10}

type Registry struct {
	*prometheus.Registry
	rpc   *prometheus.HistogramVec
	http  *prometheus.HistogramVec
	redis *prometheus.HistogramVec
}

func NewRegistry() *Registry {
	r := &Registry{Registry: prometheus.NewRegistry()}
	r.rpc = prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "hmdp_rpc_duration_seconds", Help: "Unary RPC duration by method, direction and gRPC code.", Buckets: latencyBuckets}, []string{"method", "direction", "code"})
	r.http = prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "hmdp_http_request_duration_seconds", Help: "HTTP duration by method, route template and status.", Buckets: latencyBuckets}, []string{"method", "route", "status"})
	r.redis = prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "hmdp_redis_duration_seconds", Help: "Redis round-trip duration including pool wait.", Buckets: latencyBuckets}, []string{"pool", "operation", "outcome"})
	r.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}), r.rpc, r.redis)
	return r
}

func (r *Registry) EnableHTTPMetrics() { r.MustRegister(r.http) }

func (r *Registry) Start(ctx context.Context, service, addr, endpoint string, ratio float64, profiling bool) (func() error, error) {
	stopTrace, err := StartTracing(ctx, service, endpoint, ratio)
	if err != nil {
		return nil, err
	}
	stopDiagnostics, err := StartDiagnostics(addr, profiling, r.Registry, slog.Default())
	if err != nil {
		return nil, errors.Join(err, stopTrace())
	}
	return func() error { return errors.Join(stopDiagnostics(), stopTrace()) }, nil
}

func (r *Registry) Database(pool *sql.DB) {
	r.MustRegister(collectors.NewDBStatsCollector(pool, "hmdp"))
}

type redisPool interface {
	PoolStats() *redis.PoolStats
	AddHook(redis.Hook)
}

func (r *Registry) Redis(pool string, client redisPool) {
	// Callbacks read counters at scrape time, without issuing Redis commands.
	r.MustRegister(prometheus.NewCounterFunc(prometheus.CounterOpts{
		Name: "hmdp_redis_pool_timeouts_total", Help: "Redis connection pool timeouts.", ConstLabels: prometheus.Labels{"pool": pool},
	}, func() float64 { return float64(client.PoolStats().Timeouts) }))
	for _, state := range []string{"total", "idle"} {
		r.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "hmdp_redis_pool_connections", Help: "Current Redis connections by logical pool.", ConstLabels: prometheus.Labels{"pool": pool, "state": state},
		}, func() float64 {
			stats := client.PoolStats()
			if state == "idle" {
				return float64(stats.IdleConns)
			}
			return float64(stats.TotalConns)
		}))
	}
	client.AddHook(redisHook{latency: r.redis.MustCurryWith(prometheus.Labels{"pool": pool})})
}

type redisHook struct{ latency prometheus.ObserverVec }

func (h redisHook) DialHook(next redis.DialHook) redis.DialHook { return next }
func (h redisHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		start := time.Now()
		err := next(ctx, cmd)
		h.observe(start, "command", err)
		return err
	}
}
func (h redisHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, commands []redis.Cmder) error {
		start := time.Now()
		err := next(ctx, commands)
		h.observe(start, "pipeline", err)
		return err
	}
}
func (h redisHook) observe(start time.Time, operation string, err error) {
	outcome := "ok"
	if err != nil && !errors.Is(err, redis.Nil) {
		outcome = "error"
	}
	h.latency.WithLabelValues(operation, outcome).Observe(time.Since(start).Seconds())
}

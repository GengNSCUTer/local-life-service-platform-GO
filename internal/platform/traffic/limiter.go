package traffic

import (
	"context"
	"net"
	"net/http"
	"strconv"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/platform/httpx"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/platform/traffic/quota"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/user"
	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
)

type Limiter struct {
	cache    *redis.Client
	outcomes *prometheus.CounterVec
}

func NewLimiter(cache *redis.Client, reg prometheus.Registerer) Limiter {
	outcomes := prometheus.NewCounterVec(prometheus.CounterOpts{Name: "hmdp_http_rate_limit_total", Help: "Rate limit decisions by policy and outcome."}, []string{"policy", "outcome"})
	reg.MustRegister(outcomes)
	return Limiter{cache: cache, outcomes: outcomes}
}

func (l Limiter) CodeByIP(limit int) gin.HandlerFunc {
	return l.middleware("auth_code_ip", limit, func(c *gin.Context) string {
		ip, _, err := net.SplitHostPort(c.Request.RemoteAddr)
		if err != nil {
			return c.Request.RemoteAddr
		}
		return ip
	})
}

func (l Limiter) SeckillByUser(limit int) gin.HandlerFunc {
	return l.middleware("seckill_user", limit, func(c *gin.Context) string {
		id, _ := user.CurrentID(c.Request.Context())
		return strconv.FormatUint(id, 10)
	})
}

func (l Limiter) middleware(policy string, limit int, identity func(*gin.Context) string) gin.HandlerFunc {
	return func(c *gin.Context) {
		if limit <= 0 {
			c.Next()
			return
		}
		retry, err := l.take(c.Request.Context(), policy, identity(c), limit)
		switch {
		case err != nil:
			c.Abort()
			httpx.Respond(c, http.StatusServiceUnavailable, "request quota temporarily unavailable", nil)
		case retry > 0:
			c.Abort()
			c.Header("Retry-After", strconv.Itoa(retry))
			httpx.Respond(c, http.StatusTooManyRequests, "request quota exceeded", nil)
		default:
			c.Next()
		}
	}
}

func (l Limiter) TakeSeckill(ctx context.Context, id uint64, limit int) (int, error) {
	if limit <= 0 {
		return 0, nil
	}
	return l.take(ctx, "seckill_user", strconv.FormatUint(id, 10), limit)
}

func (l Limiter) take(ctx context.Context, policy, identity string, limit int) (int, error) {
	retry, err := quota.Take(ctx, l.cache, policy, identity, limit)
	outcome := "allowed"
	if err != nil {
		outcome = "error"
	} else if retry > 0 {
		outcome = "rejected"
	}
	l.outcomes.WithLabelValues(policy, outcome).Inc()
	return retry, err
}

package handler

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/gateway/api/internal/svc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/tradepb"
	"github.com/redis/go-redis/v9"
	"github.com/zeromicro/go-zero/rest/router"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type merchantFailureConn struct {
	grpc.ClientConnInterface
	code codes.Code
}

func (c *merchantFailureConn) Invoke(context.Context, string, any, any, ...grpc.CallOption) error {
	return status.Error(c.code, "private details")
}

func TestMerchantDailyReportLimit(t *testing.T) {
	cache := redis.NewClient(&redis.Options{})
	defer cache.Close()
	cache.AddHook(messageSession{})
	conn := &merchantFailureConn{}
	s := &svc.ServiceContext{Cache: cache, CallerToken: "gateway", Trade: tradepb.NewTradeClient(conn)}
	routes := router.NewRouter()
	if err := routes.Handle("GET", "/merchant/shops/:id/daily", GetMerchantDailyReportHandler(s)); err != nil {
		t.Fatal(err)
	}
	if err := routes.Handle("PUT", "/merchant/shops/:id/staff/:uid", GrantMerchantStaffHandler(s)); err != nil {
		t.Fatal(err)
	}
	const daily = "/merchant/shops/1/daily?date=2026-12-30"
	for _, tc := range []struct {
		method, path string
		code         codes.Code
		want         int
	}{
		{"GET", daily, codes.OutOfRange, http.StatusUnprocessableEntity},
		{"GET", daily, codes.Unavailable, http.StatusServiceUnavailable},
		{"PUT", "/merchant/shops/1/staff/7", codes.OutOfRange, http.StatusServiceUnavailable},
	} {
		conn.code = tc.code
		r := httptest.NewRequest(tc.method, tc.path, nil)
		r.Header.Set("Authorization", "Bearer test")
		r.Header.Set("Idempotency-Key", "key")
		w := httptest.NewRecorder()
		routes.ServeHTTP(w, r)
		var body struct {
			Success  *bool
			ErrorMsg string
		}
		if w.Code != tc.want || json.Unmarshal(w.Body.Bytes(), &body) != nil || body.Success == nil || *body.Success ||
			body.ErrorMsg == "" || strings.Contains(w.Body.String(), "private") {
			t.Fatalf("%s %v: got %d %s", tc.path, tc.code, w.Code, w.Body)
		}
		if tc.want == http.StatusUnprocessableEntity && (w.Header().Get("Retry-After") != "" ||
			body.ErrorMsg != "单店历史支付尝试超过 2000 次、分录超过 6000 条或金额超出试点范围，请线下核账。") {
			t.Fatalf("missing non-retryable pilot limit notice: %s", w.Body)
		}
	}
}

package handler

import (
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/gateway/api/internal/svc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/codec"
	pb "github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/tradepb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/growth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/seckill"
	"github.com/redis/go-redis/v9"
	"github.com/zeromicro/go-zero/rest"
	"github.com/zeromicro/go-zero/rest/router"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestGrowthRoutes(t *testing.T) {
	cache := redis.NewClient(&redis.Options{})
	defer cache.Close()
	cache.AddHook(messageSession{})
	conn := &redemptionConn{t: t}
	s := &svc.ServiceContext{Cache: cache, CallerToken: "gateway", Trade: pb.NewTradeClient(conn)}
	var cfg rest.RestConf
	cfg.Name, cfg.Log.Mode, cfg.Log.Encoding = "growth-routes", "console", "plain"
	server, err := rest.NewServer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Stop()
	RegisterHandlers(server, s)
	routes := router.NewRouter()
	for _, route := range server.Routes() {
		if err := routes.Handle(route.Method, route.Path, route.Handler); err != nil {
			t.Fatal(route.Path, err)
		}
	}
	request := func(method, target, body string, authCount, want int, keys ...string) string {
		t.Helper()
		conn.calls = 0
		r := httptest.NewRequest(method, target, strings.NewReader(body))
		r.Header.Set(auth.UserIDMetadata, "999")
		r.Header.Set(auth.CallerTokenMetadata, "forged")
		for range authCount {
			r.Header.Add("Authorization", "Bearer test")
		}
		for _, key := range keys {
			r.Header.Add("Idempotency-Key", key)
		}
		w := httptest.NewRecorder()
		routes.ServeHTTP(w, r)
		var result struct {
			Success  *bool
			ErrorMsg string
			Data     json.RawMessage
		}
		if w.Code != want || w.Header().Get("Cache-Control") != "no-store" || json.Unmarshal(w.Body.Bytes(), &result) != nil ||
			result.Success == nil || *result.Success != (want == 200) || (want != 200 && (result.ErrorMsg == "" || len(result.Data) != 0)) {
			t.Fatalf("%s %s: status %d, want %d with private response", method, target, w.Code, want)
		}
		if (want == 401 || want == 400) && conn.calls != 0 {
			t.Fatal("malformed request reached Trade")
		}
		return string(result.Data)
	}

	const id = "V2-01-ABCDEFGHIJKLMNOPQRSTUVWXYZ"
	const review = "/voucher-order/" + id + "/review"
	const exposure = "/voucher/8/exposure"
	const dashboard = "/merchant/shops/7/dashboard"
	const daily = dashboard + "?date=2028-02-29"
	const body = `{"stars":5,"comment":"奶茶"}`
	stamp := &timestamppb.Timestamp{}
	d := seckill.ShopDashboard{ShopID: 7, Date: "2028-02-29", Cutoff: time.Unix(0, 0).UTC(), Simulated: true,
		ObservedExposure: growth.Metric{Users: 1, Count: 3}, Cohort: growth.Funnel{Claimed: &growth.Metric{}, DenominatorUsers: new(uint64)},
		Differences: []seckill.GrowthDifference{{OrderRef: "0123456789abcdef", Kind: "missing_capture", ExpectedCents: new(int64(150))}},
	}
	raw, err := json.Marshal(d)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		method, path, body, rpc string
		input, output           proto.Message
		data                    string
	}{
		{"POST", review, body, pb.Trade_CreateReview_FullMethodName,
			&pb.CreateReviewRequest{OrderId: id, Stars: 5, Comment: "奶茶", RequestId: "key"}, &pb.Review{OrderId: id, Stars: 5, Comment: "奶茶", CreatedAt: stamp},
			`{"orderId":"` + id + `","stars":5,"comment":"奶茶","createdAt":"1970-01-01T00:00:00Z"}`},
		{"POST", review, `{"stars":1}`, pb.Trade_CreateReview_FullMethodName,
			&pb.CreateReviewRequest{OrderId: id, Stars: 1, RequestId: "key"}, &pb.Review{OrderId: id, Stars: 1, CreatedAt: stamp},
			`{"orderId":"` + id + `","stars":1,"comment":"","createdAt":"1970-01-01T00:00:00Z"}`},
		{"POST", exposure, "", pb.Trade_RecordExposure_FullMethodName,
			&pb.RecordExposureRequest{VoucherId: 8, RequestId: "key"}, &pb.Exposure{VoucherId: 8, OccurredAt: stamp},
			`{"voucherId":8,"occurredAt":"1970-01-01T00:00:00Z"}`},
		{"GET", daily, "", pb.Trade_GetShopDashboard_FullMethodName,
			&pb.MerchantDailyRequest{ShopId: 7, Date: d.Date}, codec.EncodeShopDashboard(d), string(raw)},
	} {
		conn.output = tc.output
		for _, n := range []int{0, 2} {
			request(tc.method, tc.path, tc.body, n, 401, "key")
		}
		if got := request(tc.method, tc.path, tc.body, 1, 200, "key"); got != tc.data || conn.calls != 1 || conn.method != tc.rpc || !proto.Equal(tc.input, conn.input) {
			t.Errorf("incorrect growth contract for %s", tc.path)
		}
	}
	for _, keys := range [][]string{nil, {""}, {"key", "key"}, {","}, {"."}, {".."}, {"x/y"}, {strings.Repeat("a", 129)}} {
		request("POST", review, body, 1, 400, keys...)
		request("POST", exposure, "", 1, 400, keys...)
	}
	for _, bad := range []string{"", body + "{}", strings.Repeat(" ", 4096) + body, `{"stars":0}`, `{"stars":6}`, `{"stars":"1"}`, `{"stars":1.2}`,
		`{"stars":1,"stars":1}`, `{"stars":1,"comment":"","comment":""}`, `{"stars":1,"comment":null}`, `{"Stars":1}`,
		`{"stars":1,"userId":42}`, `{"stars":1,"comment":"\n"}`, `{"stars":1,"comment":"` + strings.Repeat("评", 201) + `"}`} {
		request("POST", review, bad, 1, 400, "key")
	}
	request("POST", "/voucher-order/bad/review", body, 1, 400, "key")
	request("POST", review+"?userId=42", body, 1, 400, "key")
	for _, target := range []string{"/voucher/0/exposure", "/voucher/18446744073709551616/exposure", exposure + "?userId=42", exposure + "?amount=1", exposure + "?source=claimed", exposure + "?occurredAt=1"} {
		request("POST", target, "", 1, 400, "key")
	}
	request("POST", exposure, `{"userId":42,"amountCents":10,"source":"claimed","occurredAt":1}`, 1, 400, "key")
	for _, query := range []string{"", "date=2026-02-29", "date=2028-02-29&date=2028-02-29", "date=2028-02-29&actorId=42", "date=2028-02-29&x=%zz"} {
		request("GET", dashboard+"?"+query, "", 1, 400)
	}
	request("GET", daily, `{"shopId":7}`, 1, 400)
	d.ShopID = 8
	conn.output = codec.EncodeShopDashboard(d)
	request("GET", daily, "", 1, 503)
	fail := &merchantFailureConn{}
	s.Trade = pb.NewTradeClient(fail)
	for code, want := range map[codes.Code]int{codes.PermissionDenied: 403, codes.NotFound: 404, codes.Aborted: 409, codes.Unavailable: 503, codes.Unimplemented: 503} {
		fail.code = code
		request("POST", review, body, 1, want, "key")
		request("POST", exposure, "", 1, want, "key")
		request("GET", daily, "", 1, want)
	}
	fail.code = codes.OutOfRange
	request("GET", daily, "", 1, 422)
}

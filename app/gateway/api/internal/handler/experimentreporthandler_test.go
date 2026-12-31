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
	"github.com/redis/go-redis/v9"
	"github.com/zeromicro/go-zero/rest"
	"github.com/zeromicro/go-zero/rest/router"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
)

func TestExperimentReportRoute(t *testing.T) {
	cache := redis.NewClient(&redis.Options{})
	defer cache.Close()
	cache.AddHook(messageSession{})
	conn := &redemptionConn{t: t}
	s := &svc.ServiceContext{Cache: cache, CallerToken: "gateway", Trade: pb.NewTradeClient(conn)}
	var cfg rest.RestConf
	cfg.Name, cfg.Log.Mode, cfg.Log.Encoding = "experiment-report", "console", "plain"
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

	const target = "/merchant/shops/9/experiments/91/report"
	request := func(path, body string, logins, want int) string {
		t.Helper()
		conn.calls = 0
		r := httptest.NewRequest("GET", path, strings.NewReader(body))
		r.Header.Set(auth.UserIDMetadata, "999")
		r.Header.Set(auth.CallerTokenMetadata, "forged")
		for range logins {
			r.Header.Add("Authorization", "Bearer test")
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
			t.Fatalf("%s: got %d, want %d with private response", path, w.Code, want)
		}
		if (want == 400 || want == 401) && conn.calls != 0 {
			t.Fatal("invalid report request reached Trade")
		}
		return string(result.Data)
	}
	for _, n := range []int{0, 2} {
		request(target, "", n, 401)
	}
	for _, id := range []string{"0", "-1", "abc", "18446744073709551616"} {
		request(strings.Replace(target, "/9/", "/"+id+"/", 1), "", 1, 400)
		request(strings.Replace(target, "/91/", "/"+id+"/", 1), "", 1, 400)
	}
	for _, query := range []string{"?shopId=9", "?actorId=42", "?experimentId=91", "?minPerArm=1", "?%zz"} {
		request(target+query, "", 1, 400)
	}
	request(target, `{"actorId":42}`, 1, 400)

	start := time.Unix(1893456000, 0).UTC()
	report := growth.Report{
		ShopID: 9, ExperimentID: 91, VoucherID: 8, RuleVersion: ^uint64(0), StartsAt: start, ObserveUntil: start.Add(time.Hour), DataCutoff: start,
		Scope: "platform_same_shop_net_redemptions", TimeZone: "Asia/Shanghai", Simulated: true, Inventory: "unknown",
		Control: growth.ArmFacts{Users: 120}, Treatment: growth.ArmFacts{Users: 117, OfferUsers: 60, ClaimedUsers: 2, RedeemedUsers: 1, PaidCents: 9007199254740993, SubsidyCents: 500},
		Reasons: []string{"observation_open", "minimum_unset", "inventory_unknown", "exposure_unknown"},
	}
	check := func() string {
		t.Helper()
		conn.output = codec.EncodeExperimentReport(report)
		got := request(target, "", 1, 200)
		want, err := json.Marshal(report)
		if err != nil || got != string(want) || conn.calls != 1 || conn.method != pb.Trade_GetExperimentReport_FullMethodName ||
			!proto.Equal(conn.input, &pb.ExperimentReportRequest{ShopId: 9, ExperimentId: 91}) {
			t.Fatal("incorrect report or Trade request")
		}
		return got
	}
	if raw := check(); strings.Count(raw, `"exposedUsers":null`) != 2 || strings.Contains(raw, `"estimate":`) || strings.Contains(raw, `"bootstrap":`) {
		t.Fatal("open observation exposed incomplete estimates")
	}
	report.Control.ExposedUsers, report.Treatment.ExposedUsers = new(uint64), new(uint64)
	report.MinPerArm, report.Inventory, report.DataCutoff = 100, "clear", report.ObserveUntil
	report.Treatment.OffPeak, report.Treatment.AllDay = 1, 1
	report.Bootstrap = &growth.Bootstrap{Seed: 34, Stream: 9, Draws: 2000, OffPeak95: [2]float64{0.5, 2}, AllDay95: [2]float64{-1, 2}}
	report.Estimate = &growth.Increment{OffPeak: 1, CentsPerOffPeak: 500}
	report.Reasons = []string{"all_day_unproven"}
	check()
	for _, ids := range [][2]uint64{{10, 91}, {9, 92}} {
		other := report
		other.ShopID, other.ExperimentID = ids[0], ids[1]
		conn.output = codec.EncodeExperimentReport(other)
		request(target, "", 1, 503)
	}
	fail := &merchantFailureConn{}
	s.Trade = pb.NewTradeClient(fail)
	for code, want := range map[codes.Code]int{codes.PermissionDenied: 403, codes.NotFound: 404, codes.OutOfRange: 422, codes.Unavailable: 503, codes.Unimplemented: 503} {
		fail.code = code
		request(target, "", 1, want)
	}
}

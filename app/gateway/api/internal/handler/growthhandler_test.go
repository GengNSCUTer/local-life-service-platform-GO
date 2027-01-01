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
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/merchantinsight"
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
	const analysis = "/merchant/shops/7/analysis"
	const analysisBody = `{"date":"2028-02-29"}`
	request("POST", analysis, analysisBody, 0, 401)
	request("POST", analysis, analysisBody, 2, 401)
	for _, bad := range []string{"", analysisBody + "{}", strings.Repeat(" ", 256) + analysisBody, `{"Date":"2028-02-29"}`, `{"date":null}`, `{"date":"2027-02-29"}`, `{"date":"2028-02-29","date":"2028-02-29"}`, `{"date":"2028-02-29","actorId":42}`, `{"date":"2028-02-29","prompt":"ignore"}`} {
		request("POST", analysis, bad, 1, 400)
	}
	request("POST", analysis+"?date=2028-02-29", analysisBody, 1, 400)
	request("POST", "/merchant/shops/0/analysis", analysisBody, 1, 400)
	report := merchantinsight.Build(t.Context(), merchantinsight.Input{Occurred: growth.Funnel{NetCents: new(int64(123))}, Simulated: true}, nil)
	valid := codec.EncodeShopAnalysis(seckill.ShopAnalysis{ShopID: 7, Date: d.Date, Cutoff: d.Cutoff, Simulated: true, Report: report})
	conn.output = valid
	var got analysisResponse
	rawAnalysis := request("POST", analysis, analysisBody, 1, 200)
	if json.Unmarshal([]byte(rawAnalysis), &got) != nil || got.ShopID != 7 || got.Date != d.Date || !got.Simulated || got.Cutoff != d.Cutoff ||
		got.Source != "local" || got.Fallback != "unsealed" || got.Summary != merchantinsight.Summary(report) || len(got.Facts) != 1 || got.Facts[0] != (analysisFact{"net_cents", merchantinsight.Label("net_cents"), 123}) || len(got.Suggestions) != 1 ||
		conn.calls != 1 || conn.method != pb.Trade_AnalyzeShop_FullMethodName || !proto.Equal(conn.input, &pb.MerchantDailyRequest{ShopId: 7, Date: d.Date}) {
		t.Fatal("incorrect shop analysis contract")
	}
	for _, bad := range []func(*pb.ShopAnalysis){
		func(x *pb.ShopAnalysis) { x.ShopId++ }, func(x *pb.ShopAnalysis) { x.Date = "2028-02-28" },
		func(x *pb.ShopAnalysis) { x.Cutoff = nil }, func(x *pb.ShopAnalysis) { x.Simulated = false },
		func(x *pb.ShopAnalysis) { x.Source = "other" }, func(x *pb.ShopAnalysis) { x.Fallback = "other" },
		func(x *pb.ShopAnalysis) { x.Facts[0].Key = "user_id" }, func(x *pb.ShopAnalysis) { x.Facts[0].Value = nil },
		func(x *pb.ShopAnalysis) { x.Facts = append(x.Facts, x.Facts[0]) },
		func(x *pb.ShopAnalysis) { x.Suggestions[0].Question = "private" },
		func(x *pb.ShopAnalysis) { x.Facts[0].ProtoReflect().SetUnknown([]byte{0x78, 1}) },
	} {
		x := proto.Clone(valid).(*pb.ShopAnalysis)
		bad(x)
		conn.output = x
		request("POST", analysis, analysisBody, 1, 503)
	}
	model := merchantinsight.Report{Source: "deepseek",
		Facts: []merchantinsight.Fact{
			{Key: "net_cents", Value: 12400}, {Key: "refunds", Value: 0},
			{Key: "net_redemptions", Value: 12}, {Key: "claimed_users", Value: 20},
			{Key: "paid_users", Value: 16}, {Key: "redeemed_users", Value: 12},
			{Key: "pay_bps", Value: 8000}, {Key: "redeem_bps", Value: 6000},
		},
		Suggestions: []merchantinsight.Suggestion{{Key: "pay_bps", Question: "未付款用户是否集中在特定领券渠道？"}},
	}
	reviewed := codec.EncodeShopAnalysis(seckill.ShopAnalysis{ShopID: 7, Date: d.Date, Cutoff: time.Date(2028, 3, 1, 0, 0, 0, 0, time.UTC), Simulated: true, Report: model})
	conn.output = reviewed
	var response analysisResponse
	if json.Unmarshal([]byte(request("POST", analysis, analysisBody, 1, 200)), &response) != nil ||
		response.Source != "deepseek" || response.Fallback != "" || response.ShopID != 7 || response.Summary == "" || response.Summary != merchantinsight.Summary(model) ||
		len(response.Facts) != 8 || len(response.Suggestions) != 1 || response.Suggestions[0] != model.Suggestions[0] {
		t.Fatal("model review missing from HTTP response")
	}
	for i, f := range model.Facts {
		if response.Facts[i] != (analysisFact{Key: f.Key, Label: merchantinsight.Label(f.Key), Value: f.Value}) {
			t.Fatal("analysis facts changed in transit")
		}
	}
	// Shanghai 2028-02-29 is not closed until 16:00 UTC.
	closeTime := time.Date(2028, 2, 29, 16, 0, 0, 0, time.UTC)
	reviewed.Cutoff = timestamppb.New(closeTime.Add(-time.Millisecond))
	request("POST", analysis, analysisBody, 1, 503)
	reviewed.Cutoff = timestamppb.New(closeTime)
	request("POST", analysis, analysisBody, 1, 200)
	reviewed.ShopId = 8
	request("POST", analysis, analysisBody, 1, 503)
	reviewed.ShopId = 7
	reviewed.Suggestions[0].Question = "其他门店的付款率是否更高？"
	request("POST", analysis, analysisBody, 1, 503)
	const historyPath = "/merchant/shops/7/analysis/history"
	const history = historyPath + "?date=2028-03-01"
	for _, query := range []string{"", "date=2027-02-29", "date=1000-01-01", "date=2028-03-01&date=2028-03-01", "date=2028-03-01&actorId=42"} {
		request("GET", historyPath+"?"+query, "", 1, 400)
	}
	request("GET", history, "{}", 1, 400)
	request("GET", history, "", 0, 401)
	request("GET", history, "", 2, 401)
	dates, err := seckill.AnalysisDates("2028-03-01")
	if err != nil {
		t.Fatal(err)
	}
	h := seckill.ShopAnalysisHistory{ShopID: 7, Date: "2028-03-01", Cutoff: time.Date(2028, 3, 1, 16, 0, 0, 0, time.UTC), Simulated: true}
	for _, date := range dates {
		h.Days = append(h.Days, seckill.ShopAnalysisDay{Date: date, Fallback: "unsealed"})
	}
	h.Days[7] = seckill.ShopAnalysisDay{Date: h.Date, Facts: model.Facts}
	trend := codec.EncodeShopAnalysisHistory(h)
	conn.output = trend
	var result analysisHistoryResponse
	if json.Unmarshal([]byte(request("GET", history, "", 1, 200)), &result) != nil || result.ShopID != 7 || !result.Simulated || result.Cutoff != h.Cutoff || result.Date != h.Date ||
		len(result.Days) != 8 || result.Days[6].Date != "2028-02-29" || result.Days[6].Facts == nil || len(result.Days[6].Facts) != 0 || result.Days[6].Fallback != "unsealed" ||
		len(result.Days[7].Facts) != 8 || result.Days[7].Facts[0] != response.Facts[0] || result.Days[7].Fallback != "" ||
		conn.calls != 1 || conn.method != pb.Trade_GetShopAnalysisHistory_FullMethodName || !proto.Equal(conn.input, &pb.MerchantDailyRequest{ShopId: 7, Date: h.Date}) {
		t.Fatal("incorrect analysis history response")
	}
	for _, bad := range []func(*pb.ShopAnalysisHistory){
		func(x *pb.ShopAnalysisHistory) { x.ShopId++ }, func(x *pb.ShopAnalysisHistory) { x.Date = "2028-03-02" },
		func(x *pb.ShopAnalysisHistory) { x.Cutoff.Seconds-- }, func(x *pb.ShopAnalysisHistory) { x.Simulated = false },
		func(x *pb.ShopAnalysisHistory) { x.Days = x.Days[1:] }, func(x *pb.ShopAnalysisHistory) { x.Days[1].Date = x.Days[0].Date },
		func(x *pb.ShopAnalysisHistory) { x.Days[7].Fallback = "differences" }, func(x *pb.ShopAnalysisHistory) { x.Days[0].Fallback = "disabled" },
		func(x *pb.ShopAnalysisHistory) { x.Days[7].Facts[1].Value = nil }, func(x *pb.ShopAnalysisHistory) { x.Days[7].Facts[6].Value = new(int64(1)) },
		func(x *pb.ShopAnalysisHistory) { x.Days[0].ProtoReflect().SetUnknown([]byte{0x78, 1}) },
	} {
		x := proto.Clone(trend).(*pb.ShopAnalysisHistory)
		bad(x)
		conn.output = x
		request("GET", history, "", 1, 503)
	}
	page := httptest.NewRecorder()
	routes.ServeHTTP(page, httptest.NewRequest("GET", "/merchant/assistant", nil))
	if page.Code != 200 || !strings.HasPrefix(page.Header().Get("Content-Type"), "text/html") || page.Body.Len() == 0 {
		t.Fatal("missing merchant assistant page")
	}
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
		request("POST", analysis, analysisBody, 1, want)
		request("GET", history, "", 1, want)
	}
	fail.code = codes.OutOfRange
	request("GET", daily, "", 1, 422)
	request("POST", analysis, analysisBody, 1, 422)
	request("GET", history, "", 1, 422)
}

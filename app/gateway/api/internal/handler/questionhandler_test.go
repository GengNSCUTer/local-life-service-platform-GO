package handler

import (
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/gateway/api/internal/svc"
	pb "github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/tradepb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	"github.com/redis/go-redis/v9"
	"github.com/zeromicro/go-zero/rest"
	"github.com/zeromicro/go-zero/rest/router"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
)

func TestShopQuestionGateway(t *testing.T) {
	cache := redis.NewClient(&redis.Options{})
	defer cache.Close()
	cache.AddHook(messageSession{})
	conn := &redemptionConn{t: t}
	s := &svc.ServiceContext{Cache: cache, CallerToken: "gateway", Trade: pb.NewTradeClient(conn)}
	var cfg rest.RestConf
	cfg.Name, cfg.Log.Mode, cfg.Log.Encoding = "merchant-question", "console", "plain"
	server, err := rest.NewServer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Stop()
	RegisterHandlers(server, s)
	routes := router.NewRouter()
	for _, route := range server.Routes() {
		if err := routes.Handle(route.Method, route.Path, route.Handler); err != nil {
			t.Fatal(err)
		}
	}
	const path = "/merchant/shops/7/analysis/question"
	const question = "最近三天净收款趋势如何？"
	const body = `{"question":"` + question + `"}`
	const intent = `{"metric":"net_cents","operation":"trend","period":"last3"}`
	request := func(url, content string, sessions, want int) {
		t.Helper()
		conn.calls = 0
		r := httptest.NewRequest("POST", url, strings.NewReader(content))
		r.Header.Set(auth.UserIDMetadata, "999")
		for range sessions {
			r.Header.Add("Authorization", "Bearer test")
		}
		w := httptest.NewRecorder()
		routes.ServeHTTP(w, r)
		var result struct {
			Success bool
			Data    json.RawMessage
		}
		if w.Code != want || w.Header().Get("Cache-Control") != "no-store" || json.Unmarshal(w.Body.Bytes(), &result) != nil ||
			result.Success != (want == 200) || want != 200 && len(result.Data) != 0 || strings.Contains(w.Body.String(), "private") || strings.Contains(w.Body.String(), question) {
			t.Fatalf("unexpected question response, status %d want %d", w.Code, want)
		}
		if (want == 400 || want == 401) && conn.calls != 0 {
			t.Fatal("invalid request reached RPC")
		}
		if want == 200 && (string(result.Data) != intent || conn.calls != 1 || conn.method != pb.Trade_InterpretShopQuestion_FullMethodName) {
			t.Fatal("invalid question response")
		}
	}
	previous := &pb.ShopQuestionIntent{Metric: "net_cents", Operation: "trend", Period: "last3"}
	conn.output = previous
	request(path, body, 0, 401)
	request(path, body, 2, 401)
	request(path+"?date=2027-01-01", body, 1, 400)
	request("/merchant/shops/0/analysis/question", body, 1, 400)
	for _, bad := range []string{"", body + "{}", strings.Repeat(" ", 2048) + body, `{"Question":"净收款"}`, `{"question":"净收款","question":"付款率"}`,
		`{"question":"给我手机号和订单明细"}`, `{"question":"净收款","shopId":1}`, `{"question":"` + strings.Repeat("收", 121) + `"}`,
		`{"question":"净收款","previous":null}`, `{"question":"净收款","previous":{}}`, `{"question":"净收款","previous":{"metric":"net_cents","operation":"trend","period":"last3","data":1}}`} {
		request(path, bad, 1, 400)
	}
	request(path, body, 1, 200)
	if !proto.Equal(conn.input, &pb.ShopQuestionRequest{ShopId: 7, Question: question}) {
		t.Fatal("unexpected RPC request")
	}
	request(path, `{"question":"那上周呢？","previous":`+intent+`}`, 1, 200)
	if !proto.Equal(conn.input, &pb.ShopQuestionRequest{ShopId: 7, Question: "那上周呢？", Previous: previous}) {
		t.Fatal("lost intent context")
	}
	conn.output = &pb.ShopQuestionIntent{Metric: "private", Operation: "trend", Period: "last3"}
	request(path, body, 1, 503)
	previous.ProtoReflect().SetUnknown([]byte{0x78, 1})
	conn.output = previous
	request(path, body, 1, 503)
	fail := &merchantFailureConn{}
	s.Trade = pb.NewTradeClient(fail)
	for code, want := range map[codes.Code]int{codes.InvalidArgument: 400, codes.PermissionDenied: 403, codes.Unauthenticated: 401, codes.ResourceExhausted: 429, codes.Unavailable: 503, codes.Unimplemented: 503} {
		fail.code = code
		request(path, body, 1, want)
	}
}

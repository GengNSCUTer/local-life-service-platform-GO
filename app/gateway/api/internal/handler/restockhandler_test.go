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
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/seckill"
	"github.com/redis/go-redis/v9"
	"github.com/zeromicro/go-zero/rest"
	"github.com/zeromicro/go-zero/rest/router"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
)

func TestRestockRoutes(t *testing.T) {
	cache := redis.NewClient(&redis.Options{})
	defer cache.Close()
	cache.AddHook(messageSession{})
	// The connection checks that only the session user and trusted token reach Trade.
	conn := &redemptionConn{t: t}
	s := &svc.ServiceContext{Cache: cache, CallerToken: "gateway", Trade: pb.NewTradeClient(conn)}
	var cfg rest.RestConf
	cfg.Name, cfg.Log.Mode, cfg.Log.Encoding = "restock-routes", "console", "plain"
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
	request := func(method, target, body string, login bool, want int) string {
		t.Helper()
		conn.calls = 0
		r := httptest.NewRequest(method, target, strings.NewReader(body))
		r.Header.Set(auth.UserIDMetadata, "17")
		r.Header.Set(auth.CallerTokenMetadata, "forged")
		if login {
			r.Header.Set("Authorization", "Bearer test")
		}
		w := httptest.NewRecorder()
		routes.ServeHTTP(w, r)
		var out struct {
			Success  *bool
			ErrorMsg string
			Data     json.RawMessage
		}
		if w.Code != want || json.Unmarshal(w.Body.Bytes(), &out) != nil || out.Success == nil || *out.Success != (want == 200) ||
			(want != 200 && out.ErrorMsg == "") || w.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("%s %s: %d %s %v", method, target, w.Code, w.Body, w.Header())
		}
		if (want == 401 || want == 400) && conn.calls != 0 {
			t.Fatal("unexpected Trade call", conn.method)
		}
		return string(out.Data)
	}

	sub := &pb.RestockSubscription{VoucherId: 8, Active: true, Version: 2}
	const subscribed = `{"voucherId":8,"active":true,"version":2}`
	sent := time.Unix(1, 0).UTC()
	clicked := sent.Add(time.Second)
	alert := seckill.RestockAlert{ID: 12, VoucherID: 8, SentAt: sent}
	unread := codec.EncodeRestockAlert(alert)
	alert.ClickedAt, alert.SoldOutAtClick = &clicked, new(bool)
	for _, tc := range []struct {
		method, target, rpc string
		in, out             proto.Message
		data                string
	}{
		{"PUT", "/voucher/8/restock", pb.Trade_SubscribeRestock_FullMethodName, &pb.VoucherID{Id: 8}, sub, subscribed},
		{"GET", "/voucher/8/restock", pb.Trade_GetRestockSubscription_FullMethodName, &pb.VoucherID{Id: 8}, sub, subscribed},
		{
			"DELETE", "/voucher/8/restock", pb.Trade_UnsubscribeRestock_FullMethodName,
			&pb.VoucherID{Id: 8}, &pb.RestockSubscription{VoucherId: 8, Version: 2},
			`{"voucherId":8,"active":false,"version":2}`,
		},
		{
			"GET", "/restock-alerts", pb.Trade_ListRestockAlerts_FullMethodName,
			&pb.RestockAlertListRequest{}, &pb.RestockAlertPage{Alerts: []*pb.RestockAlert{unread}, NextBeforeId: 12},
			`{"alerts":[{"id":12,"voucherId":8,"sentAt":"1970-01-01T00:00:01Z"}],"nextBeforeId":12}`,
		},
		{
			"GET", "/restock-alerts?beforeId=18446744073709551615", pb.Trade_ListRestockAlerts_FullMethodName,
			&pb.RestockAlertListRequest{BeforeId: ^uint64(0)}, &pb.RestockAlertPage{},
			`{"alerts":[],"nextBeforeId":0}`,
		},
		{
			"POST", "/restock-alerts/12/click", pb.Trade_ClickRestockAlert_FullMethodName,
			&pb.RestockAlertID{Id: 12}, codec.EncodeRestockAlert(alert),
			`{"id":12,"voucherId":8,"sentAt":"1970-01-01T00:00:01Z","clickedAt":"1970-01-01T00:00:02Z","soldOutAtClick":false}`,
		},
	} {
		conn.output = tc.out
		request(tc.method, tc.target, "", false, 401)
		request(tc.method, tc.target, `{"userId":17,"soldOutAtClick":true}`, true, 400)
		got := request(tc.method, tc.target, "", true, 200)
		if got != tc.data || conn.calls != 1 || conn.method != tc.rpc || !proto.Equal(conn.input, tc.in) {
			t.Errorf("%s: %s %v => %s", tc.target, conn.method, conn.input, got)
		}
	}
	for _, target := range []string{"/voucher/0/restock", "/voucher/-1/restock", "/voucher/8/restock?userId=17", "/voucher/18446744073709551616/restock"} {
		request("PUT", target, "", true, 400)
	}
	for _, query := range []string{"userId=17", "beforeId=", "beforeId=-1", "beforeId=1&beforeId=2", "beforeId=2&userId=17", "beforeId=18446744073709551616", "beforeId=1&x=%zz"} {
		request("GET", "/restock-alerts?"+query, "", true, 400)
	}
	request("POST", "/restock-alerts/0/click", "", true, 400)
	request("POST", "/restock-alerts/12/click?soldOutAtClick=true", "", true, 400)
	fail := &merchantFailureConn{}
	s.Trade = pb.NewTradeClient(fail)
	for code, want := range map[codes.Code]int{codes.InvalidArgument: 400, codes.NotFound: 404, codes.Aborted: 409, codes.FailedPrecondition: 410, codes.Unavailable: 503, codes.Unimplemented: 503} {
		fail.code = code
		request("POST", "/restock-alerts/12/click", "", true, want)
	}
	// The static public route must still match alongside /voucher/:id/restock.
	fail.code = codes.Unavailable
	w := httptest.NewRecorder()
	routes.ServeHTTP(w, httptest.NewRequest("GET", "/voucher/list/8", nil))
	if w.Code != 503 || strings.Contains(w.Body.String(), "private details") {
		t.Fatalf("public voucher list route no longer forwarded to Trade: %d %s", w.Code, w.Body)
	}
}

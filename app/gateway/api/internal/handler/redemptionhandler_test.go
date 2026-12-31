package handler

import (
	"context"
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
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type redemptionConn struct {
	grpc.ClientConnInterface
	t             *testing.T
	method        string
	input, output proto.Message
	oldTrade      bool
	calls         int
}

func (c *redemptionConn) Invoke(ctx context.Context, method string, in, out any, _ ...grpc.CallOption) error {
	c.t.Helper()
	md, _ := metadata.FromOutgoingContext(ctx)
	if ids := md.Get(auth.UserIDMetadata); len(ids) != 1 || ids[0] != "42" || len(md.Get("authorization")) != 0 {
		c.t.Fatal("expected session identity only")
	}
	if tokens := md.Get(auth.CallerTokenMetadata); len(tokens) != 1 || tokens[0] != "gateway" {
		c.t.Fatal("expected gateway caller")
	}
	c.method, c.input = method, in.(proto.Message)
	c.calls++
	if c.oldTrade && (method == pb.Trade_CreateRedemptionVoucher_FullMethodName ||
		method == pb.Trade_ClaimOffer_FullMethodName || method == pb.Trade_SubmitWithOffer_FullMethodName) {
		return status.Error(codes.Unimplemented, "unknown method")
	}
	proto.Merge(out.(proto.Message), c.output)
	return nil
}

func TestRedemptionRoutes(t *testing.T) {
	cache := redis.NewClient(&redis.Options{})
	defer cache.Close()
	cache.AddHook(messageSession{})
	conn := &redemptionConn{t: t}
	var cfg rest.RestConf
	cfg.Name, cfg.Log.Mode, cfg.Log.Encoding = "redemption-routes", "console", "plain"
	server, err := rest.NewServer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Stop()
	RegisterHandlers(server, &svc.ServiceContext{Cache: cache, CallerToken: "gateway", Trade: pb.NewTradeClient(conn)})
	routes := router.NewRouter()
	for _, route := range server.Routes() {
		if err := routes.Handle(route.Method, route.Path, route.Handler); err != nil {
			t.Fatal(err)
		}
	}
	request := func(method, path, body string, login bool, want int, keys ...string) string {
		t.Helper()
		conn.method, conn.input = "", nil
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		r.Header.Set(auth.UserIDMetadata, "123")
		r.Header.Set(auth.CallerTokenMetadata, "external")
		if login {
			r.Header.Set("Authorization", "Bearer test")
		}
		for _, key := range keys {
			r.Header.Add("Idempotency-Key", key)
		}
		w := httptest.NewRecorder()
		routes.ServeHTTP(w, r)
		var result struct {
			Success  bool
			Data     json.RawMessage
			ErrorMsg string
		}
		if w.Code != want || json.Unmarshal(w.Body.Bytes(), &result) != nil || result.Success != (want == 200) {
			t.Fatalf("%s got %d, want %d", path, w.Code, want)
		}
		if want != 200 && (conn.method != "" || result.ErrorMsg == "") {
			t.Fatalf("unexpected call or missing error for %s", path)
		}
		if (strings.HasPrefix(path, "/merchant/shops/") || (want == 200 && strings.HasSuffix(path, "/code"))) && w.Header().Get("Cache-Control") != "no-store" {
			t.Fatal("cacheable merchant or voucher response")
		}
		return string(result.Data)
	}
	stamp := &timestamppb.Timestamp{}
	receipt := &pb.RedemptionReceipt{Id: 9, ShopId: 1, VoucherId: 2, RequestId: "key", RedeemedAt: stamp}
	const receiptJSON = `{"id":9,"shopId":1,"voucherId":2,"requestId":"key","redeemedAt":"1970-01-01T00:00:00Z"}`
	const body = `{"shopId":1,"code":"sample"}`
	const staffPath = "/merchant/shops/1/staff/18446744073709551615"
	const dailyPath = "/merchant/shops/1/daily"
	staff := &pb.MerchantStaffRequest{ShopId: 1, UserId: ^uint64(0), RequestId: "key"}
	for _, tc := range []struct {
		method, path, body, rpc string
		input, output           proto.Message
		want                    string
	}{
		{"POST", "/voucher-order/order/code", "", pb.Trade_IssueVoucherCode_FullMethodName,
			&pb.OrderID{Id: "order"}, &pb.VoucherCode{Code: "sample", ExpiresAt: stamp},
			`{"code":"sample","expiresAt":"1970-01-01T00:00:00Z"}`},
		{"POST", "/merchant/verify", body, pb.Trade_VerifyVoucher_FullMethodName,
			&pb.VerifyVoucherRequest{ShopId: 1, Code: "sample"}, &pb.VoucherVerification{ShopId: 1, VoucherId: 2, ValidFrom: stamp, ValidUntil: stamp},
			`{"shopId":1,"voucherId":2,"validFrom":"1970-01-01T00:00:00Z","validUntil":"1970-01-01T00:00:00Z"}`},
		{"POST", "/merchant/redeem", body, pb.Trade_RedeemVoucher_FullMethodName,
			&pb.RedeemVoucherRequest{ShopId: 1, Code: "sample", RequestId: "key"}, receipt, receiptJSON},
		{"GET", "/merchant/receipts/key", "", pb.Trade_GetRedemptionReceipt_FullMethodName,
			&pb.RedemptionReceiptRequest{RequestId: "key"}, receipt, receiptJSON},
		{"PUT", staffPath, "", pb.Trade_GrantMerchantStaff_FullMethodName,
			staff, &pb.StaffAuthorization{ShopId: 1, UserId: ^uint64(0), RequestId: "key", Active: true, Version: 1, Result: "changed"},
			`{"shopId":1,"userId":18446744073709551615,"requestId":"key","active":true,"version":1,"result":"changed"}`},
		{"DELETE", staffPath, "", pb.Trade_RevokeMerchantStaff_FullMethodName,
			staff, &pb.StaffAuthorization{ShopId: 1, UserId: ^uint64(0), RequestId: "key", Version: 2, Result: "changed"},
			`{"shopId":1,"userId":18446744073709551615,"requestId":"key","active":false,"version":2,"result":"changed"}`},
		{"GET", dailyPath + "?date=2028-02-29", "", pb.Trade_GetMerchantDailyReport_FullMethodName,
			&pb.MerchantDailyRequest{ShopId: 1, Date: "2028-02-29"}, &pb.DailyReport{ShopId: 1, Date: "2028-02-29", JournalStatus: "unavailable"},
			`{"shopId":1,"date":"2028-02-29","complete":false,"journalStatus":"unavailable","captured":null,"refunded":null,"netCents":null,"redeemed":{"count":0,"amountCents":0},"paidUnused":{"count":0,"amountCents":0},"refundPending":{"count":0,"amountCents":0},"entries":[],"differences":[]}`},
	} {
		conn.output = tc.output
		request(tc.method, tc.path, tc.body, false, 401, "key")
		if got := request(tc.method, tc.path, tc.body, true, 200, "key"); got != tc.want || conn.method != tc.rpc || !proto.Equal(tc.input, conn.input) {
			t.Errorf("unexpected contract for %s", tc.path)
		}
	}
	for _, keys := range [][]string{nil, {""}, {"a", "b"}, {"x,y"}, {"."}, {".."}, {"x/y"}, {strings.Repeat("a", 129)}} {
		request("PUT", staffPath, "", true, 400, keys...)
	}
	for _, path := range []string{"/merchant/shops/0/staff/1", "/merchant/shops/1/staff/0", "/merchant/shops/1/staff/18446744073709551616", staffPath + "?actorId=123"} {
		request("DELETE", path, "", true, 400, "key")
	}
	request("PUT", staffPath, `{"actorId":123}`, true, 400, "key")
	for _, query := range []string{"", "date=", "date=2026-02-29", "date=2026-2-01", "date=2026-01-01&date=2026-01-01", "date=2026-01-01&actorId=123", "date=2026-01-01&x=%FF%"} {
		request("GET", dailyPath+"?"+query, "", true, 400)
	}
	request("GET", "/merchant/shops/0/daily?date=2026-01-01", "", true, 400)
	request("GET", dailyPath+"?date=2026-01-01", `{"actorId":123}`, true, 400)
	request("POST", "/merchant/redeem", body, true, 400)
	request("POST", "/merchant/redeem", body, true, 400, "key", "other")
	for _, invalid := range []string{`{"shopId":1,"code":"sample","userId":9}`, `{"shopId":"1","code":"sample"}`, `{"shopId":1,"code":1}`, body + "{}"} {
		request("POST", "/merchant/verify", invalid, true, 400)
	}
}

func TestRedemptionHTTPStatus(t *testing.T) {
	for code, want := range map[codes.Code]int{
		codes.InvalidArgument: 400, codes.Unauthenticated: 401, codes.PermissionDenied: 403,
		codes.NotFound: 404, codes.Aborted: 409, codes.FailedPrecondition: 410, codes.Unavailable: 503,
	} {
		if tradeRPCError(status.Error(code, "error")).code != want {
			t.Errorf("unexpected HTTP status for %v", code)
		}
	}
}

func TestRedemptionCreateWithMixedTradeVersions(t *testing.T) {
	cache := redis.NewClient(&redis.Options{})
	defer cache.Close()
	cache.AddHook(messageSession{})
	conn := &redemptionConn{t: t, output: &pb.VoucherID{Id: 17}}
	s := &svc.ServiceContext{Cache: cache, VoucherAdminID: 42, CallerToken: "gateway", Trade: pb.NewTradeClient(conn)}
	const pilot = `{"shopId":7,"redemption":{"from":"2027-01-01T00:00:00Z","until":"2027-01-02T00:00:00Z"}}`
	for _, tc := range []struct {
		oldTrade     bool
		body, method string
		want         int
	}{
		{false, pilot, pb.Trade_CreateRedemptionVoucher_FullMethodName, 200},
		{true, pilot, pb.Trade_CreateRedemptionVoucher_FullMethodName, 503},
		{true, `{"shopId":7}`, pb.Trade_CreateVoucher_FullMethodName, 200},
		{false, `{"shopId":7}`, pb.Trade_CreateVoucher_FullMethodName, 200},
	} {
		conn.oldTrade, conn.calls = tc.oldTrade, 0
		req := httptest.NewRequest("POST", "/voucher/seckill", strings.NewReader(tc.body))
		req.Header.Set("Authorization", "Bearer test")
		req.Header.Set("Idempotency-Key", "create")
		w := httptest.NewRecorder()
		CreateSeckillVoucherHandler(s)(w, req)
		if w.Code != tc.want || conn.calls != 1 || conn.method != tc.method {
			t.Fatalf("oldTrade=%t: got status %d after %d calls to %s", tc.oldTrade, w.Code, conn.calls, conn.method)
		}
		in := conn.input.(*pb.CreateVoucherRequest)
		if in.IdempotencyKey != "create" || !in.Seckill || in.ShopId != 7 || (in.Redemption != nil) != (tc.body == pilot) {
			t.Fatal("incorrect voucher creation request")
		}
	}
}

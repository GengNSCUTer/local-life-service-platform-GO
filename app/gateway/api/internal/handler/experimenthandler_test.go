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
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestExperimentRoutes(t *testing.T) {
	cache := redis.NewClient(&redis.Options{})
	defer cache.Close()
	cache.AddHook(messageSession{})
	conn := &redemptionConn{t: t}
	s := &svc.ServiceContext{Cache: cache, CallerToken: "gateway", Trade: pb.NewTradeClient(conn)}
	var cfg rest.RestConf
	cfg.Name, cfg.Log.Mode, cfg.Log.Encoding = "experiment-routes", "console", "plain"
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

	const offer = "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
	const claim, buy = "/experiments/12/claim", "/voucher-order/seckill/8"
	const claimBody = `{"voucherId":8,"ruleVersion":18446744073709551615}`
	const buyBody = `{"offerId":"ABCDEFGHIJKLMNOPQRSTUVWXYZ","ruleVersion":18446744073709551615}`
	chunked := false
	request := func(target, body string, logins, want int, method string) string {
		t.Helper()
		conn.calls, conn.method, conn.input = 0, "", nil
		r := httptest.NewRequest("POST", target, strings.NewReader(body))
		if chunked {
			r.ContentLength = -1
			r.TransferEncoding = []string{"chunked"}
		}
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
			result.Success == nil || *result.Success != (want < 400) ||
			(want >= 400 && (result.ErrorMsg == "" || len(result.Data) != 0 || strings.Contains(w.Body.String(), offer))) {
			t.Fatalf("%s: got %d, want %d and private response", target, w.Code, want)
		}
		if conn.method != method || conn.calls > 1 {
			t.Fatalf("%s: got %d calls to %s, expected %s", target, conn.calls, conn.method, method)
		}
		return string(result.Data)
	}
	for path, body := range map[string]string{claim: claimBody, buy: buyBody} {
		for _, n := range []int{0, 2} {
			request(path, body, n, 401, "")
		}
		for _, query := range []string{"?userId=42", "?offerId=fake", "?ruleVersion=1", "?discountCents=500"} {
			request(path+query, body, 1, 400, "")
		}
		for _, bad := range []string{`{}`, `null`, `[]`, " ", body + "{}", strings.Repeat(" ", 4096) + body,
			strings.Replace(body, "18446744073709551615", "18446744073709551616", 1),
			strings.Replace(body, "18446744073709551615", `"1"`, 1),
			strings.Replace(body, "18446744073709551615", "1.5", 1),
			strings.Replace(body, "ruleVersion", "RuleVersion", 1),
			strings.Replace(body, "18446744073709551615", "0", 1),
			strings.Replace(body, "18446744073709551615", "null", 1),
		} {
			request(path, bad, 1, 400, "")
		}
		for _, extra := range []string{"userId", "experimentId", "discountCents", "originalCents", "payableCents", "ruleVersion"} {
			request(path, body[:len(body)-1]+`,"`+extra+`":1}`, 1, 400, "")
		}
	}
	for _, bad := range []string{"", `{"voucherId":8}`, `{"ruleVersion":1}`, `{"voucherId":0,"ruleVersion":1}`,
		`{"voucherId":8,"voucherId":8,"ruleVersion":1}`, `{"voucherId":8,"ruleVersion":1,"offerId":"other"}`} {
		request(claim, bad, 1, 400, "")
	}
	for _, bad := range []string{`{"ruleVersion":1}`, `{"offerId":"ABCDEFGHIJKLMNOPQRSTUVWXYZ"}`,
		`{"offerId":"ABCDEFGHIJKLMNOPQRSTUVWXYZ","offerId":"ABCDEFGHIJKLMNOPQRSTUVWXYZ","ruleVersion":1}`,
		strings.Replace(buyBody, offer, strings.ToLower(offer), 1), strings.Replace(buyBody, offer, offer[:25], 1),
		strings.Replace(buyBody, offer, "0"+offer[1:], 1), buyBody[:len(buyBody)-1] + `,"voucherId":8}`} {
		request(buy, bad, 1, 400, "")
	}
	request("/experiments/0/claim", claimBody, 1, 400, "")
	request("/voucher-order/seckill/0", buyBody, 1, 400, "")

	const version = ^uint64(0)
	row := &pb.Offer{OfferId: offer, ExperimentId: 12, VoucherId: 8, RuleVersion: version, OriginalCents: 9007199254741993, DiscountCents: 500, PayableCents: 9007199254741493, ExpiresAt: &timestamppb.Timestamp{Seconds: 1893456000}}
	conn.output = row
	got := request(claim, claimBody, 1, 200, pb.Trade_ClaimOffer_FullMethodName)
	if !proto.Equal(conn.input, &pb.ClaimOfferRequest{ExperimentId: 12, VoucherId: 8, RuleVersion: version}) ||
		got != `{"offerId":"ABCDEFGHIJKLMNOPQRSTUVWXYZ","experimentId":12,"voucherId":8,"ruleVersion":18446744073709551615,"originalCents":9007199254741993,"discountCents":500,"payableCents":9007199254741493,"expiresAt":"2030-01-01T00:00:00Z"}` {
		t.Fatal("incorrect claim request or loss of precision in response")
	}
	for _, change := range []func(*pb.Offer){
		func(o *pb.Offer) { o.ExperimentId++ }, func(o *pb.Offer) { o.VoucherId++ }, func(o *pb.Offer) { o.RuleVersion-- },
		func(o *pb.Offer) { o.OfferId = "x" }, func(o *pb.Offer) { o.ExpiresAt = nil }, func(o *pb.Offer) { o.PayableCents++ },
		func(o *pb.Offer) { o.OriginalCents = 500; o.PayableCents = 0 }, func(o *pb.Offer) { o.DiscountCents--; o.PayableCents++ },
	} {
		bad := proto.Clone(row).(*pb.Offer)
		change(bad)
		conn.output = bad
		request(claim, claimBody, 1, 503, pb.Trade_ClaimOffer_FullMethodName)
	}

	conn.output = &pb.Submission{Outcome: "accepted", OrderId: "ZYXWVUTSRQPONMLKJIHGFEDCBA"}
	for _, tc := range []struct {
		body, method string
		in           proto.Message
	}{
		{"", pb.Trade_Submit_FullMethodName, &pb.SubmitRequest{VoucherId: "8"}},
		{buyBody, pb.Trade_SubmitWithOffer_FullMethodName, &pb.SubmitWithOfferRequest{VoucherId: 8, OfferId: offer, RuleVersion: version}},
	} {
		if got := request(buy, tc.body, 1, 202, tc.method); got != `{"orderId":"ZYXWVUTSRQPONMLKJIHGFEDCBA"}` || !proto.Equal(conn.input, tc.in) {
			t.Fatal("incorrect purchase request or order response")
		}
	}
	chunked = true
	request(buy, "", 1, 202, pb.Trade_Submit_FullMethodName)
	request(buy, buyBody, 1, 202, pb.Trade_SubmitWithOffer_FullMethodName)
	request(buy, buyBody[:len(buyBody)-1], 1, 400, "")
	chunked = false
	for outcome, want := range map[string]int{"offer_invalid": 400, "offer_conflict": 409, "experiment_disabled": 503} {
		conn.output = &pb.Submission{Outcome: outcome}
		request(buy, buyBody, 1, want, pb.Trade_SubmitWithOffer_FullMethodName)
	}
	conn.oldTrade = true
	request(claim, claimBody, 1, 503, pb.Trade_ClaimOffer_FullMethodName)
	request(buy, buyBody, 1, 503, pb.Trade_SubmitWithOffer_FullMethodName)
}

package handler

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/gateway/api/internal/svc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/shop/rpc/shop"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/shop/rpc/shoppb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/trade"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/tradepb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const nearbyPath = "/nearby-vouchers?typeId=1&x=120.25&y=-30&useFrom=2099-03-01T07:00:00.123%2B08:00&useUntil=2099-03-01T00:00:00Z"

type nearbyShopClient struct {
	shop.Shop
	t    *testing.T
	code codes.Code
}

func (s nearbyShopClient) NearbyCandidates(ctx context.Context, in *shoppb.NearbyCandidatesRequest, _ ...grpc.CallOption) (*shoppb.NearbyCandidatesResponse, error) {
	md, _ := metadata.FromOutgoingContext(ctx)
	if md.Get(auth.CallerTokenMetadata)[0] != "caller" || len(md.Get(auth.UserIDMetadata)) != 0 {
		s.t.Fatal("unexpected caller")
	}
	if in.UseFrom != "2099-02-28T23:00:00.123Z" || in.UseUntil != "2099-03-01T00:00:00Z" || in.TypeId != 1 ||
		in.X != 120.25 || in.Y != -30 || in.GetMinPrice() != 20 || in.MaxPrice != nil || in.Cursor != "opaque" {
		s.t.Fatal("wrong candidate query")
	}
	if s.code != codes.OK {
		return nil, status.Error(s.code, "secret")
	}
	return &shoppb.NearbyCandidatesResponse{Items: []*shoppb.NearbyCandidate{{Shop: &shoppb.Record{Id: 2, Name: "cafe", TypeId: 1, AvgPrice: in.MinPrice}, Distance: 3000}}}, nil
}

type nearbyTradeClient struct {
	trade.Trade
	t    *testing.T
	code codes.Code
}

func (s nearbyTradeClient) BatchAvailableVouchers(_ context.Context, in *tradepb.BatchAvailableVouchersRequest, _ ...grpc.CallOption) (*tradepb.BatchAvailableVouchersResponse, error) {
	if len(in.ShopIds) != 1 || in.ShopIds[0] != 2 || in.UseFrom.AsTime().UnixMilli()+3599877 != in.UseUntil.AsTime().UnixMilli() {
		s.t.Fatal("wrong trade query")
	}
	if s.code != codes.OK {
		return nil, status.Error(s.code, "secret")
	}
	return &tradepb.BatchAvailableVouchersResponse{Items: []*tradepb.AvailableVoucher{{
		Id: 9, ShopId: 2, PayValue: 500, ActualValue: 1000, StockHint: 1, Title: "tea",
		ValidFrom: in.UseFrom, ValidUntil: in.UseUntil, BeginTime: in.UseFrom, EndTime: in.UseUntil,
	}}}, nil
}

func TestNearbyPublicHTTP(t *testing.T) {
	for _, tc := range []struct {
		shop, trade codes.Code
		want        int
	}{
		{codes.OK, codes.OK, 200}, {codes.Aborted, codes.OK, 409}, {codes.InvalidArgument, codes.OK, 400},
		{codes.Unimplemented, codes.OK, 503}, {codes.OK, codes.Unimplemented, 503},
		{codes.OK, codes.ResourceExhausted, 503}, {codes.OK, codes.Unavailable, 503},
	} {
		services := &svc.ServiceContext{CallerToken: "caller", Shop: nearbyShopClient{t: t, code: tc.shop}, Trade: nearbyTradeClient{t: t, code: tc.trade}}
		r := httptest.NewRequest(http.MethodGet, nearbyPath+"&minPrice=20&cursor=opaque", nil)
		r.Header.Set("Authorization", "ignored")
		w := httptest.NewRecorder()
		NearbyVouchersHandler(services)(w, r)
		body := w.Body.String()
		if w.Code != tc.want || w.Header().Get("Cache-Control") != "no-store" || strings.Contains(body, "secret") || strings.Contains(body, "opaque") {
			t.Fatalf("%+v: %d %s", tc, w.Code, body)
		}
		if tc.want == 200 {
			var reply struct {
				Success bool
				Data    struct {
					Items      []map[string]any
					NextCursor *string
				}
			}
			if json.Unmarshal(w.Body.Bytes(), &reply) != nil || !reply.Success || reply.Data.NextCursor == nil ||
				*reply.Data.NextCursor != "" || len(reply.Data.Items) != 1 {
				t.Fatal(body)
			}
			row := reply.Data.Items[0]
			if row["id"] != float64(2) || row["avgPrice"] != float64(20) || row["distance"] != float64(3000) {
				t.Fatal(body)
			}
			v := row["vouchers"].([]any)[0].(map[string]any)
			if v["stockHint"] != float64(1) || v["validFrom"] != "2099-02-28T23:00:00.123Z" || v["payValue"] != float64(500) {
				t.Fatal(body)
			}
		} else if strings.Contains(body, "data") || (tc.want == 409 && !strings.Contains(body, "restart")) {
			t.Fatal(body)
		}
	}
}

func TestNearbyHTTPValidation(t *testing.T) {
	call := func(path, body string, want int) {
		t.Helper()
		w := httptest.NewRecorder()
		NearbyVouchersHandler(&svc.ServiceContext{})(w, httptest.NewRequest("GET", path, strings.NewReader(body)))
		if w.Code != want {
			t.Fatalf("%q: got %d, want %d", path, w.Code, want)
		}
	}
	call(nearbyPath, "", 503)
	call(nearbyPath, "{}", 400)
	for _, extra := range []string{"&extra=2", "&x=1", "&cursor=", "&cursor=%FF", "&cursor=" + strings.Repeat("a", 129), "&minPrice=-1", "&minPrice=3&maxPrice=2", "&a=%GG", "&maxPrice=1;foo=bar"} {
		call(nearbyPath+extra, "", 400)
	}
	for _, pair := range [][2]string{
		{"typeId=1", "typeId=0"}, {"&x=120.25", ""}, {"120.25", "NaN"}, {"120.25", "0x1p0"}, {"120.25", "180.1"}, {"-30", "85.0512"},
		{".123", ".1230"}, {".123", ",123"}, {"%2B08:00", ""}, {"%2B08:00", "%2B24:00"}, {"%2B08:00", "%2B08:60"},
		{"07:00:00.123", "08:00:00"}, {"07:00:00.123", "08:00:00.001"}, {"2099", "2000"}, {"&useUntil=2099-03-01T00:00:00Z", ""},
	} {
		call(strings.ReplaceAll(nearbyPath, pair[0], pair[1]), "", 400)
	}
}

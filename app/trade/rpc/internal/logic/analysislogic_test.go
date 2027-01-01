package logic

import (
	"testing"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/internal/svc"
	pb "github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/tradepb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestAnalyzeShopRPCGuards(t *testing.T) {
	s := &svc.ServiceContext{}
	in := &pb.MerchantDailyRequest{ShopId: 7, Date: "2028-02-29"}
	for _, ids := range [][]string{nil, {"0"}, {"42", "42"}, {"42", "43"}, {"18446744073709551616"}, {"42"}} {
		ctx := metadata.NewIncomingContext(t.Context(), metadata.MD{auth.UserIDMetadata: ids})
		want := codes.Unauthenticated
		if len(ids) == 1 && ids[0] == "42" {
			want = codes.Unavailable
		}
		if row, err := NewAnalyzeShopLogic(ctx, s).AnalyzeShop(in); row != nil || status.Code(err) != want {
			t.Fatal("identity or switch bypassed")
		}
		if row, err := NewGetShopAnalysisHistoryLogic(ctx, s).GetShopAnalysisHistory(in); row != nil || status.Code(err) != want {
			t.Fatal("history identity or switch bypassed")
		}
	}
	s.AnalysisEnabled = true
	l := NewAnalyzeShopLogic(metadata.NewIncomingContext(t.Context(), metadata.Pairs(auth.UserIDMetadata, "42")), s)
	in.ProtoReflect().SetUnknown([]byte{0x78, 1})
	for _, bad := range []*pb.MerchantDailyRequest{nil, in, {ShopId: 7, Date: "2027-02-29"}, {Date: "2028-02-29"}} {
		if _, err := l.AnalyzeShop(bad); status.Code(err) != codes.InvalidArgument {
			t.Fatal("invalid analysis reached service")
		}
		if _, err := l.GetShopAnalysisHistory(bad); status.Code(err) != codes.InvalidArgument {
			t.Fatal("invalid history reached service")
		}
	}
}

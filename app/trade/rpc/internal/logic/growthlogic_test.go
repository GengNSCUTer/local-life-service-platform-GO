package logic

import (
	"strings"
	"testing"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/internal/svc"
	pb "github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/tradepb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/app"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/seckill"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestGrowthRPCIdentityAndDisable(t *testing.T) {
	// No backing store: disabled calls must return before touching migration 034.
	services := &svc.ServiceContext{TradeAPI: &app.TradeAPI{Orders: new(seckill.Service)}}
	for _, ids := range [][]string{nil, {"0"}, {"42", "42"}, {"42", "43"}, {"18446744073709551616"}, {"42"}} {
		ctx := metadata.NewIncomingContext(t.Context(), metadata.MD{auth.UserIDMetadata: ids})
		want := codes.Unauthenticated
		if len(ids) == 1 && ids[0] == "42" {
			want = codes.Unavailable
		}
		_, review := NewCreateReviewLogic(ctx, services).CreateReview(&pb.CreateReviewRequest{OrderId: strings.Repeat("A", 26), Stars: 5, Comment: "private", RequestId: "key"})
		_, exposure := NewRecordExposureLogic(ctx, services).RecordExposure(&pb.RecordExposureRequest{VoucherId: 8, RequestId: "key"})
		_, dashboard := NewGetShopDashboardLogic(ctx, services).GetShopDashboard(&pb.MerchantDailyRequest{ShopId: 7, Date: "2028-02-29"})
		for _, err := range []error{review, exposure, dashboard} {
			if status.Code(err) != want || strings.Contains(err.Error(), "private") {
				t.Errorf("wrong growth RPC error, want %v, got %v", want, status.Code(err))
			}
		}
	}
}

func TestGrowthRPCRejectsInvalidInputs(t *testing.T) {
	ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(auth.UserIDMetadata, "42"))
	l := NewCreateReviewLogic(ctx, &svc.ServiceContext{})
	id := strings.Repeat("A", 26)
	for _, in := range []*pb.CreateReviewRequest{nil, {OrderId: id, Stars: 6, RequestId: "key"}, {OrderId: id, Stars: 1, Comment: "\n", RequestId: "key"}, {OrderId: id, Stars: 5}} {
		if _, err := l.CreateReview(in); status.Code(err) != codes.InvalidArgument {
			t.Fatal("invalid review reached service")
		}
	}
	for _, in := range []*pb.RecordExposureRequest{nil, {VoucherId: 8, RequestId: ".."}, {RequestId: "key"}} {
		if _, err := l.RecordExposure(in); status.Code(err) != codes.InvalidArgument {
			t.Fatal("invalid exposure reached service")
		}
	}
	for _, in := range []*pb.MerchantDailyRequest{nil, {ShopId: 7, Date: "2026-02-29"}, {Date: "2028-02-29"}} {
		if _, err := l.GetShopDashboard(in); status.Code(err) != codes.InvalidArgument {
			t.Fatal("invalid dashboard request reached service")
		}
	}
	// An older/newer wire type must not silently supply extra event fields.
	extra := []byte{0x78, 0x01}
	review := &pb.CreateReviewRequest{OrderId: id, Stars: 5, RequestId: "key"}
	exposure := &pb.RecordExposureRequest{VoucherId: 8, RequestId: "key"}
	dashboard := &pb.MerchantDailyRequest{ShopId: 7, Date: "2028-02-29"}
	review.ProtoReflect().SetUnknown(extra)
	exposure.ProtoReflect().SetUnknown(extra)
	dashboard.ProtoReflect().SetUnknown(extra)
	_, a := l.CreateReview(review)
	_, b := l.RecordExposure(exposure)
	_, c := l.GetShopDashboard(dashboard)
	for _, err := range []error{a, b, c} {
		if status.Code(err) != codes.InvalidArgument {
			t.Fatal("unknown fields accepted")
		}
	}
}

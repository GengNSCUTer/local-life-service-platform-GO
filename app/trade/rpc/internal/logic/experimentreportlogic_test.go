package logic

import (
	"fmt"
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

func TestExperimentReportRPC(t *testing.T) {
	services := &svc.ServiceContext{TradeAPI: &app.TradeAPI{Orders: new(seckill.Service)}}
	in := &pb.ExperimentReportRequest{ShopId: 9, ExperimentId: 91}
	for _, ids := range [][]string{nil, {"0"}, {"42", "42"}, {"42", "999"}, {"18446744073709551616"}, {"42"}} {
		ctx := metadata.NewIncomingContext(t.Context(), metadata.MD{auth.UserIDMetadata: ids})
		want := codes.Unauthenticated
		if len(ids) == 1 && ids[0] == "42" {
			want = codes.Unavailable
		}
		if row, err := NewGetExperimentReportLogic(ctx, services).GetExperimentReport(in); row != nil || status.Code(err) != want {
			t.Errorf("report with invalid identity or disabled experiment: got %v, want %v", status.Code(err), want)
		}
	}
	ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(auth.UserIDMetadata, "42"))
	l := NewGetExperimentReportLogic(ctx, services)
	in.ProtoReflect().SetUnknown([]byte{0x78, 0x01})
	for _, bad := range []*pb.ExperimentReportRequest{nil, {ShopId: 9}, {ExperimentId: 91}, in} {
		if _, err := l.GetExperimentReport(bad); status.Code(err) != codes.InvalidArgument {
			t.Fatal("invalid report request reached Trade service")
		}
	}
	for err, want := range map[error]codes.Code{
		seckill.ErrExperimentDisabled: codes.Unavailable, seckill.ErrRedemptionForbidden: codes.PermissionDenied,
		seckill.ErrRedemptionInvalid: codes.InvalidArgument, seckill.ErrRedemptionNotFound: codes.NotFound,
		seckill.ErrDailyReportLimit: codes.OutOfRange,
	} {
		got := dailyReportError(fmt.Errorf("private SQL: %w", err))
		if status.Code(got) != want || strings.Contains(got.Error(), "private SQL") {
			t.Errorf("unsafe report error for %v", want)
		}
	}
}

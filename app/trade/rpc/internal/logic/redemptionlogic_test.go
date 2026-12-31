package logic

import (
	"fmt"
	"strings"
	"testing"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/internal/svc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/tradepb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/app"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/seckill"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestRedemptionRPCIdentityAndDisable(t *testing.T) {
	services := &svc.ServiceContext{TradeAPI: &app.TradeAPI{Orders: new(seckill.Service)}}
	for _, ids := range [][]string{nil, {"0"}, {"1", "2"}, {"18446744073709551616"}, {"42"}} {
		ctx := metadata.NewIncomingContext(t.Context(), metadata.MD{auth.UserIDMetadata: ids})
		want := codes.Unauthenticated
		if len(ids) == 1 && ids[0] == "42" {
			want = codes.Unavailable
		}
		_, issue := NewIssueVoucherCodeLogic(ctx, services).IssueVoucherCode(&tradepb.OrderID{Id: strings.Repeat("A", 26)})
		code := strings.Repeat("A", 43)
		_, verify := NewVerifyVoucherLogic(ctx, services).VerifyVoucher(&tradepb.VerifyVoucherRequest{ShopId: 1, Code: code})
		_, redeem := NewRedeemVoucherLogic(ctx, services).RedeemVoucher(&tradepb.RedeemVoucherRequest{ShopId: 1, Code: code, RequestId: "sale"})
		_, receipt := NewGetRedemptionReceiptLogic(ctx, services).GetRedemptionReceipt(&tradepb.RedemptionReceiptRequest{RequestId: "sale"})
		staff := &tradepb.MerchantStaffRequest{ShopId: 1, UserId: 2, RequestId: "staff"}
		_, grant := NewGrantMerchantStaffLogic(ctx, services).GrantMerchantStaff(staff)
		_, revoke := NewRevokeMerchantStaffLogic(ctx, services).RevokeMerchantStaff(staff)
		_, daily := NewGetMerchantDailyReportLogic(ctx, services).GetMerchantDailyReport(&tradepb.MerchantDailyRequest{ShopId: 1, Date: "2026-12-30"})
		for _, err := range []error{issue, verify, redeem, receipt, grant, revoke, daily} {
			if status.Code(err) != want {
				t.Errorf("want %v, got %v", want, err)
			}
		}
	}
}

func TestRedemptionError(t *testing.T) {
	for err, want := range map[error]codes.Code{
		seckill.ErrRedemptionInvalid:   codes.InvalidArgument,
		seckill.ErrRedemptionForbidden: codes.PermissionDenied,
		seckill.ErrRedemptionNotFound:  codes.NotFound,
		seckill.ErrRedemptionConflict:  codes.Aborted,
		seckill.ErrRedemptionExpired:   codes.FailedPrecondition,
		seckill.ErrRedemptionDisabled:  codes.Unavailable,
		seckill.ErrDailyReportLimit:    codes.Unavailable,
		fmt.Errorf("backend error"):    codes.Unavailable,
	} {
		got := redemptionError(fmt.Errorf("sensitive: %w", err))
		if status.Code(got) != want || strings.Contains(got.Error(), "sensitive") {
			t.Errorf("unexpected public error for %v", err)
		}
	}
}

func TestRedemptionMalformedTimestamps(t *testing.T) {
	ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(auth.UserIDMetadata, "42"))
	logic := NewCreateRedemptionVoucherLogic(ctx, &svc.ServiceContext{AdminID: 42})
	now := timestamppb.Now()
	for _, bad := range []*timestamppb.Timestamp{nil, {Nanos: -1}, {Seconds: 253402300800}} {
		for _, window := range []*tradepb.RedemptionWindow{{From: bad, Until: now}, {From: now, Until: bad}} {
			_, err := logic.CreateRedemptionVoucher(&tradepb.CreateVoucherRequest{
				ShopId: 1, Title: "pilot", Seckill: true, BeginTime: now, EndTime: now, Redemption: window,
			})
			if status.Code(err) != codes.InvalidArgument {
				t.Errorf("expected invalid redemption time, got %v", err)
			}
		}
	}
}

func TestRedemptionCreationRPCContract(t *testing.T) {
	services := &svc.ServiceContext{AdminID: 42}
	ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(auth.UserIDMetadata, "42"))
	now := timestamppb.Now()
	in := &tradepb.CreateVoucherRequest{
		ShopId: 1, Title: "pilot", Seckill: true, BeginTime: now, EndTime: now,
		Redemption: &tradepb.RedemptionWindow{From: now, Until: now},
	}
	if _, err := NewCreateRedemptionVoucherLogic(t.Context(), services).CreateRedemptionVoucher(in); status.Code(err) != codes.PermissionDenied {
		t.Fatal("pilot creation must require the voucher administrator")
	}
	if _, err := NewCreateVoucherLogic(ctx, services).CreateVoucher(in); status.Code(err) != codes.InvalidArgument {
		t.Fatal("ordinary method accepted a redemption window")
	}
	in.Redemption = nil
	if _, err := NewCreateRedemptionVoucherLogic(ctx, services).CreateRedemptionVoucher(in); status.Code(err) != codes.InvalidArgument {
		t.Fatal("pilot method accepted a missing redemption window")
	}
}

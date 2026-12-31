package logic

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/codec"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/internal/svc"
	pb "github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/tradepb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/app"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/growth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/seckill"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestCampaignRPCIdentityAndValidation(t *testing.T) {
	services := &svc.ServiceContext{TradeAPI: &app.TradeAPI{Orders: new(seckill.Service)}}
	start := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	form := codec.EncodeCampaignForm(growth.CampaignForm{ShopID: 9, ExperimentID: 92, VoucherID: 8, RuleVersion: 2, Segment: growth.Recall,
		StartsAt: start, ClaimUntil: start.Add(time.Hour), ObserveUntil: start.Add(24 * time.Hour), BudgetCents: 30000, DiscountCents: 500, QuotaCount: 60})
	rules := &pb.CampaignRulesRequest{ShopId: 9, ExperimentId: 92}
	draft := &pb.DraftCampaignRequest{ShopId: 9, ExperimentId: 92, Date: "2028-02-29"}
	preview := &pb.PreviewCampaignRequest{ShopId: 9, ExperimentId: 92, RequestId: "request", Form: form}
	publish := &pb.PublishCampaignRequest{ShopId: 9, ExperimentId: 92, RequestId: "request", Form: form,
		ApprovalId: strings.Repeat("a", 32), Digest: strings.Repeat("b", 64), Confirmed: true}
	check := func(ids []string, want codes.Code) {
		t.Helper()
		ctx := metadata.NewIncomingContext(t.Context(), metadata.MD{auth.UserIDMetadata: ids})
		_, a := NewGetCampaignRulesLogic(ctx, services).GetCampaignRules(rules)
		_, b := NewDraftCampaignLogic(ctx, services).DraftCampaign(draft)
		_, c := NewPreviewCampaignLogic(ctx, services).PreviewCampaign(preview)
		_, d := NewPublishCampaignLogic(ctx, services).PublishCampaign(publish)
		for i, err := range []error{a, b, c, d} {
			if status.Code(err) != want {
				t.Errorf("campaign RPC %d: got %v, want %v", i, status.Code(err), want)
			}
		}
	}
	for _, ids := range [][]string{nil, {"0"}, {"42", "42"}, {"42", "999"}, {"18446744073709551616"}} {
		check(ids, codes.Unauthenticated)
	}
	user := []string{"42"}
	check(user, codes.Unavailable)
	for _, in := range []proto.Message{rules, draft, preview, publish} {
		in.ProtoReflect().SetUnknown([]byte{0x78, 0x01})
	}
	check(user, codes.InvalidArgument)
	for _, in := range []proto.Message{rules, draft, preview, publish} {
		in.ProtoReflect().SetUnknown(nil)
	}
	rules.ShopId = 0
	draft.Date = "2027-02-29"
	preview.ExperimentId++
	publish.Confirmed = false
	check(user, codes.InvalidArgument)
	preview.ExperimentId--
	publish.Confirmed = true
	form.StartsAt.Nanos = 1
	check(user, codes.InvalidArgument)
	form.StartsAt.Nanos = 0
	form.ProtoReflect().SetUnknown([]byte{0x78, 0x01})
	check(user, codes.InvalidArgument)
	form.ProtoReflect().SetUnknown(nil)
	form.BudgetCents++
	check(user, codes.InvalidArgument)
	form.BudgetCents--
	preview.RequestId = ".."
	publish.Digest = strings.Repeat("G", 64)
	check(user, codes.InvalidArgument)
	rules, draft, preview, publish = nil, nil, nil, nil
	check(user, codes.InvalidArgument)
}

func TestCampaignRPCErrors(t *testing.T) {
	for err, want := range map[error]codes.Code{
		growth.ErrInvalidExperiment: codes.InvalidArgument, growth.ErrIneligible: codes.PermissionDenied,
		growth.ErrConflict: codes.Aborted, growth.ErrApprovalExpired: codes.FailedPrecondition,
		seckill.ErrRedemptionForbidden: codes.PermissionDenied, seckill.ErrRedemptionDisabled: codes.Aborted,
		seckill.ErrDailyReportLimit: codes.OutOfRange, seckill.ErrCampaignDisabled: codes.Unavailable,
		seckill.ErrAssistantDisabled: codes.Unavailable, errors.New("storage"): codes.Unavailable,
	} {
		got := campaignRPCError(fmt.Errorf("private approval SQL: %w", err))
		if status.Code(got) != want || strings.Contains(got.Error(), "private approval SQL") {
			t.Errorf("wrong or sensitive response for %v", want)
		}
	}
}

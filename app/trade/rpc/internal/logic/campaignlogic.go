package logic

import (
	"context"
	"errors"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/codec"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/internal/svc"
	pb "github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/tradepb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/growth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/seckill"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func NewGetCampaignRulesLogic(ctx context.Context, svc *svc.ServiceContext) *TradeLogic {
	return &TradeLogic{ctx, svc}
}
func NewDraftCampaignLogic(ctx context.Context, svc *svc.ServiceContext) *TradeLogic {
	return &TradeLogic{ctx, svc}
}
func NewPreviewCampaignLogic(ctx context.Context, svc *svc.ServiceContext) *TradeLogic {
	return &TradeLogic{ctx, svc}
}
func NewPublishCampaignLogic(ctx context.Context, svc *svc.ServiceContext) *TradeLogic {
	return &TradeLogic{ctx, svc}
}

func (l *TradeLogic) GetCampaignRules(in *pb.CampaignRulesRequest) (*pb.CampaignRules, error) {
	actor := l.userID()
	if actor == 0 {
		return nil, status.Error(codes.Unauthenticated, "valid session required")
	}
	if in.GetShopId() == 0 || in.ExperimentId == 0 || len(in.ProtoReflect().GetUnknown()) != 0 {
		return nil, status.Error(codes.InvalidArgument, "invalid campaign request")
	}
	ctx, cancel := context.WithTimeout(l.ctx, 4*time.Second)
	defer cancel()
	rules, err := l.services.Orders.CampaignRules(ctx, actor, in.ShopId, in.ExperimentId)
	if err != nil {
		return nil, campaignRPCError(err)
	}
	return codec.EncodeCampaignRules(rules), nil
}

func (l *TradeLogic) DraftCampaign(in *pb.DraftCampaignRequest) (*pb.CampaignDraft, error) {
	actor := l.userID()
	if actor == 0 {
		return nil, status.Error(codes.Unauthenticated, "valid session required")
	}
	if in.GetShopId() == 0 || in.ExperimentId == 0 || !codec.ValidCampaignDate(in.Date) || len(in.ProtoReflect().GetUnknown()) != 0 {
		return nil, status.Error(codes.InvalidArgument, "invalid campaign draft request")
	}
	// The six-second service budget includes a three-second advisor timeout
	// and a final authority check. Leave room to deliver the fallback.
	ctx, cancel := context.WithTimeout(l.ctx, 7*time.Second)
	defer cancel()
	draft, err := l.services.Orders.Draft(ctx, actor, in.ShopId, in.ExperimentId, in.Date)
	if err != nil {
		return nil, campaignRPCError(err)
	}
	return codec.EncodeCampaignDraft(draft), nil
}

func (l *TradeLogic) PreviewCampaign(in *pb.PreviewCampaignRequest) (*pb.CampaignPreview, error) {
	actor := l.userID()
	if actor == 0 {
		return nil, status.Error(codes.Unauthenticated, "valid session required")
	}
	form, err := codec.DecodeCampaignForm(in.GetForm(), in.GetShopId(), in.GetExperimentId())
	if err != nil || !seckill.ValidStaffRequestID(in.RequestId) || len(in.ProtoReflect().GetUnknown()) != 0 {
		return nil, status.Error(codes.InvalidArgument, "invalid campaign preview request")
	}
	// Three seconds for the operation plus up to two for rejected-attempt auditing.
	ctx, cancel := context.WithTimeout(l.ctx, 6*time.Second)
	defer cancel()
	preview, err := l.services.Orders.Preview(ctx, actor, in.RequestId, form)
	if err != nil {
		return nil, campaignRPCError(err)
	}
	return codec.EncodeCampaignPreview(preview), nil
}

func (l *TradeLogic) PublishCampaign(in *pb.PublishCampaignRequest) (*pb.CampaignReceipt, error) {
	actor := l.userID()
	if actor == 0 {
		return nil, status.Error(codes.Unauthenticated, "valid session required")
	}
	form, err := codec.DecodeCampaignForm(in.GetForm(), in.GetShopId(), in.GetExperimentId())
	if err != nil || !seckill.ValidStaffRequestID(in.RequestId) || !in.Confirmed ||
		!codec.ValidCampaignProof(in.ApprovalId, in.Digest) || len(in.ProtoReflect().GetUnknown()) != 0 {
		return nil, status.Error(codes.InvalidArgument, "invalid campaign confirmation")
	}
	ctx, cancel := context.WithTimeout(l.ctx, 6*time.Second)
	defer cancel()
	receipt, err := l.services.Orders.Publish(ctx, actor, growth.CampaignConfirmation{
		RequestID: in.RequestId, Form: form, ApprovalID: in.ApprovalId, Digest: in.Digest, Confirmed: in.Confirmed,
	})
	if err != nil {
		return nil, campaignRPCError(err)
	}
	return codec.EncodeCampaignReceipt(receipt), nil
}

func campaignRPCError(err error) error {
	switch {
	case errors.Is(err, growth.ErrInvalidExperiment):
		return status.Error(codes.InvalidArgument, "invalid campaign")
	case errors.Is(err, growth.ErrIneligible):
		return status.Error(codes.PermissionDenied, "campaign unavailable for this owner")
	case errors.Is(err, growth.ErrApprovalExpired):
		return status.Error(codes.FailedPrecondition, "campaign approval expired")
	case errors.Is(err, growth.ErrConflict), errors.Is(err, seckill.ErrRedemptionDisabled):
		return status.Error(codes.Aborted, "campaign conflict or sales paused")
	default:
		return dailyReportError(err)
	}
}

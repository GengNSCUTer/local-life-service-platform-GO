package logic

import (
	"context"
	"errors"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/codec"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/internal/svc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/tradepb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/growth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/seckill"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func NewClaimOfferLogic(ctx context.Context, svc *svc.ServiceContext) *TradeLogic {
	return &TradeLogic{ctx, svc}
}

func NewSubmitWithOfferLogic(ctx context.Context, svc *svc.ServiceContext) *TradeLogic {
	return &TradeLogic{ctx, svc}
}

func (l *TradeLogic) ClaimOffer(in *tradepb.ClaimOfferRequest) (*tradepb.Offer, error) {
	buyer, err := l.seckillBuyer()
	if err != nil {
		return nil, err
	}
	if in.GetExperimentId() == 0 || in.VoucherId == 0 || in.RuleVersion == 0 || len(in.ProtoReflect().GetUnknown()) != 0 {
		return nil, status.Error(codes.InvalidArgument, "invalid offer request")
	}
	ctx, cancel := context.WithTimeout(l.ctx, 5*time.Second)
	defer cancel()
	row, err := l.services.Orders.ClaimOffer(ctx, buyer, growth.ClaimRequest{
		ExperimentID: in.ExperimentId, VoucherID: in.VoucherId, RuleVersion: in.RuleVersion,
	})
	if err != nil {
		return nil, claimError(err)
	}
	return &tradepb.Offer{
		OfferId: row.OfferID, ExperimentId: row.ExperimentID, VoucherId: row.VoucherID, RuleVersion: row.RuleVersion,
		OriginalCents: row.OriginalCents, DiscountCents: row.DiscountCents, PayableCents: row.PayableCents,
		ExpiresAt: timestamppb.New(row.ExpiresAt),
	}, nil
}

// Storage errors may contain credentials or SQL. Only expose fixed public messages.
func claimError(err error) error {
	switch {
	case errors.Is(err, growth.ErrIneligible):
		return status.Error(codes.InvalidArgument, "invalid or unavailable offer")
	case errors.Is(err, growth.ErrQuotaExhausted):
		return status.Error(codes.Aborted, "offer quota exhausted")
	case errors.Is(err, seckill.ErrRedemptionDisabled):
		return status.Error(codes.Aborted, "redemption sales are closed")
	default:
		return status.Error(codes.Unavailable, "offer temporarily unavailable")
	}
}

func (l *TradeLogic) SubmitWithOffer(in *tradepb.SubmitWithOfferRequest) (*tradepb.Submission, error) {
	buyer, err := l.seckillBuyer()
	if err != nil {
		return nil, err
	}
	if in.GetVoucherId() == 0 || !growth.ValidOffer(in.OfferId, in.RuleVersion) || len(in.ProtoReflect().GetUnknown()) != 0 {
		return nil, status.Error(codes.InvalidArgument, "invalid offer request")
	}
	ctx, cancel := context.WithTimeout(l.ctx, 3*time.Second)
	defer cancel()
	return encodeSubmission(l.services.Orders.SubmitWithOffer(ctx, in.VoucherId, buyer, in.OfferId, in.RuleVersion)), nil
}

func NewGetExperimentReportLogic(ctx context.Context, svc *svc.ServiceContext) *TradeLogic {
	return &TradeLogic{ctx, svc}
}

func (l *TradeLogic) GetExperimentReport(in *tradepb.ExperimentReportRequest) (*tradepb.ExperimentReport, error) {
	actor := l.userID()
	if actor == 0 {
		return nil, status.Error(codes.Unauthenticated, "valid session required")
	}
	if in.GetShopId() == 0 || in.ExperimentId == 0 || len(in.ProtoReflect().GetUnknown()) != 0 {
		return nil, status.Error(codes.InvalidArgument, "invalid experiment report request")
	}
	ctx, cancel := context.WithTimeout(l.ctx, 6*time.Second)
	defer cancel()
	report, err := l.services.Orders.GetExperimentReport(ctx, actor, in.ShopId, in.ExperimentId)
	if err != nil {
		return nil, dailyReportError(err)
	}
	return codec.EncodeExperimentReport(report), nil
}

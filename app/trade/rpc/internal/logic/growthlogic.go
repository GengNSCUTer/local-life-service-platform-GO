package logic

import (
	"context"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/codec"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/internal/svc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/tradepb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/seckill"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func NewCreateReviewLogic(ctx context.Context, svc *svc.ServiceContext) *TradeLogic {
	return &TradeLogic{ctx, svc}
}

func NewRecordExposureLogic(ctx context.Context, svc *svc.ServiceContext) *TradeLogic {
	return &TradeLogic{ctx, svc}
}

func NewGetShopDashboardLogic(ctx context.Context, svc *svc.ServiceContext) *TradeLogic {
	return &TradeLogic{ctx, svc}
}

func (l *TradeLogic) CreateReview(in *tradepb.CreateReviewRequest) (*tradepb.Review, error) {
	buyer := l.userID()
	if err := orderRequest(buyer, in.GetOrderId()); err != nil {
		return nil, err
	}
	if len(in.ProtoReflect().GetUnknown()) != 0 || !seckill.ValidReview(int(in.Stars), in.Comment, in.RequestId) {
		return nil, status.Error(codes.InvalidArgument, "invalid review request")
	}
	ctx, cancel := context.WithTimeout(l.ctx, 5*time.Second)
	defer cancel()
	row, err := l.services.Orders.CreateReview(ctx, in.OrderId, buyer, int(in.Stars), in.Comment, in.RequestId)
	if err != nil {
		return nil, redemptionError(err)
	}
	return &tradepb.Review{OrderId: row.OrderID, Stars: int32(row.Stars), Comment: row.Comment, CreatedAt: timestamppb.New(row.CreatedAt)}, nil
}

func (l *TradeLogic) RecordExposure(in *tradepb.RecordExposureRequest) (*tradepb.Exposure, error) {
	buyer := l.userID()
	if buyer == 0 {
		return nil, status.Error(codes.Unauthenticated, "valid session required")
	}
	if in.GetVoucherId() == 0 || len(in.ProtoReflect().GetUnknown()) != 0 || !seckill.ValidStaffRequestID(in.RequestId) {
		return nil, status.Error(codes.InvalidArgument, "invalid exposure request")
	}
	ctx, cancel := context.WithTimeout(l.ctx, 5*time.Second)
	defer cancel()
	row, err := l.services.Orders.RecordExposure(ctx, buyer, in.VoucherId, in.RequestId)
	if err != nil {
		return nil, redemptionError(err)
	}
	return &tradepb.Exposure{VoucherId: row.VoucherID, OccurredAt: timestamppb.New(row.OccurredAt)}, nil
}

func (l *TradeLogic) GetShopDashboard(in *tradepb.MerchantDailyRequest) (*tradepb.ShopDashboard, error) {
	actor := l.userID()
	if actor == 0 {
		return nil, status.Error(codes.Unauthenticated, "valid session required")
	}
	date, err := time.Parse(time.DateOnly, in.GetDate())
	if in.GetShopId() == 0 || err != nil || date.Year() < 1000 || len(in.ProtoReflect().GetUnknown()) != 0 {
		return nil, status.Error(codes.InvalidArgument, "invalid dashboard request")
	}
	ctx, cancel := context.WithTimeout(l.ctx, 6*time.Second)
	defer cancel()
	row, err := l.services.Orders.GetShopDashboard(ctx, actor, in.ShopId, in.Date)
	if err != nil {
		return nil, dailyReportError(err)
	}
	return codec.EncodeShopDashboard(row), nil
}

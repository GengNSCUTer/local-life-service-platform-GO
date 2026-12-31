package logic

import (
	"context"
	"errors"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/codec"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/internal/svc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/tradepb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/seckill"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func NewGrantMerchantStaffLogic(ctx context.Context, svc *svc.ServiceContext) *TradeLogic {
	return &TradeLogic{ctx, svc}
}

func NewRevokeMerchantStaffLogic(ctx context.Context, svc *svc.ServiceContext) *TradeLogic {
	return &TradeLogic{ctx, svc}
}

func NewGetMerchantDailyReportLogic(ctx context.Context, svc *svc.ServiceContext) *TradeLogic {
	return &TradeLogic{ctx, svc}
}

func (l *TradeLogic) GrantMerchantStaff(in *tradepb.MerchantStaffRequest) (*tradepb.StaffAuthorization, error) {
	return l.setStaff(in, true)
}

func (l *TradeLogic) RevokeMerchantStaff(in *tradepb.MerchantStaffRequest) (*tradepb.StaffAuthorization, error) {
	return l.setStaff(in, false)
}

func (l *TradeLogic) setStaff(in *tradepb.MerchantStaffRequest, active bool) (*tradepb.StaffAuthorization, error) {
	actor := l.userID()
	if actor == 0 {
		return nil, status.Error(codes.Unauthenticated, "valid session required")
	}
	ctx, cancel := context.WithTimeout(l.ctx, 6*time.Second)
	defer cancel()
	row, err := l.services.Orders.SetMerchantStaff(ctx, actor, in.ShopId, in.UserId, active, in.RequestId)
	if err != nil {
		return nil, redemptionError(err)
	}
	return &tradepb.StaffAuthorization{
		ShopId: row.ShopID, UserId: row.UserID, RequestId: row.RequestID,
		Active: row.Active, Version: row.Version, Result: row.Result,
	}, nil
}

func (l *TradeLogic) GetMerchantDailyReport(in *tradepb.MerchantDailyRequest) (*tradepb.DailyReport, error) {
	actor := l.userID()
	if actor == 0 {
		return nil, status.Error(codes.Unauthenticated, "valid session required")
	}
	ctx, cancel := context.WithTimeout(l.ctx, 6*time.Second)
	defer cancel()
	row, err := l.services.Orders.DailyReport(ctx, actor, in.ShopId, in.Date)
	if err != nil {
		return nil, dailyReportError(err)
	}
	return codec.EncodeDailyReport(row), nil
}

func dailyReportError(err error) error {
	if errors.Is(err, seckill.ErrDailyReportLimit) {
		return status.Error(codes.OutOfRange, seckill.ErrDailyReportLimit.Error())
	}
	return redemptionError(err)
}

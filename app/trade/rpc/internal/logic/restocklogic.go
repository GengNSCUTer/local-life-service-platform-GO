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

func NewSubscribeRestockLogic(ctx context.Context, svc *svc.ServiceContext) *TradeLogic {
	return &TradeLogic{ctx, svc}
}

func NewUnsubscribeRestockLogic(ctx context.Context, svc *svc.ServiceContext) *TradeLogic {
	return &TradeLogic{ctx, svc}
}

func NewGetRestockSubscriptionLogic(ctx context.Context, svc *svc.ServiceContext) *TradeLogic {
	return &TradeLogic{ctx, svc}
}

func NewListRestockAlertsLogic(ctx context.Context, svc *svc.ServiceContext) *TradeLogic {
	return &TradeLogic{ctx, svc}
}

func NewClickRestockAlertLogic(ctx context.Context, svc *svc.ServiceContext) *TradeLogic {
	return &TradeLogic{ctx, svc}
}

func (l *TradeLogic) SubscribeRestock(in *tradepb.VoucherID) (*tradepb.RestockSubscription, error) {
	return l.restockSubscription(in.GetId(), (*seckill.Service).SubscribeRestock)
}

func (l *TradeLogic) UnsubscribeRestock(in *tradepb.VoucherID) (*tradepb.RestockSubscription, error) {
	return l.restockSubscription(in.GetId(), (*seckill.Service).UnsubscribeRestock)
}

func (l *TradeLogic) GetRestockSubscription(in *tradepb.VoucherID) (*tradepb.RestockSubscription, error) {
	return l.restockSubscription(in.GetId(), (*seckill.Service).GetRestockSubscription)
}

type restockOperation func(*seckill.Service, context.Context, uint64, uint64) (seckill.RestockSubscription, error)

func (l *TradeLogic) restockSubscription(voucherID uint64, run restockOperation) (*tradepb.RestockSubscription, error) {
	user := l.userID()
	if user == 0 {
		return nil, status.Error(codes.Unauthenticated, "valid session required")
	}
	if voucherID == 0 {
		return nil, status.Error(codes.InvalidArgument, "invalid voucher ID")
	}
	ctx, cancel := context.WithTimeout(l.ctx, 3*time.Second)
	defer cancel()
	row, err := run(l.services.Orders, ctx, user, voucherID)
	if err != nil {
		return nil, restockError(err)
	}
	return &tradepb.RestockSubscription{VoucherId: row.VoucherID, Active: row.Active, Version: row.Version}, nil
}

func (l *TradeLogic) ListRestockAlerts(in *tradepb.RestockAlertListRequest) (*tradepb.RestockAlertPage, error) {
	user := l.userID()
	if user == 0 {
		return nil, status.Error(codes.Unauthenticated, "valid session required")
	}
	ctx, cancel := context.WithTimeout(l.ctx, 3*time.Second)
	defer cancel()
	page, err := l.services.Orders.ListRestockAlerts(ctx, user, in.GetBeforeId())
	if err != nil {
		return nil, restockError(err)
	}
	out := &tradepb.RestockAlertPage{NextBeforeId: page.NextBeforeID}
	for _, alert := range page.Alerts {
		out.Alerts = append(out.Alerts, codec.EncodeRestockAlert(alert))
	}
	return out, nil
}

func (l *TradeLogic) ClickRestockAlert(in *tradepb.RestockAlertID) (*tradepb.RestockAlert, error) {
	user := l.userID()
	if user == 0 {
		return nil, status.Error(codes.Unauthenticated, "valid session required")
	}
	if in.GetId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "invalid alert ID")
	}
	ctx, cancel := context.WithTimeout(l.ctx, 3*time.Second)
	defer cancel()
	alert, err := l.services.Orders.ClickRestockAlert(ctx, user, in.Id)
	if err != nil {
		return nil, restockError(err)
	}
	return codec.EncodeRestockAlert(alert), nil
}

func restockError(err error) error {
	switch {
	case errors.Is(err, seckill.ErrRestockInvalid):
		return status.Error(codes.InvalidArgument, seckill.ErrRestockInvalid.Error())
	case errors.Is(err, seckill.ErrRestockNotFound):
		return status.Error(codes.NotFound, seckill.ErrRestockNotFound.Error())
	case errors.Is(err, seckill.ErrRestockConflict):
		return status.Error(codes.Aborted, seckill.ErrRestockConflict.Error())
	case errors.Is(err, seckill.ErrRestockExpired):
		return status.Error(codes.FailedPrecondition, seckill.ErrRestockExpired.Error())
	default:
		return status.Error(codes.Unavailable, "restock temporarily unavailable")
	}
}

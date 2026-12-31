package logic

import (
	"context"
	"errors"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/internal/svc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/tradepb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/seckill"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func NewIssueVoucherCodeLogic(ctx context.Context, svc *svc.ServiceContext) *TradeLogic {
	return &TradeLogic{ctx, svc}
}

func NewVerifyVoucherLogic(ctx context.Context, svc *svc.ServiceContext) *TradeLogic {
	return &TradeLogic{ctx, svc}
}

func NewRedeemVoucherLogic(ctx context.Context, svc *svc.ServiceContext) *TradeLogic {
	return &TradeLogic{ctx, svc}
}

func NewGetRedemptionReceiptLogic(ctx context.Context, svc *svc.ServiceContext) *TradeLogic {
	return &TradeLogic{ctx, svc}
}

func (l *TradeLogic) IssueVoucherCode(in *tradepb.OrderID) (*tradepb.VoucherCode, error) {
	buyer := l.userID()
	if err := orderRequest(buyer, in.Id); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(l.ctx, 3*time.Second)
	defer cancel()
	code, err := l.services.Orders.IssueVoucherCode(ctx, in.Id, buyer)
	if err != nil {
		return nil, redemptionError(err)
	}
	return &tradepb.VoucherCode{Code: code.Code, ExpiresAt: timestamppb.New(code.ExpiresAt)}, nil
}

func (l *TradeLogic) VerifyVoucher(in *tradepb.VerifyVoucherRequest) (*tradepb.VoucherVerification, error) {
	actor := l.userID()
	if actor == 0 {
		return nil, status.Error(codes.Unauthenticated, "valid session required")
	}
	ctx, cancel := context.WithTimeout(l.ctx, 3*time.Second)
	defer cancel()
	result, err := l.services.Orders.VerifyVoucher(ctx, actor, in.ShopId, in.Code)
	if err != nil {
		return nil, redemptionError(err)
	}
	return &tradepb.VoucherVerification{
		ShopId: result.ShopID, VoucherId: result.VoucherID,
		ValidFrom: timestamppb.New(result.ValidFrom), ValidUntil: timestamppb.New(result.ValidUntil),
	}, nil
}

func (l *TradeLogic) RedeemVoucher(in *tradepb.RedeemVoucherRequest) (*tradepb.RedemptionReceipt, error) {
	actor := l.userID()
	if actor == 0 {
		return nil, status.Error(codes.Unauthenticated, "valid session required")
	}
	ctx, cancel := context.WithTimeout(l.ctx, 5*time.Second)
	defer cancel()
	return redemptionReceipt(l.services.Orders.RedeemVoucher(ctx, actor, in.ShopId, in.Code, in.RequestId))
}

func (l *TradeLogic) GetRedemptionReceipt(in *tradepb.RedemptionReceiptRequest) (*tradepb.RedemptionReceipt, error) {
	actor := l.userID()
	if actor == 0 {
		return nil, status.Error(codes.Unauthenticated, "valid session required")
	}
	ctx, cancel := context.WithTimeout(l.ctx, 3*time.Second)
	defer cancel()
	return redemptionReceipt(l.services.Orders.GetRedemptionReceipt(ctx, actor, in.RequestId))
}

func redemptionReceipt(row seckill.RedemptionReceipt, err error) (*tradepb.RedemptionReceipt, error) {
	if err != nil {
		return nil, redemptionError(err)
	}
	return &tradepb.RedemptionReceipt{
		Id: row.ID, ShopId: row.ShopID, VoucherId: row.VoucherID,
		RequestId: row.RequestID, RedeemedAt: timestamppb.New(row.RedeemedAt),
	}, nil
}

// Never send or log a wrapped backend error that might contain a voucher code.
func redemptionError(err error) error {
	switch {
	case errors.Is(err, seckill.ErrRedemptionInvalid):
		return status.Error(codes.InvalidArgument, seckill.ErrRedemptionInvalid.Error())
	case errors.Is(err, seckill.ErrRedemptionForbidden):
		return status.Error(codes.PermissionDenied, seckill.ErrRedemptionForbidden.Error())
	case errors.Is(err, seckill.ErrRedemptionNotFound), errors.Is(err, seckill.ErrOrderNotFound):
		return status.Error(codes.NotFound, seckill.ErrRedemptionNotFound.Error())
	case errors.Is(err, seckill.ErrRedemptionConflict):
		return status.Error(codes.Aborted, seckill.ErrRedemptionConflict.Error())
	case errors.Is(err, seckill.ErrRedemptionExpired):
		return status.Error(codes.FailedPrecondition, seckill.ErrRedemptionExpired.Error())
	default:
		return status.Error(codes.Unavailable, "redemption temporarily unavailable")
	}
}

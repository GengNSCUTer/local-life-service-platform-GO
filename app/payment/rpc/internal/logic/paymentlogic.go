package logic

import (
	"context"
	"errors"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/payment/rpc/internal/svc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/payment/rpc/paymentpb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/payment"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/paymentsaga"
	"github.com/zeromicro/go-zero/core/logx"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type PaymentLogic struct {
	ctx     context.Context
	service *payment.Service
}

func NewGetPaymentLogic(ctx context.Context, s *svc.ServiceContext) *PaymentLogic {
	return &PaymentLogic{ctx, s.Payments}
}

func NewCaptureLogic(ctx context.Context, s *svc.ServiceContext) *PaymentLogic {
	return &PaymentLogic{ctx, s.Payments}
}

func (l *PaymentLogic) GetPayment(in *paymentpb.PaymentID) (*paymentpb.PaymentRecord, error) {
	if !paymentsaga.ValidPaymentID(in.Id) {
		return nil, status.Error(codes.InvalidArgument, "invalid payment ID")
	}
	return l.response(l.service.Find(l.ctx, in.Id))
}

func (l *PaymentLogic) Capture(in *paymentpb.CaptureRequest) (*paymentpb.PaymentRecord, error) {
	if !paymentsaga.ValidPaymentID(in.PaymentId) || !payment.ValidCallbackID(in.EventId) {
		return nil, status.Error(codes.InvalidArgument, "invalid payment or callback ID")
	}
	return l.response(l.service.Capture(l.ctx, in.PaymentId, in.EventId, in.SuppressCallback))
}

func (l *PaymentLogic) response(row payment.Payment, err error) (*paymentpb.PaymentRecord, error) {
	switch {
	case errors.Is(err, payment.ErrNotFound):
		return nil, status.Error(codes.NotFound, err.Error())
	case errors.Is(err, payment.ErrClosed):
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, payment.ErrCallbackConflict):
		return nil, status.Error(codes.AlreadyExists, err.Error())
	case err != nil:
		logx.WithContext(l.ctx).Errorf("simulated payment operation: %v", err)
		return nil, status.Error(codes.Unavailable, "simulated payment temporarily unavailable")
	default:
		return &paymentpb.PaymentRecord{PaymentId: row.PaymentID, OrderId: row.OrderID, Amount: row.Amount, Status: row.Status}, nil
	}
}

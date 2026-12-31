package logic

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/shop/rpc/shop"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/codec"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/internal/svc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/tradepb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/seckill"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/voucher"
	"github.com/zeromicro/go-zero/core/logx"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

type TradeLogic struct {
	ctx      context.Context
	services *svc.ServiceContext
}

func NewListVouchersLogic(ctx context.Context, svc *svc.ServiceContext) *TradeLogic {
	return &TradeLogic{ctx, svc}
}
func NewCreateVoucherLogic(ctx context.Context, svc *svc.ServiceContext) *TradeLogic {
	return &TradeLogic{ctx, svc}
}
func NewCreateRedemptionVoucherLogic(ctx context.Context, svc *svc.ServiceContext) *TradeLogic {
	return &TradeLogic{ctx, svc}
}
func NewInitializeVoucherLogic(ctx context.Context, svc *svc.ServiceContext) *TradeLogic {
	return &TradeLogic{ctx, svc}
}
func NewSubmitLogic(ctx context.Context, svc *svc.ServiceContext) *TradeLogic {
	return &TradeLogic{ctx, svc}
}
func NewGetOrderLogic(ctx context.Context, svc *svc.ServiceContext) *TradeLogic {
	return &TradeLogic{ctx, svc}
}
func NewListOrdersLogic(ctx context.Context, svc *svc.ServiceContext) *TradeLogic {
	return &TradeLogic{ctx, svc}
}
func NewCancelOrderLogic(ctx context.Context, svc *svc.ServiceContext) *TradeLogic {
	return &TradeLogic{ctx, svc}
}

func (l *TradeLogic) ListVouchers(in *tradepb.VoucherListRequest) (*tradepb.VoucherList, error) {
	if in.ShopId == 0 {
		return nil, status.Error(codes.InvalidArgument, "invalid shop ID")
	}
	ctx, cancel := context.WithTimeout(l.ctx, 3*time.Second)
	defer cancel()
	rows, err := l.services.Vouchers.ListByShop(ctx, in.ShopId)
	if err != nil {
		return nil, l.voucherError(err, 0)
	}
	out := &tradepb.VoucherList{Items: make([]*tradepb.Voucher, 0, len(rows))}
	for _, item := range rows {
		out.Items = append(out.Items, codec.EncodeVoucher(item))
	}
	return out, nil
}

func (l *TradeLogic) CreateVoucher(in *tradepb.CreateVoucherRequest) (*tradepb.VoucherID, error) {
	return l.createVoucher(in, false)
}

func (l *TradeLogic) CreateRedemptionVoucher(in *tradepb.CreateVoucherRequest) (*tradepb.VoucherID, error) {
	return l.createVoucher(in, true)
}

func (l *TradeLogic) createVoucher(in *tradepb.CreateVoucherRequest, redemption bool) (*tradepb.VoucherID, error) {
	if err := l.admin(); err != nil {
		return nil, err
	}
	if (in.Redemption != nil) != redemption {
		return nil, l.voucherError(voucher.ErrInvalidRedemption, 0)
	}
	if window := in.Redemption; window != nil && (window.From.CheckValid() != nil || window.Until.CheckValid() != nil) {
		return nil, l.voucherError(voucher.ErrInvalidRedemption, 0)
	}
	request := codec.DecodeCreate(in)
	if in.RedisSubShards > 255 || !voucher.ValidRequest(request) {
		return nil, status.Error(codes.InvalidArgument, "invalid voucher fields")
	}
	if !voucher.ValidKey(in.IdempotencyKey) {
		return nil, status.Error(codes.InvalidArgument, "invalid idempotency key")
	}
	if in.Seckill && (in.BeginTime.CheckValid() != nil || in.EndTime.CheckValid() != nil) {
		return nil, l.voucherError(voucher.ErrInvalidActivity, 0)
	}
	ctx, cancel := context.WithTimeout(l.ctx, 5*time.Second)
	defer cancel()
	id, err := l.services.Vouchers.Create(ctx, request, in.Seckill, in.IdempotencyKey, l.shopExists)
	if err != nil {
		return nil, l.voucherError(err, id)
	}
	return &tradepb.VoucherID{Id: id}, nil
}

func (l *TradeLogic) InitializeVoucher(in *tradepb.VoucherID) (*tradepb.VoucherID, error) {
	if err := l.admin(); err != nil {
		return nil, err
	}
	if in.Id == 0 {
		return nil, status.Error(codes.InvalidArgument, "invalid voucher ID")
	}
	ctx, cancel := context.WithTimeout(l.ctx, 3*time.Second)
	defer cancel()
	if err := l.services.Vouchers.Initialize(ctx, in.Id); err != nil {
		return nil, l.voucherError(err, in.Id)
	}
	return in, nil
}

func (l *TradeLogic) seckillBuyer() (uint64, error) {
	id := l.userID()
	if id == 0 {
		return 0, status.Error(codes.Unauthenticated, "valid session required")
	}
	retry, err := l.services.Limits.TakeSeckill(l.ctx, id, l.services.UserLimit)
	if err != nil {
		return 0, failure(codes.Unavailable, "request quota temporarily unavailable", 0, 0)
	}
	if retry > 0 {
		return 0, failure(codes.ResourceExhausted, "request quota exceeded", 0, uint32(retry))
	}
	return id, nil
}

func (l *TradeLogic) Submit(in *tradepb.SubmitRequest) (*tradepb.Submission, error) {
	id, err := l.seckillBuyer()
	if err != nil {
		return nil, err
	}
	voucherID, err := strconv.ParseUint(in.GetVoucherId(), 10, 64)
	if err != nil || voucherID == 0 || len(in.ProtoReflect().GetUnknown()) != 0 {
		return nil, status.Error(codes.InvalidArgument, "invalid voucher ID")
	}
	ctx, cancel := context.WithTimeout(l.ctx, 3*time.Second)
	defer cancel()
	return encodeSubmission(l.services.Orders.Submit(ctx, voucherID, id)), nil
}

func encodeSubmission(result seckill.Submission) *tradepb.Submission {
	return &tradepb.Submission{Outcome: result.Outcome, OrderId: result.OrderID, RetryAfter: uint32(result.RetryAfter)}
}

func (l *TradeLogic) GetOrder(in *tradepb.OrderID) (*tradepb.Order, error) {
	id := l.userID()
	if err := orderRequest(id, in.Id); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(l.ctx, 3*time.Second)
	defer cancel()
	order, err := l.services.Orders.FindOrder(ctx, in.Id, id)
	if err != nil {
		return nil, l.orderError(err)
	}
	return codec.EncodeOrder(order), nil
}

func (l *TradeLogic) ListOrders(in *tradepb.OrderListRequest) (*tradepb.OrderList, error) {
	id := l.userID()
	if id == 0 {
		return nil, status.Error(codes.Unauthenticated, "valid session required")
	}
	if in.Page == 0 || in.Page > 10000 {
		return nil, status.Error(codes.InvalidArgument, "page must be between 1 and 10000")
	}
	ctx, cancel := context.WithTimeout(l.ctx, 3*time.Second)
	defer cancel()
	rows, err := l.services.Orders.ListOrders(ctx, id, int(in.Page))
	if err != nil {
		return nil, l.orderError(err)
	}
	out := &tradepb.OrderList{Items: make([]*tradepb.Order, 0, len(rows))}
	for _, item := range rows {
		out.Items = append(out.Items, codec.EncodeOrder(item))
	}
	return out, nil
}

func (l *TradeLogic) CancelOrder(in *tradepb.OrderID) (*tradepb.Cancellation, error) {
	id := l.userID()
	if err := orderRequest(id, in.Id); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(l.ctx, 5*time.Second)
	defer cancel()
	result, err := l.services.Orders.CancelOrder(ctx, in.Id, id)
	if err != nil {
		return nil, l.orderError(err)
	}
	return &tradepb.Cancellation{Order: codec.EncodeOrder(result.Order), CompensationPending: result.CompensationPending}, nil
}

func NewStartPaymentLogic(ctx context.Context, svc *svc.ServiceContext) *TradeLogic {
	return &TradeLogic{ctx: ctx, services: svc}
}

func (l *TradeLogic) StartPayment(in *tradepb.StartPaymentRequest) (*tradepb.OrderPayment, error) {
	buyer := l.userID()
	if err := orderRequest(buyer, in.Id); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(l.ctx, 3*time.Second)
	defer cancel()
	if !seckill.ValidPaymentStartKey(in.IdempotencyKey) {
		return nil, status.Error(codes.InvalidArgument, "invalid idempotency key")
	}
	payment, err := l.services.Orders.StartPayment(ctx, in.Id, buyer, in.IdempotencyKey)
	if err != nil {
		return nil, l.orderError(err)
	}
	return &tradepb.OrderPayment{PaymentId: payment.PaymentID, Amount: payment.Amount, Status: payment.Status, CheckoutUrl: payment.CheckoutURL}, nil
}

func orderRequest(userID uint64, id string) error {
	if userID == 0 {
		return status.Error(codes.Unauthenticated, "valid session required")
	}
	if !seckill.ValidOrderID(id) {
		return status.Error(codes.InvalidArgument, "invalid order ID")
	}
	return nil
}

func (l *TradeLogic) shopExists(ctx context.Context, id uint64) (bool, error) {
	pairs := []string{auth.CallerTokenMetadata, l.services.CallerToken}
	if ids := metadata.ValueFromIncomingContext(ctx, auth.RequestIDMetadata); len(ids) == 1 {
		pairs = append(pairs, auth.RequestIDMetadata, ids[0])
	}
	ctx = metadata.NewOutgoingContext(ctx, metadata.Pairs(pairs...))
	response, err := l.services.Shop.Exists(ctx, &shop.ShopID{Id: id})
	return response.GetExists(), err
}

func (l *TradeLogic) userID() uint64 {
	ids := metadata.ValueFromIncomingContext(l.ctx, auth.UserIDMetadata)
	if len(ids) != 1 {
		return 0
	}
	id, err := strconv.ParseUint(ids[0], 10, 64)
	if err != nil {
		return 0
	}
	return id
}

func (l *TradeLogic) admin() error {
	id := l.userID()
	if id == 0 || id != l.services.AdminID {
		return status.Error(codes.PermissionDenied, "voucher administrator required")
	}
	return nil
}

func (l *TradeLogic) orderError(err error) error {
	switch {
	case errors.Is(err, seckill.ErrOrderNotFound):
		return status.Error(codes.NotFound, "order not found")
	case errors.Is(err, seckill.ErrPaymentDisabled):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, seckill.ErrPaymentState):
		return status.Error(codes.Aborted, err.Error())
	case errors.Is(err, seckill.ErrOrderState):
		return status.Error(codes.Aborted, "order cannot be cancelled in its current state")
	default:
		logx.WithContext(l.ctx).Errorf("order operation: %v", err)
		return failure(codes.Unavailable, "seckill temporarily unavailable", 0, 0)
	}
}

func (l *TradeLogic) voucherError(err error, id uint64) error {
	switch {
	case errors.Is(err, voucher.ErrInvalidActivity), errors.Is(err, voucher.ErrInvalidWindow), errors.Is(err, voucher.ErrInvalidRedemption), errors.Is(err, seckill.ErrRedisSubShards):
		return failure(codes.InvalidArgument, err.Error(), id, 0)
	case errors.Is(err, voucher.ErrUnknownShop), errors.Is(err, gorm.ErrRecordNotFound):
		return status.Error(codes.NotFound, "shop or voucher activity not found")
	case errors.Is(err, voucher.ErrKeyConflict), errors.Is(err, seckill.ErrStockWindowStarted):
		return failure(codes.Aborted, err.Error(), id, 0)
	default:
		logx.WithContext(l.ctx).Errorf("voucher operation: %v", err)
		return failure(codes.Unavailable, "voucher service temporarily unavailable", id, 0)
	}
}

func failure(code codes.Code, message string, id uint64, retry uint32) error {
	original := status.New(code, message)
	withDetails, err := original.WithDetails(&tradepb.Failure{VoucherId: id, RetryAfter: retry, PublicMessage: message})
	if err != nil {
		return original.Err()
	}
	return withDetails.Err()
}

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

func NewBatchAvailableVouchersLogic(ctx context.Context, svc *svc.ServiceContext) *TradeLogic {
	return &TradeLogic{ctx, svc}
}

func (l *TradeLogic) BatchAvailableVouchers(in *tradepb.BatchAvailableVouchersRequest) (*tradepb.BatchAvailableVouchersResponse, error) {
	if in.GetMaxShops() > 10 || in.GetUseFrom().CheckValid() != nil || in.GetUseUntil().CheckValid() != nil {
		return nil, status.Error(codes.InvalidArgument, seckill.ErrNearbyInvalid.Error())
	}
	ctx, cancel := context.WithTimeout(l.ctx, 3*time.Second)
	defer cancel()
	rows, err := l.services.Orders.BatchAvailableVouchers(ctx, in.ShopIds, in.UseFrom.AsTime(), in.UseUntil.AsTime())
	if err != nil {
		return nil, nearbyError(err)
	}
	return encodeNearbyBatch(in, rows), nil
}

// Select complete shops only after all inventory reads succeed. Voucher IDs
// can be interleaved across SQL batches. Unbounded callers retain ID order.
func encodeNearbyBatch(in *tradepb.BatchAvailableVouchersRequest, rows []seckill.AvailableVoucher) *tradepb.BatchAvailableVouchersResponse {
	out := &tradepb.BatchAvailableVouchersResponse{}
	add := func(row seckill.AvailableVoucher) {
		out.Items = append(out.Items, &tradepb.AvailableVoucher{
			Id: row.ID, ShopId: row.ShopID, Title: row.Title, PayValue: row.PayValue, ActualValue: row.ActualValue,
			StockHint: row.StockHint, BeginTime: timestamppb.New(row.BeginTime), EndTime: timestamppb.New(row.EndTime),
			ValidFrom: timestamppb.New(row.ValidFrom), ValidUntil: timestamppb.New(row.ValidUntil),
		})
	}
	if in.MaxShops == 0 {
		for _, row := range rows {
			add(row)
		}
		return out
	}
	grouped := make(map[uint64][]int, len(in.ShopIds))
	for i, row := range rows {
		grouped[row.ShopID] = append(grouped[row.ShopID], i)
	}
	left := in.MaxShops
	for _, id := range in.ShopIds {
		indexes := grouped[id]
		if len(indexes) == 0 {
			continue
		}
		for _, i := range indexes {
			add(rows[i])
		}
		left--
		if left == 0 {
			break
		}
	}
	return out
}

func nearbyError(err error) error {
	switch {
	case errors.Is(err, seckill.ErrNearbyInvalid):
		return status.Error(codes.InvalidArgument, seckill.ErrNearbyInvalid.Error())
	default:
		return status.Error(codes.Unavailable, "nearby voucher service temporarily unavailable")
	}
}

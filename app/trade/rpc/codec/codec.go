package codec

import (
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/tradepb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/seckill"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/voucher"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func EncodeVoucher(row voucher.Listing) *tradepb.Voucher {
	return &tradepb.Voucher{Id: row.ID, ShopId: row.ShopID, Title: row.Title, SubTitle: row.SubTitle, Rules: row.Rules,
		PayValue: row.PayValue, ActualValue: row.ActualValue, Type: uint32(row.Type), Status: uint32(row.Status),
		CreatedAt: encodeTime(row.CreatedAt), UpdatedAt: encodeTime(row.UpdatedAt), Stock: row.Stock,
		BeginTime: encodeTime(row.BeginTime), EndTime: encodeTime(row.EndTime)}
}

func DecodeVoucher(row *tradepb.Voucher) voucher.Listing {
	return voucher.Listing{Voucher: voucher.Voucher{ID: row.Id, ShopID: row.ShopId, Title: row.Title, SubTitle: row.SubTitle, Rules: row.Rules,
		PayValue: row.PayValue, ActualValue: row.ActualValue, Type: uint8(row.Type), Status: uint8(row.Status),
		CreatedAt: decodeTime(row.CreatedAt), UpdatedAt: decodeTime(row.UpdatedAt)}, Stock: row.Stock,
		BeginTime: decodeTime(row.BeginTime), EndTime: decodeTime(row.EndTime)}
}

func EncodeCreate(in voucher.WriteRequest, flash bool, key string) *tradepb.CreateVoucherRequest {
	out := &tradepb.CreateVoucherRequest{ShopId: in.ShopID, Title: in.Title, SubTitle: in.SubTitle, Rules: in.Rules,
		PayValue: in.PayValue, ActualValue: in.ActualValue, Stock: in.Stock, RedisSubShards: uint32(in.RedisSubShards),
		BeginTime: timestamppb.New(in.BeginTime), EndTime: timestamppb.New(in.EndTime), Seckill: flash, IdempotencyKey: key}
	if in.Redemption != nil {
		out.Redemption = &tradepb.RedemptionWindow{
			From: timestamppb.New(in.Redemption.From), Until: timestamppb.New(in.Redemption.Until),
		}
	}
	return out
}

func DecodeCreate(in *tradepb.CreateVoucherRequest) voucher.WriteRequest {
	out := voucher.WriteRequest{ShopID: in.ShopId, Title: in.Title, SubTitle: in.SubTitle, Rules: in.Rules,
		PayValue: in.PayValue, ActualValue: in.ActualValue, Stock: in.Stock, RedisSubShards: uint8(in.RedisSubShards)}
	if in.BeginTime != nil {
		out.BeginTime = in.BeginTime.AsTime()
	}
	if in.EndTime != nil {
		out.EndTime = in.EndTime.AsTime()
	}
	if in.Redemption != nil {
		out.Redemption = &voucher.RedemptionWindow{
			From: in.Redemption.From.AsTime(), Until: in.Redemption.Until.AsTime(),
		}
	}
	return out
}

func EncodeOrder(row seckill.Order) *tradepb.Order {
	out := &tradepb.Order{OrderId: row.ID, VoucherId: row.VoucherID, Status: row.Status, PaymentStatus: row.PaymentStatus, CreatedAt: timestamppb.New(row.CreatedAt), CancelledAt: encodeTime(row.CancelledAt)}
	if row.RedemptionStatus != "" {
		out.RedemptionStatus = &row.RedemptionStatus
	}
	return out
}

func DecodeOrder(row *tradepb.Order) seckill.Order {
	return seckill.Order{ID: row.OrderId, VoucherID: row.VoucherId, Status: row.Status, PaymentStatus: row.PaymentStatus, CreatedAt: row.CreatedAt.AsTime(), CancelledAt: decodeTime(row.CancelledAt), RedemptionStatus: row.GetRedemptionStatus()}
}

func encodeTime(t *time.Time) *timestamppb.Timestamp {
	if t == nil {
		return nil
	}
	return timestamppb.New(*t)
}

func decodeTime(t *timestamppb.Timestamp) *time.Time {
	if t == nil {
		return nil
	}
	value := t.AsTime()
	return &value
}

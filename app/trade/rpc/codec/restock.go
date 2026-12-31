package codec

import (
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/tradepb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/seckill"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func EncodeRestockAlert(row seckill.RestockAlert) *tradepb.RestockAlert {
	return &tradepb.RestockAlert{
		Id: row.ID, VoucherId: row.VoucherID, SentAt: timestamppb.New(row.SentAt),
		ClickedAt: encodeTime(row.ClickedAt), SoldOutAtClick: row.SoldOutAtClick,
	}
}

func DecodeRestockAlert(row *tradepb.RestockAlert) seckill.RestockAlert {
	return seckill.RestockAlert{
		ID: row.Id, VoucherID: row.VoucherId, SentAt: row.SentAt.AsTime(),
		ClickedAt: decodeTime(row.ClickedAt), SoldOutAtClick: row.SoldOutAtClick,
	}
}

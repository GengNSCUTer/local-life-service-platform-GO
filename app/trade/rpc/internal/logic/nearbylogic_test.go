package logic

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/internal/svc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/tradepb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/app"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/seckill"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestNearbyRPC(t *testing.T) {
	l := NewBatchAvailableVouchersLogic(t.Context(), &svc.ServiceContext{TradeAPI: &app.TradeAPI{Orders: &seckill.Service{}}})
	now := time.Now().UTC().Truncate(time.Millisecond)
	from, until := timestamppb.New(now), timestamppb.New(now.Add(time.Hour))
	ids := make([]uint64, 51)
	for i := range ids {
		ids[i] = uint64(i + 1)
	}
	for _, tc := range []struct {
		ids         []uint64
		from, until *timestamppb.Timestamp
		code        codes.Code
	}{
		{nil, from, until, codes.InvalidArgument},
		{[]uint64{0}, from, until, codes.InvalidArgument},
		{[]uint64{1, 1}, from, until, codes.InvalidArgument},
		{ids, from, until, codes.InvalidArgument},
		{ids[:1], nil, until, codes.InvalidArgument},
		{ids[:1], from, from, codes.InvalidArgument},
		{ids[:1], from, timestamppb.New(now.Add(time.Nanosecond)), codes.InvalidArgument},
		{ids[:1], from, &timestamppb.Timestamp{Nanos: 1e9}, codes.InvalidArgument},
		{ids[:50], from, until, codes.Unavailable},
	} {
		out, err := l.BatchAvailableVouchers(&tradepb.BatchAvailableVouchersRequest{ShopIds: tc.ids, UseFrom: tc.from, UseUntil: tc.until})
		if out != nil || status.Code(err) != tc.code {
			t.Fatalf("%+v: %v", tc, err)
		}
	}
	if _, err := l.BatchAvailableVouchers(&tradepb.BatchAvailableVouchersRequest{ShopIds: ids[:50], UseFrom: from, UseUntil: until, MaxShops: 11}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("invalid shop limit: %v", err)
	}
	err := nearbyError(fmt.Errorf("private: %w", seckill.ErrRedemptionDisabled))
	if status.Code(err) != codes.Unavailable || strings.Contains(err.Error(), "private") {
		t.Fatal(err)
	}
}

func TestNearbyRPCPageSize(t *testing.T) {
	ids := make([]uint64, 50)
	for i := range ids {
		ids[i] = uint64(50 - i)
	}
	var rows []seckill.AvailableVoucher
	title := strings.Repeat("茶", 255)
	for voucher := range 120 {
		for shop := range 50 {
			rows = append(rows, seckill.AvailableVoucher{ID: uint64(1 + voucher*50 + shop), ShopID: uint64(1 + shop), Title: title, StockHint: 1})
		}
	}
	req := &tradepb.BatchAvailableVouchersRequest{ShopIds: ids}
	all := encodeNearbyBatch(req, rows)
	if len(all.Items) != 6000 || proto.Size(all) <= 4<<20 {
		t.Fatal("expected full response larger than four MiB")
	}
	req.MaxShops = 10
	page := encodeNearbyBatch(req, rows)
	if len(page.Items) != 1200 || proto.Size(page) >= 4<<20 {
		t.Fatalf("bad page length %d or size %d", len(page.Items), proto.Size(page))
	}
	for i, item := range page.Items {
		shop := ids[i/120]
		if item.ShopId != shop || item.Id != uint64(i%120)*50+shop {
			t.Fatalf("wrong shop or incomplete vouchers at %d", i)
		}
	}
	req.MaxShops = 1
	req.ShopIds = []uint64{51, 8, 32}
	page = encodeNearbyBatch(req, rows)
	if len(page.Items) != 120 || page.Items[119].ShopId != 8 {
		t.Fatal("a shop without stock consumed the last slot")
	}
}

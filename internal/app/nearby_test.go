package app

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/shop/rpc/shoppb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/tradepb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type nearbyFixture struct {
	t                     *testing.T
	shopCalls, tradeCalls int
	limits                []uint32
	onShop                func(*shoppb.NearbyCandidatesResponse) error
	onTrade               func(*tradepb.BatchAvailableVouchersResponse) error
}

func (f *nearbyFixture) NearbyCandidates(_ context.Context, q *shoppb.NearbyCandidatesRequest, _ ...grpc.CallOption) (*shoppb.NearbyCandidatesResponse, error) {
	f.shopCalls++
	offset := 0
	if q.Cursor != "" {
		var err error
		offset, err = strconv.Atoi(q.Cursor)
		if err != nil {
			f.t.Fatal(err)
		}
	}
	page := &shoppb.NearbyCandidatesResponse{}
	for i := offset + 1; i <= min(offset+50, 733); i++ {
		page.NextCursor = strconv.Itoa(i)
		if i == 733 {
			page.NextCursor = ""
		}
		// Two complete batches disappear at the Shop price filter.
		if i <= 100 || i%7 == 0 {
			continue
		}
		page.Items = append(page.Items, &shoppb.NearbyCandidate{
			Shop: &shoppb.Record{Id: uint64(i), TypeId: q.TypeId}, Distance: float64(i / 3), Cursor: page.NextCursor,
		})
	}
	if f.onShop != nil {
		return page, f.onShop(page)
	}
	return page, nil
}

func (f *nearbyFixture) BatchAvailableVouchers(_ context.Context, q *tradepb.BatchAvailableVouchersRequest, _ ...grpc.CallOption) (*tradepb.BatchAvailableVouchersResponse, error) {
	f.tradeCalls++
	f.limits = append(f.limits, q.MaxShops)
	if q.MaxShops < 1 || q.MaxShops > 10 {
		f.t.Fatalf("invalid limit %d", q.MaxShops)
	}
	if len(q.ShopIds) == 0 || len(q.ShopIds) > 50 {
		f.t.Fatalf("invalid batch %v", q.ShopIds)
	}
	page := &tradepb.BatchAvailableVouchersResponse{}
	for _, id := range q.ShopIds {
		if len(page.Items) == int(q.MaxShops)*2 {
			break
		}
		if id <= 150 || id%3 == 0 {
			continue
		}
		for _, voucher := range []uint64{id, id * 1000} {
			page.Items = append(page.Items, &tradepb.AvailableVoucher{Id: voucher, ShopId: id, StockHint: 2, PayValue: 500,
				ValidFrom: q.UseFrom, ValidUntil: q.UseUntil, BeginTime: timestamppb.New(q.UseFrom.AsTime().Add(-time.Hour)), EndTime: q.UseUntil})
		}
	}
	slices.Reverse(page.Items)
	if f.onTrade != nil {
		return page, f.onTrade(page)
	}
	return page, nil
}

func nearbyTestQuery() NearbyQuery {
	now := time.Now().UTC().Truncate(time.Millisecond)
	return NearbyQuery{TypeID: 1, UseFrom: now, UseUntil: now.Add(time.Hour)}
}

func TestNearbyTraverse(t *testing.T) {
	q := nearbyTestQuery()
	var got, want []uint64
	for i := uint64(151); i <= 733; i++ {
		if i%3 != 0 && i%7 != 0 {
			want = append(want, i)
		}
	}
	for pageNo := 0; pageNo < 100; pageNo++ {
		f := &nearbyFixture{t: t}
		page, err := NearbyVouchers(t.Context(), f, f, q)
		if err != nil {
			t.Fatal(err)
		}
		if len(page.Items) > 10 || f.shopCalls > 3 || f.tradeCalls > f.shopCalls {
			t.Fatalf("budget exceeded %+v", f)
		}
		if pageNo == 0 && (len(page.Items) != 0 || page.NextCursor != "150" || f.shopCalls != 3 || f.tradeCalls != 1) {
			t.Fatalf("empty page %+v, calls %+v", page, f)
		}
		if pageNo > 0 && (f.shopCalls != 1 || f.tradeCalls != 1) {
			t.Fatalf("extra calls %+v", f)
		}
		for _, row := range page.Items {
			if len(row.Vouchers) != 2 || row.Vouchers[0].ID != row.ID || row.Vouchers[1].ID != row.ID*1000 {
				t.Fatalf("wrong voucher order %+v", row)
			}
			got = append(got, row.ID)
		}
		q.Cursor = page.NextCursor
		if q.Cursor == "" {
			break
		}
	}
	if q.Cursor != "" || !slices.Equal(got, want) {
		t.Fatalf("incomplete or duplicate traversal: %v, want %v", got, want)
	}
}

func TestNearbyRejectPartial(t *testing.T) {
	for _, test := range []string{"duplicate shop", "duplicate voucher", "foreign voucher", "missing cursor", "duplicate cursor", "stalled cursor", "nil record", "shop version", "trade unavailable", "empty stock", "missing timestamp"} {
		t.Run(test, func(t *testing.T) {
			q := nearbyTestQuery()
			q.Cursor = "150"
			f := &nearbyFixture{t: t}
			f.onShop = func(batch *shoppb.NearbyCandidatesResponse) error {
				switch test {
				case "duplicate shop":
					batch.Items[1].Shop = batch.Items[0].Shop
				case "missing cursor":
					batch.Items[0].Cursor = ""
				case "duplicate cursor":
					batch.Items[1].Cursor = batch.Items[0].Cursor
				case "stalled cursor":
					batch.NextCursor = q.Cursor
				case "nil record":
					batch.Items[0] = nil
				case "shop version":
					if f.shopCalls == 2 {
						return status.Error(codes.Aborted, "changed")
					}
				}
				return nil
			}
			f.onTrade = func(batch *tradepb.BatchAvailableVouchersResponse) error {
				switch test {
				case "duplicate voucher":
					batch.Items[1] = batch.Items[0]
				case "foreign voucher":
					batch.Items[0].ShopId = 1
				case "empty stock":
					batch.Items[0].StockHint = 0
				case "missing timestamp":
					batch.Items[0].ValidUntil = nil
				case "shop version", "trade unavailable":
					if f.tradeCalls == 2 {
						return status.Error(codes.Unavailable, "retry")
					}
					batch.Items = batch.Items[:1]
				}
				return nil
			}
			got, err := NearbyVouchers(t.Context(), f, f, q)
			if err == nil || len(got.Items) != 0 || got.NextCursor != "" {
				t.Fatalf("partial page %+v, error %v", got, err)
			}
			switch test {
			case "shop version":
				if status.Code(err) != codes.Aborted {
					t.Fatal(err)
				}
			case "trade unavailable":
				if status.Code(err) != codes.Unavailable {
					t.Fatal(err)
				}
			default:
				if !errors.Is(err, errNearbyResponse) {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestNearbySparsePage(t *testing.T) {
	q := nearbyTestQuery()
	q.Cursor = "150"
	f := &nearbyFixture{t: t, onTrade: func(batch *tradepb.BatchAvailableVouchersResponse) error {
		batch.Items = batch.Items[:1]
		return nil
	}}
	page, err := NearbyVouchers(t.Context(), f, f, q)
	if err != nil || f.shopCalls != 3 || f.tradeCalls != 3 || len(page.Items) != 3 || page.NextCursor != "300" || !slices.Equal(f.limits, []uint32{10, 9, 8}) {
		t.Fatalf("sparse page %+v, calls %+v, err %v", page, f, err)
	}
}

func TestNearbyManyVouchers(t *testing.T) {
	q := nearbyTestQuery()
	q.Cursor = "150"
	f := &nearbyFixture{t: t}
	f.onTrade = func(batch *tradepb.BatchAvailableVouchersResponse) error {
		example := batch.Items[0]
		batch.Items = nil
		for i := uint64(550); i > 0; i-- {
			batch.Items = append(batch.Items, &tradepb.AvailableVoucher{
				Id: i, ShopId: 151, PayValue: example.PayValue, StockHint: example.StockHint,
				BeginTime: example.BeginTime, EndTime: example.EndTime, ValidFrom: example.ValidFrom, ValidUntil: example.ValidUntil,
			})
		}
		return nil
	}
	f.onShop = func(batch *shoppb.NearbyCandidatesResponse) error {
		batch.NextCursor = ""
		return nil
	}
	page, err := NearbyVouchers(t.Context(), f, f, q)
	if err != nil || len(page.Items) != 1 || len(page.Items[0].Vouchers) != 550 || f.tradeCalls != 1 {
		t.Fatalf("truncated response: %d shops, %d Trade calls, %v", len(page.Items), f.tradeCalls, err)
	}
	for i, v := range page.Items[0].Vouchers {
		if v.ID != uint64(i)+1 {
			t.Fatalf("voucher %d out of order at %d", v.ID, i)
		}
	}
}

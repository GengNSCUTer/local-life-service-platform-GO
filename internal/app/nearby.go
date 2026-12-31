package app

import (
	"cmp"
	"context"
	"errors"
	"math"
	"slices"
	"time"

	shopcodec "github.com/GengNSCUTer/local-life-service-platform-GO/app/shop/rpc/codec"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/shop/rpc/shoppb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/tradepb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/seckill"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/shop"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	nearbyPageSize   = 10
	nearbyBatchLimit = 3
)

type NearbyShops interface {
	NearbyCandidates(context.Context, *shoppb.NearbyCandidatesRequest, ...grpc.CallOption) (*shoppb.NearbyCandidatesResponse, error)
}

type NearbyTrade interface {
	BatchAvailableVouchers(context.Context, *tradepb.BatchAvailableVouchersRequest, ...grpc.CallOption) (*tradepb.BatchAvailableVouchersResponse, error)
}

type NearbyQuery struct {
	TypeID             uint64
	X, Y               float64
	MinPrice, MaxPrice *uint64
	UseFrom, UseUntil  time.Time
	Cursor             string
}

type NearbyPage struct {
	Items      []NearbyOffer `json:"items"`
	NextCursor string        `json:"nextCursor"`
}

type NearbyOffer struct {
	shop.NearbyShop
	Vouchers []seckill.AvailableVoucher `json:"vouchers"`
}

var errNearbyResponse = errors.New("invalid nearby service response")

// NearbyVouchers reads at most three candidate batches. After a full page,
// resume immediately after the last emitted shop, even midway through a batch.
func NearbyVouchers(ctx context.Context, shops NearbyShops, trade NearbyTrade, q NearbyQuery) (NearbyPage, error) {
	if shops == nil || trade == nil {
		return NearbyPage{}, errNearbyResponse
	}
	page := NearbyPage{Items: make([]NearbyOffer, 0, nearbyPageSize), NextCursor: q.Cursor}
	seenShops := make(map[uint64]bool)
	seenVouchers := make(map[uint64]bool)
	seenCursors := map[string]bool{q.Cursor: true}
	var previous *shoppb.NearbyCandidate
	for range nearbyBatchLimit {
		batch, err := shops.NearbyCandidates(ctx, &shoppb.NearbyCandidatesRequest{
			TypeId: q.TypeID, X: q.X, Y: q.Y, MinPrice: q.MinPrice, MaxPrice: q.MaxPrice,
			UseFrom: q.UseFrom.UTC().Format(time.RFC3339Nano), UseUntil: q.UseUntil.UTC().Format(time.RFC3339Nano),
			Cursor: page.NextCursor,
		})
		if err != nil {
			return NearbyPage{}, err
		}
		if batch == nil || len(batch.Items) > seckill.NearbyShopLimit || (batch.NextCursor != "" && seenCursors[batch.NextCursor]) {
			return NearbyPage{}, errNearbyResponse
		}
		ids := make([]uint64, 0, len(batch.Items))
		for i, candidate := range batch.Items {
			id := candidate.GetShop().GetId()
			if id == 0 || seenShops[id] || candidate.Shop.TypeId != q.TypeID ||
				math.IsNaN(candidate.Distance) || candidate.Distance < 0 || candidate.Distance > 3000 ||
				(previous != nil && (candidate.Distance < previous.Distance ||
					(candidate.Distance == previous.Distance && id <= previous.Shop.Id))) {
				return NearbyPage{}, errNearbyResponse
			}
			// Only the very last raw candidate can have an empty cursor.
			if (candidate.Cursor == "" && (i+1 < len(batch.Items) || batch.NextCursor != "")) ||
				(candidate.Cursor != "" && seenCursors[candidate.Cursor]) ||
				(i+1 < len(batch.Items) && candidate.Cursor == batch.NextCursor) {
				return NearbyPage{}, errNearbyResponse
			}
			previous = candidate
			seenShops[id] = true
			seenCursors[candidate.Cursor] = true
			ids = append(ids, id)
		}
		page.NextCursor = batch.NextCursor
		seenCursors[batch.NextCursor] = true
		if len(ids) > 0 {
			offers, err := nearbyOffers(ctx, trade, q, ids, seenVouchers, nearbyPageSize-len(page.Items))
			if err != nil {
				return NearbyPage{}, err
			}
			for _, candidate := range batch.Items {
				vouchers := offers[candidate.Shop.Id]
				if len(vouchers) == 0 {
					continue
				}
				row := shop.NearbyShop{Record: shopcodec.DecodeRecord(candidate.Shop), Distance: candidate.Distance}
				page.Items = append(page.Items, NearbyOffer{NearbyShop: row, Vouchers: vouchers})
				if len(page.Items) == nearbyPageSize {
					page.NextCursor = candidate.Cursor
					return page, nil
				}
			}
		}
		if page.NextCursor == "" {
			break
		}
	}
	return page, nil
}

func nearbyOffers(ctx context.Context, trade NearbyTrade, q NearbyQuery, ids []uint64, seen map[uint64]bool, remaining int) (map[uint64][]seckill.AvailableVoucher, error) {
	batch, err := trade.BatchAvailableVouchers(ctx, &tradepb.BatchAvailableVouchersRequest{
		ShopIds: ids, MaxShops: uint32(remaining), UseFrom: timestamppb.New(q.UseFrom), UseUntil: timestamppb.New(q.UseUntil),
	})
	if err != nil {
		return nil, err
	}
	if batch == nil {
		return nil, errNearbyResponse
	}
	byShop := make(map[uint64][]seckill.AvailableVoucher, len(ids))
	for _, id := range ids {
		byShop[id] = nil
	}
	for _, item := range batch.Items {
		if _, ok := byShop[item.GetShopId()]; !ok || item.Id == 0 || seen[item.Id] || item.StockHint == 0 || item.PayValue == 0 ||
			item.BeginTime.CheckValid() != nil || item.EndTime.CheckValid() != nil ||
			item.ValidFrom.CheckValid() != nil || item.ValidUntil.CheckValid() != nil {
			return nil, errNearbyResponse
		}
		v := seckill.AvailableVoucher{
			ID: item.Id, ShopID: item.ShopId, Title: item.Title, PayValue: item.PayValue, ActualValue: item.ActualValue, StockHint: item.StockHint,
			BeginTime: item.BeginTime.AsTime(), EndTime: item.EndTime.AsTime(),
			ValidFrom: item.ValidFrom.AsTime(), ValidUntil: item.ValidUntil.AsTime(),
		}
		if !v.BeginTime.Before(v.EndTime) || v.ValidFrom.After(q.UseFrom) || v.ValidUntil.Before(q.UseUntil) {
			return nil, errNearbyResponse
		}
		seen[item.Id] = true
		byShop[item.ShopId] = append(byShop[item.ShopId], v)
	}
	for _, vouchers := range byShop {
		slices.SortFunc(vouchers, func(a, b seckill.AvailableVoucher) int { return cmp.Compare(a.ID, b.ID) })
	}
	return byShop, nil
}

package codec

import (
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/shop/rpc/shoppb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/shop"
	"time"
)

func EncodeRecord(p shop.Record) *shoppb.Record {
	return &shoppb.Record{Id: p.ID, Name: p.Name, TypeId: p.TypeID, Images: p.Images, Area: p.Area, Address: p.Address,
		X: p.X, Y: p.Y, AvgPrice: p.AvgPrice, Sold: p.Sold, Comments: p.Comments, Score: p.Score, OpenHours: p.OpenHours,
		CreateTime: encodeTime(p.CreatedAt), UpdateTime: encodeTime(p.UpdatedAt)}
}

func DecodeRecord(p *shoppb.Record) shop.Record {
	return shop.Record{ID: p.Id, Name: p.Name, TypeID: p.TypeId, Images: p.Images, Area: p.Area, Address: p.Address,
		X: p.X, Y: p.Y, AvgPrice: p.AvgPrice, Sold: p.Sold, Comments: p.Comments, Score: p.Score, OpenHours: p.OpenHours,
		CreatedAt: decodeTime(p.CreateTime), UpdatedAt: decodeTime(p.UpdateTime)}
}

func EncodePatch(p shop.WriteRequest) *shoppb.WriteRequest {
	return &shoppb.WriteRequest{Id: p.ID, Name: p.Name, TypeId: p.TypeID, Images: p.Images, Area: p.Area, Address: p.Address,
		X: p.X, Y: p.Y, AvgPrice: p.AvgPrice, OpenHours: p.OpenHours}
}

func DecodePatch(p *shoppb.WriteRequest) shop.Patch {
	return shop.Patch{Name: p.Name, TypeID: p.TypeId, Images: p.Images, Area: p.Area, Address: p.Address,
		X: p.X, Y: p.Y, AvgPrice: p.AvgPrice, OpenHours: p.OpenHours}
}

func encodeTime(t *time.Time) *string {
	if t == nil {
		return nil
	}
	value := t.Format(time.RFC3339Nano)
	return &value
}

func decodeTime(value *string) *time.Time {
	if value == nil {
		return nil
	}
	t, err := time.Parse(time.RFC3339Nano, *value)
	if err != nil {
		return nil
	}
	return &t
}

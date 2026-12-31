package codec

import (
	"reflect"
	"testing"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/tradepb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/growth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/seckill"
	"google.golang.org/protobuf/proto"
)

func TestGrowthDashboardRoundTrip(t *testing.T) {
	d := seckill.ShopDashboard{
		ShopID: 7, Date: "2028-02-29", Cutoff: time.UnixMilli(1727373483123).UTC(), Simulated: true,
		Differences: []seckill.GrowthDifference{},
	}
	check := func() {
		t.Helper()
		buf, err := proto.Marshal(EncodeShopDashboard(d))
		if err != nil {
			t.Fatal(err)
		}
		var wire tradepb.ShopDashboard
		if err := proto.Unmarshal(buf, &wire); err != nil {
			t.Fatal(err)
		}
		got, err := DecodeShopDashboard(&wire)
		if err != nil || !reflect.DeepEqual(got, d) {
			t.Fatalf("dashboard lost fields: %+v (%v)", got, err)
		}
	}
	check()
	d.POSAvailable, d.Interviewed = true, true
	d.ObservedExposure = growth.Metric{Users: 1, Count: 2}
	d.Occurred = growth.Funnel{
		Exposure: &d.ObservedExposure, Claimed: &growth.Metric{Users: 1, Count: 1},
		Captured: &growth.Metric{AmountCents: new(int64)}, Redeemed: &growth.Metric{AmountCents: new(int64(150))},
		Refunded: &growth.Metric{AmountCents: new(int64(75))}, Reversed: &growth.Metric{AmountCents: new(int64(150))},
		FinancialReversal: &growth.Metric{AmountCents: new(int64(10))}, DenominatorUsers: new(uint64(1)),
		NetCents: new(int64(-75)), NetRedemptions: new(int64),
	}
	d.Cohort = growth.Funnel{Claimed: &growth.Metric{}, DenominatorUsers: new(uint64)}
	d.Reviews = seckill.ReviewSummary{Total: 3, Stars: [5]uint64{1, 0, 0, 0, 1}, AfterSale: 2, Reversed: 1, Valid: 2, Average: new(3.0)}
	d.Differences = []seckill.GrowthDifference{{OrderRef: "0123456789abcdef", Kind: "missing_capture", ExpectedCents: new(int64), ActualCents: nil}, {Kind: "exposure_unsealed"}}
	check()
	bad := EncodeShopDashboard(d)
	bad.Differences[0].OrderRef = "V2-01-ABCDEFGHIJKLMNOPQRSTUVWXYZ"
	if _, err := DecodeShopDashboard(bad); err == nil {
		t.Fatal("raw order reference accepted")
	}
	bad = EncodeShopDashboard(d)
	bad.Reviews.Stars = nil
	if _, err := DecodeShopDashboard(bad); err == nil {
		t.Fatal("incomplete review summary accepted")
	}
}

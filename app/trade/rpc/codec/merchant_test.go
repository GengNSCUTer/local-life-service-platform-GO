package codec

import (
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/tradepb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/seckill"
	"google.golang.org/protobuf/proto"
)

func TestMerchantDailyWireRoundTrip(t *testing.T) {
	now := time.Now().UTC()
	for _, want := range []seckill.DailyReport{
		{ShopID: math.MaxUint64, Date: "2026-12-30", JournalStatus: "unavailable",
			Entries: []seckill.DailyEntry{}, Differences: []seckill.DailyDifference{}},
		{ShopID: 1, Date: "2026-12-31", JournalStatus: "available",
			Captured: &seckill.DailyTotal{}, Refunded: &seckill.DailyTotal{Count: 1, AmountCents: 300}, NetCents: new(int64(-300)),
			Redeemed: seckill.DailyTotal{Count: 2, AmountCents: 600}, PaidUnused: seckill.DailyTotal{Count: 3, AmountCents: 900},
			RefundPending: seckill.DailyTotal{Count: 4, AmountCents: 1200},
			Entries: []seckill.DailyEntry{
				{OrderID: "order", PaymentID: "payment", Kind: "reversal", JournalID: math.MaxUint64, ReversalOf: math.MaxUint64 - 1,
					AmountKnown: true, AmountCents: 300, OccurredAt: &now, RecordedAt: new(now.Add(time.Hour))},
				{OrderID: "second", PaymentID: "p2", Kind: "redeemed", ReceiptID: math.MaxUint64 - 2},
			},
			Differences: []seckill.DailyDifference{
				{OrderID: "order", PaymentID: "payment", Kind: "amount", JournalID: math.MaxUint64, ExpectedCents: new(int64(300)), ActualCents: new(int64(0))},
				{Kind: "unknown"},
			}},
		{ShopID: 2, Date: "2026-12-31", Complete: true, JournalStatus: "available",
			Captured: &seckill.DailyTotal{}, Refunded: &seckill.DailyTotal{}, NetCents: new(int64(0)),
			Entries: []seckill.DailyEntry{}, Differences: []seckill.DailyDifference{}},
	} {
		data, err := proto.Marshal(EncodeDailyReport(want))
		if err != nil {
			t.Fatal(err)
		}
		var wire tradepb.DailyReport
		if err := proto.Unmarshal(data, &wire); err != nil {
			t.Fatal(err)
		}
		if got := DecodeDailyReport(&wire); !reflect.DeepEqual(got, want) {
			t.Fatalf("daily report changed after RPC: got %+v, want %+v", got, want)
		}
	}
}

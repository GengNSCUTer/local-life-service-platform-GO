package codec

import (
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/tradepb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/seckill"
)

func encodeTotal(t *seckill.DailyTotal) *tradepb.DailyTotal {
	if t == nil {
		return nil
	}
	return &tradepb.DailyTotal{Count: t.Count, AmountCents: t.AmountCents}
}

func decodeTotal(t *tradepb.DailyTotal) seckill.DailyTotal {
	return seckill.DailyTotal{Count: t.GetCount(), AmountCents: t.GetAmountCents()}
}

func EncodeDailyReport(r seckill.DailyReport) *tradepb.DailyReport {
	out := &tradepb.DailyReport{
		ShopId: r.ShopID, Date: r.Date, Complete: r.Complete, JournalStatus: r.JournalStatus,
		Captured: encodeTotal(r.Captured), Refunded: encodeTotal(r.Refunded), NetCents: r.NetCents,
		Redeemed: encodeTotal(&r.Redeemed), PaidUnused: encodeTotal(&r.PaidUnused), RefundPending: encodeTotal(&r.RefundPending),
		Entries:     make([]*tradepb.DailyEntry, 0, len(r.Entries)),
		Differences: make([]*tradepb.DailyDifference, 0, len(r.Differences)),
	}
	for _, e := range r.Entries {
		out.Entries = append(out.Entries, &tradepb.DailyEntry{
			OrderId: e.OrderID, PaymentId: e.PaymentID, Kind: e.Kind,
			JournalId: e.JournalID, ReversalOf: e.ReversalOf, ReceiptId: e.ReceiptID,
			AmountCents: e.AmountCents, AmountKnown: e.AmountKnown,
			OccurredAt: encodeTime(e.OccurredAt), RecordedAt: encodeTime(e.RecordedAt),
		})
	}
	for _, d := range r.Differences {
		out.Differences = append(out.Differences, &tradepb.DailyDifference{
			OrderId: d.OrderID, PaymentId: d.PaymentID, Kind: d.Kind,
			JournalId: d.JournalID, ExpectedCents: d.ExpectedCents, ActualCents: d.ActualCents,
		})
	}
	return out
}

func DecodeDailyReport(r *tradepb.DailyReport) seckill.DailyReport {
	out := seckill.DailyReport{
		ShopID: r.ShopId, Date: r.Date, Complete: r.Complete, JournalStatus: r.JournalStatus,
		NetCents: r.NetCents, Redeemed: decodeTotal(r.Redeemed),
		PaidUnused: decodeTotal(r.PaidUnused), RefundPending: decodeTotal(r.RefundPending),
		Entries:     make([]seckill.DailyEntry, 0, len(r.Entries)),
		Differences: make([]seckill.DailyDifference, 0, len(r.Differences)),
	}
	// Preserve an unknown cash total separately from a known zero.
	if r.Captured != nil {
		out.Captured = new(decodeTotal(r.Captured))
	}
	if r.Refunded != nil {
		out.Refunded = new(decodeTotal(r.Refunded))
	}
	for _, e := range r.Entries {
		out.Entries = append(out.Entries, seckill.DailyEntry{
			OrderID: e.OrderId, PaymentID: e.PaymentId, Kind: e.Kind,
			JournalID: e.JournalId, ReversalOf: e.ReversalOf, ReceiptID: e.ReceiptId,
			AmountCents: e.AmountCents, AmountKnown: e.AmountKnown,
			OccurredAt: decodeTime(e.OccurredAt), RecordedAt: decodeTime(e.RecordedAt),
		})
	}
	for _, d := range r.Differences {
		out.Differences = append(out.Differences, seckill.DailyDifference{
			OrderID: d.OrderId, PaymentID: d.PaymentId, Kind: d.Kind,
			JournalID: d.JournalId, ExpectedCents: d.ExpectedCents, ActualCents: d.ActualCents,
		})
	}
	return out
}

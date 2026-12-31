package codec

import (
	"encoding/hex"
	"errors"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/tradepb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/growth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/seckill"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func encodeMetric(m *growth.Metric) *tradepb.GrowthMetric {
	if m == nil {
		return nil
	}
	return &tradepb.GrowthMetric{Users: m.Users, Count: m.Count, AmountCents: m.AmountCents}
}

func decodeMetric(m *tradepb.GrowthMetric) *growth.Metric {
	if m == nil {
		return nil
	}
	return &growth.Metric{Users: m.Users, Count: m.Count, AmountCents: m.AmountCents}
}

func encodeFunnel(f growth.Funnel) *tradepb.GrowthFunnel {
	return &tradepb.GrowthFunnel{
		Exposure: encodeMetric(f.Exposure), Claimed: encodeMetric(f.Claimed), Captured: encodeMetric(f.Captured),
		Redeemed: encodeMetric(f.Redeemed), Refunded: encodeMetric(f.Refunded), Reversed: encodeMetric(f.Reversed),
		FinancialReversal: encodeMetric(f.FinancialReversal), DenominatorUsers: f.DenominatorUsers,
		NetCents: f.NetCents, NetRedemptions: f.NetRedemptions,
	}
}

func decodeFunnel(f *tradepb.GrowthFunnel) growth.Funnel {
	return growth.Funnel{
		Exposure: decodeMetric(f.Exposure), Claimed: decodeMetric(f.Claimed), Captured: decodeMetric(f.Captured),
		Redeemed: decodeMetric(f.Redeemed), Refunded: decodeMetric(f.Refunded), Reversed: decodeMetric(f.Reversed),
		FinancialReversal: decodeMetric(f.FinancialReversal), DenominatorUsers: f.DenominatorUsers,
		NetCents: f.NetCents, NetRedemptions: f.NetRedemptions,
	}
}

func EncodeShopDashboard(d seckill.ShopDashboard) *tradepb.ShopDashboard {
	r := d.Reviews
	out := &tradepb.ShopDashboard{
		ShopId: d.ShopID, Date: d.Date, Cutoff: timestamppb.New(d.Cutoff),
		Simulated: d.Simulated, PosAvailable: d.POSAvailable, Interviewed: d.Interviewed,
		ObservedExposure: encodeMetric(&d.ObservedExposure), Occurred: encodeFunnel(d.Occurred), Cohort: encodeFunnel(d.Cohort),
		Reviews: &tradepb.ReviewSummary{Total: r.Total, Stars: r.Stars[:], AfterSale: r.AfterSale, Reversed: r.Reversed, Valid: r.Valid, Average: r.Average},
	}
	for _, diff := range d.Differences {
		out.Differences = append(out.Differences, &tradepb.GrowthDifference{
			OrderRef: diff.OrderRef, Kind: diff.Kind, ExpectedCents: diff.ExpectedCents, ActualCents: diff.ActualCents,
		})
	}
	return out
}

func DecodeShopDashboard(d *tradepb.ShopDashboard) (seckill.ShopDashboard, error) {
	r := d.GetReviews()
	if !d.GetCutoff().IsValid() || d.ObservedExposure == nil || d.Occurred == nil || d.Cohort == nil || len(r.GetStars()) != 5 {
		return seckill.ShopDashboard{}, errors.New("incomplete shop dashboard")
	}
	out := seckill.ShopDashboard{
		ShopID: d.ShopId, Date: d.Date, Cutoff: d.Cutoff.AsTime(),
		Simulated: d.Simulated, POSAvailable: d.PosAvailable, Interviewed: d.Interviewed,
		ObservedExposure: *decodeMetric(d.ObservedExposure), Occurred: decodeFunnel(d.Occurred), Cohort: decodeFunnel(d.Cohort),
		Reviews:     seckill.ReviewSummary{Total: r.Total, Stars: [5]uint64(r.Stars), AfterSale: r.AfterSale, Reversed: r.Reversed, Valid: r.Valid, Average: r.Average},
		Differences: make([]seckill.GrowthDifference, 0, len(d.Differences)),
	}
	for _, diff := range d.Differences {
		// Only the truncated digest may cross the HTTP boundary.
		ref := diff.GetOrderRef()
		if _, err := hex.DecodeString(ref); err != nil || (ref != "" && len(ref) != 16) || diff.GetKind() == "" {
			return seckill.ShopDashboard{}, errors.New("invalid dashboard difference")
		}
		out.Differences = append(out.Differences, seckill.GrowthDifference{
			OrderRef: ref, Kind: diff.Kind, ExpectedCents: diff.ExpectedCents, ActualCents: diff.ActualCents,
		})
	}
	return out, nil
}

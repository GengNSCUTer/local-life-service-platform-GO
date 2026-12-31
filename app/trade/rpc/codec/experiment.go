package codec

import (
	"errors"
	"math"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/tradepb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/growth"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func encodeExperimentArm(a growth.ArmFacts) *tradepb.ExperimentArmFacts {
	return &tradepb.ExperimentArmFacts{
		Users: a.Users, ObservedExposedUsers: a.ObservedExposedUsers, ExposedUsers: a.ExposedUsers,
		OfferUsers: a.OfferUsers, ClaimedUsers: a.ClaimedUsers, RedeemedUsers: a.RedeemedUsers,
		Midday: a.Midday, OffPeak: a.OffPeak, Evening: a.Evening, AllDay: a.AllDay,
		SubsidyCents: a.SubsidyCents, PaidCents: a.PaidCents,
	}
}

func decodeExperimentArm(a *tradepb.ExperimentArmFacts) growth.ArmFacts {
	return growth.ArmFacts{
		Users: a.Users, ObservedExposedUsers: a.ObservedExposedUsers, ExposedUsers: a.ExposedUsers,
		OfferUsers: a.OfferUsers, ClaimedUsers: a.ClaimedUsers, RedeemedUsers: a.RedeemedUsers,
		Midday: a.Midday, OffPeak: a.OffPeak, Evening: a.Evening, AllDay: a.AllDay,
		SubsidyCents: a.SubsidyCents, PaidCents: a.PaidCents,
	}
}

func EncodeExperimentReport(r growth.Report) *tradepb.ExperimentReport {
	out := &tradepb.ExperimentReport{
		ShopId: r.ShopID, ExperimentId: r.ExperimentID, VoucherId: r.VoucherID, RuleVersion: r.RuleVersion,
		StartsAt: timestamppb.New(r.StartsAt), ObserveUntil: timestamppb.New(r.ObserveUntil), DataCutoff: timestamppb.New(r.DataCutoff),
		MinPerArm: r.MinPerArm, Scope: r.Scope, TimeZone: r.TimeZone, Simulated: r.Simulated, Inventory: r.Inventory,
		Control: encodeExperimentArm(r.Control), Treatment: encodeExperimentArm(r.Treatment), Reasons: r.Reasons,
	}
	if b := r.Bootstrap; b != nil {
		out.Bootstrap = &tradepb.ExperimentBootstrap{
			Seed: b.Seed, Stream: b.Stream, Draws: uint32(b.Draws),
			OffPeakInterval: b.OffPeak95[:], AllDayInterval: b.AllDay95[:],
		}
	}
	if e := r.Estimate; e != nil {
		out.Estimate = &tradepb.ExperimentIncrement{OffPeak: e.OffPeak, CentsPerOffPeak: e.CentsPerOffPeak, AllDay: e.AllDay}
	}
	return out
}

func validExperimentArm(a *tradepb.ExperimentArmFacts) bool {
	return a != nil && len(a.ProtoReflect().GetUnknown()) == 0 &&
		a.ObservedExposedUsers <= a.Users && (a.ExposedUsers == nil || *a.ExposedUsers == a.ObservedExposedUsers) &&
		a.OfferUsers <= a.Users && a.ClaimedUsers <= a.Users && a.RedeemedUsers <= a.Users
}

func validInterval(v []float64) bool {
	return len(v) == 2 && v[0] <= v[1] && !math.IsInf(v[0], 0) && !math.IsInf(v[1], 0)
}

func validIncrease(value float64) bool {
	return value > 0 && value <= math.MaxFloat64
}

func DecodeExperimentReport(r *tradepb.ExperimentReport) (growth.Report, error) {
	if r.GetShopId() == 0 || r.ExperimentId == 0 || r.VoucherId == 0 || r.RuleVersion == 0 ||
		len(r.ProtoReflect().GetUnknown()) != 0 || !r.StartsAt.IsValid() || !r.ObserveUntil.IsValid() || !r.DataCutoff.IsValid() ||
		!r.StartsAt.AsTime().Before(r.ObserveUntil.AsTime()) || !validExperimentArm(r.Control) || !validExperimentArm(r.Treatment) ||
		!r.Simulated || r.Scope != "platform_same_shop_net_redemptions" || r.TimeZone != "Asia/Shanghai" ||
		(r.Inventory != "clear" && r.Inventory != "affected" && r.Inventory != "unknown") {
		return growth.Report{}, errors.New("invalid experiment report")
	}
	// Only public reason codes may cross the HTTP boundary.
	for _, reason := range r.Reasons {
		switch reason {
		case "observation_open", "minimum_unset", "insufficient_sample", "inventory_affected", "inventory_unknown",
			"exposure_unknown", "incomplete_evidence", "bootstrap_limit":
			if r.Bootstrap != nil {
				return growth.Report{}, errors.New("intervals without complete evidence")
			}
		case "off_peak_unproven":
			if r.Bootstrap == nil || r.Estimate != nil {
				return growth.Report{}, errors.New("inconsistent off-peak evidence")
			}
		case "all_day_unproven":
			if r.Estimate == nil || r.Estimate.AllDay != nil {
				return growth.Report{}, errors.New("inconsistent all-day evidence")
			}
		default:
			return growth.Report{}, errors.New("unknown experiment report reason")
		}
	}
	out := growth.Report{
		ShopID: r.ShopId, ExperimentID: r.ExperimentId, VoucherID: r.VoucherId, RuleVersion: r.RuleVersion,
		StartsAt: r.StartsAt.AsTime(), ObserveUntil: r.ObserveUntil.AsTime(), DataCutoff: r.DataCutoff.AsTime(),
		MinPerArm: r.MinPerArm, Scope: r.Scope, TimeZone: r.TimeZone, Simulated: r.Simulated, Inventory: r.Inventory,
		Control: decodeExperimentArm(r.Control), Treatment: decodeExperimentArm(r.Treatment), Reasons: append([]string{}, r.Reasons...),
	}
	if b := r.Bootstrap; b != nil {
		if len(b.ProtoReflect().GetUnknown()) != 0 || b.Draws == 0 || !validInterval(b.OffPeakInterval) || !validInterval(b.AllDayInterval) ||
			r.MinPerArm == 0 || r.Control.Users < r.MinPerArm || r.Treatment.Users < r.MinPerArm ||
			r.Control.ExposedUsers == nil || r.Treatment.ExposedUsers == nil || r.Inventory != "clear" || out.DataCutoff.Before(out.ObserveUntil) {
			return growth.Report{}, errors.New("invalid experiment intervals")
		}
		out.Bootstrap = &growth.Bootstrap{
			Seed: b.Seed, Stream: b.Stream, Draws: int(b.Draws),
			OffPeak95: [2]float64(b.OffPeakInterval), AllDay95: [2]float64(b.AllDayInterval),
		}
	}
	if e := r.Estimate; e != nil {
		if len(e.ProtoReflect().GetUnknown()) != 0 || out.Bootstrap == nil || out.Bootstrap.OffPeak95[0] <= 0 ||
			!validIncrease(e.OffPeak) || !(e.CentsPerOffPeak >= 0 && e.CentsPerOffPeak <= math.MaxFloat64) ||
			(e.AllDay != nil && (out.Bootstrap.AllDay95[0] <= 0 || !validIncrease(*e.AllDay))) {
			return growth.Report{}, errors.New("invalid experiment estimate")
		}
		out.Estimate = &growth.Increment{OffPeak: e.OffPeak, CentsPerOffPeak: e.CentsPerOffPeak, AllDay: e.AllDay}
	}
	return out, nil
}

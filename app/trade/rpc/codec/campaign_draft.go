package codec

import (
	"math"
	"slices"
	"time"

	pb "github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/tradepb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/growth"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func EncodeCampaignDraft(d growth.CampaignDraft) *pb.CampaignDraft {
	x := d.Diagnosis
	f := x.Dashboard
	diagnosis := &pb.CampaignDiagnosis{
		ShopId: x.ShopID, ExperimentId: x.ExperimentID, RuleVersion: x.RuleVersion, ReferenceExperimentId: x.ReferenceExperimentID,
		Date: x.Date, TimeZone: x.TimeZone, Simulated: x.Simulated, Reasons: x.Reasons,
		TargetSaleAvailable: &x.TargetSaleAvailable,
		Dashboard: &pb.CampaignDashboardFacts{
			Source: f.Source, StartsAt: timestamppb.New(f.StartsAt), EndsAt: timestamppb.New(f.EndsAt), Cutoff: timestamppb.New(f.Cutoff),
			ObservedExposureUsers: &f.ObservedExposureUsers, ObservedExposureCount: &f.ObservedExposureCount, ExposureSealed: &f.ExposureSealed,
			Claimed: f.Claimed, Captured: f.Captured, Refunded: f.Refunded, FinancialReversals: f.FinancialReversals,
			Redeemed: f.Redeemed, Reversed: f.Reversed, NetRedemptions: f.NetRedemptions,
			Differences: new(uint32(f.Differences)), PaymentDifferences: new(uint32(f.PaymentDifferences)),
		},
	}
	if r := x.Reference; r != nil {
		diagnosis.Reference = &pb.CampaignReferenceFacts{
			Source: r.Source, ExperimentId: r.ExperimentID, RuleVersion: r.RuleVersion,
			StartsAt: timestamppb.New(r.StartsAt), ObserveUntil: timestamppb.New(r.ObserveUntil), DataCutoff: timestamppb.New(r.DataCutoff),
			Inventory: r.Inventory, MinPerArm: &r.MinPerArm, ControlUsers: &r.ControlUsers, TreatmentUsers: &r.TreatmentUsers,
			OffPeakSupported: &r.OffPeakSupported, LiftSupported: &r.LiftSupported,
		}
	}
	out := &pb.CampaignDraft{Diagnosis: diagnosis, Tools: d.Tools, Fallback: d.Fallback}
	if d.Form != nil {
		out.Form = EncodeCampaignForm(*d.Form)
	}
	return out
}

func campaignDashboard(f *pb.CampaignDashboardFacts, date string) (growth.DashboardFacts, error) {
	if f == nil || len(f.ProtoReflect().GetUnknown()) != 0 || f.Source != "GetShopDashboard.occurred" ||
		!campaignStamp(f.StartsAt) || !campaignStamp(f.EndsAt) || !campaignStamp(f.Cutoff) ||
		f.PaymentDifferences == nil || f.Differences == nil || *f.PaymentDifferences > *f.Differences ||
		f.ExposureSealed == nil || f.ObservedExposureUsers == nil || f.ObservedExposureCount == nil ||
		*f.ObservedExposureUsers > *f.ObservedExposureCount || (*f.ObservedExposureUsers == 0) != (*f.ObservedExposureCount == 0) {
		return growth.DashboardFacts{}, growth.ErrInvalidExperiment
	}
	zone, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		return growth.DashboardFacts{}, err
	}
	start, err := time.ParseInLocation(time.DateOnly, date, zone)
	end := start.AddDate(0, 0, 1)
	if err != nil || !start.Equal(f.StartsAt.AsTime()) || !end.Equal(f.EndsAt.AsTime()) ||
		(*f.ExposureSealed && f.Cutoff.AsTime().Before(end)) {
		return growth.DashboardFacts{}, growth.ErrInvalidExperiment
	}
	if f.GetRedeemed() > math.MaxInt64 || f.GetReversed() > math.MaxInt64 ||
		f.NetRedemptions != nil && (f.Redeemed == nil || f.Reversed == nil ||
			*f.NetRedemptions != int64(*f.Redeemed)-int64(*f.Reversed)) {
		return growth.DashboardFacts{}, growth.ErrInvalidExperiment
	}
	return growth.DashboardFacts{
		Source: f.Source, StartsAt: start, EndsAt: end, Cutoff: f.Cutoff.AsTime(),
		ObservedExposureUsers: *f.ObservedExposureUsers, ObservedExposureCount: *f.ObservedExposureCount, ExposureSealed: *f.ExposureSealed,
		Claimed: f.Claimed, Captured: f.Captured, Refunded: f.Refunded, FinancialReversals: f.FinancialReversals,
		Redeemed: f.Redeemed, Reversed: f.Reversed, NetRedemptions: f.NetRedemptions,
		Differences: int(*f.Differences), PaymentDifferences: int(*f.PaymentDifferences),
	}, nil
}

func campaignReference(r *pb.CampaignReferenceFacts, id uint64) (*growth.ReferenceFacts, error) {
	if r == nil && id == 0 {
		return nil, nil
	}
	if id == 0 || r.GetExperimentId() != id || len(r.ProtoReflect().GetUnknown()) != 0 || r.Source != "GetExperimentReport" || r.RuleVersion == 0 ||
		!campaignStamp(r.StartsAt) || !campaignStamp(r.ObserveUntil) || !campaignStamp(r.DataCutoff) ||
		!r.StartsAt.AsTime().Before(r.ObserveUntil.AsTime()) ||
		(r.Inventory != "clear" && r.Inventory != "affected" && r.Inventory != "unknown") ||
		r.MinPerArm == nil || r.ControlUsers == nil || r.TreatmentUsers == nil ||
		r.OffPeakSupported == nil || r.LiftSupported == nil || (*r.LiftSupported && !*r.OffPeakSupported) ||
		(*r.OffPeakSupported && (r.Inventory != "clear" || *r.MinPerArm == 0 ||
			*r.ControlUsers < *r.MinPerArm || *r.TreatmentUsers < *r.MinPerArm || r.DataCutoff.AsTime().Before(r.ObserveUntil.AsTime()))) {
		return nil, growth.ErrInvalidExperiment
	}
	return &growth.ReferenceFacts{
		Source: r.Source, ExperimentID: r.ExperimentId, RuleVersion: r.RuleVersion,
		StartsAt: r.StartsAt.AsTime(), ObserveUntil: r.ObserveUntil.AsTime(), DataCutoff: r.DataCutoff.AsTime(),
		Inventory: r.Inventory, MinPerArm: *r.MinPerArm, ControlUsers: *r.ControlUsers, TreatmentUsers: *r.TreatmentUsers,
		OffPeakSupported: *r.OffPeakSupported, LiftSupported: *r.LiftSupported,
	}, nil
}

func DecodeCampaignDraft(d *pb.CampaignDraft, shop, experiment uint64, date string) (growth.CampaignDraft, error) {
	x := d.GetDiagnosis()
	if shop == 0 || experiment == 0 || x == nil || x.TargetSaleAvailable == nil ||
		len(d.ProtoReflect().GetUnknown()) != 0 || len(x.ProtoReflect().GetUnknown()) != 0 ||
		x.ShopId != shop || x.ExperimentId != experiment || x.RuleVersion == 0 || x.ReferenceExperimentId == experiment ||
		x.Date != date || !ValidCampaignDate(date) || x.TimeZone != "Asia/Shanghai" || !x.Simulated {
		return growth.CampaignDraft{}, growth.ErrInvalidExperiment
	}
	f, err := campaignDashboard(x.Dashboard, date)
	if err != nil {
		return growth.CampaignDraft{}, err
	}
	r, err := campaignReference(x.Reference, x.ReferenceExperimentId)
	if err != nil {
		return growth.CampaignDraft{}, err
	}
	out := growth.CampaignDraft{Tools: d.Tools, Fallback: d.Fallback, Diagnosis: growth.Diagnosis{
		ShopID: shop, ExperimentID: experiment, RuleVersion: x.RuleVersion, ReferenceExperimentID: x.ReferenceExperimentId,
		TargetSaleAvailable: *x.TargetSaleAvailable,
		Date:                date, TimeZone: x.TimeZone, Simulated: x.Simulated, Reasons: append([]string{}, x.Reasons...), Dashboard: f, Reference: r,
	}}
	// Require the exact ordered blockers and executed tool prefix. Missing
	// evidence must not turn into a recommendation during transport.
	if !out.Diagnosis.ValidReasons() {
		return growth.CampaignDraft{}, growth.ErrInvalidExperiment
	}
	tools := growth.AssistantTools()
	called := slices.Equal(d.Tools, tools)
	if !called && !slices.Equal(d.Tools, tools[:2]) {
		return growth.CampaignDraft{}, growth.ErrInvalidExperiment
	}
	if len(x.Reasons) > 0 {
		// Only current availability is checked again after the model.
		if d.Form != nil || d.Fallback != "evidence_blocked" ||
			(called && (len(x.Reasons) != 1 || x.Reasons[0] != "target_sale_unavailable")) {
			return growth.CampaignDraft{}, growth.ErrInvalidExperiment
		}
		return out, nil
	}
	if !called && d.Fallback != "model_timeout" && d.Fallback != "model_unavailable" {
		return growth.CampaignDraft{}, growth.ErrInvalidExperiment
	}
	switch d.Fallback {
	case "":
		form, err := DecodeCampaignForm(d.Form, shop, experiment)
		if err != nil || form.RuleVersion != x.RuleVersion {
			return growth.CampaignDraft{}, growth.ErrInvalidExperiment
		}
		out.Form = &form
	case "manual", "model_timeout", "model_unavailable", "model_rejected":
		if d.Form != nil {
			return growth.CampaignDraft{}, growth.ErrInvalidExperiment
		}
	default:
		return growth.CampaignDraft{}, growth.ErrInvalidExperiment
	}
	return out, nil
}

package codec

import (
	"math"
	"regexp"
	"time"

	pb "github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/tradepb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/growth"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var (
	approvalID     = regexp.MustCompile("^[0-9a-f]{32}$")
	approvalDigest = regexp.MustCompile("^[0-9a-f]{64}$")
)

func ValidCampaignProof(id, digest string) bool {
	return approvalID.MatchString(id) && approvalDigest.MatchString(digest)
}

func ValidCampaignDate(date string) bool {
	t, err := time.Parse(time.DateOnly, date)
	return err == nil && t.Year() >= 1000
}

func campaignStamp(t *timestamppb.Timestamp) bool {
	return t.IsValid() && len(t.ProtoReflect().GetUnknown()) == 0 && t.Nanos%1e6 == 0 && t.AsTime().Year() >= 1000
}

func EncodeCampaignForm(f growth.CampaignForm) *pb.CampaignForm {
	return &pb.CampaignForm{
		ShopId: f.ShopID, ExperimentId: f.ExperimentID, VoucherId: f.VoucherID, RuleVersion: f.RuleVersion, Segment: string(f.Segment),
		StartsAt: timestamppb.New(f.StartsAt), ClaimUntil: timestamppb.New(f.ClaimUntil), ObserveUntil: timestamppb.New(f.ObserveUntil),
		BudgetCents: f.BudgetCents, DiscountCents: f.DiscountCents, QuotaCount: f.QuotaCount,
	}
}

// ValidCampaignForm checks the public policy bounds at both boundaries.
// Trade rechecks the locked policy and owner for preview and publication.
func ValidCampaignForm(f growth.CampaignForm, shop, experiment uint64) bool {
	for _, t := range []time.Time{f.StartsAt, f.ClaimUntil, f.ObserveUntil} {
		if t.Location() != time.UTC || t.Year() < 1000 || t.Year() > 9999 || t.Nanosecond()%1e6 != 0 {
			return false
		}
	}
	return shop != 0 && experiment != 0 && f.ShopID == shop && f.ExperimentID == experiment &&
		f.VoucherID != 0 && f.RuleVersion != 0 && f.BudgetCents == growth.BudgetCents &&
		f.DiscountCents == growth.DiscountCents && f.QuotaCount == growth.QuotaCount &&
		(f.Segment == growth.OffPeak || f.Segment == growth.NewCustomer || f.Segment == growth.Recall) &&
		f.StartsAt.Before(f.ClaimUntil) && !f.ObserveUntil.Before(f.ClaimUntil)
}

func DecodeCampaignForm(f *pb.CampaignForm, shop, experiment uint64) (growth.CampaignForm, error) {
	if f == nil || len(f.ProtoReflect().GetUnknown()) != 0 ||
		!campaignStamp(f.StartsAt) || !campaignStamp(f.ClaimUntil) || !campaignStamp(f.ObserveUntil) {
		return growth.CampaignForm{}, growth.ErrInvalidExperiment
	}
	form := growth.CampaignForm{
		ShopID: f.ShopId, ExperimentID: f.ExperimentId, VoucherID: f.VoucherId, RuleVersion: f.RuleVersion, Segment: growth.Segment(f.Segment),
		StartsAt: f.StartsAt.AsTime(), ClaimUntil: f.ClaimUntil.AsTime(), ObserveUntil: f.ObserveUntil.AsTime(),
		BudgetCents: f.BudgetCents, DiscountCents: f.DiscountCents, QuotaCount: f.QuotaCount,
	}
	if !ValidCampaignForm(form, shop, experiment) {
		return growth.CampaignForm{}, growth.ErrInvalidExperiment
	}
	return form, nil
}

func EncodeCampaignRules(r growth.CampaignRules) *pb.CampaignRules {
	return &pb.CampaignRules{Form: EncodeCampaignForm(r.Form()), ExpiresAt: timestamppb.New(r.ExpiresAt), Date: r.Date, ReferenceExperimentId: r.ReferenceExperimentID}
}

func DecodeCampaignRules(r *pb.CampaignRules, shop, experiment uint64) (growth.CampaignRules, error) {
	f, err := DecodeCampaignForm(r.GetForm(), shop, experiment)
	if err != nil || len(r.ProtoReflect().GetUnknown()) != 0 || !campaignStamp(r.ExpiresAt) ||
		!ValidCampaignDate(r.Date) || r.ReferenceExperimentId == experiment {
		return growth.CampaignRules{}, growth.ErrInvalidExperiment
	}
	return growth.CampaignRules{
		ShopID: f.ShopID, ExperimentID: f.ExperimentID, VoucherID: f.VoucherID, RuleVersion: f.RuleVersion, Segment: f.Segment,
		StartsAt: f.StartsAt, ClaimUntil: f.ClaimUntil, ObserveUntil: f.ObserveUntil,
		BudgetCents: f.BudgetCents, DiscountCents: f.DiscountCents, QuotaCount: f.QuotaCount,
		ExpiresAt: r.ExpiresAt.AsTime(), Date: r.Date, ReferenceExperimentID: r.ReferenceExperimentId,
	}, nil
}

func EncodeCampaignPreview(p growth.CampaignPreview) *pb.CampaignPreview {
	return &pb.CampaignPreview{RequestId: p.RequestID, Form: EncodeCampaignForm(p.Form), ApprovalId: p.ApprovalID,
		Digest: p.Digest, OriginalCents: p.OriginalCents, ExpiresAt: timestamppb.New(p.ExpiresAt)}
}

func DecodeCampaignPreview(p *pb.CampaignPreview, request string, want growth.CampaignForm) (growth.CampaignPreview, error) {
	f, err := DecodeCampaignForm(p.GetForm(), want.ShopID, want.ExperimentID)
	if err != nil || f != want || p.RequestId != request || len(p.ProtoReflect().GetUnknown()) != 0 ||
		!ValidCampaignProof(p.ApprovalId, p.Digest) || p.OriginalCents <= f.DiscountCents || p.OriginalCents > math.MaxInt64 ||
		!campaignStamp(p.ExpiresAt) || p.ExpiresAt.AsTime().After(f.StartsAt) {
		return growth.CampaignPreview{}, growth.ErrInvalidExperiment
	}
	return growth.CampaignPreview{RequestID: p.RequestId, Form: f, ApprovalID: p.ApprovalId,
		Digest: p.Digest, OriginalCents: p.OriginalCents, ExpiresAt: p.ExpiresAt.AsTime()}, nil
}

func EncodeCampaignReceipt(r growth.CampaignReceipt) *pb.CampaignReceipt {
	return &pb.CampaignReceipt{RequestId: r.RequestID, ShopId: r.ShopID, ExperimentId: r.ExperimentID,
		RuleVersion: r.RuleVersion, PublishedAt: timestamppb.New(r.PublishedAt)}
}

func DecodeCampaignReceipt(r *pb.CampaignReceipt, request string, f growth.CampaignForm) (growth.CampaignReceipt, error) {
	if r == nil || r.RequestId != request || r.ShopId != f.ShopID || r.ExperimentId != f.ExperimentID ||
		r.RuleVersion != f.RuleVersion || len(r.ProtoReflect().GetUnknown()) != 0 ||
		!campaignStamp(r.PublishedAt) || !r.PublishedAt.AsTime().Before(f.StartsAt) {
		return growth.CampaignReceipt{}, growth.ErrInvalidExperiment
	}
	return growth.CampaignReceipt{RequestID: r.RequestId, ShopID: r.ShopId, ExperimentID: r.ExperimentId,
		RuleVersion: r.RuleVersion, PublishedAt: r.PublishedAt.AsTime()}, nil
}

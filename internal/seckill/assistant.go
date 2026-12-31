package seckill

import (
	"context"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/growth"
)

// Bind one request to the current grant and policy before reading any
// evidence. No transaction or DB connection spans the advisor call.
func (s *Service) Draft(ctx context.Context, actorID, shopID, experimentID uint64, date string) (growth.CampaignDraft, error) {
	if !s.campaignEnabled {
		return growth.CampaignDraft{}, ErrCampaignDisabled
	}
	if !s.assistantEnabled {
		return growth.CampaignDraft{}, ErrAssistantDisabled
	}
	ctx, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	source := &campaignSource{orders: s, actorID: actorID}
	assistant, err := growth.NewAssistant(source, actorID, shopID, experimentID, date)
	if err != nil {
		return growth.CampaignDraft{}, err
	}
	source.ownerVersion, err = dailyOwner(s.db.WithContext(ctx), actorID, shopID)
	if err != nil {
		return growth.CampaignDraft{}, err
	}
	source.rules, err = s.CampaignRules(ctx, actorID, shopID, experimentID)
	if err != nil {
		return growth.CampaignDraft{}, err
	}
	draft, err := assistant.DraftCampaign(ctx, growth.LocalAdvisor{})
	if err != nil {
		return growth.CampaignDraft{}, err
	}
	if len(draft.Diagnosis.Reasons) != 0 {
		return draft, nil
	}
	return source.finishDraft(ctx, draft)
}

// Only the two read operations are exposed to growth. Neither the source
// nor the actor is included in the advisor's input.
type campaignSource struct {
	orders                *Service
	actorID, ownerVersion uint64
	rules                 growth.CampaignRules
}

func (s *campaignSource) matches(actorID, shopID, experimentID uint64) bool {
	return actorID == s.actorID && shopID == s.rules.ShopID && experimentID == s.rules.ExperimentID
}

func (s *campaignSource) checkOwner(ctx context.Context) error {
	version, err := dailyOwner(s.orders.db.WithContext(ctx), s.actorID, s.rules.ShopID)
	if err != nil {
		return err
	}
	if version != s.ownerVersion {
		return ErrRedemptionForbidden
	}
	return nil
}

// CheckCampaignSale validates the current owner and policy under Trade locks
// before reading the target voucher. Recheck the original grant version too.
func (s *campaignSource) checkSale(ctx context.Context) (bool, error) {
	available, err := growth.CheckCampaignSale(ctx, s.orders.db, s.actorID, s.rules)
	if err != nil {
		return false, err
	}
	if err := s.checkOwner(ctx); err != nil {
		return false, err
	}
	return s.orders.redemptionSalesEnabled && available, nil
}

// The grant, policy or stock may have changed during the advisor call.
func (s *campaignSource) finishDraft(ctx context.Context, draft growth.CampaignDraft) (growth.CampaignDraft, error) {
	available, err := s.checkSale(ctx)
	if err != nil {
		return growth.CampaignDraft{}, err
	}
	if !available {
		draft.BlockUnavailableSale()
	}
	return draft, nil
}

func (s *campaignSource) ReadAssistantRules(ctx context.Context, actorID, shopID, experimentID uint64) (growth.CampaignRules, error) {
	if !s.matches(actorID, shopID, experimentID) {
		return growth.CampaignRules{}, growth.ErrIneligible
	}
	current, err := s.orders.CampaignRules(ctx, actorID, shopID, experimentID)
	if err != nil {
		return growth.CampaignRules{}, err
	}
	if err := s.checkOwner(ctx); err != nil {
		return growth.CampaignRules{}, err
	}
	if current != s.rules {
		return growth.CampaignRules{}, growth.ErrConflict
	}
	return current, nil
}

func (s *campaignSource) ReadAssistantMetrics(ctx context.Context, actorID, shopID, experimentID uint64, date string) (growth.AssistantEvidence, error) {
	if !s.matches(actorID, shopID, experimentID) || date != s.rules.Date {
		return growth.AssistantEvidence{}, growth.ErrIneligible
	}
	d, err := s.orders.GetShopDashboard(ctx, actorID, shopID, date)
	if err != nil {
		return growth.AssistantEvidence{}, err
	}
	e := growth.AssistantEvidence{
		ShopID: d.ShopID, Date: d.Date, Cutoff: d.Cutoff, ObservedExposure: d.ObservedExposure, Occurred: d.Occurred,
		ExposureSealedAfterClose: d.exposureSealedAfterClose,
		ExperimentID:             experimentID,
		RuleVersion:              s.rules.RuleVersion,
		ReferenceExperimentID:    s.rules.ReferenceExperimentID,
	}
	for _, diff := range d.Differences {
		e.DifferenceKinds = append(e.DifferenceKinds, diff.Kind)
	}
	if e.ReferenceExperimentID != 0 {
		r, err := s.orders.GetExperimentReport(ctx, actorID, shopID, e.ReferenceExperimentID)
		if err != nil {
			return growth.AssistantEvidence{}, err
		}
		e.Reference = &r
	}
	// Keep historical inventory evidence separate from current availability.
	e.TargetSaleAvailable, err = s.checkSale(ctx)
	if err != nil {
		return growth.AssistantEvidence{}, err
	}
	return e, nil
}

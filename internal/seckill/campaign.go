package seckill

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/growth"
)

var (
	ErrCampaignDisabled  = errors.New("campaigns disabled")
	ErrAssistantDisabled = errors.New("campaign assistant disabled")
)

const campaignTimeout = 3 * time.Second

// EnableCampaign is startup-only, after the split Trade experiment checks.
// The manual form never needs an advisor, a dashboard or a prior experiment.
func (s *Service) EnableCampaign(ctx context.Context, assistant bool) error {
	if !s.experimentEnabled {
		return errors.New("TRADE_CAMPAIGN_ENABLED requires TRADE_EXPERIMENT_ENABLED")
	}
	if !s.paymentEnabled || s.paymentChannel != "simulated" {
		return errRedemptionPayment
	}
	for _, query := range []string{
		`SELECT experiment_id,shop_id,voucher_id,rule_version,segment,original_cents,discount_cents,quota_count,budget_cents,
			starts_at,claim_until,observe_until,historical_variance,minimum_difference,dashboard_date,reference_experiment_id,
			valid_from,expires_at,active FROM growth_campaign_policies LIMIT 0`,
		"SELECT experiment_id,user_id FROM growth_campaign_candidates LIMIT 0",
		`SELECT actor_id,request_hash,shop_id,experiment_id,rule_version,owner_version,nonce,form_hash,content_hash,
			created_at,expires_at,published_at FROM growth_campaign_approvals LIMIT 0`,
		`SELECT attempt_id,actor_id,request_hash,shop_id,experiment_id,rule_version,owner_version,action,result,
			created_at,finished_at FROM growth_campaign_audit LIMIT 0`,
	} {
		rows, err := s.db.WithContext(ctx).Raw(query).Rows()
		if err != nil {
			return fmt.Errorf("TRADE_CAMPAIGN_ENABLED requires Trade migration 036: %w", err)
		}
		if err := rows.Close(); err != nil {
			return err
		}
	}
	s.campaignEnabled, s.assistantEnabled = true, assistant
	return nil
}

func (s *Service) CampaignRules(ctx context.Context, actorID, shopID, experimentID uint64) (growth.CampaignRules, error) {
	if !s.campaignEnabled {
		return growth.CampaignRules{}, ErrCampaignDisabled
	}
	ctx, cancel := context.WithTimeout(ctx, campaignTimeout)
	defer cancel()
	return growth.ReadCampaignRules(ctx, s.db, actorID, shopID, experimentID)
}

func (s *Service) Preview(ctx context.Context, actorID uint64, requestID string, form growth.CampaignForm) (growth.CampaignPreview, error) {
	if !s.campaignEnabled {
		return growth.CampaignPreview{}, ErrCampaignDisabled
	}
	ctx, cancel := context.WithTimeout(ctx, campaignTimeout)
	defer cancel()
	out, err := growth.Preview(ctx, s.db, actorID, requestID, form)
	return out, campaignError(err)
}

func (s *Service) Publish(ctx context.Context, actorID uint64, confirmation growth.CampaignConfirmation) (growth.CampaignReceipt, error) {
	if !s.campaignEnabled {
		return growth.CampaignReceipt{}, ErrCampaignDisabled
	}
	ctx, cancel := context.WithTimeout(ctx, campaignTimeout)
	defer cancel()
	if !s.redemptionSalesEnabled {
		// Never call the write path during a pause, even for apparent retries.
		out, err := growth.ReplayCampaign(ctx, s.db, actorID, confirmation)
		if errors.Is(err, growth.ErrIneligible) {
			return growth.CampaignReceipt{}, ErrRedemptionDisabled
		}
		return out, err
	}
	out, err := growth.Publish(ctx, s.db, actorID, confirmation)
	return out, campaignError(err)
}

func campaignError(err error) error {
	if errors.Is(err, growth.ErrReportLimit) || errors.Is(err, growth.ErrOverflow) {
		return ErrDailyReportLimit
	}
	return err
}

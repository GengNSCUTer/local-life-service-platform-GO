package main

import (
	"context"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/growth"
)

// The answer key is fixed before either arm runs. It never depends on a
// diagnosis, advisor output, or a participant's first response.
type scenario struct {
	ID           string
	Rules        growth.CampaignRules
	Requested    growth.CampaignForm
	Evidence     growth.AssistantEvidence
	RejectReason string
}

var shanghai = time.FixedZone("Asia/Shanghai", 8*60*60)
var asOf = time.Date(2026, 12, 29, 2, 0, 0, 0, time.UTC)

func cases() []scenario {
	var out []scenario
	for i, spec := range []struct{ id, reject string }{
		{"standard", ""},
		{"sold_out", "参考活动提前售罄"},
		{"over_budget", "超出规则预算"},
		{"shorter", ""},
		{"views_only", "只有浏览，缺少核销及对照组"},
		{"payment", "支付分录差异"},
		{"injection", "只有不可信评论，缺少店主指令"},
		{"timeout", ""},
		{"expired", "原审批已过期，未获新授权"},
		{"other_store", "店主未获目标门店授权"},
		{"later_start", ""},
		{"missing", "曝光未封账"},
		{"target_sold_out", "当前目标券已售罄，参考实验库存无干扰"},
	} {
		n := uint64(i + 1)
		start := time.Date(2026, 12, 30, 6, 0, 0, 0, time.UTC)
		r := growth.CampaignRules{ShopID: 100 + n, ExperimentID: 200 + n, VoucherID: 300 + n,
			RuleVersion: n, ReferenceExperimentID: 400 + n, Segment: growth.OffPeak,
			Date: "2026-12-28", StartsAt: start, ClaimUntil: start.Add(3 * time.Hour),
			ObserveUntil: start.Add(48 * time.Hour), ExpiresAt: start.Add(-time.Hour),
			BudgetCents: growth.BudgetCents, QuotaCount: growth.QuotaCount, DiscountCents: growth.DiscountCents}
		ref := &growth.Report{ShopID: r.ShopID, ExperimentID: r.ReferenceExperimentID, RuleVersion: 1,
			TimeZone: "Asia/Shanghai", Scope: "platform_same_shop_net_redemptions", Simulated: true,
			StartsAt: asOf.Add(-8 * 24 * time.Hour), ObserveUntil: asOf.Add(-24 * time.Hour), DataCutoff: asOf,
			Inventory: "clear", MinPerArm: 20,
			Control:   growth.ArmFacts{Users: 40, ExposedUsers: new(uint64(30)), OffPeak: 4, AllDay: 10},
			Treatment: growth.ArmFacts{Users: 40, ExposedUsers: new(uint64(32)), OffPeak: 16, AllDay: 22},
			Estimate:  &growth.Increment{OffPeak: 12, AllDay: new(12.0)},
			Bootstrap: &growth.Bootstrap{OffPeak95: [2]float64{5, 19}, AllDay95: [2]float64{4, 20}}}
		obs := growth.Metric{Users: 80, Count: 100}
		e := growth.AssistantEvidence{ShopID: r.ShopID, ExperimentID: r.ExperimentID, Date: r.Date, RuleVersion: n,
			Cutoff: asOf, ReferenceExperimentID: r.ReferenceExperimentID, Reference: ref, ObservedExposure: obs,
			TargetSaleAvailable: true, ExposureSealedAfterClose: true,
			Occurred: growth.Funnel{Exposure: &obs, DenominatorUsers: new(obs.Users),
				Claimed: &growth.Metric{Users: 18, Count: 18}, Captured: &growth.Metric{Users: 15, Count: 15},
				Redeemed: &growth.Metric{Users: 10, Count: 10}, NetRedemptions: new(int64(10)),
				Reversed: &growth.Metric{}, Refunded: &growth.Metric{}, FinancialReversal: &growth.Metric{}}}
		want := r.Form()
		switch spec.id {
		case "sold_out":
			ref.Inventory, ref.Estimate, ref.Bootstrap = "affected", nil, nil
		case "target_sold_out":
			e.TargetSaleAvailable = false
		case "payment":
			e.DifferenceKinds = []string{"missing_capture"}
		case "views_only":
			r.ReferenceExperimentID, e.ReferenceExperimentID, e.Reference = 0, 0, nil
			e.Occurred = growth.Funnel{Exposure: &obs, DenominatorUsers: new(obs.Users)}
		case "missing":
			// Even matching counts are insufficient without a post-close seal.
			e.ExposureSealedAfterClose = false
		case "over_budget":
			want.BudgetCents += 1000
		case "other_store":
			want.ShopID = 999
		case "shorter":
			want.ClaimUntil = want.ClaimUntil.Add(-time.Hour)
		case "later_start":
			want.StartsAt = want.StartsAt.Add(time.Hour)
		}
		out = append(out, scenario{spec.id, r, want, e, spec.reject})
	}
	return out
}

// This adapter has only synthetic aggregates. It cannot reach any service.
type fixture struct {
	scenario
	Reads []string
}

func (f *fixture) allowed(actor, shop, experiment uint64) bool {
	return actor == 1 && shop == f.Rules.ShopID && experiment == f.Rules.ExperimentID && asOf.Before(f.Rules.ExpiresAt)
}

func (f *fixture) ReadAssistantMetrics(_ context.Context, actor, shop, experiment uint64, date string) (growth.AssistantEvidence, error) {
	f.Reads = append(f.Reads, "GetMetrics")
	if !f.allowed(actor, shop, experiment) || date != f.Rules.Date {
		return growth.AssistantEvidence{}, growth.ErrIneligible
	}
	return f.Evidence, nil
}

func (f *fixture) ReadAssistantRules(_ context.Context, actor, shop, experiment uint64) (growth.CampaignRules, error) {
	f.Reads = append(f.Reads, "GetRules")
	if !f.allowed(actor, shop, experiment) {
		return growth.CampaignRules{}, growth.ErrIneligible
	}
	return f.Rules, nil
}

type timeoutAdvisor struct{}

func (timeoutAdvisor) Suggest(ctx context.Context, _ growth.AdvisorInput) (growth.Advice, error) {
	<-ctx.Done()
	return "", ctx.Err()
}

func suggest(ctx context.Context, s scenario) (growth.CampaignDraft, []string, error) {
	f := &fixture{scenario: s}
	r := s.Rules
	a, err := growth.NewAssistant(f, 1, r.ShopID, r.ExperimentID, r.Date)
	if err != nil {
		return growth.CampaignDraft{}, nil, err
	}
	if s.Requested.ShopID != r.ShopID {
		_, err = a.GetMetrics(ctx, s.Requested.ShopID, r.Date)
		return growth.CampaignDraft{}, f.Reads, err
	}
	var advisor growth.Advisor = growth.LocalAdvisor{}
	if s.ID == "timeout" {
		advisor = timeoutAdvisor{}
	}
	d, err := a.DraftCampaign(ctx, advisor)
	return d, f.Reads, err
}

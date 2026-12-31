package growth

import (
	"context"
	"slices"
	"time"
)

// AssistantSource is implemented by Trade. Each read must authenticate the
// current owner, enforce the policy's date and expiry, and recheck revocation.
// Keep this interface and the login identity out of the advisor's input.
type AssistantSource interface {
	ReadAssistantMetrics(ctx context.Context, actorID, shopID, experimentID uint64, date string) (AssistantEvidence, error)
	ReadAssistantRules(ctx context.Context, actorID, shopID, experimentID uint64) (CampaignRules, error)
}

// AssistantEvidence is the adapter's input to the diagnostic checks. Do not
// forward dashboard rows, reviews, order references or raw reasons to a model.
type AssistantEvidence struct {
	ShopID, ExperimentID, RuleVersion, ReferenceExperimentID uint64
	Date                                                     string
	Cutoff                                                   time.Time
	TargetSaleAvailable, ExposureSealedAfterClose            bool
	ObservedExposure                                         Metric
	Occurred                                                 Funnel
	DifferenceKinds                                          []string
	Reference                                                *Report
}

// CampaignRules is the public part of a single authorized Trade policy.
// DB timestamps are UTC milliseconds. Date is a Shanghai business day.
type CampaignRules struct {
	ShopID                uint64    `json:"shopId"`
	ExperimentID          uint64    `json:"experimentId"`
	VoucherID             uint64    `json:"voucherId"`
	RuleVersion           uint64    `json:"ruleVersion"`
	Segment               Segment   `json:"segment"`
	StartsAt              time.Time `json:"startsAt"`
	ClaimUntil            time.Time `json:"claimUntil"`
	ObserveUntil          time.Time `json:"observeUntil"`
	BudgetCents           uint64    `json:"budgetCents"`
	DiscountCents         uint64    `json:"discountCents"`
	QuotaCount            uint64    `json:"quotaCount"`
	ExpiresAt             time.Time `json:"expiresAt"`
	Date                  string    `json:"date"`
	ReferenceExperimentID uint64    `json:"referenceExperimentId"`
}

type Assistant struct {
	source                        AssistantSource
	actorID, shopID, experimentID uint64
	date                          string
}

func NewAssistant(source AssistantSource, actorID, shopID, experimentID uint64, date string) (*Assistant, error) {
	if actorID == 0 {
		return nil, ErrIneligible
	}
	if source == nil || shopID == 0 || experimentID == 0 || !validBusinessDate(date) {
		return nil, ErrInvalidExperiment
	}
	return &Assistant{source: source, actorID: actorID, shopID: shopID, experimentID: experimentID, date: date}, nil
}

func validBusinessDate(date string) bool {
	t, err := time.Parse(time.DateOnly, date)
	return err == nil && t.Year() >= 1000
}

func campaignTime(t time.Time) bool {
	return t.Location() == time.UTC && t.Year() >= 1000 && t.Year() <= 9999 && t.Nanosecond()%1e6 == 0
}

func (r CampaignRules) valid() bool {
	return r.ShopID != 0 && r.ExperimentID != 0 && r.VoucherID != 0 && r.RuleVersion != 0 &&
		r.ReferenceExperimentID != r.ExperimentID && validBusinessDate(r.Date) &&
		(r.Segment == NewCustomer || r.Segment == Recall || r.Segment == OffPeak) &&
		r.BudgetCents == BudgetCents && r.DiscountCents == DiscountCents && r.QuotaCount == QuotaCount &&
		campaignTime(r.ExpiresAt) && campaignTime(r.StartsAt) && campaignTime(r.ClaimUntil) && campaignTime(r.ObserveUntil) &&
		r.StartsAt.Before(r.ClaimUntil) && !r.ObserveUntil.Before(r.ClaimUntil)
}

func (a *Assistant) GetRules(ctx context.Context, shopID uint64) (CampaignRules, error) {
	if a == nil || a.actorID == 0 || shopID != a.shopID {
		return CampaignRules{}, ErrIneligible
	}
	r, err := a.source.ReadAssistantRules(ctx, a.actorID, shopID, a.experimentID)
	if err != nil {
		return CampaignRules{}, err
	}
	if r.ShopID != shopID || r.ExperimentID != a.experimentID || r.Date != a.date {
		return CampaignRules{}, ErrIneligible
	}
	if !r.valid() {
		return CampaignRules{}, ErrInvalidExperiment
	}
	return r, nil
}

type Diagnosis struct {
	ShopID                uint64          `json:"shopId"`
	ExperimentID          uint64          `json:"experimentId"`
	RuleVersion           uint64          `json:"ruleVersion"`
	ReferenceExperimentID uint64          `json:"referenceExperimentId"`
	Date                  string          `json:"date"`
	TimeZone              string          `json:"timeZone"`
	Simulated             bool            `json:"simulated"`
	TargetSaleAvailable   bool            `json:"targetSaleAvailable"`
	Dashboard             DashboardFacts  `json:"dashboard"`
	Reference             *ReferenceFacts `json:"reference"`
	Reasons               []string        `json:"reasons"`
}

// Counts use the occurrence day. A nil value is unknown, including when
// reconciliation cannot establish which day a payment belongs to.
type DashboardFacts struct {
	Source                string    `json:"source"`
	StartsAt              time.Time `json:"startsAt"`
	EndsAt                time.Time `json:"endsAt"`
	Cutoff                time.Time `json:"cutoff"`
	ObservedExposureUsers uint64    `json:"observedExposureUsers"`
	ObservedExposureCount uint64    `json:"observedExposureCount"`
	ExposureSealed        bool      `json:"exposureSealed"`
	Claimed               *uint64   `json:"claimed"`
	Captured              *uint64   `json:"captured"`
	Refunded              *uint64   `json:"refunded"`
	FinancialReversals    *uint64   `json:"financialReversals"`
	Redeemed              *uint64   `json:"redeemed"`
	Reversed              *uint64   `json:"reversed"`
	NetRedemptions        *int64    `json:"netRedemptions"`
	Differences           int       `json:"differences"`
	PaymentDifferences    int       `json:"paymentDifferences"`
}

type ReferenceFacts struct {
	Source           string    `json:"source"`
	ExperimentID     uint64    `json:"experimentId"`
	RuleVersion      uint64    `json:"ruleVersion"`
	StartsAt         time.Time `json:"startsAt"`
	ObserveUntil     time.Time `json:"observeUntil"`
	DataCutoff       time.Time `json:"dataCutoff"`
	Inventory        string    `json:"inventory"`
	MinPerArm        uint64    `json:"minPerArm"`
	ControlUsers     uint64    `json:"controlUsers"`
	TreatmentUsers   uint64    `json:"treatmentUsers"`
	OffPeakSupported bool      `json:"offPeakSupported"`
	LiftSupported    bool      `json:"liftSupported"`
}

func (a *Assistant) GetMetrics(ctx context.Context, shopID uint64, date string) (Diagnosis, error) {
	if a == nil || a.actorID == 0 || shopID != a.shopID || date != a.date {
		return Diagnosis{}, ErrIneligible
	}
	e, err := a.source.ReadAssistantMetrics(ctx, a.actorID, shopID, a.experimentID, date)
	if err != nil {
		return Diagnosis{}, err
	}
	if e.ShopID != shopID || e.ExperimentID != a.experimentID || e.Date != date ||
		e.RuleVersion == 0 || e.ReferenceExperimentID == a.experimentID {
		return Diagnosis{}, ErrIneligible
	}
	if r := e.Reference; r != nil && (r.ShopID != shopID || r.ExperimentID == 0 || r.ExperimentID != e.ReferenceExperimentID) {
		return Diagnosis{}, ErrIneligible
	}
	zone, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		return Diagnosis{}, err
	}
	start, err := time.ParseInLocation(time.DateOnly, date, zone)
	if err != nil {
		return Diagnosis{}, ErrInvalidExperiment
	}
	d := Diagnosis{ShopID: shopID, ExperimentID: e.ExperimentID, RuleVersion: e.RuleVersion,
		ReferenceExperimentID: e.ReferenceExperimentID, Date: date, TimeZone: zone.String(), Simulated: true,
		TargetSaleAvailable: e.TargetSaleAvailable, Dashboard: e.dashboardFacts(start), Reference: referenceFacts(e.Reference), Reasons: []string{}}
	d.check()
	return d, nil
}

func sampleCount(m *Metric) *uint64 {
	if m == nil || m.Users > m.Count || (m.Users == 0) != (m.Count == 0) {
		return nil
	}
	return new(m.Count)
}

func (e AssistantEvidence) dashboardFacts(start time.Time) DashboardFacts {
	f, obs := e.Occurred, e.ObservedExposure
	d := DashboardFacts{Source: "GetShopDashboard.occurred", StartsAt: start, EndsAt: start.AddDate(0, 0, 1),
		Cutoff: e.Cutoff, ObservedExposureUsers: obs.Users, ObservedExposureCount: obs.Count,
		ExposureSealed: e.ExposureSealedAfterClose && !e.Cutoff.Before(start.AddDate(0, 0, 1)) &&
			sampleCount(f.Exposure) != nil && f.Exposure.Users == obs.Users && f.Exposure.Count == obs.Count &&
			f.DenominatorUsers != nil && *f.DenominatorUsers == obs.Users,
		Claimed: sampleCount(f.Claimed), Captured: sampleCount(f.Captured), Refunded: sampleCount(f.Refunded),
		FinancialReversals: sampleCount(f.FinancialReversal), Redeemed: sampleCount(f.Redeemed),
		Reversed: sampleCount(f.Reversed), Differences: len(e.DifferenceKinds)}
	if d.Redeemed != nil && d.Reversed != nil && f.NetRedemptions != nil &&
		*f.NetRedemptions == int64(*d.Redeemed)-int64(*d.Reversed) {
		d.NetRedemptions = new(*f.NetRedemptions)
	}
	for _, kind := range e.DifferenceKinds {
		switch kind {
		case "exposure_unsealed", "exposure_count_mismatch":
			d.ExposureSealed = false
		case "confirmation_unknown", "confirmation_time_unknown":
		default:
			// Other dashboard differences originate in the payment and
			// journal checks. Never reflect an unrecognized value.
			d.PaymentDifferences++
		}
	}
	return d
}

func referenceFacts(r *Report) *ReferenceFacts {
	if r == nil {
		return nil
	}
	f := &ReferenceFacts{Source: "GetExperimentReport", ExperimentID: r.ExperimentID, RuleVersion: r.RuleVersion,
		StartsAt: r.StartsAt, ObserveUntil: r.ObserveUntil, DataCutoff: r.DataCutoff, Inventory: "unknown",
		MinPerArm: r.MinPerArm, ControlUsers: r.Control.Users, TreatmentUsers: r.Treatment.Users}
	if r.Inventory == "affected" || r.Inventory == "clear" {
		f.Inventory = r.Inventory
	}
	// P9 only reports incremental all-day redemptions with independent
	// support. A time shift alone cannot justify a subsidy recommendation.
	f.OffPeakSupported = r.RuleVersion != 0 && r.Simulated && r.TimeZone == "Asia/Shanghai" &&
		r.Scope == "platform_same_shop_net_redemptions" && !r.StartsAt.IsZero() &&
		r.StartsAt.Before(r.ObserveUntil) && !r.DataCutoff.Before(r.ObserveUntil) &&
		f.Inventory == "clear" && r.MinPerArm != 0 && f.ControlUsers >= r.MinPerArm && f.TreatmentUsers >= r.MinPerArm &&
		r.Control.ExposedUsers != nil && r.Treatment.ExposedUsers != nil &&
		(len(r.Reasons) == 0 || len(r.Reasons) == 1 && r.Reasons[0] == "all_day_unproven") &&
		r.Estimate != nil && r.Estimate.OffPeak > 0 && r.Bootstrap != nil && r.Bootstrap.OffPeak95[0] > 0
	f.LiftSupported = f.OffPeakSupported && len(r.Reasons) == 0 && r.Estimate.AllDay != nil &&
		*r.Estimate.AllDay > 0 && r.Bootstrap.AllDay95[0] > 0
	return f
}

// The order is part of the diagnosis. Keep secondary blockers visible even
// if the first one already rules out the draft.
func (d *Diagnosis) check() {
	f, r := d.Dashboard, d.Reference
	if !d.TargetSaleAvailable {
		d.Reasons = append(d.Reasons, "target_sale_unavailable")
	}
	if r != nil && r.Inventory == "affected" {
		d.Reasons = append(d.Reasons, "inventory_affected")
	}
	if f.PaymentDifferences > 0 || (f.FinancialReversals != nil && *f.FinancialReversals > 0) {
		d.Reasons = append(d.Reasons, "payment_anomaly")
	}
	if r == nil || r.Inventory == "unknown" {
		d.Reasons = append(d.Reasons, "inventory_unknown")
	}
	if f.Cutoff.Before(f.EndsAt) || !f.ExposureSealed || f.Differences > f.PaymentDifferences ||
		f.Claimed == nil || f.Captured == nil || f.Refunded == nil || f.FinancialReversals == nil || f.NetRedemptions == nil {
		d.Reasons = append(d.Reasons, "incomplete_evidence")
	}
	if f.NetRedemptions == nil || *f.NetRedemptions <= 0 {
		d.Reasons = append(d.Reasons, "no_net_redemptions")
	}
	switch {
	case r == nil || r.ControlUsers == 0 || r.TreatmentUsers == 0:
		d.Reasons = append(d.Reasons, "missing_comparison")
	case r.MinPerArm == 0 || r.ControlUsers < r.MinPerArm || r.TreatmentUsers < r.MinPerArm:
		d.Reasons = append(d.Reasons, "insufficient_sample")
	case r.Inventory == "clear" && !r.OffPeakSupported:
		d.Reasons = append(d.Reasons, "increment_unproven")
	case r.OffPeakSupported && !r.LiftSupported:
		d.Reasons = append(d.Reasons, "all_day_unproven")
	}
}

// ValidReasons verifies the same ordered blockers used by GetMetrics and
// the final sale check without modifying the supplied evidence or reasons.
func (d Diagnosis) ValidReasons() bool {
	got := d.Reasons
	d.Reasons = nil
	d.check()
	return slices.Equal(got, d.Reasons)
}

// CampaignForm is usable without an advisor, metrics or prior experiment.
// Neither this form nor a draft constitutes owner approval.
type CampaignForm struct {
	ShopID        uint64    `json:"shopId"`
	ExperimentID  uint64    `json:"experimentId"`
	VoucherID     uint64    `json:"voucherId"`
	RuleVersion   uint64    `json:"ruleVersion"`
	Segment       Segment   `json:"segment"`
	StartsAt      time.Time `json:"startsAt"`
	ClaimUntil    time.Time `json:"claimUntil"`
	ObserveUntil  time.Time `json:"observeUntil"`
	BudgetCents   uint64    `json:"budgetCents"`
	DiscountCents uint64    `json:"discountCents"`
	QuotaCount    uint64    `json:"quotaCount"`
}

func (r CampaignRules) Form() CampaignForm {
	return CampaignForm{ShopID: r.ShopID, ExperimentID: r.ExperimentID, VoucherID: r.VoucherID, RuleVersion: r.RuleVersion,
		Segment: r.Segment, StartsAt: r.StartsAt, ClaimUntil: r.ClaimUntil, ObserveUntil: r.ObserveUntil,
		BudgetCents: r.BudgetCents, DiscountCents: r.DiscountCents, QuotaCount: r.QuotaCount}
}

// ValidateForm permits only a shorter claim period. Its actual start also
// starts observation. Trade checks expiry and publication time on its DB clock.
func (r CampaignRules) ValidateForm(form CampaignForm) error {
	if !r.valid() || !campaignTime(form.StartsAt) || !campaignTime(form.ClaimUntil) ||
		form.StartsAt.Before(r.StartsAt) || form.ClaimUntil.After(r.ClaimUntil) || !form.StartsAt.Before(form.ClaimUntil) {
		return ErrInvalidExperiment
	}
	want := r.Form()
	want.StartsAt, want.ClaimUntil = form.StartsAt, form.ClaimUntil
	if form != want {
		return ErrInvalidExperiment
	}
	return nil
}

type CampaignDraft struct {
	Diagnosis Diagnosis     `json:"diagnosis"`
	Form      *CampaignForm `json:"form"`
	Fallback  string        `json:"fallback"`
	Tools     []string      `json:"tools"`
}

// BlockUnavailableSale drops a prefill if the final Trade read no longer
// supports it. Keep the executed tools and the historical inventory intact.
func (d *CampaignDraft) BlockUnavailableSale() {
	d.Form = nil
	d.Fallback = "evidence_blocked"
	d.Diagnosis.TargetSaleAvailable = false
	d.Diagnosis.Reasons = []string{}
	d.Diagnosis.check()
}

// Advisor receives detached values, no request metadata or tool handles.
// It can select a prefill or decline. It cannot supply campaign parameters.
type Advisor interface {
	Suggest(context.Context, AdvisorInput) (Advice, error)
}

type AdvisorInput struct {
	NetRedemptions   int64
	ControlUsers     uint64
	TreatmentUsers   uint64
	MinPerArm        uint64
	OffPeakSupported bool
	AllDaySupported  bool
}

type Advice string

const (
	AdvicePrefill       Advice = "prefill"
	AdviceManual        Advice = "manual"
	modelTimeout               = 3 * time.Second
	ownerRecheckReserve        = time.Second
)

// LocalAdvisor runs the deterministic simulation without a network client.
type LocalAdvisor struct{}

func (LocalAdvisor) Suggest(_ context.Context, in AdvisorInput) (Advice, error) {
	if in.NetRedemptions > 0 && in.OffPeakSupported && in.AllDaySupported && in.MinPerArm > 0 &&
		in.ControlUsers >= in.MinPerArm && in.TreatmentUsers >= in.MinPerArm {
		return AdvicePrefill, nil
	}
	return AdviceManual, nil
}

// AssistantTools declares the complete, fixed sequence. A blocked diagnosis
// returns the executed prefix. No dynamic function lookup or write tool exists.
func AssistantTools() []string {
	return []string{"GetMetrics", "GetRules", "DraftCampaign"}
}

func (a *Assistant) DraftCampaign(ctx context.Context, advisor Advisor) (CampaignDraft, error) {
	if a == nil {
		return CampaignDraft{}, ErrIneligible
	}
	d, err := a.GetMetrics(ctx, a.shopID, a.date)
	if err != nil {
		return CampaignDraft{}, err
	}
	rules, err := a.GetRules(ctx, a.shopID)
	if err != nil {
		return CampaignDraft{}, err
	}
	if rules.RuleVersion != d.RuleVersion || rules.ReferenceExperimentID != d.ReferenceExperimentID {
		return CampaignDraft{}, ErrConflict
	}
	out := CampaignDraft{Diagnosis: d, Tools: AssistantTools()}
	if len(d.Reasons) != 0 {
		out.Tools = out.Tools[:2]
		out.Fallback = "evidence_blocked"
		return out, nil
	}
	r := d.Reference
	in := AdvisorInput{NetRedemptions: *d.Dashboard.NetRedemptions, ControlUsers: r.ControlUsers, TreatmentUsers: r.TreatmentUsers,
		MinPerArm: r.MinPerArm, OffPeakSupported: r.OffPeakSupported, AllDaySupported: r.LiftSupported}
	var called bool
	out.Fallback, called = suggest(ctx, advisor, in)
	if !called {
		out.Tools = out.Tools[:2]
	}
	if err := ctx.Err(); err != nil {
		return CampaignDraft{}, err
	}
	if out.Fallback == "" {
		form := rules.Form()
		out.Form = &form
	}
	return out, nil
}

// A non-cooperative advisor retains its slot until it actually returns.
// New requests fall back immediately at capacity, including across sessions.
var advisorSlots = make(chan struct{}, 4)

func suggest(ctx context.Context, advisor Advisor, in AdvisorInput) (string, bool) {
	if advisor == nil || ctx.Err() != nil {
		return "model_unavailable", false
	}
	// Trade still needs to recheck the owner, rules and target stock.
	deadline := time.Now().Add(modelTimeout)
	if parent, ok := ctx.Deadline(); ok && parent.Before(deadline.Add(ownerRecheckReserve)) {
		return "model_timeout", false
	}
	select {
	case advisorSlots <- struct{}{}:
	default:
		return "model_unavailable", false
	}
	// Do not inherit identity, credentials or RPC metadata from the caller.
	call, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	done := make(chan string, 1)
	go func() {
		fallback := "model_unavailable"
		defer func() {
			if recover() != nil {
				fallback = "model_unavailable"
			}
			<-advisorSlots
			done <- fallback
		}()
		choice, err := advisor.Suggest(call, in)
		switch {
		case err != nil:
		case choice == AdvicePrefill:
			fallback = ""
		case choice == AdviceManual:
			fallback = "manual"
		default:
			fallback = "model_rejected"
		}
	}()
	select {
	case <-ctx.Done():
		return "model_unavailable", true
	case <-call.Done():
		return "model_timeout", true
	case fallback := <-done:
		if !time.Now().Before(deadline) {
			return "model_timeout", true
		}
		return fallback, true
	}
}

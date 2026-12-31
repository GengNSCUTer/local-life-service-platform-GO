package growth

import (
	"context"
	"math"
	"math/rand/v2"
	"slices"
	"time"
)

const (
	bootstrapDraws    = 2000
	bootstrapSeed     = 34
	bootstrapStream   = 9
	maxBootstrapUsers = 10000
)

// Report contains no customer, order, payment or offer identifiers.
type Report struct {
	ShopID       uint64     `json:"shopId"`
	ExperimentID uint64     `json:"experimentId"`
	VoucherID    uint64     `json:"voucherId"`
	RuleVersion  uint64     `json:"ruleVersion"`
	StartsAt     time.Time  `json:"startsAt"`
	ObserveUntil time.Time  `json:"observeUntil"`
	DataCutoff   time.Time  `json:"dataCutoff"`
	MinPerArm    uint64     `json:"minPerArm"`
	Scope        string     `json:"scope"`
	TimeZone     string     `json:"timeZone"`
	Simulated    bool       `json:"simulated"`
	Inventory    string     `json:"inventory"`
	Control      ArmFacts   `json:"control"`
	Treatment    ArmFacts   `json:"treatment"`
	Reasons      []string   `json:"reasons"`
	Bootstrap    *Bootstrap `json:"bootstrap,omitempty"`
	Estimate     *Increment `json:"estimate,omitempty"`
}

// The four counts cover Shanghai Monday-Friday. RedeemedUsers and amounts
// cover the entire observation window including weekends. PaidCents is the
// captured discounted amount on net receipts, never reduced again.
type ArmFacts struct {
	Users                uint64  `json:"users"`
	ObservedExposedUsers uint64  `json:"observedExposedUsers"`
	ExposedUsers         *uint64 `json:"exposedUsers"`
	OfferUsers           uint64  `json:"offerUsers"`
	ClaimedUsers         uint64  `json:"claimedUsers"`
	RedeemedUsers        uint64  `json:"redeemedUsers"`
	Midday               uint64  `json:"midday"`
	OffPeak              uint64  `json:"offPeak"`
	Evening              uint64  `json:"evening"`
	AllDay               uint64  `json:"allDay"`
	SubsidyCents         uint64  `json:"subsidyCents"`
	PaidCents            uint64  `json:"paidCents"`
}

type Bootstrap struct {
	Seed      uint64     `json:"seed"`
	Stream    uint64     `json:"stream"`
	Draws     int        `json:"draws"`
	OffPeak95 [2]float64 `json:"offPeak95"`
	AllDay95  [2]float64 `json:"allDay95"`
}

type Increment struct {
	OffPeak         float64  `json:"offPeak"`
	CentsPerOffPeak float64  `json:"centsPerOffPeak"`
	AllDay          *float64 `json:"allDay,omitempty"`
}

// ReportSnapshot is opaque outside Trade's experiment reader. Each entry
// represents one assigned person, in ascending user order, even with no events.
type ReportSnapshot struct {
	header        Report
	exposureKnown bool
	incomplete    bool
	people        []participant
}

type participant struct {
	arm                              string
	exposed, offer, claimed          bool
	midday, offPeak, evening, allDay uint64
	paid, subsidy                    uint64
}

func (p *participant) redeem(local time.Time, paid, subsidy uint64) error {
	if p.paid > math.MaxUint64-paid || p.subsidy > math.MaxUint64-subsidy {
		return ErrOverflow
	}
	p.paid += paid
	p.subsidy += subsidy
	if local.Weekday() == time.Saturday || local.Weekday() == time.Sunday {
		return nil
	}
	p.allDay++
	switch h := local.Hour(); {
	case h >= 11 && h < 14:
		p.midday++
	case h >= 14 && h < 17:
		p.offPeak++
	case h >= 17 && h < 20:
		p.evening++
	}
	return nil
}

func (a *ArmFacts) add(p participant) error {
	if a.PaidCents > math.MaxUint64-p.paid || a.SubsidyCents > math.MaxUint64-p.subsidy {
		return ErrOverflow
	}
	a.Users++
	if p.exposed {
		a.ObservedExposedUsers++
	}
	if p.offer {
		a.OfferUsers++
	}
	if p.claimed {
		a.ClaimedUsers++
	}
	if p.paid > 0 {
		a.RedeemedUsers++
	}
	a.Midday += p.midday
	a.OffPeak += p.offPeak
	a.Evening += p.evening
	a.AllDay += p.allDay
	a.PaidCents += p.paid
	a.SubsidyCents += p.subsidy
	return nil
}

// Estimate compares randomized arms by assignment, never by exposure, offer
// uptake or purchase. A secondary all-day increase requires its own evidence.
func Estimate(ctx context.Context, s ReportSnapshot) (Report, error) {
	r := s.header
	r.Simulated = true
	r.TimeZone = "Asia/Shanghai"
	r.Scope = "platform_same_shop_net_redemptions"
	r.Reasons = []string{}
	var control, treatment []outcomes
	for _, p := range s.people {
		a := &r.Control
		y := outcomes{p.offPeak, p.allDay}
		switch p.arm {
		case Control:
			control = append(control, y)
		case Treatment:
			a = &r.Treatment
			treatment = append(treatment, y)
		default:
			return Report{}, ErrInvalidExperiment
		}
		if err := a.add(p); err != nil {
			return Report{}, err
		}
	}
	if r.DataCutoff.Before(r.ObserveUntil) {
		r.Reasons = append(r.Reasons, "observation_open")
	}
	if r.MinPerArm == 0 {
		r.Reasons = append(r.Reasons, "minimum_unset")
	} else if r.Control.Users < r.MinPerArm || r.Treatment.Users < r.MinPerArm {
		r.Reasons = append(r.Reasons, "insufficient_sample")
	}
	switch r.Inventory {
	case "clear":
	case "affected":
		r.Reasons = append(r.Reasons, "inventory_affected")
	default:
		r.Inventory = "unknown"
		r.Reasons = append(r.Reasons, "inventory_unknown")
	}
	if s.exposureKnown {
		r.Control.ExposedUsers = new(r.Control.ObservedExposedUsers)
		r.Treatment.ExposedUsers = new(r.Treatment.ObservedExposedUsers)
	} else {
		r.Reasons = append(r.Reasons, "exposure_unknown")
	}
	if s.incomplete {
		r.Reasons = append(r.Reasons, "incomplete_evidence")
	}
	if len(s.people) > maxBootstrapUsers {
		r.Reasons = append(r.Reasons, "bootstrap_limit")
	}
	if len(r.Reasons) != 0 {
		return r, nil
	}

	intervals, err := bootstrap(ctx, control, treatment)
	if err != nil {
		return Report{}, err
	}
	r.Bootstrap = intervals
	offPeak := incremental(r.Control.OffPeak, r.Treatment.OffPeak, len(control), len(treatment))
	if offPeak <= 0 || intervals.OffPeak95[0] <= 0 {
		r.Reasons = append(r.Reasons, "off_peak_unproven")
		return r, nil
	}
	r.Estimate = &Increment{OffPeak: offPeak, CentsPerOffPeak: float64(r.Treatment.SubsidyCents) / offPeak}
	allDay := incremental(r.Control.AllDay, r.Treatment.AllDay, len(control), len(treatment))
	if allDay > 0 && intervals.AllDay95[0] > 0 {
		r.Estimate.AllDay = &allDay
	} else {
		r.Reasons = append(r.Reasons, "all_day_unproven")
	}
	return r, nil
}

type outcomes struct{ offPeak, allDay uint64 }

// Multiply the difference in means by the treatment arm size. Cross-products
// are exact under the snapshot limits, including for unequal arm sizes.
func incremental(c, t uint64, nc, nt int) float64 {
	return (float64(t)*float64(nc) - float64(c)*float64(nt)) / float64(nc)
}

func resample(rng *rand.Rand, arm []outcomes) outcomes {
	var total outcomes
	for range arm {
		p := arm[rng.IntN(len(arm))]
		total.offPeak += p.offPeak
		total.allDay += p.allDay
	}
	return total
}

// Stratified pairs bootstrap. Keep a person's entire observation together.
// Use nearest-rank 2.5% and 97.5% percentiles of incremental receipt counts.
func bootstrap(ctx context.Context, control, treatment []outcomes) (*Bootstrap, error) {
	rng := rand.New(rand.NewPCG(bootstrapSeed, bootstrapStream))
	offPeak, allDay := make([]float64, bootstrapDraws), make([]float64, bootstrapDraws)
	for i := range offPeak {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		c, t := resample(rng, control), resample(rng, treatment)
		offPeak[i] = incremental(c.offPeak, t.offPeak, len(control), len(treatment))
		allDay[i] = incremental(c.allDay, t.allDay, len(control), len(treatment))
	}
	interval := func(xs []float64) [2]float64 {
		slices.Sort(xs)
		return [2]float64{xs[len(xs)/40-1], xs[len(xs)*39/40-1]}
	}
	return &Bootstrap{Seed: bootstrapSeed, Stream: bootstrapStream, Draws: bootstrapDraws, OffPeak95: interval(offPeak), AllDay95: interval(allDay)}, nil
}

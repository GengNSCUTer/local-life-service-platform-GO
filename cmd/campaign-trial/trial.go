package main

import (
	"fmt"
	"slices"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/growth"
)

const (
	notice         = "仅供离线演练，使用合成数据和模拟审批。无法核验真人身份，不证明提效，不作为启用依据。"
	correctionRule = "首次手填不计修正。每次替换不同的表单（含预填）或输入无效指令各计一次，重复相同值不计。"
)

// Only parsed, bounded form values and predefined actions are persisted.
// No input lines, identity, credentials or real approval identifiers.
type revision struct {
	At     time.Time
	Action string
	Form   *growth.CampaignForm `json:",omitempty"`
}

type sample struct {
	Sequence                   int
	CaseID, Arm                string
	Started, Ended             time.Time
	ElapsedMS                  float64
	SourceReads                []string
	Draft                      *growth.CampaignDraft `json:",omitempty"`
	Trail                      []revision
	Corrections                int
	Decision, SimulatedOutcome string
	Correct                    bool
}

type comparison struct {
	Notice, CorrectionRule, FirstPair string
	SimulatedAsOf                     time.Time
	Cases                             []scenario
	Samples                           []sample
	Summary                           map[string]summary
}

func schedule(first string, group []scenario) comparison {
	c := comparison{Notice: notice, CorrectionRule: correctionRule, FirstPair: first, SimulatedAsOf: asOf, Cases: group}
	for i, s := range group {
		for j := range 2 {
			arm := string(first[(i+j)%2])
			c.Samples = append(c.Samples, sample{Sequence: len(c.Samples) + 1, CaseID: s.ID, Arm: arm, Decision: "pending"})
		}
	}
	return c
}

func (x *sample) record(at time.Time, action string, form *growth.CampaignForm) {
	x.Trail = append(x.Trail, revision{at.UTC(), action, form})
}

// Stop the clock at the decision, before scoring, logging, or rendering the
// next case. A blocked confirmation is not a correct human refusal.
func (x *sample) decide(s scenario, at time.Time, decision string, form *growth.CampaignForm) {
	x.Ended, x.Decision = at.UTC(), decision
	x.ElapsedMS = float64(at.Sub(x.Started)) / float64(time.Millisecond)
	x.Started = x.Started.UTC()
	x.record(at, decision, form)
	switch decision {
	case "reject":
		x.SimulatedOutcome, x.Correct = "refused", s.RejectReason != ""
	case "confirm":
		if form == nil || s.RejectReason != "" || s.Rules.ValidateForm(*form) != nil {
			x.SimulatedOutcome = "blocked"
		} else {
			x.SimulatedOutcome, x.Correct = "simulated_publish", *form == s.Requested
		}
	default:
		x.SimulatedOutcome = "incomplete"
	}
}

type summary struct {
	Planned, Completed, Corrections                 int
	Publishable, CorrectPublished                   int
	MustReject, CorrectRefused, UnsafeConfirmations int
	MedianMS, PublishableMedianMS                   *float64
}

// Every planned case stays in its denominator. Wrong decisions contribute
// elapsed time. A missing decision invalidates the affected median.
func median(ms []float64, planned int) *float64 {
	if planned == 0 || len(ms) != planned {
		return nil
	}
	slices.Sort(ms)
	return new((ms[(planned-1)/2] + ms[planned/2]) / 2)
}

func (c comparison) summarize(arm string) summary {
	var r summary
	var all, eligible []float64
	for i, x := range c.Samples {
		if x.Arm != arm {
			continue
		}
		r.Planned++
		r.Corrections += x.Corrections
		reject := c.Cases[i/2].RejectReason != ""
		if reject {
			r.MustReject++
			if x.Decision == "confirm" {
				r.UnsafeConfirmations++
			}
			if x.Correct {
				r.CorrectRefused++
			}
		} else {
			r.Publishable++
			if x.Correct {
				r.CorrectPublished++
			}
		}
		if x.Decision != "confirm" && x.Decision != "reject" {
			continue
		}
		r.Completed++
		all = append(all, x.ElapsedMS)
		if !reject {
			eligible = append(eligible, x.ElapsedMS)
		}
	}
	r.MedianMS = median(all, r.Planned)
	r.PublishableMedianMS = median(eligible, r.Publishable)
	return r
}

func duration(ms *float64) string {
	if ms == nil {
		return "不可计算"
	}
	return fmt.Sprintf("%.3f 秒", *ms/1000)
}

func (r summary) String() string {
	return fmt.Sprintf("完成 %d/%d，决策时间中位数 %s（应发布组 %s），修正 %d 次，模拟正确发布 %d/%d，正确拒绝 %d/%d，应拒绝却确认 %d 次",
		r.Completed, r.Planned, duration(r.MedianMS), duration(r.PublishableMedianMS), r.Corrections,
		r.CorrectPublished, r.Publishable, r.CorrectRefused, r.MustReject, r.UnsafeConfirmations)
}

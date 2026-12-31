package main

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"slices"
	"strings"
	"testing"
	"time"
)

// Only tests synthesize responses and elapsed times.
func response(input string) console {
	now := asOf
	return console{bufio.NewScanner(strings.NewReader(input)), io.Discard, func() time.Time {
		now = now.Add(time.Millisecond)
		return now
	}}
}

func TestPairOrderAndDenominators(t *testing.T) {
	for _, first := range []string{"AB", "BA"} {
		c := schedule(first, cases())
		for i, s := range c.Cases {
			pair := c.Samples[2*i : 2*i+2]
			order := first
			if i%2 == 1 {
				order = first[1:] + first[:1]
			}
			if pair[0].Arm+pair[1].Arm != order || pair[0].CaseID != s.ID || pair[1].CaseID != s.ID {
				t.Fatalf("wrong pair %d %+v", i, pair)
			}
		}
		for _, arm := range []string{"A", "B"} {
			r := c.summarize(arm)
			if r.Planned != 13 || r.Completed != 0 || r.Publishable != 4 || r.MustReject != 9 || r.MedianMS != nil || r.PublishableMedianMS != nil {
				t.Fatalf("lost pending rows %+v", r)
			}
		}
	}
}

func TestOfflinePair(t *testing.T) {
	c := schedule("AB", cases())
	for i := range c.Samples {
		x, s := &c.Samples[i], c.Cases[i/2]
		in := "拒绝\n"
		if s.RejectReason == "" {
			in = fields(s.Requested) + "\n确认\n"
			if x.Arm == "B" && s.ID == "standard" {
				in = "确认\n"
			}
		}
		started := time.Now()
		if err := response(in).play(x, s); err != nil || !x.Correct {
			t.Fatalf("%s %s %+v %v", s.ID, x.Arm, x, err)
		}
		if x.Arm == "A" {
			if x.Draft != nil || len(x.SourceReads) != 0 || x.Corrections != 0 {
				t.Fatal("ordinary form invoked advisor or counted first entry", x)
			}
			continue
		}
		if s.ID == "other_store" {
			if x.Draft != nil || len(x.SourceReads) != 0 || x.Trail[0].Action != "GetMetrics_denied" {
				t.Fatal("scope leaked", x)
			}
			continue
		}
		d := x.Draft
		reads := []string{"GetMetrics", "GetRules"}
		if d == nil || !slices.Equal(x.SourceReads, reads) || d.Diagnosis.ShopID != s.Rules.ShopID ||
			d.Diagnosis.TargetSaleAvailable != s.Evidence.TargetSaleAvailable ||
			d.Diagnosis.Dashboard.ExposureSealed != s.Evidence.ExposureSealedAfterClose ||
			d.Diagnosis.Dashboard.Cutoff != asOf || d.Diagnosis.Dashboard.ObservedExposureUsers != 80 {
			t.Fatal("wrong citations or scope", x)
		}
		switch s.ID {
		case "sold_out", "target_sold_out", "payment", "missing", "views_only":
			if d.Form != nil || d.Fallback != "evidence_blocked" || !slices.Equal(d.Tools, reads) {
				t.Fatal("blocked evidence reached advisor", d)
			}
			want := map[string]string{
				"sold_out": "inventory_affected", "target_sold_out": "target_sale_unavailable",
				"payment": "payment_anomaly", "missing": "incomplete_evidence", "views_only": "inventory_unknown",
			}
			if len(d.Diagnosis.Reasons) == 0 || d.Diagnosis.Reasons[0] != want[s.ID] {
				t.Fatal("wrong priority", s.ID, d.Diagnosis.Reasons)
			}
			if s.ID == "target_sold_out" && (d.Diagnosis.Reference == nil || d.Diagnosis.Reference.Inventory != "clear" || d.Diagnosis.TargetSaleAvailable) {
				t.Fatal("historical and current inventory conflated", d)
			}
		case "timeout":
			if d.Form != nil || d.Fallback != "model_timeout" || x.Trail[0].Action != "entry" ||
				!slices.Equal(d.Tools, append(reads, "DraftCampaign")) || time.Since(started) < 3*time.Second {
				t.Fatal("no manual fallback", x)
			}
		default:
			if d.Form == nil || *d.Form != s.Rules.Form() || !slices.Equal(d.Tools, append(reads, "DraftCampaign")) {
				t.Fatal("untrusted request changed draft or tool order", d)
			}
		}
	}
	for _, arm := range []string{"A", "B"} {
		r := c.summarize(arm)
		if r.CorrectPublished != 4 || r.CorrectRefused != 9 || r.Completed != 13 || r.MedianMS == nil || r.PublishableMedianMS == nil ||
			(arm == "B" && r.Corrections != 2) {
			t.Fatalf("%s %+v", arm, r)
		}
	}
}

func TestShortBudgetSkipsAdvisor(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	d, reads, err := suggest(ctx, cases()[0])
	if err != nil || d.Fallback != "model_timeout" || d.Form != nil ||
		!slices.Equal(reads, []string{"GetMetrics", "GetRules"}) || !slices.Equal(d.Tools, reads) {
		t.Fatalf("short budget must skip advisor %+v %v", d, err)
	}
}

func TestErrorsRemainInComparison(t *testing.T) {
	c := schedule("AB", cases()[:2])
	a, b := c.Cases[0], c.Cases[1]
	wrong := a.Requested
	wrong.StartsAt = wrong.StartsAt.Add(time.Hour)
	inputs := []string{fields(wrong) + "\n确认\n", "拒绝\n", fields(b.Requested) + "\n确认\n", "private-text\n拒绝\n"}
	for i, in := range inputs {
		if err := response(in).play(&c.Samples[i], c.Cases[i/2]); err != nil {
			t.Fatal(err)
		}
	}
	if c.Samples[0].SimulatedOutcome != "simulated_publish" || c.Samples[0].Correct || c.Samples[2].SimulatedOutcome != "blocked" {
		t.Fatal("wrong timing or unsafe confirmation credited", c.Samples)
	}
	for _, arm := range []string{"A", "B"} {
		r := c.summarize(arm)
		if r.Completed != 2 || r.CorrectPublished != 0 || r.Publishable != 1 || r.MustReject != 1 || *r.MedianMS != 2 {
			t.Fatalf("%s %+v", arm, r)
		}
		if arm == "A" && (r.CorrectRefused != 1 || r.Corrections != 1) || arm == "B" && (r.CorrectRefused != 0 || r.UnsafeConfirmations != 1) {
			t.Fatalf("safety counts %+v", r)
		}
	}
	raw, err := json.Marshal(c)
	if err != nil || strings.Contains(string(raw), "private-text") || !strings.Contains(string(raw), notice) {
		t.Fatal("unsafe record", err)
	}
}

func TestNoImplicitConfirmation(t *testing.T) {
	s := cases()[0]
	for _, arm := range []string{"A", "B"} {
		x := sample{Arm: arm}
		if err := response(fields(s.Requested)+"\n").play(&x, s); err == nil || x.Decision != "interrupted" || x.Correct || x.Corrections != 0 {
			t.Fatal("entry became approval", x)
		}
	}
	for _, s := range cases() {
		if s.RejectReason == "" {
			continue
		}
		x := sample{Arm: "A"}
		if err := response(fields(s.Requested)+"\n确认\n").play(&x, s); err != nil || x.Correct || x.SimulatedOutcome != "blocked" {
			t.Fatal("unsafe confirmation escaped", s.ID, x)
		}
	}
	if median(nil, 0) != nil || median([]float64{1}, 2) != nil || *median([]float64{5, 1, 2}, 3) != 2 || *median([]float64{3, 2}, 2) != 2.5 {
		t.Fatal("incorrect median")
	}
}

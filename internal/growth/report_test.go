package growth

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

func fixedSample() ReportSnapshot {
	start := time.Date(2026, 12, 28, 0, 0, 0, 0, time.UTC)
	s := ReportSnapshot{header: Report{
		ShopID: 9, ExperimentID: 91, VoucherID: 11, RuleVersion: 2, MinPerArm: 16,
		StartsAt: start, ObserveUntil: start.Add(48 * time.Hour), DataCutoff: start.Add(72 * time.Hour), Inventory: "clear",
	}, exposureKnown: true}
	for i := range 32 {
		// Half of control and two treatment users have no interactions.
		p := participant{arm: Control}
		if i < 16 {
			p.exposed = true
			p.paid = 1500
			p.offPeak = 1
			p.allDay = 1
		}
		s.people = append(s.people, p)
	}
	for i := range 20 {
		p := participant{arm: Treatment}
		if i < 18 {
			p.exposed = true
			p.offer = true
			p.claimed = true
			p.paid = 2500
			p.subsidy = 500
			p.offPeak = 2
			p.allDay = 2
		}
		s.people = append(s.people, p)
	}
	return s
}

func TestEstimateAllAssigned(t *testing.T) {
	s := fixedSample()
	r, err := Estimate(t.Context(), s)
	if err != nil {
		t.Fatal(err)
	}
	if r.Control.Users != 32 || r.Control.OffPeak != 16 || r.Treatment.Users != 20 || r.Treatment.OffPeak != 36 ||
		r.Treatment.ExposedUsers == nil || *r.Treatment.ExposedUsers != 18 || r.Treatment.ClaimedUsers != 18 ||
		r.Treatment.RedeemedUsers != 18 || r.Treatment.PaidCents != 45000 || r.Treatment.SubsidyCents != 9000 {
		t.Fatalf("wrong assignment totals: %+v", r)
	}
	if len(r.Reasons) != 0 || r.Estimate == nil || r.Estimate.OffPeak != 26 || r.Estimate.CentsPerOffPeak != 9000.0/26 ||
		r.Estimate.AllDay == nil || *r.Estimate.AllDay != 26 || r.Bootstrap == nil || r.Bootstrap.Draws != 2000 ||
		r.Bootstrap.OffPeak95[0] <= 0 || r.Bootstrap.OffPeak95 != r.Bootstrap.AllDay95 {
		t.Fatalf("wrong estimate: %+v %+v", r.Estimate, r.Bootstrap)
	}
	replay, err := Estimate(t.Context(), s)
	if err != nil || !reflect.DeepEqual(r, replay) {
		t.Fatalf("non-deterministic replay: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err = Estimate(ctx, s); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	t.Logf("fixed cohort control=32 treatment=20 offPeak=26 cost=9000/26 bootstrap=%+v", *r.Bootstrap)
}

func TestEstimateMigration(t *testing.T) {
	s := fixedSample()
	for i, p := range s.people {
		if p.arm == Control {
			s.people[i] = participant{arm: Control, evening: 1, allDay: 1, paid: 1500}
		} else {
			s.people[i] = participant{arm: Treatment, offPeak: 1, allDay: 1, paid: 1000, subsidy: 500, offer: true}
		}
	}
	r, err := Estimate(t.Context(), s)
	if err != nil || r.Control.Evening != 32 || r.Treatment.Evening != 0 || r.Estimate == nil || r.Estimate.OffPeak != 20 ||
		r.Estimate.AllDay != nil || !slices.Contains(r.Reasons, "all_day_unproven") ||
		r.Bootstrap.OffPeak95 != [2]float64{20, 20} || r.Bootstrap.AllDay95 != [2]float64{} {
		t.Fatalf("migration treated as additional all-day visits: %+v %v", r, err)
	}
}

func TestEstimateFactsOnly(t *testing.T) {
	for _, tc := range []struct {
		name, reason string
		change       func(*ReportSnapshot)
	}{
		{"unset", "minimum_unset", func(s *ReportSnapshot) { s.header.MinPerArm = 0 }},
		{"insufficient", "insufficient_sample", func(s *ReportSnapshot) { s.header.MinPerArm = 21 }},
		{"unfinished", "observation_open", func(s *ReportSnapshot) { s.header.DataCutoff = s.header.ObserveUntil.Add(-time.Millisecond) }},
		{"stockout", "inventory_affected", func(s *ReportSnapshot) { s.header.Inventory = "affected" }},
		{"unsealed", "inventory_unknown", func(s *ReportSnapshot) { s.header.Inventory = "" }},
		{"lost exposure", "exposure_unknown", func(s *ReportSnapshot) { s.exposureKnown = false }},
		{"missing evidence", "incomplete_evidence", func(s *ReportSnapshot) { s.incomplete = true }},
		{"limit", "bootstrap_limit", func(s *ReportSnapshot) {
			for len(s.people) <= maxBootstrapUsers {
				s.people = append(s.people, participant{arm: Treatment})
			}
		}},
		{"zero", "off_peak_unproven", func(s *ReportSnapshot) {
			for i := range s.people {
				s.people[i].offPeak = 0
			}
		}},
		{"negative", "off_peak_unproven", func(s *ReportSnapshot) {
			for i, p := range s.people {
				if p.arm == Treatment {
					s.people[i].offPeak = 0
				}
			}
		}},
		{"interval touches zero", "off_peak_unproven", func(s *ReportSnapshot) {
			for i := range s.people {
				s.people[i].offPeak = 0
			}
			// A single person returns on two days: resampling one person
			// must never separate those two receipts.
			s.people[32].offPeak = 2
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := fixedSample()
			tc.change(&s)
			r, err := Estimate(t.Context(), s)
			if err != nil || !slices.Contains(r.Reasons, tc.reason) || r.Estimate != nil || r.Treatment.SubsidyCents != 9000 {
				t.Fatalf("unexpected result: %+v %v", r, err)
			}
			if tc.name == "interval touches zero" && (r.Bootstrap == nil || r.Bootstrap.OffPeak95[0] != 0 || r.Bootstrap.OffPeak95[1] != 6) {
				t.Fatalf("wrong cluster interval: %+v", r.Bootstrap)
			}
			if !s.exposureKnown && (r.Control.ExposedUsers != nil || r.Control.ObservedExposedUsers != 16) {
				t.Fatal("unknown exposure represented as zero")
			}
			wire, err := json.Marshal(r)
			if err != nil || strings.Contains(string(wire), "estimate") || strings.Contains(string(wire), "centsPerOffPeak") {
				t.Fatalf("disclosed an estimate: %s", wire)
			}
		})
	}
}

func TestEstimateShanghaiBoundaries(t *testing.T) {
	zone, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		t.Fatal(err)
	}
	var p participant
	// Friday from 10:59 to 20:00, then Saturday and Monday afternoon.
	for _, stamp := range []string{"2026-12-25T02:59Z", "2026-12-25T03:00Z", "2026-12-25T05:59Z", "2026-12-25T06:00Z", "2026-12-25T08:59Z", "2026-12-25T09:00Z", "2026-12-25T11:59Z", "2026-12-25T12:00Z", "2026-12-26T06:00Z", "2026-12-28T06:00Z"} {
		when, err := time.Parse("2006-01-02T15:04Z", stamp)
		if err != nil {
			t.Fatal(err)
		}
		if err = p.redeem(when.In(zone), 1000, 0); err != nil {
			t.Fatal(err)
		}
	}
	if p.midday != 2 || p.offPeak != 3 || p.evening != 2 || p.allDay != 9 || p.paid != 10000 {
		t.Fatalf("incorrect boundaries: %+v", p)
	}
	if err = p.redeem(time.Time{}, math.MaxUint64, 0); !errors.Is(err, ErrOverflow) {
		t.Fatal(err)
	}
}

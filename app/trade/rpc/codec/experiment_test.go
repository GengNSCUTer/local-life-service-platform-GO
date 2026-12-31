package codec

import (
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/tradepb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/growth"
	"google.golang.org/protobuf/proto"
)

func TestExperimentReportRoundTrip(t *testing.T) {
	start := time.Unix(1893456000, 123456789).UTC()
	r := growth.Report{
		ShopID: math.MaxUint64, ExperimentID: 91, VoucherID: 8, RuleVersion: math.MaxUint64 - 1,
		StartsAt: start, ObserveUntil: start.Add(48 * time.Hour), DataCutoff: start.Add(time.Hour),
		Simulated: true, TimeZone: "Asia/Shanghai", Scope: "platform_same_shop_net_redemptions", Inventory: "unknown",
		Control: growth.ArmFacts{Users: 130, ClaimedUsers: 1},
		Treatment: growth.ArmFacts{Users: 107, ObservedExposedUsers: 72, OfferUsers: 60, ClaimedUsers: 49, RedeemedUsers: 22,
			Midday: 1, OffPeak: 17, Evening: 4, AllDay: 22, PaidCents: math.MaxUint64, SubsidyCents: 9000},
		Reasons: []string{"observation_open", "minimum_unset", "inventory_unknown", "exposure_unknown"},
	}
	check := func() {
		t.Helper()
		buf, err := proto.Marshal(EncodeExperimentReport(r))
		if err != nil {
			t.Fatal(err)
		}
		var wire tradepb.ExperimentReport
		if err := proto.Unmarshal(buf, &wire); err != nil {
			t.Fatal(err)
		}
		got, err := DecodeExperimentReport(&wire)
		if err != nil || !reflect.DeepEqual(got, r) {
			t.Fatalf("report lost fields: %+v (%v)", got, err)
		}
	}
	check()
	r.MinPerArm, r.Inventory, r.DataCutoff = 100, "clear", r.ObserveUntil
	r.Control.ExposedUsers = new(uint64)
	r.Treatment.ExposedUsers = new(uint64(72))
	r.Bootstrap = &growth.Bootstrap{Seed: 34, Stream: 9, Draws: 2000, OffPeak95: [2]float64{-1.25, 21}, AllDay95: [2]float64{-2, 27.125}}
	r.Reasons = []string{"off_peak_unproven"}
	check()
	r.Bootstrap.OffPeak95[0] = 0.125
	r.Estimate = &growth.Increment{OffPeak: 17, CentsPerOffPeak: 9000.0 / 17}
	r.Reasons = []string{"all_day_unproven"}
	check()
	r.Bootstrap.AllDay95[0] = 1
	r.Estimate.AllDay = new(22.0)
	r.Reasons = []string{}
	check()

	for name, change := range map[string]func(*tradepb.ExperimentReport){
		"missing timestamp":   func(w *tradepb.ExperimentReport) { w.DataCutoff = nil },
		"missing arm":         func(w *tradepb.ExperimentReport) { w.Control = nil },
		"invalid denominator": func(w *tradepb.ExperimentReport) { w.Treatment.Users = 0 },
		"hidden exposure":     func(w *tradepb.ExperimentReport) { w.Control.ExposedUsers = nil },
		"missing interval":    func(w *tradepb.ExperimentReport) { w.Bootstrap = nil },
		"short interval":      func(w *tradepb.ExperimentReport) { w.Bootstrap.OffPeakInterval = []float64{1} },
		"long interval":       func(w *tradepb.ExperimentReport) { w.Bootstrap.AllDayInterval = []float64{1, 2, 3} },
		"reversed interval":   func(w *tradepb.ExperimentReport) { w.Bootstrap.OffPeakInterval = []float64{2, 1} },
		"zero crossing":       func(w *tradepb.ExperimentReport) { w.Bootstrap.OffPeakInterval[0] = 0 },
		"non-finite interval": func(w *tradepb.ExperimentReport) { w.Bootstrap.AllDayInterval[1] = math.Inf(1) },
		"non-finite estimate": func(w *tradepb.ExperimentReport) { w.Estimate.CentsPerOffPeak = math.NaN() },
		"unknown reason":      func(w *tradepb.ExperimentReport) { w.Reasons = []string{"private details"} },
		"incomplete evidence": func(w *tradepb.ExperimentReport) { w.Reasons = []string{"incomplete_evidence"} },
		"extra field":         func(w *tradepb.ExperimentReport) { w.Treatment.ProtoReflect().SetUnknown([]byte{0x78, 0x01}) },
	} {
		wire := proto.Clone(EncodeExperimentReport(r)).(*tradepb.ExperimentReport)
		change(wire)
		if _, err := DecodeExperimentReport(wire); err == nil {
			t.Errorf("accepted %s", name)
		}
	}
}

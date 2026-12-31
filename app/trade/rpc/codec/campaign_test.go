package codec

import (
	"reflect"
	"testing"
	"time"

	pb "github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/tradepb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/growth"
	"google.golang.org/protobuf/proto"
)

func TestCampaignDraftRoundTrip(t *testing.T) {
	zone, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		t.Fatal(err)
	}
	start := time.Date(2028, 2, 29, 0, 0, 0, 0, zone)
	end := start.AddDate(0, 0, 1)
	next := end.UTC().Add(24 * time.Hour)
	f := growth.CampaignForm{ShopID: 9, ExperimentID: 92, VoucherID: 8, RuleVersion: 3, Segment: growth.NewCustomer,
		StartsAt: next, ClaimUntil: next.Add(time.Hour), ObserveUntil: next.Add(24 * time.Hour), BudgetCents: 30000, DiscountCents: 500, QuotaCount: 60}
	d := growth.CampaignDraft{Diagnosis: growth.Diagnosis{
		ShopID: 9, ExperimentID: 92, RuleVersion: 3, ReferenceExperimentID: 91, Date: "2028-02-29", TimeZone: "Asia/Shanghai", Simulated: true, TargetSaleAvailable: true, Reasons: []string{},
		Dashboard: growth.DashboardFacts{Source: "GetShopDashboard.occurred", StartsAt: start, EndsAt: end, Cutoff: end.UTC(),
			ObservedExposureUsers: 9, ObservedExposureCount: 11, ExposureSealed: true, Claimed: new(uint64(8)), Captured: new(uint64(7)),
			Refunded: new(uint64(1)), FinancialReversals: new(uint64), Redeemed: new(uint64(5)), Reversed: new(uint64(1)), NetRedemptions: new(int64(4))},
		Reference: &growth.ReferenceFacts{Source: "GetExperimentReport", ExperimentID: 91, RuleVersion: 2, StartsAt: start.UTC(), ObserveUntil: end.UTC(), DataCutoff: end.UTC(),
			Inventory: "clear", MinPerArm: 100, ControlUsers: 110, TreatmentUsers: 120, OffPeakSupported: true, LiftSupported: true},
	}, Tools: growth.AssistantTools(), Form: &f}
	check := func() {
		t.Helper()
		raw, err := proto.Marshal(EncodeCampaignDraft(d))
		if err != nil {
			t.Fatal(err)
		}
		var wire pb.CampaignDraft
		if err := proto.Unmarshal(raw, &wire); err != nil {
			t.Fatal(err)
		}
		got, err := DecodeCampaignDraft(&wire, 9, 92, "2028-02-29")
		if err != nil || !reflect.DeepEqual(got, d) {
			t.Fatalf("draft lost fields (%v)", err)
		}
	}
	check()
	for name, mutate := range map[string]func(*pb.CampaignDraft){
		"tool injection":              func(w *pb.CampaignDraft) { w.Tools[2] = "Publish" },
		"form mismatch":               func(w *pb.CampaignDraft) { w.Form.RuleVersion++ },
		"cross shop":                  func(w *pb.CampaignDraft) { w.Diagnosis.ShopId++ },
		"wrong reference":             func(w *pb.CampaignDraft) { w.Diagnosis.Reference.ExperimentId++ },
		"wrong day":                   func(w *pb.CampaignDraft) { w.Diagnosis.Dashboard.StartsAt.Seconds++ },
		"raw fields":                  func(w *pb.CampaignDraft) { w.Diagnosis.Reference.ProtoReflect().SetUnknown([]byte{0x78, 0x01}) },
		"payment anomaly":             func(w *pb.CampaignDraft) { w.Diagnosis.Dashboard.FinancialReversals = new(uint64(1)) },
		"unsupported lift":            func(w *pb.CampaignDraft) { w.Diagnosis.Reference.LiftSupported = new(bool) },
		"missing support":             func(w *pb.CampaignDraft) { w.Diagnosis.Reference.OffPeakSupported = nil },
		"missing differences":         func(w *pb.CampaignDraft) { w.Diagnosis.Dashboard.Differences = nil },
		"missing payment differences": func(w *pb.CampaignDraft) { w.Diagnosis.Dashboard.PaymentDifferences = nil },
		"missing exposure count":      func(w *pb.CampaignDraft) { w.Diagnosis.Dashboard.ObservedExposureCount = nil },
		"exposures without users":     func(w *pb.CampaignDraft) { w.Diagnosis.Dashboard.ObservedExposureUsers = new(uint64) },
		"impossible net":              func(w *pb.CampaignDraft) { w.Diagnosis.Dashboard.NetRedemptions = new(int64(5)) },
		"missing reversals":           func(w *pb.CampaignDraft) { w.Diagnosis.Dashboard.Reversed = nil },
		"wrapped positive net": func(w *pb.CampaignDraft) {
			w.Diagnosis.Dashboard.Redeemed = new(uint64(3))
			w.Diagnosis.Dashboard.Reversed = new(^uint64(0))
		},
		"missing net":           func(w *pb.CampaignDraft) { w.Diagnosis.Dashboard.NetRedemptions = nil },
		"missing sale check":    func(w *pb.CampaignDraft) { w.Diagnosis.TargetSaleAvailable = nil },
		"unavailable prefill":   func(w *pb.CampaignDraft) { w.Diagnosis.TargetSaleAvailable = new(bool) },
		"prefill without model": func(w *pb.CampaignDraft) { w.Tools = w.Tools[:2] },
		"early seal":            func(w *pb.CampaignDraft) { w.Diagnosis.Dashboard.Cutoff.Seconds-- },
		"fallback with form":    func(w *pb.CampaignDraft) { w.Fallback = "model_timeout" },
		"free text":             func(w *pb.CampaignDraft) { w.Diagnosis.Dashboard.Source = "private text" },
	} {
		wire := proto.Clone(EncodeCampaignDraft(d)).(*pb.CampaignDraft)
		mutate(wire)
		if _, err := DecodeCampaignDraft(wire, 9, 92, d.Diagnosis.Date); err == nil {
			t.Errorf("accepted %s", name)
		}
	}
	d.BlockUnavailableSale()
	check() // A sale lost during the final recheck keeps the three executed tools.
	d.Tools = growth.AssistantTools()[:2]
	check() // Or the first check already blocked the advisor.
	d.Diagnosis.TargetSaleAvailable = true
	d.Diagnosis.Reasons = []string{}
	for _, fallback := range []string{"model_timeout", "model_rejected", "model_unavailable", "manual"} {
		d.Fallback = fallback
		d.Tools = growth.AssistantTools()
		check()
		d.Tools = d.Tools[:2]
		if fallback == "model_timeout" || fallback == "model_unavailable" {
			check()
		} else if _, err := DecodeCampaignDraft(EncodeCampaignDraft(d), 9, 92, d.Diagnosis.Date); err == nil {
			t.Errorf("accepted %s without executing the advisor", fallback)
		}
	}
	d.Fallback = "evidence_blocked"
	d.Diagnosis.Dashboard.Captured = nil
	d.Diagnosis.Dashboard.Differences = 2
	d.Diagnosis.Dashboard.PaymentDifferences = 1
	d.Diagnosis.Dashboard.Reversed = new(uint64(6))
	d.Diagnosis.Dashboard.NetRedemptions = new(int64(-1))
	d.Diagnosis.Reasons = []string{"payment_anomaly", "incomplete_evidence", "no_net_redemptions"}
	check()
	d.BlockUnavailableSale()
	check()
	for name, mutate := range map[string]func(*pb.CampaignDraft){
		"private diagnosis":  func(w *pb.CampaignDraft) { w.Diagnosis.Reasons = []string{"private SQL"} },
		"missing blocker":    func(w *pb.CampaignDraft) { w.Diagnosis.Reasons = w.Diagnosis.Reasons[1:] },
		"extra blocker":      func(w *pb.CampaignDraft) { w.Diagnosis.Reasons = append(w.Diagnosis.Reasons, "missing_comparison") },
		"wrong availability": func(w *pb.CampaignDraft) { w.Diagnosis.TargetSaleAvailable = new(true) },
		"wrong priority": func(w *pb.CampaignDraft) {
			reasons := w.Diagnosis.Reasons
			reasons[0], reasons[1] = reasons[1], reasons[0]
		},
		"swapped tools":                   func(w *pb.CampaignDraft) { w.Tools[0], w.Tools[1] = w.Tools[1], w.Tools[0] },
		"advisor despite payment anomaly": func(w *pb.CampaignDraft) { w.Tools = growth.AssistantTools() },
		"missing check even with blocker": func(w *pb.CampaignDraft) { w.Diagnosis.TargetSaleAvailable = nil },
		"blocked model timeout":           func(w *pb.CampaignDraft) { w.Fallback = "model_timeout" },
		"blocked with form":               func(w *pb.CampaignDraft) { w.Form = EncodeCampaignForm(f) },
	} {
		wire := proto.Clone(EncodeCampaignDraft(d)).(*pb.CampaignDraft)
		mutate(wire)
		if _, err := DecodeCampaignDraft(wire, 9, 92, d.Diagnosis.Date); err == nil {
			t.Errorf("accepted %s", name)
		}
	}
}

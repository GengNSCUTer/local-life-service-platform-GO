package handler

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/gateway/api/internal/svc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/codec"
	pb "github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/tradepb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/growth"
	"github.com/redis/go-redis/v9"
	"github.com/zeromicro/go-zero/rest"
	"github.com/zeromicro/go-zero/rest/router"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func campaignRequests(t *testing.T, s *svc.ServiceContext, conn *redemptionConn) func(string, string, string, int, int) string {
	t.Helper()
	cache := redis.NewClient(&redis.Options{})
	t.Cleanup(func() { cache.Close() })
	cache.AddHook(messageSession{})
	s.Cache, s.CallerToken = cache, "gateway"
	var cfg rest.RestConf
	cfg.Name, cfg.Log.Mode, cfg.Log.Encoding = "campaign", "console", "plain"
	server, err := rest.NewServer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { server.Stop() })
	RegisterHandlers(server, s)
	routes := router.NewRouter()
	for _, route := range server.Routes() {
		if err := routes.Handle(route.Method, route.Path, route.Handler); err != nil {
			t.Fatal(route.Path, err)
		}
	}

	approval, digest := strings.Repeat("a", 32), strings.Repeat("b", 64)
	return func(method, path, body string, logins, want int) string {
		t.Helper()
		conn.calls = 0
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		r.Header.Set(auth.UserIDMetadata, "999")
		r.Header.Set(auth.CallerTokenMetadata, "forged")
		for range logins {
			r.Header.Add("Authorization", "Bearer test")
		}
		w := httptest.NewRecorder()
		routes.ServeHTTP(w, r)
		var result struct {
			Success  *bool
			ErrorMsg string
			Data     json.RawMessage
		}
		if w.Code != want || w.Header().Get("Cache-Control") != "no-store" || json.Unmarshal(w.Body.Bytes(), &result) != nil ||
			result.Success == nil || *result.Success != (want == 200) || (want != 200 && (result.ErrorMsg == "" || len(result.Data) != 0 ||
			strings.Contains(result.ErrorMsg, "private details") || strings.Contains(result.ErrorMsg, approval) || strings.Contains(result.ErrorMsg, digest))) {
			t.Fatalf("%s: got %d, want %d with private response", path, w.Code, want)
		}
		if (want == 400 || want == 401) && conn.calls != 0 {
			t.Fatal("invalid request reached Trade")
		}
		return string(result.Data)
	}
}

func TestCampaignRoutes(t *testing.T) {
	conn := &redemptionConn{t: t}
	s := &svc.ServiceContext{Trade: pb.NewTradeClient(conn)}
	request := campaignRequests(t, s, conn)
	base := "/merchant/shops/9/campaigns/92/"
	approval, digest := strings.Repeat("a", 32), strings.Repeat("b", 64)
	marshal := func(v any) string {
		t.Helper()
		raw, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		return string(raw)
	}
	start := time.Date(2030, 1, 1, 0, 0, 0, 123000000, time.UTC)
	rules := growth.CampaignRules{
		ShopID: 9, ExperimentID: 92, VoucherID: 8, RuleVersion: ^uint64(0), Segment: growth.OffPeak,
		StartsAt: start, ClaimUntil: start.Add(time.Hour), ObserveUntil: start.Add(24 * time.Hour),
		BudgetCents: 30000, DiscountCents: 500, QuotaCount: 60, ExpiresAt: start.Add(-time.Hour), Date: "2028-02-29",
	}
	zone, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		t.Fatal(err)
	}
	day, err := time.ParseInLocation(time.DateOnly, rules.Date, zone)
	if err != nil {
		t.Fatal(err)
	}
	draft := growth.CampaignDraft{
		Diagnosis: growth.Diagnosis{ShopID: 9, ExperimentID: 92, RuleVersion: rules.RuleVersion, Date: rules.Date, TimeZone: zone.String(), Simulated: true, TargetSaleAvailable: true,
			Dashboard: growth.DashboardFacts{Source: "GetShopDashboard.occurred", StartsAt: day, EndsAt: day.AddDate(0, 0, 1), Cutoff: start},
			Reasons:   []string{"inventory_unknown", "incomplete_evidence", "no_net_redemptions", "missing_comparison"}},
		Tools: growth.AssistantTools()[:2], Fallback: "evidence_blocked",
	}
	form := rules.Form()
	preview := growth.CampaignPreview{RequestID: "request-1", Form: form, ApprovalID: approval, Digest: digest, OriginalCents: 9007199254740993, ExpiresAt: start.Add(-time.Hour)}
	receipt := growth.CampaignReceipt{RequestID: preview.RequestID, ShopID: 9, ExperimentID: 92, RuleVersion: rules.RuleVersion, PublishedAt: start.Add(-2 * time.Hour)}
	previewBody := `{"requestId":"request-1","form":` + marshal(form) + "}"
	publishBody := marshal(growth.CampaignConfirmation{RequestID: preview.RequestID, ApprovalID: approval, Digest: digest, Form: form, Confirmed: true})
	for _, tc := range []struct {
		action, method, body, rpc string
		input, output             proto.Message
		result                    any
	}{
		{"rules", "GET", "", pb.Trade_GetCampaignRules_FullMethodName, &pb.CampaignRulesRequest{ShopId: 9, ExperimentId: 92}, codec.EncodeCampaignRules(rules), rules},
		{"draft", "POST", `{"date":"2028-02-29"}`, pb.Trade_DraftCampaign_FullMethodName, &pb.DraftCampaignRequest{ShopId: 9, ExperimentId: 92, Date: rules.Date}, codec.EncodeCampaignDraft(draft), draft},
		{"preview", "POST", previewBody, pb.Trade_PreviewCampaign_FullMethodName, &pb.PreviewCampaignRequest{
			ShopId: 9, ExperimentId: 92, RequestId: preview.RequestID, Form: codec.EncodeCampaignForm(form)}, codec.EncodeCampaignPreview(preview), preview},
		{"publish", "POST", publishBody, pb.Trade_PublishCampaign_FullMethodName, &pb.PublishCampaignRequest{
			ShopId: 9, ExperimentId: 92, RequestId: preview.RequestID, Form: codec.EncodeCampaignForm(form), ApprovalId: approval, Digest: digest, Confirmed: true}, codec.EncodeCampaignReceipt(receipt), receipt},
	} {
		path := base + tc.action
		conn.output = tc.output
		for _, n := range []int{0, 2} {
			request(tc.method, path, tc.body, n, 401)
		}
		request(tc.method, path+"?actorId=42", tc.body, 1, 400)
		request(tc.method, strings.Replace(path, "/9/", "/0/", 1), tc.body, 1, 400)
		request(tc.method, strings.Replace(path, "/92/", "/18446744073709551616/", 1), tc.body, 1, 400)
		if got := request(tc.method, path, tc.body, 1, 200); got != marshal(tc.result) || conn.calls != 1 || conn.method != tc.rpc || !proto.Equal(conn.input, tc.input) {
			t.Errorf("unexpected %s request or response", tc.action)
		}
	}
	request("GET", base+"rules", "{}", 1, 400)
	for _, body := range []string{"", "null", `{"date":"2027-02-29"}`, `{"date":"2028-02-29T00:00:00Z"}`, `{"Date":"2028-02-29"}`,
		`{"date":"2028-02-29","date":"2028-02-29"}`, `{"date":"2028-02-29","tools":["publish"]}`, `{"date":"2028-02-29","sql":"SELECT 1"}`} {
		request("POST", base+"draft", body, 1, 400)
	}
	for action, body := range map[string]string{"preview": previewBody, "publish": publishBody} {
		path := base + action
		for _, malformed := range []string{"", body + "{}", strings.Repeat(" ", 4096) + body, `{"requestId":"request-1"}`, body[:len(body)-1] + `,"requestId":"request-1"}`} {
			request("POST", path, malformed, 1, 400)
		}
		for _, pair := range [][2]string{
			{"request-1", ".."}, {"request-1", "a/b"}, {`"shopId":9`, `"shopId":8`}, {`"experimentId":92`, `"experimentId":91`},
			{`"voucherId":8`, `"voucherId":8,"voucherId":8`}, {"18446744073709551615", "18446744073709551616"},
			{"off_peak", "other"}, {"30000", "30001"}, {`"discountCents":500`, `"discountCents":"500"`}, {`"quotaCount":60`, `"quotaCount":61`},
			{".123Z", ".1230Z"}, {".123Z", ".1230000001Z"}, {".123Z", ".123+00:00"}, {".123Z", "+08:00"}, {"2030-01-01", "2030-02-30"},
			{`"form":{`, `"form":{"actorId":42,`}, {`"form":{`, `"form":{"originalCents":1,`}, {`"form":{`, `"form":{"candidates":[42],`},
			{`"form":{`, `"form":{"sql":"SELECT 1",`}, {`"form":{`, `"form":{"role":"owner",`},
		} {
			bad := strings.Replace(body, pair[0], pair[1], 1)
			if bad == body {
				t.Fatal("invalid negative test fixture")
			}
			request("POST", path, bad, 1, 400)
		}
	}
	request("POST", base+"preview", publishBody, 1, 400)
	request("POST", base+"publish", previewBody, 1, 400)
	for _, pair := range [][2]string{{"true", "false"}, {"true", `"true"`}, {"true", "null"}, {"true", `false,"confirmed":true`}, {approval, strings.ToUpper(approval)}, {digest, "invalid"}} {
		request("POST", base+"publish", strings.Replace(publishBody, pair[0], pair[1], 1), 1, 400)
	}
	rules.ShopID++
	conn.output = codec.EncodeCampaignRules(rules)
	request("GET", base+"rules", "", 1, 503)
	draft.BlockUnavailableSale()
	conn.output = codec.EncodeCampaignDraft(draft)
	raw := request("POST", base+"draft", `{"date":"2028-02-29"}`, 1, 200)
	if raw != marshal(draft) || !strings.Contains(raw, `"targetSaleAvailable":false`) ||
		!strings.Contains(raw, `"reasons":["target_sale_unavailable","inventory_unknown",`) {
		t.Fatal("unavailable sale must retain secondary blockers")
	}
	missing := codec.EncodeCampaignDraft(draft)
	missing.Diagnosis.TargetSaleAvailable = nil
	conn.output = missing
	request("POST", base+"draft", `{"date":"2028-02-29"}`, 1, 503)
	draft.Diagnosis.Date = "2028-02-28"
	conn.output = codec.EncodeCampaignDraft(draft)
	request("POST", base+"draft", `{"date":"2028-02-29"}`, 1, 503)
	preview.Form.VoucherID++
	conn.output = codec.EncodeCampaignPreview(preview)
	request("POST", base+"preview", previewBody, 1, 503)
	receipt.RequestID = "another"
	conn.output = codec.EncodeCampaignReceipt(receipt)
	request("POST", base+"publish", publishBody, 1, 503)
	fail := &merchantFailureConn{}
	s.Trade = pb.NewTradeClient(fail)
	for code, want := range map[codes.Code]int{codes.PermissionDenied: 403, codes.NotFound: 404, codes.Aborted: 409, codes.FailedPrecondition: 410, codes.OutOfRange: 422, codes.Unavailable: 503, codes.Unimplemented: 503} {
		fail.code = code
		request("POST", base+"publish", publishBody, 1, want)
	}
}

// Only aggregate facts cross this read-only boundary. No buyer, order or
// payment fixtures are needed to exercise the assistant and the HTTP codec.
type campaignRouteSource struct {
	rules    growth.CampaignRules
	evidence growth.AssistantEvidence
	reads    []string
}

func newCampaignRouteSource() *campaignRouteSource {
	start := time.Date(2028, 3, 2, 6, 0, 0, 123000000, time.UTC)
	cutoff := time.Date(2028, 3, 1, 1, 0, 0, 0, time.UTC)
	r := growth.CampaignRules{
		ShopID: 9, ExperimentID: 92, RuleVersion: 3, VoucherID: 8, Segment: growth.OffPeak,
		Date: "2028-02-29", ReferenceExperimentID: 91, BudgetCents: 30000, DiscountCents: 500, QuotaCount: 60,
		StartsAt: start, ClaimUntil: start.Add(3 * time.Hour), ObserveUntil: start.Add(24 * time.Hour), ExpiresAt: start.Add(-time.Hour),
	}
	exposure := growth.Metric{Users: 9, Count: 11}
	return &campaignRouteSource{rules: r, evidence: growth.AssistantEvidence{
		ShopID: r.ShopID, ExperimentID: r.ExperimentID, RuleVersion: r.RuleVersion, ReferenceExperimentID: r.ReferenceExperimentID,
		Date: r.Date, Cutoff: cutoff, TargetSaleAvailable: true, ExposureSealedAfterClose: true, ObservedExposure: exposure,
		Occurred: growth.Funnel{
			Exposure: &exposure, DenominatorUsers: new(exposure.Users),
			Claimed: &growth.Metric{Users: 8, Count: 8}, Captured: &growth.Metric{Users: 7, Count: 7},
			Refunded: &growth.Metric{}, FinancialReversal: &growth.Metric{},
			Redeemed: &growth.Metric{Users: 5, Count: 5}, Reversed: &growth.Metric{Users: 1, Count: 1}, NetRedemptions: new(int64(4)),
		},
		Reference: &growth.Report{
			ShopID: r.ShopID, ExperimentID: r.ReferenceExperimentID, RuleVersion: 2, VoucherID: 7,
			StartsAt: cutoff.Add(-72 * time.Hour), ObserveUntil: cutoff.Add(-24 * time.Hour), DataCutoff: cutoff,
			TimeZone: "Asia/Shanghai", Simulated: true, Scope: "platform_same_shop_net_redemptions", Inventory: "clear", MinPerArm: 100,
			Control:   growth.ArmFacts{Users: 110, ObservedExposedUsers: 72, ExposedUsers: new(uint64(72))},
			Treatment: growth.ArmFacts{Users: 120, ObservedExposedUsers: 80, ExposedUsers: new(uint64(80))},
			Bootstrap: &growth.Bootstrap{OffPeak95: [2]float64{1, 5}, AllDay95: [2]float64{1, 4}},
			Estimate:  &growth.Increment{OffPeak: 3, AllDay: new(2.0)},
		},
	}}
}

func (s *campaignRouteSource) allowed(actor, shop, experiment uint64) bool {
	return actor == 42 && shop == s.rules.ShopID && experiment == s.rules.ExperimentID
}

func (s *campaignRouteSource) ReadAssistantMetrics(_ context.Context, actor, shop, experiment uint64, date string) (growth.AssistantEvidence, error) {
	if !s.allowed(actor, shop, experiment) || date != s.rules.Date {
		return growth.AssistantEvidence{}, growth.ErrIneligible
	}
	s.reads = append(s.reads, "GetMetrics")
	return s.evidence, nil
}

func (s *campaignRouteSource) ReadAssistantRules(_ context.Context, actor, shop, experiment uint64) (growth.CampaignRules, error) {
	if !s.allowed(actor, shop, experiment) {
		return growth.CampaignRules{}, growth.ErrIneligible
	}
	s.reads = append(s.reads, "GetRules")
	return s.rules, nil
}

type slowCampaignAdvisor struct{}

func (slowCampaignAdvisor) Suggest(ctx context.Context, in growth.AdvisorInput) (growth.Advice, error) {
	<-ctx.Done()
	// A late positive recommendation must never become a prefill.
	return growth.LocalAdvisor{}.Suggest(ctx, in)
}

// The Trade stand-in runs the real assistant but issues a synthetic preview.
// Any attempt to publish fails the test, even with explicit credentials.
type campaignRouteConn struct {
	*redemptionConn
	source  *campaignRouteSource
	advisor growth.Advisor
}

func (c *campaignRouteConn) Invoke(ctx context.Context, method string, in, out any, opts ...grpc.CallOption) error {
	c.t.Helper()
	md, _ := metadata.FromOutgoingContext(ctx)
	ids := md.Get(auth.UserIDMetadata)
	if len(ids) != 1 {
		c.t.Fatal("expected exactly one owner")
	}
	actor, err := strconv.ParseUint(ids[0], 10, 64)
	if err != nil || actor != 42 {
		c.t.Fatal("expected the session owner")
	}
	switch method {
	case pb.Trade_DraftCampaign_FullMethodName:
		req := in.(*pb.DraftCampaignRequest)
		a, err := growth.NewAssistant(c.source, actor, req.ShopId, req.ExperimentId, req.Date)
		if err != nil {
			c.t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(ctx, 6*time.Second)
		defer cancel()
		draft, err := a.DraftCampaign(ctx, c.advisor)
		if err == growth.ErrIneligible {
			return status.Error(codes.PermissionDenied, "forbidden")
		}
		if err != nil {
			c.t.Fatal(err)
		}
		c.output = codec.EncodeCampaignDraft(draft)
	case pb.Trade_GetCampaignRules_FullMethodName:
		req := in.(*pb.CampaignRulesRequest)
		rules, err := c.source.ReadAssistantRules(ctx, actor, req.ShopId, req.ExperimentId)
		if err != nil {
			c.t.Fatal(err)
		}
		c.output = codec.EncodeCampaignRules(rules)
	case pb.Trade_PreviewCampaign_FullMethodName:
		req := in.(*pb.PreviewCampaignRequest)
		f, err := codec.DecodeCampaignForm(req.Form, req.ShopId, req.ExperimentId)
		if err != nil || !c.source.allowed(actor, req.ShopId, req.ExperimentId) || c.source.rules.ValidateForm(f) != nil {
			c.t.Fatal("preview outside the owner's policy")
		}
		c.output = codec.EncodeCampaignPreview(growth.CampaignPreview{
			RequestID: req.RequestId, Form: f, OriginalCents: 1900, ApprovalID: strings.Repeat("a", 32),
			Digest: strings.Repeat("b", 64), ExpiresAt: c.source.evidence.Cutoff.Add(5 * time.Minute),
		})
	default:
		c.t.Fatalf("unexpected Trade call %s", method)
	}
	return c.redemptionConn.Invoke(ctx, method, in, out, opts...)
}

func TestCampaignAssistantPreviewRoutes(t *testing.T) {
	const base = "/merchant/shops/9/campaigns/92/"
	const draftBody = `{"date":"2028-02-29"}`
	for _, tc := range []struct {
		name     string
		advisor  growth.Advisor
		fallback string
	}{
		{"prefill", growth.LocalAdvisor{}, ""},
		{"model_timeout", slowCampaignAdvisor{}, "model_timeout"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := newCampaignRouteSource()
			conn := &campaignRouteConn{redemptionConn: &redemptionConn{t: t}, source: src, advisor: tc.advisor}
			request := campaignRequests(t, &svc.ServiceContext{Trade: pb.NewTradeClient(conn)}, conn.redemptionConn)
			request("POST", base+"draft", draftBody, 0, 401)
			request("POST", base+"draft", `{"date":"2028-02-29","tools":["PublishCampaign"]}`, 1, 400)
			request("POST", "/merchant/shops/10/campaigns/92/draft", draftBody, 1, 403)
			started := time.Now()
			raw := request("POST", base+"draft", draftBody, 1, 200)
			elapsed := time.Since(started)
			var d growth.CampaignDraft
			if err := json.Unmarshal([]byte(raw), &d); err != nil {
				t.Fatal(err)
			}
			tools := []string{"GetMetrics", "GetRules", "DraftCampaign"}
			if conn.calls != 1 || conn.method != pb.Trade_DraftCampaign_FullMethodName || d.Fallback != tc.fallback ||
				!slices.Equal(d.Tools, tools) || !slices.Equal(src.reads, tools[:2]) {
				t.Fatal("unexpected draft fallback, read sequence or RPC")
			}
			for _, key := range []string{"approvalId", "digest", "confirmed", "publishedAt", "originalCents"} {
				if strings.Contains(raw, `"`+key+`"`) {
					t.Fatalf("draft contained %s", key)
				}
			}
			x, f, r := d.Diagnosis, d.Diagnosis.Dashboard, d.Diagnosis.Reference
			day := time.Date(2028, 2, 28, 16, 0, 0, 0, time.UTC)
			if x.ShopID != 9 || x.ExperimentID != 92 || x.RuleVersion != 3 || x.ReferenceExperimentID != 91 ||
				x.Date != src.rules.Date || x.TimeZone != "Asia/Shanghai" || !x.Simulated || !x.TargetSaleAvailable || len(x.Reasons) != 0 ||
				f.Source != "GetShopDashboard.occurred" || !f.StartsAt.Equal(day) || !f.EndsAt.Equal(day.Add(24*time.Hour)) ||
				f.Cutoff != src.evidence.Cutoff || !f.ExposureSealed || f.ObservedExposureUsers != 9 || f.ObservedExposureCount != 11 ||
				f.NetRedemptions == nil || *f.NetRedemptions != 4 || f.PaymentDifferences != 0 ||
				r == nil || r.Source != "GetExperimentReport" || r.ExperimentID != 91 || r.RuleVersion != 2 ||
				r.MinPerArm != 100 || r.ControlUsers != 110 || r.TreatmentUsers != 120 || r.Inventory != "clear" ||
				!r.OffPeakSupported || !r.LiftSupported || r.DataCutoff != src.evidence.Cutoff {
				t.Fatal("owner, Shanghai window, occurrence facts or reference evidence changed in transit")
			}
			var form growth.CampaignForm
			wantReads := tools[:2]
			if tc.fallback == "" {
				if d.Form == nil || *d.Form != src.rules.Form() {
					t.Fatal("missing prefill or changed policy, amounts or window")
				}
				form = *d.Form
			} else {
				if elapsed < 3*time.Second || d.Form != nil || !strings.Contains(raw, `"form":null`) {
					t.Fatal("expected an actual model timeout with no prefill")
				}
				var manual growth.CampaignRules
				body := request("GET", base+"rules", "", 1, 200)
				if json.Unmarshal([]byte(body), &manual) != nil || manual != src.rules || conn.calls != 1 || conn.method != pb.Trade_GetCampaignRules_FullMethodName {
					t.Fatal("manual rules unavailable after timeout")
				}
				form = manual.Form()
				form.StartsAt = form.StartsAt.Add(time.Minute)
				wantReads = []string{"GetMetrics", "GetRules", "GetRules"}
			}
			payload, err := json.Marshal(map[string]any{"requestId": "route-review", "form": form})
			if err != nil {
				t.Fatal(err)
			}
			body := string(payload)
			request("POST", "/merchant/shops/10/campaigns/92/preview", body, 1, 400)
			request("POST", "/merchant/shops/9/campaigns/91/preview", body, 1, 400)
			request("POST", base+"preview", strings.Replace(body, `"budgetCents":30000`, `"budgetCents":30001`, 1), 1, 400)
			request("POST", base+"preview", body[:len(body)-1]+`,"confirmed":true}`, 1, 400)
			raw = request("POST", base+"preview", body, 1, 200)
			var preview growth.CampaignPreview
			if json.Unmarshal([]byte(raw), &preview) != nil || conn.calls != 1 || conn.method != pb.Trade_PreviewCampaign_FullMethodName ||
				preview.RequestID != "route-review" || preview.Form != form || preview.OriginalCents != 1900 ||
				preview.ApprovalID != strings.Repeat("a", 32) || preview.Digest != strings.Repeat("b", 64) ||
				preview.ExpiresAt != src.evidence.Cutoff.Add(5*time.Minute) || !slices.Equal(src.reads, wantReads) ||
				strings.Contains(raw, `"confirmed"`) || strings.Contains(raw, `"publishedAt"`) {
				t.Fatal("preview lost its binding or unexpectedly ran the assistant or published")
			}
			// Even a complete preview proof does not imply owner consent.
			missingConsent, err := json.Marshal(map[string]any{"requestId": preview.RequestID, "form": preview.Form,
				"approvalId": preview.ApprovalID, "digest": preview.Digest})
			if err != nil {
				t.Fatal(err)
			}
			request("POST", base+"publish", string(missingConsent), 1, 400)
		})
	}
}

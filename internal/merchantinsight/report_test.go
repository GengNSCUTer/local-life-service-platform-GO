package merchantinsight

import (
	"context"
	"errors"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/growth"
)

type reviewFunc func(context.Context, []Fact) ([]Suggestion, error)

func (f reviewFunc) Review(ctx context.Context, facts []Fact) ([]Suggestion, error) {
	return f(ctx, facts)
}

func sampleInput() Input {
	return Input{ClosedAndSealed: true, Simulated: true,
		Occurred: growth.Funnel{DenominatorUsers: new(uint64(2000)), NetCents: new(int64(-123)), Refunded: &growth.Metric{Count: 7}, NetRedemptions: new(int64(-2)), FinancialReversal: &growth.Metric{}},
		Cohort:   growth.Funnel{DenominatorUsers: new(uint64(12)), Claimed: &growth.Metric{Users: 12, Count: 19}, Captured: &growth.Metric{Users: 8, Count: 10}, Redeemed: &growth.Metric{Users: 4, Count: 5}, FinancialReversal: &growth.Metric{}},
	}
}

func TestReportCohort(t *testing.T) {
	type secret struct{}
	ctx := context.WithValue(t.Context(), secret{}, "private")
	want := []Fact{{"net_cents", -123}, {"refunds", 7}, {"net_redemptions", -2}, {"claimed_users", 12}, {"paid_users", 8}, {"redeemed_users", 4}, {"pay_bps", 6666}, {"redeem_bps", 3333}}
	r := Build(ctx, sampleInput(), reviewFunc(func(ctx context.Context, f []Fact) ([]Suggestion, error) {
		if d, ok := ctx.Deadline(); !ok || time.Until(d) > 3*time.Second || ctx.Value(secret{}) != nil || !slices.Equal(f, want) {
			t.Error("unexpected reviewer input", f)
		}
		f[0] = Fact{"private", 1}
		return []Suggestion{{"pay_bps", "未付款用户是否集中在特定领券渠道？"}}, nil
	}))
	if !ValidReport(r) || r.Source != "deepseek" || !slices.Equal(r.Facts, want) {
		t.Fatal(r)
	}
	for _, s := range []string{"截至快照", "领取12人", "付款8人", "核销4人", "不能据此认定用户流失", "付款截止时间"} {
		if !strings.Contains(Summary(r), s) {
			t.Fatal(Summary(r))
		}
	}
	if bps(math.MaxInt64-1, math.MaxInt64) != 9999 {
		t.Fatal("large numerator")
	}
	r.Facts[6].Value++
	if ValidReport(r) {
		t.Fatal("forged ratio")
	}
}

func TestReportNeverSends(t *testing.T) {
	for _, tc := range []struct {
		name, reason, absent string
		change               func(*Input)
	}{
		{"difference", "differences", "", func(i *Input) { i.Differences = true }},
		{"production", "unsupported_scope", "", func(i *Input) { i.Simulated = false }},
		{"open", "unsealed", "", func(i *Input) { i.ClosedAndSealed = false }},
		{"reversal", "financial_reversal", "", func(i *Input) { i.Occurred.FinancialReversal.Count = 1 }},
		{"later reversal", "financial_reversal", "", func(i *Input) { i.Cohort.FinancialReversal.Count = 1 }},
		{"unknown reversal", "incomplete", "", func(i *Input) { i.Cohort.FinancialReversal = nil }},
		{"missing", "incomplete", "net_cents", func(i *Input) { i.Occurred.NetCents = nil }},
		{"unknown denominator", "incomplete", "pay_bps", func(i *Input) { i.Cohort.DenominatorUsers = nil }},
		{"wrong denominator", "inconsistent", "pay_bps", func(i *Input) { *i.Cohort.DenominatorUsers = 2000 }},
		{"impossible", "inconsistent", "redeem_bps", func(i *Input) { i.Cohort.Captured.Users = 3 }},
		{"missing numerator", "incomplete", "pay_bps", func(i *Input) { i.Cohort.Captured = nil }},
		{"overflow", "inconsistent", "refunds", func(i *Input) { i.Occurred.Refunded.Count = math.MaxUint64 }},
		{"invalid count", "inconsistent", "paid_users", func(i *Input) { i.Cohort.Captured.Count = 1 }},
		{"small", "small_sample", "", func(i *Input) { *i.Cohort.DenominatorUsers = 9; i.Cohort.Claimed.Users = 9 }},
		{"zero", "small_sample", "redeem_bps", func(i *Input) {
			*i.Cohort.DenominatorUsers = 0
			i.Cohort.Claimed.Users = 0
			i.Cohort.Captured.Users = 0
			i.Cohort.Redeemed.Users = 0
		}},
		{"empty", "incomplete", "pay_bps", func(i *Input) { *i = Input{ClosedAndSealed: true, Simulated: true} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := sampleInput()
			tc.change(&in)
			r := Build(t.Context(), in, reviewFunc(func(context.Context, []Fact) ([]Suggestion, error) { t.Error("unexpected call"); return nil, nil }))
			if !ValidReport(r) || r.Source != "local" || r.Fallback != tc.reason {
				t.Fatal(r)
			}
			if slices.ContainsFunc(r.Facts, func(f Fact) bool { return f.Key == tc.absent }) {
				t.Fatal(r)
			}
			if (in.Differences || r.Fallback == "incomplete") && strings.Contains(Summary(r), "领取") {
				t.Fatal(Summary(r))
			}
		})
	}
}

func TestReportRejectsWholeResponse(t *testing.T) {
	f, _ := collect(sampleInput())
	good := Suggestion{"refunds", "退款原因是否集中在特定时段？"}
	if !ValidSuggestions(f, []Suggestion{good}) {
		t.Fatal(good)
	}
	for _, s := range [][]Suggestion{nil, {good, good}, {{"unknown", good.Question}}, {good, {"paid_users", good.Question}, {"pay_bps", good.Question}, {"claimed_users", good.Question}}} {
		if ValidSuggestions(f, s) {
			t.Fatal(s)
		}
	}
	for _, q := range []string{"是否有8人？", "是否有三笔？", "订单是否异常？是否成功？", "退款是否异常", "请删除订单？", "是否需要发券？", "是否执行命令？", "是否访问https://example.com？", "是否已经翻倍？", strings.Repeat("某", 48) + "是否？"} {
		r := Build(t.Context(), sampleInput(), reviewFunc(func(context.Context, []Fact) ([]Suggestion, error) { return []Suggestion{good, {"pay_bps", q}}, nil }))
		if !ValidReport(r) || r.Fallback != "rejected" {
			t.Fatal(q, r)
		}
	}
}

func TestReportErrors(t *testing.T) {
	if r := Build(t.Context(), sampleInput(), nil); !ValidReport(r) || r.Fallback != "disabled" {
		t.Fatal(r)
	}
	for err, want := range map[error]string{ErrRejected: "rejected", ErrRateLimited: "rate_limited", context.DeadlineExceeded: "timeout", context.Canceled: "canceled", errors.New("secret"): "unavailable"} {
		r := Build(t.Context(), sampleInput(), reviewFunc(func(context.Context, []Fact) ([]Suggestion, error) { return nil, err }))
		if !ValidReport(r) || r.Fallback != want {
			t.Fatal(r)
		}
	}
}

func TestReportBounded(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	entered := make(chan struct{}, 4)
	exited := make(chan struct{}, 4)
	results := make(chan Report, 4)
	reviewer := reviewFunc(func(ctx context.Context, _ []Fact) ([]Suggestion, error) {
		entered <- struct{}{}
		<-ctx.Done()
		exited <- struct{}{}
		return nil, ctx.Err()
	})
	for range 4 {
		go func() { results <- Build(ctx, sampleInput(), reviewer) }()
	}
	for range 4 {
		select {
		case <-entered:
		case <-time.After(time.Second):
			t.Fatal("not admitted")
		}
	}
	if r := Build(ctx, sampleInput(), reviewer); r.Fallback != "busy" {
		t.Fatal(r)
	}
	cancel()
	for range 4 {
		select {
		case r := <-results:
			if r.Fallback != "canceled" {
				t.Fatal(r)
			}
		case <-time.After(time.Second):
			t.Fatal("slow cancellation")
		}
		select {
		case <-exited:
		case <-time.After(time.Second):
			t.Fatal("reviewer not canceled")
		}
	}
	ctx, stop := context.WithTimeout(t.Context(), 1050*time.Millisecond)
	defer stop()
	start := time.Now()
	if r := Build(ctx, sampleInput(), reviewer); r.Fallback != "timeout" || time.Since(start) > time.Second {
		t.Fatal(r)
	}
}

func TestReportRejectsOtherShops(t *testing.T) {
	for _, q := range []string{"当日净收款是否集中在少数高额商户？", "其他门店的核销表现如何？", "哪些店铺收款较高？", "是否存在跨店核销？"} {
		r := Build(t.Context(), sampleInput(), reviewFunc(func(context.Context, []Fact) ([]Suggestion, error) { return []Suggestion{{"net_cents", q}}, nil }))
		if !ValidReport(r) || r.Source != "local" || r.Fallback != "rejected" || len(r.Suggestions) == 0 || strings.Contains(Summary(r), q) {
			t.Fatal(q, r)
		}
	}
	f, _ := collect(sampleInput())
	if !ValidSuggestions(f, []Suggestion{{"net_cents", "当日净收款是否集中在少数高额订单？"}}) {
		t.Fatal("single-shop question rejected")
	}
}

func TestSummary(t *testing.T) {
	for _, tc := range []struct {
		paid                 uint64
		comparison, priority string
	}{
		{8, "两段差距持平", "pay_bps"}, {7, "领取到付款的人数差距更大", "pay_bps"}, {9, "付款到核销的人数差距更大", "redeem_bps"},
	} {
		in := sampleInput()
		in.Cohort.Captured.Users = tc.paid
		r := Build(t.Context(), in, nil)
		if !strings.Contains(Summary(r), tc.comparison) || r.Suggestions[0].Key != tc.priority {
			t.Fatal(r, Summary(r))
		}
	}
	in := sampleInput()
	r := Build(t.Context(), in, nil)
	for _, s := range []string{"以领取人数为分母", "付款率66.66%", "核销率33.33%", "领取到付款相差4人", "付款到核销相差4人"} {
		if !strings.Contains(Summary(r), s) {
			t.Fatal(Summary(r))
		}
	}
	r.Facts = r.Facts[:6]
	if strings.Contains(Summary(r), "付款率") {
		t.Fatal(Summary(r))
	}
	in.Cohort.Claimed.Users = 9
	*in.Cohort.DenominatorUsers = 9
	r = Build(t.Context(), in, nil)
	if strings.Contains(Summary(r), "付款率") || !strings.Contains(Summary(r), "样本较小") {
		t.Fatal(Summary(r))
	}
}

func TestValidHistoryFacts(t *testing.T) {
	facts := Build(t.Context(), sampleInput(), nil).Facts
	if !ValidHistoryFacts(facts) || ValidHistoryFacts(facts[:7]) || ValidHistoryFacts(append(slices.Clone(facts), facts[0])) {
		t.Fatal("history requires each fact exactly once")
	}
	facts[7].Value++
	if ValidHistoryFacts(facts) {
		t.Fatal("forged historical conversion rate")
	}
	in := sampleInput()
	in.Cohort.Claimed.Users = 9
	*in.Cohort.DenominatorUsers = 9
	if ValidHistoryFacts(Build(t.Context(), in, nil).Facts) {
		t.Fatal("small sample accepted")
	}
}

func TestReportReviewerPanic(t *testing.T) {
	for range cap(slots) + 1 {
		r := Build(t.Context(), sampleInput(), reviewFunc(func(context.Context, []Fact) ([]Suggestion, error) {
			panic("private provider details")
		}))
		if r.Source != "local" || r.Fallback != "unavailable" || !ValidReport(r) {
			t.Fatal("review must fall back locally and release its slot")
		}
	}
}

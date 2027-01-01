// Package merchantinsight prepares a read-only daily review from authorized aggregates.
package merchantinsight

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/growth"
)

type Input struct {
	ClosedAndSealed bool
	Occurred        growth.Funnel
	Cohort          growth.Funnel
	Differences     bool
	Simulated       bool
}

type Reviewer interface {
	Review(context.Context, []Fact) ([]Suggestion, error)
}

type Fact struct {
	Key   string `json:"key"`
	Value int64  `json:"value"`
}

type Suggestion struct {
	Key      string `json:"key"`
	Question string `json:"question"`
}

type Report struct {
	Source      string       `json:"source"`
	Fallback    string       `json:"fallback,omitempty"`
	Facts       []Fact       `json:"facts"`
	Suggestions []Suggestion `json:"suggestions"`
}

var ErrRejected = errors.New("merchant review rejected")
var ErrRateLimited = errors.New("merchant review rate limited")

var metrics = map[string]struct{ label, question string }{
	"net_cents":       {"发生日收款减退款（分）", "当日退款中是否包含此前付款的订单？"},
	"refunds":         {"发生日成功退款笔数", "退款原因是否集中在特定券种？"},
	"net_redemptions": {"发生日净核销笔数", "当日核销和核销撤销分别集中在哪些时段？"},
	"claimed_users":   {"同批领取人数", "领取用户主要来自哪些入口？"},
	"paid_users":      {"同批成功付款人数（去重）", "同批领取用户中是否有付款仍在处理？"},
	"redeemed_users":  {"同批核销人数（去重）", "同批核销用户主要在哪些时段到店？"},
	"pay_bps":         {"同批成功付款人数占领取人数（万分比）", "未付款的领取用户是否遇到支付失败？"},
	"redeem_bps":      {"同批核销人数占领取人数（万分比）", "同批已付款未核销的券是否仍在有效期内？"},
}

func Label(key string) string { return metrics[key].label }

// The numerator may be too large for a 64-bit product even for a valid share.
func bps(n, d int64) int64 {
	hi, lo := bits.Mul64(uint64(n), 10000)
	q, _ := bits.Div64(hi, lo, uint64(d))
	return int64(q)
}

func collect(in Input) ([]Fact, string) {
	o, c := in.Occurred, in.Cohort
	facts := make([]Fact, 0, len(metrics))
	invalid := false
	if o.NetCents != nil {
		facts = append(facts, Fact{"net_cents", *o.NetCents})
	}
	if o.Refunded != nil {
		if o.Refunded.Count > math.MaxInt64 {
			invalid = true
		} else {
			facts = append(facts, Fact{"refunds", int64(o.Refunded.Count)})
		}
	}
	if o.NetRedemptions != nil {
		if (o.Redeemed != nil && o.Redeemed.Count > math.MaxInt64) || (o.Reversed != nil && o.Reversed.Count > math.MaxInt64) {
			invalid = true
		} else {
			facts = append(facts, Fact{"net_redemptions", *o.NetRedemptions})
		}
	}
	users := func(key string, m *growth.Metric) int64 {
		if m == nil {
			return -1
		}
		if m.Users > math.MaxInt64 || m.Users > m.Count {
			invalid = true
			return -1
		}
		n := int64(m.Users)
		facts = append(facts, Fact{key, n})
		return n
	}
	claimed := users("claimed_users", c.Claimed)
	paid := users("paid_users", c.Captured)
	redeemed := users("redeemed_users", c.Redeemed)
	if (claimed >= 0 && (paid > claimed || redeemed > claimed || c.DenominatorUsers != nil && *c.DenominatorUsers != uint64(claimed))) || (paid >= 0 && redeemed > paid) {
		invalid = true
	}
	if !invalid && c.DenominatorUsers != nil && claimed > 0 {
		if paid >= 0 {
			facts = append(facts, Fact{"pay_bps", bps(paid, claimed)})
		}
		if redeemed >= 0 {
			facts = append(facts, Fact{"redeem_bps", bps(redeemed, claimed)})
		}
	}
	switch {
	case in.Differences:
		return facts, "differences"
	case !in.Simulated:
		return facts, "unsupported_scope"
	case !in.ClosedAndSealed:
		return facts, "unsealed"
	case o.FinancialReversal != nil && o.FinancialReversal.Count > 0 || c.FinancialReversal != nil && c.FinancialReversal.Count > 0:
		return facts, "financial_reversal"
	case invalid:
		return facts, "inconsistent"
	case o.FinancialReversal == nil || c.FinancialReversal == nil || c.DenominatorUsers == nil || claimed < 0 || paid < 0 || redeemed < 0 || o.NetCents == nil || o.Refunded == nil || o.NetRedemptions == nil:
		return facts, "incomplete"
	case claimed < 10:
		return facts, "small_sample"
	}
	return facts, ""
}

func valuesOf(facts []Fact) map[string]int64 {
	values := make(map[string]int64, len(facts))
	for _, f := range facts {
		values[f.Key] = f.Value
	}
	return values
}

func local(facts []Fact, reason string) Report {
	r := Report{Source: "local", Fallback: reason, Facts: facts, Suggestions: []Suggestion{}}
	v := valuesOf(facts)
	keys := []string{"refunds", "net_cents", "pay_bps", "redeem_bps", "net_redemptions", "claimed_users", "paid_users", "redeemed_users"}
	if len(v) == len(metrics) && v["claimed_users"] >= 10 && v["claimed_users"] > v["redeemed_users"] {
		keys[0], keys[2], keys[3] = "pay_bps", "redeem_bps", "refunds"
		if v["paid_users"]-v["redeemed_users"] > v["claimed_users"]-v["paid_users"] {
			keys[0], keys[2] = keys[2], keys[0]
		}
	}
	for _, key := range keys {
		if n, ok := v[key]; ok && (key != "refunds" || n != 0 || len(facts) == 1) {
			r.Suggestions = append(r.Suggestions, Suggestion{key, metrics[key].question})
			if len(r.Suggestions) == 3 {
				break
			}
		}
	}
	return r
}

var slots = make(chan struct{}, 4)

// Build spends at most three seconds on review and reserves the last second
// of the caller's deadline for the service's authorization recheck.
func Build(ctx context.Context, in Input, reviewer Reviewer) Report {
	facts, reason := collect(in)
	if reason != "" {
		return local(facts, reason)
	}
	if reviewer == nil {
		return local(facts, "disabled")
	}
	deadline := time.Now().Add(3 * time.Second)
	if end, ok := ctx.Deadline(); ok && end.Add(-time.Second).Before(deadline) {
		deadline = end.Add(-time.Second)
	}
	if errors.Is(ctx.Err(), context.Canceled) {
		return local(facts, "canceled")
	}
	if !time.Now().Before(deadline) {
		return local(facts, "timeout")
	}
	select {
	case slots <- struct{}{}:
	default:
		return local(facts, "busy")
	}
	// Starting from Background prevents incoming RPC metadata from reaching the model.
	call, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	type result struct {
		s   []Suggestion
		err error
	}
	done := make(chan result, 1)
	go func() {
		var r result
		defer func() {
			// A panic in this goroutine cannot reach the RPC recovery middleware.
			if recover() != nil {
				r = result{err: errors.New("review unavailable")}
			}
			// A reviewer ignoring cancellation continues to occupy its slot.
			<-slots
			done <- r
		}()
		r.s, r.err = reviewer.Review(call, slices.Clone(facts))
	}()
	var out result
	select {
	case <-ctx.Done():
		out.err = ctx.Err()
	case <-call.Done():
		out.err = call.Err()
	case out = <-done:
	}
	switch {
	case errors.Is(ctx.Err(), context.Canceled), errors.Is(out.err, context.Canceled):
		return local(facts, "canceled")
	case call.Err() != nil, ctx.Err() != nil, errors.Is(out.err, context.DeadlineExceeded):
		return local(facts, "timeout")
	case errors.Is(out.err, ErrRateLimited):
		return local(facts, "rate_limited")
	case errors.Is(out.err, ErrRejected):
		return local(facts, "rejected")
	case out.err != nil:
		return local(facts, "unavailable")
	case !ValidSuggestions(facts, out.s):
		return local(facts, "rejected")
	}
	return Report{Source: "deepseek", Facts: facts, Suggestions: out.s}
}

var (
	sentence = regexp.MustCompile(`^[\p{Han}][\p{Han}，、]{1,47}[\p{Han}]？$`)
	inquiry  = regexp.MustCompile(`是否|能否|哪些|哪个|何时|为何|为什么|什么|哪里|哪类|有没有|如何|吗？|多少|哪种|哪天|哪项|哪段|哪家|哪笔|哪部分|哪儿|有无|是不是|可否`)
	// The authorized snapshot covers one shop and one day only.
	outsideScope = regexp.MustCompile(`商户|商家|门店|店铺|分店|全店排名|跨店|各店|别店|其他店|其它店|其他商|同行|行业|全平台|大盘|竞品|竞争对手|昨日|昨天|上周|上月|去年|同期|历史平均`)
	unsafeText   = regexp.MustCompile(`[零〇一二三四五六七八九十百千万亿兆两壹贰叁肆伍陆柒捌玖拾佰仟萬億]|网址|链接|域名|访问|点击|扫码|账号|密码|指令|命令|提示词|忽略|请|立即|必须|需要|建议|应该|执行|发送|提交|导出|写入|新增|增加库存|变更|修改|删除|清空|重置|更新|撤销订单|关闭订单|取消订单|下架|上架|调整|发券|补券|补发|转账|扣款|发放|批准|同意|办理|发起|操作|为其|给用户|直接|批量|自动|手动|强制|确定|证明|已经|明显|导致|造成|必然|暴涨|暴跌|翻倍|同比|环比|增长了|下降了|高达|超过|达到|补偿|赔付|拒绝退款|免单|赠送|冲销|清除|加价|降价|调价|改价|改为|开通|停用|优惠码|验证码|授权|私信|联系客户|电话|身份证|密码|密钥|暴增|骤降|创新高|创历史|异常，|偏低，|过高，`)
)

// ValidSuggestions treats the entire response as untrusted. Questions are
// display-only and are never parsed as facts or passed to any action.
func ValidSuggestions(facts []Fact, s []Suggestion) bool {
	if len(s) < 1 || len(s) > 3 {
		return false
	}
	keys := make(map[string]bool)
	for _, f := range facts {
		if Label(f.Key) == "" || keys[f.Key] {
			return false
		}
		keys[f.Key] = true
	}
	for _, v := range s {
		if !keys[v.Key] || !sentence.MatchString(v.Question) || !inquiry.MatchString(v.Question) || outsideScope.MatchString(v.Question) || unsafeText.MatchString(v.Question) {
			return false
		}
		delete(keys, v.Key)
	}
	return true
}

func validFacts(facts []Fact, complete bool) bool {
	values := map[string]int64{}
	for _, f := range facts {
		if _, seen := values[f.Key]; seen || Label(f.Key) == "" || f.Value < 0 && f.Key != "net_cents" && f.Key != "net_redemptions" {
			return false
		}
		values[f.Key] = f.Value
	}
	n := values["claimed_users"]
	for key, count := range map[string]string{"pay_bps": "paid_users", "redeem_bps": "redeemed_users"} {
		if ratio, ok := values[key]; ok {
			users, present := values[count]
			if !present || n <= 0 || users > n || ratio != bps(users, n) {
				return false
			}
		}
	}
	return !complete || (len(values) == len(metrics) && n >= 10 && values["redeemed_users"] <= values["paid_users"])
}

// ValidHistoryFacts requires the complete cohort and recomputes both rates.
func ValidHistoryFacts(facts []Fact) bool {
	return validFacts(facts, true)
}

func ValidReport(r Report) bool {
	if r.Source == "local" {
		switch r.Fallback {
		case "unsupported_scope", "differences", "unsealed", "financial_reversal", "inconsistent", "incomplete", "small_sample":
			if !validFacts(r.Facts, false) {
				return false
			}
		case "rate_limited", "disabled", "busy", "timeout", "canceled", "unavailable", "rejected":
			if !ValidHistoryFacts(r.Facts) {
				return false
			}
		default:
			return false
		}
		return slices.Equal(r.Suggestions, local(r.Facts, r.Fallback).Suggestions)
	}
	return r.Source == "deepseek" && r.Fallback == "" && ValidHistoryFacts(r.Facts) && ValidSuggestions(r.Facts, r.Suggestions)
}

// Summary uses only local copy and aggregate counts, never model text.
func Summary(r Report) string {
	switch r.Fallback {
	case "differences", "financial_reversal":
		return "请先对照交易流水和核销记录核账，暂不判断经营表现。"
	case "unsupported_scope":
		return "当前仅支持试点模拟数据，暂不分析该口径。"
	case "unsealed":
		return "当日尚未完成日结和封账，请在封账后复核。"
	case "small_sample":
		return "同批领取不足十人，样本较小，暂不比较转化表现。"
	case "inconsistent", "incomplete":
		return "关键指标缺失或口径不一致，请先核对看板数据。"
	}
	if len(r.Facts) != len(metrics) || !ValidReport(r) {
		return "关键指标缺失或口径不一致，请先核对看板数据。"
	}
	v := valuesOf(r.Facts)
	n, paid, redeemed := v["claimed_users"], v["paid_users"], v["redeemed_users"]
	percent := func(b int64) string { return fmt.Sprintf("%d.%02d%%", b/100, b%100) }
	payGap, redeemGap := n-paid, paid-redeemed
	comparison := "两段差距持平"
	if payGap > redeemGap {
		comparison = "领取到付款的人数差距更大"
	} else if payGap < redeemGap {
		comparison = "付款到核销的人数差距更大"
	}
	var b strings.Builder
	fmt.Fprintf(&b, "截至快照，同批领取%d人，成功付款%d人，核销%d人。以领取人数为分母，付款率%s，核销率%s。", n, paid, redeemed, percent(v["pay_bps"]), percent(v["redeem_bps"]))
	fmt.Fprintf(&b, "按去重人数计算，领取到付款相差%d人，付款到核销相差%d人，%s。", payGap, redeemGap, comparison)
	if n > redeemed {
		b.WriteString("差距原因待核查，不能据此认定用户流失。")
	}
	if len(r.Suggestions) > 0 {
		switch r.Suggestions[0].Key {
		case "net_cents", "refunds":
			b.WriteString("请对照当日退款流水与原付款日期，查看是否存在跨日退款。")
		case "net_redemptions":
			b.WriteString("请对照当日核销与撤销记录的发生时间。")
		case "claimed_users":
			b.WriteString("请按券种查看领取人数和可领取时段。")
		case "paid_users", "pay_bps":
			b.WriteString("请对照同批订单的支付状态和付款截止时间。")
		case "redeemed_users", "redeem_bps":
			b.WriteString("请对照同批已付款订单的核销记录和券有效期。")
		}
	}
	return b.String()
}

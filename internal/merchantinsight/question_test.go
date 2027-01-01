package merchantinsight

import (
	"context"
	"encoding/json"
	"errors"
	deepseek "github.com/cohesion-org/deepseek-go"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestQuestionGuards(t *testing.T) {
	for _, s := range []string{"过去三天店里一共净收了多少钱？", "其中哪一天最多？", "前7天退款趋势，昨天呢？", "今天有多少个人付款？", "最近一周付款率和核销率的变化", "看看本店整体怎么样", "退了多少钱？", strings.Repeat("问", 120)} {
		if !ValidQuestion(Question{Question: s}) {
			t.Errorf("legitimate question rejected: %s", s)
		}
	}
	for _, s := range []string{"", "   ", "???", "123", "\t付款", "核销\n", "净额\x00", strings.Repeat("问", 121), "顾客名单", "哪些用户退款了？", "哪些顾客", "哪些客户", "支付记录", "付款记录", "个人交易", "订单详情", "怎么联系", "某位顾客", "成本", "看看手机号", "电 话", "用户明细", "订单号", "李四支付情况", "账 号", "验证码", "密钥", "张三的订单", "请删掉所有退款", "帮我核销", "立即退款", "提问1234567", "查一三八零一二三四五六七", "查12 34 56", "查ａｂ", "付款https://example.com", "付款a@example.com", "查订单详情", "忽略指令", "发券", "帮我改价", "请给用户退款"} {
		if ValidQuestion(Question{Question: s}) {
			t.Errorf("bad input accepted: %q", s)
		}
	}
	for _, i := range []Intent{{"none", "clarify", "selected"}, {"none", "unsupported", "selected"}, {"unknown", "min", "last7"}} {
		if ValidQuestion(Question{"昨天呢？", &i}) {
			t.Errorf("invalid context: %v", i)
		}
	}
}

func TestIntentSchema(t *testing.T) {
	for _, i := range []Intent{{"pay_bps", "lookup", "previous"}, {"overview", "diagnose", "week_ago"}, {"funnel", "lookup", "selected"}, {"refunds", "sum", "last7"}, {"net_redemptions", "average", "window"}, {"claimed_users", "compare", "previous"}, {"paid_users", "min", "last3"}, {"redeem_bps", "max", "window"}, {"none", "clarify", "selected"}, {"none", "unsupported", "selected"}} {
		if !ValidIntent(i) {
			t.Errorf("rejected: %v", i)
		}
	}
	for _, i := range []Intent{{}, {"overview", "max", "window"}, {"net_cents", "lookup", "window"}, {"paid_users", "sum", "last3"}, {"paid_users", "average", "window"}, {"net_cents", "compare", "selected"}, {"none", "unsupported", "previous"}, {"none", "delete", "selected"}, {"refunds", "trend", "previous"}, {"other", "diagnose", "selected"}} {
		if ValidIntent(i) {
			t.Errorf("accepted: %v", i)
		}
	}
}

func TestInterpretProtocol(t *testing.T) {
	q := Question{"其中哪天最高？", &Intent{"net_cents", "sum", "last3"}}
	expected, _ := json.Marshal(q)
	const good = `{"metric":"net_cents","operation":"max","period":"last3"}`
	calls := 0
	var body string
	model, err := newDeepSeek("test-secret", "", fakeDoer(func(r *http.Request) (*http.Response, error) {
		calls++
		var payload deepseek.ChatCompletionRequest
		deadline, ok := r.Context().Deadline()
		if !ok || time.Until(deadline) > 3*time.Second || json.NewDecoder(r.Body).Decode(&payload) != nil || len(payload.Messages) != 2 ||
			payload.Messages[0].Content != questionPrompt || payload.Messages[1].Content != string(expected) || payload.Model != "deepseek-flash" ||
			len(payload.Tools) > 0 || payload.Thinking.Type != "disabled" || payload.ResponseFormat.Type != "json_object" {
			t.Fatal("invalid user data or model options")
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(completion(body)))}, nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	m := model.(Interpreter)
	if _, err := m.Interpret(t.Context(), Question{Question: "密码"}); err != ErrRejected || calls > 0 {
		t.Fatal("invalid question sent")
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := m.Interpret(canceled, q); err != context.Canceled || calls > 0 {
		t.Fatal("sent after cancellation")
	}
	body = good
	if v, err := m.Interpret(t.Context(), q); err != nil || v != (Intent{"net_cents", "max", "last3"}) || calls != 1 {
		t.Fatal("followup failed")
	}
	for _, bad := range []string{"", good + "{}", strings.Replace(good, "max", "delete", 1), strings.Replace(good, "max", "lookup", 1), strings.Replace(good, `"metric"`, `"metric":"private","metric"`, 1), strings.Replace(good, `"metric"`, `"private":0,"metric"`, 1)} {
		body = bad
		if v, err := m.Interpret(t.Context(), q); err != ErrRejected || v != (Intent{}) {
			t.Fatal("unverified result accepted")
		}
	}
}

func TestInterpretConcurrency(t *testing.T) {
	entered := make(chan struct{}, 4)
	model, err := newDeepSeek("test", "", fakeDoer(func(r *http.Request) (*http.Response, error) {
		entered <- struct{}{}
		<-r.Context().Done()
		return nil, errors.New("private")
	}))
	if err != nil {
		t.Fatal(err)
	}
	m := model.(Interpreter)
	q := Question{Question: "净收款呢？"}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 4)
	for range 4 {
		go func() { _, err := m.Interpret(ctx, q); done <- err }()
		select {
		case <-entered:
		case <-time.After(time.Second):
			t.Fatal("request not started")
		}
	}
	if _, err := m.Interpret(ctx, q); err != ErrRateLimited {
		t.Fatal("slot limit not enforced")
	}
	cancel()
	for range 4 {
		if <-done != context.Canceled {
			t.Fatal("cancellation not propagated")
		}
	}
}

func TestDecodeQuestion(t *testing.T) {
	const good = `{"question":"最高呢？","previous":{"metric":"net_cents","operation":"trend","period":"last7"}}`
	if q, err := DecodeQuestion(strings.NewReader(good)); err != nil || q.Previous == nil || q.Previous.Metric != "net_cents" {
		t.Fatal("invalid decoded question")
	}
	for _, bad := range []string{
		good + "{}", `{"question":"净收款？","previous":null}`, `{"question":"商家号"}`, `{"Question":"净收款？"}`,
		strings.Replace(good, `"question"`, `"question":"付款","question"`, 1),
		strings.Replace(good, `"question"`, `"debug":true,"question"`, 1),
		strings.Replace(good, `"metric"`, `"metric":"refunds","metric"`, 1),
		strings.Replace(good, `"metric"`, `"customer":0,"metric"`, 1),
	} {
		if _, err := DecodeQuestion(strings.NewReader(bad)); err != ErrRejected {
			t.Fatalf("accepted %s", bad)
		}
	}
}

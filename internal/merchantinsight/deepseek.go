package merchantinsight

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	deepseek "github.com/cohesion-org/deepseek-go"
)

const (
	officialURL   = "https://api.deepseek.com"
	reviewTimeout = 3 * time.Second
	responseLimit = 32 << 10
	reviewPrompt  = `所有数据仅来自同一家门店，禁止跨商户或跨门店比较。从所给指标中选出最值得核查的一至三项，每项一个具体可验证的中文排查问题。只用已提供且不重复的 key。
net_cents 为发生日收款减退款（单位为分），refunds 为当日成功退款笔数，net_redemptions 为当日净核销笔数。
claimed_users、paid_users、redeemed_users 分别为同批领取、付款、核销人数，pay_bps、redeem_bps 为同批付款、核销人数占领取人数的万分比。当日流水与同批人数不可混用。
每个问题用“是否”或“哪些”，以全角问号结尾，限五十字以内，仅用汉字和中文逗号、顿号、问号。不得出现数字含中文数字、因果断言、命令或写操作。
仅输出 json 对象，示例 {"suggestions":[{"key":"pay_bps","question":"未付款用户是否集中在特定领券渠道？"}]}`
)

var errUnavailable = errors.New("merchant review unavailable")

type deepSeekReviewer struct{ client *deepseek.Client }

func NewDeepSeek(apiKey, baseURL string) (Reviewer, error) {
	return newDeepSeek(apiKey, baseURL, &http.Client{
		Transport:     &http.Transport{MaxResponseHeaderBytes: responseLimit, IdleConnTimeout: 30 * time.Second},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		Timeout:       reviewTimeout,
	})
}

func newDeepSeek(apiKey, baseURL string, doer deepseek.HTTPDoer) (Reviewer, error) {
	if baseURL == "" {
		baseURL = officialURL
	}
	baseURL = strings.TrimSuffix(baseURL, "/")
	if (baseURL != officialURL && baseURL != officialURL+"/v1") || strings.TrimSpace(apiKey) == "" || strings.ContainsAny(apiKey, " \r\n\t") {
		return nil, errors.New("invalid DeepSeek configuration")
	}
	c, err := deepseek.NewClientWithOptions(apiKey, deepseek.WithBaseURL(baseURL), deepseek.WithTimeout(reviewTimeout), deepseek.WithHTTPClient(boundedDoer{doer}))
	if err != nil {
		return nil, errUnavailable
	}
	return &deepSeekReviewer{client: c}, nil
}

// Bound the response before the SDK reads it or includes error text in an error.
type boundedDoer struct{ next deepseek.HTTPDoer }

func (d boundedDoer) Do(req *http.Request) (*http.Response, error) {
	resp, err := d.next.Do(req)
	if err != nil {
		return nil, errUnavailable
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, errUnavailable
	}
	b, err := io.ReadAll(io.LimitReader(resp.Body, responseLimit+1))
	if err != nil {
		return nil, errUnavailable
	}
	if len(b) > responseLimit || !jsontext.Value(b).IsValid() {
		return nil, ErrRejected
	}
	resp.Body = io.NopCloser(bytes.NewReader(b))
	return resp, nil
}

func (r *deepSeekReviewer) Review(ctx context.Context, facts []Fact) ([]Suggestion, error) {
	if len(facts) == 0 || len(facts) > 8 {
		return nil, ErrRejected
	}
	seen := make(map[string]bool)
	for _, f := range facts {
		if Label(f.Key) == "" || seen[f.Key] {
			return nil, ErrRejected
		}
		seen[f.Key] = true
	}
	payload, err := json.Marshal(facts)
	if err != nil {
		return nil, ErrRejected
	}
	content, err := r.complete(ctx, reviewPrompt, payload)
	if err != nil {
		return nil, err
	}
	var output struct {
		Suggestions []Suggestion `json:"suggestions"`
	}
	if json.Unmarshal([]byte(content), &output, json.RejectUnknownMembers(true)) != nil || !ValidSuggestions(facts, output.Suggestions) {
		return nil, ErrRejected
	}
	return output.Suggestions, nil
}

func (r *deepSeekReviewer) complete(ctx context.Context, prompt string, payload []byte) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, reviewTimeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return "", err
	}
	result, err := r.client.CreateChatCompletion(ctx, &deepseek.ChatCompletionRequest{
		Model: deepseek.DeepSeekFlash, MaxTokens: 256,
		Thinking:       &deepseek.ThinkingConfig{Type: "disabled"},
		ResponseFormat: &deepseek.ResponseFormat{Type: "json_object"},
		Messages:       []deepseek.ChatCompletionMessage{{Role: "system", Content: prompt}, {Role: "user", Content: string(payload)}},
	})
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	if errors.Is(err, errUnavailable) {
		return "", errUnavailable
	}
	if err != nil || result == nil || len(result.Choices) != 1 {
		return "", ErrRejected
	}
	choice := result.Choices[0]
	m := choice.Message
	if choice.FinishReason != "stop" || m.Role != "assistant" || m.Refusal != "" || len(m.ToolCalls)+len(m.ServerToolCalls) > 0 {
		return "", ErrRejected
	}
	return m.Content, nil
}

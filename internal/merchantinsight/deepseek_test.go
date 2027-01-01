package merchantinsight

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	deepseek "github.com/cohesion-org/deepseek-go"
)

type fakeDoer func(*http.Request) (*http.Response, error)

func (f fakeDoer) Do(r *http.Request) (*http.Response, error) { return f(r) }

func TestDeepSeekConfig(t *testing.T) {
	for _, url := range []string{"http://api.deepseek.com", "https://api.deepseek.com@localhost", officialURL + ".evil", officialURL + "/v1//", officialURL + "?x=1", "/"} {
		if _, err := NewDeepSeek("test", url); err == nil {
			t.Fatal("non-official URL accepted")
		}
	}
	if _, err := NewDeepSeek("", ""); err == nil {
		t.Fatal("empty key accepted")
	}
	for _, url := range []string{"", officialURL, officialURL + "/", officialURL + "/v1", officialURL + "/v1/"} {
		r, err := NewDeepSeek("test", url)
		if err != nil {
			t.Fatal(err)
		}
		client := r.(*deepSeekReviewer).client.HTTPClient.(boundedDoer).next.(*http.Client)
		tr := client.Transport.(*http.Transport)
		if tr.Proxy != nil || tr.TLSClientConfig != nil || client.CheckRedirect(nil, nil) != http.ErrUseLastResponse || client.Timeout != 3*time.Second {
			t.Fatal("unsafe transport")
		}
	}
}

const answer = `{"suggestions":[{"key":"refunds","question":"退款原因是否集中在特定时段？"}]}`

func completion(s string) string {
	content, _ := json.Marshal(s)
	return `{"id":"test","choices":[{"message":{"role":"assistant","content":` + string(content) + `},"finish_reason":"stop"}]}`
}

func TestDeepSeekReview(t *testing.T) {
	facts := []Fact{{"refunds", 12}}
	cases := []struct {
		name string
		code int
		body string
		want error
	}{
		{"ok", 200, completion(answer), nil},
		{"redirect", 302, "private", errUnavailable},
		{"rate", 429, "private", errUnavailable},
		{"oversize", 200, completion(answer) + strings.Repeat(" ", responseLimit), ErrRejected},
		{"malformed", 200, "private", ErrRejected},
		{"duplicateEnvelope", 200, `{"choices":[],"choices":[]}`, ErrRejected},
		{"truncated", 200, strings.Replace(completion(answer), "stop", "length", 1), ErrRejected},
		{"unknown", 200, completion(strings.Replace(answer, `"key"`, `"other":0,"key"`, 1)), ErrRejected},
		{"case", 200, completion(strings.Replace(answer, "suggestions", "Suggestions", 1)), ErrRejected},
		{"duplicate", 200, completion(strings.Replace(answer, `"key"`, `"key":"private","key"`, 1)), ErrRejected},
		{"trailing", 200, completion(answer + "{}"), ErrRejected},
		{"unsupported", 200, completion(strings.Replace(answer, "refunds", "pay_bps", 1)), ErrRejected},
		{"other shop", 200, completion(strings.Replace(answer, "退款原因", "其他商户", 1)), ErrRejected},
		{"unsafe", 200, completion(strings.Replace(answer, "退款原因", "删除订单", 1)), ErrRejected},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			r, err := newDeepSeek("test-secret", officialURL+"/v1/", fakeDoer(func(req *http.Request) (*http.Response, error) {
				calls++
				end, ok := req.Context().Deadline()
				if !ok || time.Until(end) > 3*time.Second || req.Method != "POST" || req.URL.String() != officialURL+"/v1/chat/completions" {
					t.Fatal("invalid request target or deadline")
				}
				b, _ := io.ReadAll(req.Body)
				var v deepseek.ChatCompletionRequest
				if json.Unmarshal(b, &v) != nil || strings.Contains(string(b), "test-secret") || v.Model != "deepseek-flash" || v.Thinking == nil || v.Thinking.Type != "disabled" || v.MaxTokens != 256 || v.ResponseFormat == nil || v.ResponseFormat.Type != "json_object" || len(v.Messages) != 2 || v.Messages[0].Content != reviewPrompt || v.Messages[1].Content != `[{"key":"refunds","value":12}]` {
					t.Fatal("invalid request payload")
				}
				return &http.Response{StatusCode: tc.code, Body: io.NopCloser(strings.NewReader(tc.body))}, nil
			}))
			if err != nil {
				t.Fatal(err)
			}
			out, err := r.Review(t.Context(), facts)
			if calls != 1 || err != tc.want || (err == nil && !ValidSuggestions(facts, out)) || (err != nil && out != nil) {
				t.Fatal("unexpected review or error")
			}
		})
	}
}

func TestDeepSeekFailure(t *testing.T) {
	calls := 0
	r, err := newDeepSeek("test", "", fakeDoer(func(req *http.Request) (*http.Response, error) {
		calls++
		if calls > 1 {
			<-req.Context().Done()
		}
		return nil, errors.New("private")
	}))
	if err != nil {
		t.Fatal(err)
	}
	facts := []Fact{{"refunds", 1}}
	if _, err := r.Review(t.Context(), []Fact{{"private", 1}}); err != ErrRejected || calls != 0 {
		t.Fatal("unknown fact sent")
	}
	if _, err := r.Review(t.Context(), facts); err != errUnavailable {
		t.Fatal("transport error leaked")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer cancel()
	if _, err := r.Review(ctx, facts); err != context.DeadlineExceeded {
		t.Fatal("deadline ignored")
	}
}

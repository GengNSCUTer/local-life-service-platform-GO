package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/merchantinsight"
)

type fakeInterpreter func(context.Context, merchantinsight.Question) (merchantinsight.Intent, error)

func (f fakeInterpreter) Interpret(ctx context.Context, q merchantinsight.Question) (merchantinsight.Intent, error) {
	return f(ctx, q)
}

const validBody = `{"question":"昨天呢？","previous":{"metric":"pay_bps","operation":"lookup","period":"selected"}}`
const loopback = "127.0.0.1:44444"

func chatRequest(body string) *http.Request {
	r := httptest.NewRequest(http.MethodPost, "/question", strings.NewReader(body))
	r.Host = loopback
	r.Header.Set("Origin", "http://"+loopback)
	r.Header.Set("Authorization", "Bearer test-session")
	r.Header.Set("Content-Type", "application/json")
	return r
}

func TestChatHandler(t *testing.T) {
	calls := 0
	handler := chatHandler(loopback, "test-session", fakeInterpreter(func(ctx context.Context, q merchantinsight.Question) (merchantinsight.Intent, error) {
		calls++
		if q.Question != "昨天呢？" || q.Previous == nil || q.Previous.Metric != "pay_bps" {
			t.Fatal("wrong question")
		}
		return merchantinsight.Intent{Metric: "pay_bps", Operation: "lookup", Period: "previous"}, nil
	}))
	for _, tc := range []struct {
		code   int
		mutate func(*http.Request)
	}{
		{403, func(r *http.Request) { r.Host = "other.invalid" }},
		{403, func(r *http.Request) { r.Header.Del("Origin") }},
		{403, func(r *http.Request) { r.Header.Add("Origin", "http://"+loopback) }},
		{403, func(r *http.Request) { r.Header.Set("Origin", "http://other.invalid") }},
		{403, func(r *http.Request) { r.URL.RawQuery = "token=private" }},
		{401, func(r *http.Request) { r.Header.Del("Authorization") }},
		{401, func(r *http.Request) { r.Header.Add("Authorization", "Bearer test-session") }},
		{401, func(r *http.Request) { r.Header.Set("Authorization", "Bearer other") }},
		{405, func(r *http.Request) { r.Method = "GET" }},
		{400, func(r *http.Request) { r.Header.Set("Content-Type", "text/plain") }},
		{404, func(r *http.Request) { r.URL.Path = "/question/" }},
	} {
		req := chatRequest(validBody)
		tc.mutate(req)
		w := httptest.NewRecorder()
		handler(w, req)
		if w.Code != tc.code || w.Body.Len() != 0 || w.Header().Get("Location") != "" {
			t.Fatalf("expected %d, got %d", tc.code, w.Code)
		}
	}
	for _, bad := range []string{validBody + strings.Repeat(" ", 2048), `{"question":"成本？"}`, `{"question":"净额？","previous":null}`, validBody + validBody} {
		w := httptest.NewRecorder()
		handler(w, chatRequest(bad))
		if w.Code != 400 || w.Body.Len() != 0 {
			t.Fatalf("bad request not rejected: %d", w.Code)
		}
	}
	w := httptest.NewRecorder()
	page := httptest.NewRequest("GET", "/", nil)
	page.Host = loopback
	handler(w, page)
	if w.Code != 200 || strings.Contains(w.Body.String(), "test-session") || w.Header().Get("Cache-Control") != "no-store" || calls != 0 {
		t.Fatal("page disclosed session or triggered model")
	}
	for range 6 {
		w := httptest.NewRecorder()
		handler(w, chatRequest(validBody))
		if w.Code != 200 || w.Body.String() != `{"success":true,"data":{"metric":"pay_bps","operation":"lookup","period":"previous"}}` {
			t.Fatal("unexpected reply")
		}
	}
	w = httptest.NewRecorder()
	handler(w, chatRequest(validBody))
	if w.Code != 429 || calls != 6 {
		t.Fatal("request quota not enforced")
	}
}
func TestChatQuota(t *testing.T) {
	var q chatQuota
	start := time.Now()
	for i := range 6 {
		if !q.take(start.Add(time.Duration(i) * time.Second)) {
			t.Fatal("quota unavailable")
		}
	}
	if q.take(start.Add(59*time.Second)) || !q.take(start.Add(time.Minute)) || q.take(start.Add(time.Minute)) {
		t.Fatal("wrong sliding limit")
	}
}
func TestChatUnavailable(t *testing.T) {
	for _, m := range []merchantinsight.Interpreter{nil,
		fakeInterpreter(func(context.Context, merchantinsight.Question) (merchantinsight.Intent, error) {
			return merchantinsight.Intent{}, errors.New("private")
		}),
		fakeInterpreter(func(context.Context, merchantinsight.Question) (merchantinsight.Intent, error) {
			return merchantinsight.Intent{Metric: "private"}, nil
		}),
	} {
		w := httptest.NewRecorder()
		chatHandler(loopback, "test-session", m)(w, chatRequest(validBody))
		if w.Code != 503 || w.Body.Len() != 0 {
			t.Fatal("upstream information leaked")
		}
	}
}

package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

func TestParseSchedule(t *testing.T) {
	stages, err := parseSchedule("250@20,500@20", 15_000)
	if err != nil || len(stages) != 2 || stages[1] != (stage{Rate: 500, Seconds: 20}) {
		t.Fatalf("parseSchedule() = %v, %v", stages, err)
	}
	for _, input := range []string{"", "0@1", "1@-1", "15001@1", "14999@1"} {
		if _, err := parseSchedule(input, 15_000); err == nil {
			t.Errorf("unexpectedly accepted %q", input)
		}
	}
}

func TestScheduleDoesNotRescheduleBlockedRequests(t *testing.T) {
	var mu sync.Mutex
	var tokens []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		tokens = append(tokens, r.Header.Get("Authorization"))
		mu.Unlock()
		time.Sleep(50 * time.Millisecond)
		w.WriteHeader(http.StatusAccepted)
		_, _ = fmt.Fprint(w, `{"success":true,"data":{"orderId":"42"}}`)
	}))
	defer server.Close()
	const scheduled = 100
	sessions := make([]string, scheduled)
	for i := range sessions {
		sessions[i] = fmt.Sprintf("Bearer %d", i)
	}
	plan, err := buildPlan("100@1", scheduled, scheduled, []voucher{{id: 9900, weight: 1}})
	if err != nil {
		t.Fatal(err)
	}
	results := make([]requestResult, scheduled)
	report := runSchedule(server.Client(), plan, []string{server.URL}, sessions, 1, results)
	total := report.Results
	if total.Scheduled != scheduled || total.Sent == 0 || total.Dropped == 0 || total.Sent+total.Dropped != scheduled || total.Accepted != total.Sent {
		t.Fatalf("unexpected scheduled totals: %+v", total)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(tokens) != total.Sent {
		t.Fatalf("server received %d, report counted %d", len(tokens), total.Sent)
	}
	seen := make(map[string]bool)
	for _, token := range tokens {
		if seen[token] {
			t.Fatalf("token %s submitted twice", token)
		}
		seen[token] = true
	}
	for i, result := range results {
		sent := seen[sessions[i]]
		if sent && (result.outcome != accepted || string(result.orderID[:2]) != "42") || !sent && result.outcome != dropped {
			t.Fatalf("request %d sent=%v, recorded %+v", i+1, sent, result)
		}
	}
}

package main

import (
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type testTransport func(*http.Request) (*http.Response, error)

func (f testTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func mockAccepted(id string) *http.Response {
	body := fmt.Sprintf(`{"success":true,"data":{"orderId":%q}}`, id)
	return &http.Response{StatusCode: http.StatusAccepted, Body: io.NopCloser(strings.NewReader(body))}
}

func mockDuplicate(id string) *http.Response {
	body := fmt.Sprintf(`{"success":false,"errorMsg":"already submitted","data":{"orderId":%q}}`, id)
	return &http.Response{StatusCode: http.StatusConflict, Body: io.NopCloser(strings.NewReader(body))}
}

func TestScheduledLogsFollowActualVoucherAndUser(t *testing.T) {
	client := &http.Client{Transport: testTransport(func(r *http.Request) (*http.Response, error) {
		id := strings.TrimPrefix(r.URL.Path, "/") + "-" + strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		return mockAccepted(id), nil
	})}
	vouchers, err := parseVouchers(0, 0, 4, "9900:2,9916:1")
	if err != nil {
		t.Fatal(err)
	}
	plan, err := buildPlan("1@1,3@1", 4, 3, vouchers)
	if err != nil {
		t.Fatal(err)
	}
	results := make([]requestResult, 4)
	report := runSchedule(client, plan, []string{"http://127.0.0.1/9900", "http://127.0.0.1/9916"},
		[]string{"Bearer 1", "Bearer 2", "Bearer 3"}, 4, results)
	if report.Results.Accepted != 4 || report.Stages[0].Accepted != 1 || report.Stages[1].Accepted != 3 {
		t.Fatalf("unexpected report: %+v", report)
	}
	checkLog(t, plan, results, true, "9900-1\t9900\t1\n9916-1\t9916\t1\n9900-2\t9900\t2\n9900-3\t9900\t3\n")
	checkLog(t, plan, results, false, "stage\tsequence\tvoucher_id\tuser_id\toutcome\torder_id\n"+
		"1\t1\t9900\t1\taccepted\t9900-1\n"+
		"2\t2\t9916\t1\taccepted\t9916-1\n"+
		"2\t3\t9900\t2\taccepted\t9900-2\n"+
		"2\t4\t9900\t3\taccepted\t9900-3\n")
}

func TestScheduledDuplicateKeepsOriginalIDOutsideAcceptedLog(t *testing.T) {
	const original = "V2-13-ABCDEFGHIJKLMNOPQRSTUVWXYZ"
	client := &http.Client{Transport: testTransport(func(r *http.Request) (*http.Response, error) {
		switch r.Header.Get("Authorization") {
		case "Bearer 1":
			return mockAccepted("V2-13-ZYXWVUTSRQPONMLKJIHGFEDCBA"), nil
		case "Bearer 2":
			return mockDuplicate(original), nil
		default:
			return mockDuplicate("invalid\tID\n"), nil
		}
	})}
	plan, err := buildPlan("3@1", 3, 3, []voucher{{id: 9900, weight: 1}})
	if err != nil {
		t.Fatal(err)
	}
	results := make([]requestResult, 3)
	report := runSchedule(client, plan, []string{"http://127.0.0.1/9900"},
		[]string{"Bearer 1", "Bearer 2", "Bearer 3"}, 3, results)
	total := report.Results
	if total.Accepted != 1 || total.Duplicate != 1 || total.Errors != 1 || !strings.Contains(total.FirstError, "409") {
		t.Fatalf("unexpected totals %+v", total)
	}
	checkLog(t, plan, results, true, "V2-13-ZYXWVUTSRQPONMLKJIHGFEDCBA\t9900\t1\n")
	checkLog(t, plan, results, false, "stage\tsequence\tvoucher_id\tuser_id\toutcome\torder_id\n"+
		"1\t1\t9900\t1\taccepted\tV2-13-ZYXWVUTSRQPONMLKJIHGFEDCBA\n"+
		"1\t2\t9900\t2\tduplicate\t"+original+"\n"+
		"1\t3\t9900\t3\terrors\t\n")
}

func TestLogOutcomes(t *testing.T) {
	plan, err := buildPlan("4@2", 8, 8, []voucher{{id: 15, weight: 1}})
	if err != nil {
		t.Fatal(err)
	}
	results := make([]requestResult, 8)
	for i, outcome := range []responseOutcome{dropped, soldOut, duplicate, backpressure, otherRejection, timedOut, systemError, accepted} {
		results[i].outcome = outcome
	}
	const id = "V2-16-ABCDEFGHIJKLMNOPQRSTUVWXYZ"
	copy(results[7].orderID[:], id)
	copy(results[2].orderID[:], "previous-order")
	checkLog(t, plan, results, true, id+"\t15\t8\n")
	checkLog(t, plan, results, false, "stage\tsequence\tvoucher_id\tuser_id\toutcome\torder_id\n"+
		"1\t1\t15\t1\tdropped\t\n"+
		"1\t2\t15\t2\tsoldOut\t\n"+
		"1\t3\t15\t3\tduplicate\tprevious-order\n"+
		"1\t4\t15\t4\tbackpressure\t\n"+
		"1\t5\t15\t5\totherRejected\t\n"+
		"1\t6\t15\t6\ttimeouts\t\n"+
		"1\t7\t15\t7\terrors\t\n"+
		"1\t8\t15\t8\taccepted\t"+id+"\n")
}

func TestOrderIDValidation(t *testing.T) {
	for _, id := range []string{"", "a\tb", "a\rb", "a\nb", strings.Repeat("A", 33)} {
		for _, mock := range []func(string) *http.Response{mockAccepted, mockDuplicate} {
			client := &http.Client{Transport: testTransport(func(*http.Request) (*http.Response, error) {
				return mock(id), nil
			})}
			if outcome, _ := send(client, "http://127.0.0.1", ""); outcome != systemError {
				t.Errorf("unsafe order ID %q gave outcome %v", id, outcome)
			}
		}
	}
	for _, prefix := range []string{"", "V2-01-", "V3-16-"} {
		if !safeOrderID(prefix + "ABCDEFGHIJKLMNOPQRSTUVWXYZ") {
			t.Errorf("rejected order ID with prefix %q", prefix)
		}
	}
}

func checkLog(t *testing.T, plan *requestPlan, results []requestResult, acceptedOnly bool, want string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "log.tsv")
	if err := plan.writeLog(path, results, acceptedOnly); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil || string(data) != want {
		t.Fatalf("log = %q, %v; want %q", data, err, want)
	}
}

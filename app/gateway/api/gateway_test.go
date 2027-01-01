package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestRedemptionNeverFallsBack(t *testing.T) {
	proxy := legacyFallback(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	r := &compatRouter{legacy: proxy}
	for path, want := range map[string]int{
		"/voucher-order/order/code": 503, "/merchant/verify": 503, "/merchant/redeem/": 503,
		"/merchant/receipts/key": 503, "/voucher-order/order/cancel": 204,
	} {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest("POST", path, nil))
		if w.Code != want {
			t.Errorf("legacy fallback for %s: got %d, want %d", path, w.Code, want)
		}
	}
}

func TestRedemptionCannotCreateThroughLegacy(t *testing.T) {
	const normal = `{"title":"redemption","shopId":1}`
	proxy := legacyFallback(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		body, err := io.ReadAll(req.Body)
		if err != nil || string(body) != normal {
			t.Fatal("unexpected or altered legacy creation request")
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	router := &compatRouter{legacy: proxy}
	for _, path := range []string{"/voucher", "/voucher/seckill", "/voucher/seckill/"} {
		for body, want := range map[string]int{
			normal: 204, `{"redemption":{}}`: 503, `{"Redemption":{"from":1}}`: 503,
			strings.Repeat(" ", 16*1024) + normal: 400,
		} {
			w := httptest.NewRecorder()
			router.ServeHTTP(w, httptest.NewRequest("POST", path, strings.NewReader(body)))
			if w.Code != want {
				t.Errorf("%s got %d, want %d", path, w.Code, want)
			}
		}
	}
}

func TestRestockNeverFallsBack(t *testing.T) {
	r := &compatRouter{legacy: legacyFallback(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Fatal("restock request reached legacy service")
	}))}
	for _, target := range []string{"/voucher/2/restock", "/voucher/2/restock/", "/restock-alerts?beforeId=7", "/restock-alerts/4/click"} {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest("GET", target, nil))
		if w.Code != http.StatusServiceUnavailable || w.Header().Get("Cache-Control") != "no-store" {
			t.Errorf("%s: %d %v", target, w.Code, w.Header())
		}
	}
}

func TestNearbyNeverFallsBack(t *testing.T) {
	proxy := legacyFallback(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Fatal("nearby query forwarded to legacy") }))
	for _, r := range []*compatRouter{{legacy: proxy}, {legacy: proxy, shopEnabled: true}, {legacy: proxy, tradeEnabled: true}} {
		for _, path := range []string{"/nearby-vouchers?cursor=opaque", "/nearby-vouchers/", "//nearby-vouchers"} {
			w := httptest.NewRecorder()
			r.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
			if w.Code != 503 || w.Header().Get("Cache-Control") != "no-store" {
				t.Fatalf("incorrect fallback for %s", path)
			}
		}
	}
}

func TestGrowthNeverFallsBack(t *testing.T) {
	r := &compatRouter{legacy: legacyFallback(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Fatal("private growth request forwarded to legacy")
	}))}
	for _, target := range []string{"/voucher-order/order/review", "/voucher-order/order/review/", "/voucher/8/exposure", "/merchant/shops/9/dashboard?date=2028-02-29", "/merchant/shops/9/analysis/question", "/merchant/shops/9/analysis/question/"} {
		for _, method := range []string{"GET", "POST"} {
			w := httptest.NewRecorder()
			r.ServeHTTP(w, httptest.NewRequest(method, target, nil))
			if w.Code != 503 || w.Header().Get("Cache-Control") != "no-store" {
				t.Errorf("incorrect fallback for %s %s", method, target)
			}
		}
	}
}

func TestOfferNeverFallsBack(t *testing.T) {
	proxy := legacyFallback(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	r := &compatRouter{legacy: proxy}
	const buy = "/voucher-order/seckill/8"
	for _, tc := range []struct {
		target, body string
		want         int
	}{
		{buy, "", 204},
		{buy, `{"offerId":"ABCDEFGHIJKLMNOPQRSTUVWXYZ","ruleVersion":1}`, 503},
		{buy + "/", `{}`, 503},
		{buy + "?offerId=abc", "", 503},
		{"/experiments/2/claim", "", 503},
		{"/experiments/2/claim/", `{"voucherId":8,"ruleVersion":1}`, 503},
	} {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest("POST", tc.target, strings.NewReader(tc.body)))
		if w.Code != tc.want || (tc.want == 503 && w.Header().Get("Cache-Control") != "no-store") {
			t.Errorf("%s: got %d, want %d", tc.target, w.Code, tc.want)
		}
	}
}

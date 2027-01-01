package merchantdesk

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/merchantinsight"
)

func TestPage(t *testing.T) {
	t.Setenv("DEEPSEEK_API_KEY", "secret-from-env")
	w := httptest.NewRecorder()
	Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/merchant/assistant", nil))
	online := w.Body.String()
	if w.Code != http.StatusOK || w.Header().Get("Cache-Control") != "no-store" || !strings.Contains(w.Header().Get("Content-Security-Policy"), "frame-ancestors 'none'") || !strings.Contains(online, "connect-src 'self'") || !strings.Contains(online, `type="password"`) {
		t.Fatal("missing page or online policy")
	}
	r := merchantinsight.Build(context.Background(), Sample(), nil)
	offline := string(Offline(r))
	if !strings.Contains(offline, "connect-src 'none'") || strings.Contains(offline, "fetch(") || strings.Contains(offline, "Authorization") || strings.Contains(offline, `type="password"`) {
		t.Fatal("network or credential input in offline page")
	}
	for _, page := range []string{online, offline} {
		_, after, _ := strings.Cut(page, "<script>")
		code, _, ok := strings.Cut(after, "</script>")
		hash := sha256.Sum256([]byte(code))
		if !ok || !strings.Contains(page, "'sha256-"+base64.StdEncoding.EncodeToString(hash[:])+"'") || strings.Count(page, "<script") != 1 {
			t.Fatal("invalid script hash")
		}
		for _, word := range []string{"合成数据演示", "经营趋势", "活动保本试算", "Apache License", "Nexscope", "186000"} {
			if !strings.Contains(page, word) {
				t.Errorf("missing %q", word)
			}
		}
		if strings.Contains(page, "secret-from-env") {
			t.Fatal("credential exposed")
		}
	}
}

func TestReportEncodedAsData(t *testing.T) {
	r := merchantinsight.Build(t.Context(), Sample(), nil)
	r.Suggestions[0].Question = "</script><script>unexpected()</script>"
	if strings.Count(string(Offline(r)), "<script>") != 1 {
		t.Fatal("script breakout")
	}
}

func TestChatPageIsolated(t *testing.T) {
	w := httptest.NewRecorder()
	ChatHandler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))
	body := w.Body.String()
	for _, expected := range []string{"history.replaceState", "/question", "connect-src 'self'", "问问数据", "DeepSeek 理解问题", "AbortController"} {
		if !strings.Contains(body, expected) {
			t.Errorf("missing %s", expected)
		}
	}
	for _, bad := range []string{`type="password"`, "/merchant/shops/", "localStorage", "sessionStorage", "document.cookie"} {
		if strings.Contains(body, bad) {
			t.Errorf("unexpected %s", bad)
		}
	}
}

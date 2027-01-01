package main

import (
	"strings"
	"testing"
)

func TestAnalysisModes(t *testing.T) {
	t.Setenv("DEEPSEEK_BASE_URL", "https://private.invalid")
	t.Setenv("DEEPSEEK_API_KEY", "dummy")
	for _, tc := range []struct {
		mode                     string
		growth, enabled, invalid bool
	}{
		{"", false, false, false}, {"off", true, false, false}, {"local", true, true, false},
		{"local", false, false, true}, {"deepseek", false, false, true}, {"deepseek", true, false, true}, {"private", true, false, true},
	} {
		t.Setenv("TRADE_MERCHANT_ANALYSIS", tc.mode)
		enabled, r, err := loadAnalysis(tc.growth)
		if enabled != tc.enabled || r != nil || (err != nil) != tc.invalid || (err != nil && strings.Contains(err.Error(), "private")) {
			t.Fatal("unexpected analysis configuration result")
		}
	}
	t.Setenv("TRADE_MERCHANT_ANALYSIS", "deepseek")
	t.Setenv("DEEPSEEK_BASE_URL", "")
	enabled, r, err := loadAnalysis(true)
	if err != nil || !enabled || r == nil {
		t.Fatal("valid deepseek mode not initialized")
	}
	t.Setenv("DEEPSEEK_API_KEY", "")
	if _, _, err := loadAnalysis(true); err == nil {
		t.Fatal("missing credentials accepted")
	}
}

func TestQuestionMode(t *testing.T) {
	t.Setenv("TRADE_MERCHANT_ANALYSIS", "deepseek")
	t.Setenv("DEEPSEEK_BASE_URL", "")
	t.Setenv("DEEPSEEK_API_KEY", "dummy")
	_, reviewer, err := loadAnalysis(true)
	if err != nil {
		t.Fatal(err)
	}
	for _, flag := range []string{"", "false", "private", "1", "true"} {
		t.Setenv("TRADE_MERCHANT_QA_ENABLED", flag)
		model, err := loadQuestionInterpreter(reviewer)
		invalid := flag == "private" || flag == "1"
		if (model != nil) != (flag == "true") || (err != nil) != invalid || err != nil && strings.Contains(err.Error(), "private") {
			t.Fatal("invalid QA config handling")
		}
	}
	if _, err := loadQuestionInterpreter(nil); err == nil {
		t.Fatal("missing interpreter accepted")
	}
	for _, mode := range []string{"", "off", "local"} {
		t.Setenv("TRADE_MERCHANT_ANALYSIS", mode)
		if _, err := loadQuestionInterpreter(reviewer); err == nil {
			t.Fatal("QA enabled without deepseek")
		}
	}
}

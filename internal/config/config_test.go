package config

import "testing"

func TestKafkaOrderWindowConfig(t *testing.T) {
	t.Setenv("KAFKA_ORDER_PROCESS_CONCURRENCY", "8")
	for raw, want := range map[string]int{"": 0, "-1": 0, "0": 0, "invalid": 0, "1": 1, "4": 4, "8": 8, "9": 8} {
		t.Setenv("KAFKA_ORDER_WINDOW_SIZE", raw)
		cfg := Load()
		if cfg.KafkaOrderWindowSize != want || cfg.KafkaOrderConcurrency != 4 {
			t.Errorf("window %q: got %d, concurrency %d, want %d, 4", raw, cfg.KafkaOrderWindowSize, cfg.KafkaOrderConcurrency, want)
		}
	}
}

func TestGrowthConfig(t *testing.T) {
	for raw, want := range map[string]bool{"": false, "1": false, "TRUE": false, "false": false, "true": true} {
		t.Setenv("TRADE_GROWTH_ENABLED", raw)
		if got := Load().TradeGrowthEnabled; got != want {
			t.Errorf("growth %q: got %v, want %v", raw, got, want)
		}
	}
}

func TestExperimentConfig(t *testing.T) {
	for raw, want := range map[string]bool{"": false, "1": false, "TRUE": false, "false": false, "true": true} {
		t.Setenv("TRADE_EXPERIMENT_ENABLED", raw)
		if got := Load().TradeExperimentEnabled; got != want {
			t.Errorf("experiment %q: got %v, want %v", raw, got, want)
		}
	}
}

func TestSocialMessageFanoutSwitch(t *testing.T) {
	for _, raw := range []string{"", "false", "1", "TRUE", "true"} {
		t.Setenv("SOCIAL_MESSAGE_FANOUT_ENABLED", raw)
		if Load().SocialMessageFanoutEnabled != (raw == "true") {
			t.Fatalf("unexpected fanout switch for %q", raw)
		}
	}
}

func TestSocialMessageFanoutPacing(t *testing.T) {
	for _, raw := range []string{"", "false", "1", "TRUE", "true"} {
		t.Setenv("SOCIAL_MESSAGE_FANOUT_PACING_ENABLED", raw)
		t.Setenv("SOCIAL_MESSAGE_FANOUT_ENABLED", "false")
		cfg := Load()
		if cfg.SocialMessageFanoutPacing != (raw == "true") || cfg.SocialMessageFanoutEnabled {
			t.Fatalf("unexpected independent pacing switch for %q", raw)
		}
	}
}

func TestCampaignConfig(t *testing.T) {
	for _, tc := range []struct {
		campaign, assistant string
		formOn, draftOn     bool
	}{
		{"", "", false, false},
		{"1", "TRUE", false, false},
		{"true", "false", true, false},
		{"false", "true", false, true},
		{"true", "true", true, true},
	} {
		t.Setenv("TRADE_CAMPAIGN_ENABLED", tc.campaign)
		t.Setenv("TRADE_ASSISTANT_ENABLED", tc.assistant)
		cfg := Load()
		if cfg.TradeCampaignEnabled != tc.formOn || cfg.TradeAssistantEnabled != tc.draftOn {
			t.Errorf("campaign=%q assistant=%q got %v, %v", tc.campaign, tc.assistant,
				cfg.TradeCampaignEnabled, cfg.TradeAssistantEnabled)
		}
	}
}

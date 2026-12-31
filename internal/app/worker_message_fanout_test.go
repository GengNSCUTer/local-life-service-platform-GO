package app

import (
	"strings"
	"testing"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/config"
)

func TestMessageFanoutWorkerGate(t *testing.T) {
	cfg := config.Config{SocialMessageFanoutEnabled: true}
	if err := RunSocialWorker(t.Context(), cfg, nil); err == nil || !strings.Contains(err.Error(), "SOCIAL_PROFILE_PROJECTION") {
		t.Fatalf("dedicated Worker without projection reached dependencies: %v", err)
	}
	cfg.SocialProfileProjection = true
	if err := RunWorker(t.Context(), cfg, nil); err == nil || !strings.Contains(err.Error(), "dedicated Social Worker") {
		t.Fatalf("legacy Worker reached dependencies: %v", err)
	}
	if err := Run(t.Context(), cfg, nil); err == nil || !strings.Contains(err.Error(), "dedicated Social Worker") {
		t.Fatalf("single-process Social Worker reached dependencies: %v", err)
	}
	cfg.ExternalSocialWorker = true
	if err := validateLegacySocialWorker(cfg); err != nil {
		t.Fatalf("external Social Worker rejected: %v", err)
	}
	if err := validateLegacySocialWorker(config.Config{}); err != nil {
		t.Fatalf("default shared deployment rejected: %v", err)
	}
}

func TestMessageFanoutPacingGate(t *testing.T) {
	cfg := config.Config{SocialMessageFanoutPacing: true, SocialProfileProjection: true}
	rejected := func(err error) {
		t.Helper()
		if err == nil || !strings.Contains(err.Error(), "SOCIAL_MESSAGE_FANOUT_PACING_ENABLED") {
			t.Fatalf("missing pacing configuration error: %v", err)
		}
	}
	rejected(RunSocialWorker(t.Context(), cfg, nil))
	cfg.SocialMessageFanoutEnabled = true
	if err := validateMessageFanoutPacing(cfg, socialWorker); err != nil {
		t.Fatal(err)
	}
	rejected(RunTradeWorker(t.Context(), cfg, nil))
	rejected(RunWorker(t.Context(), cfg, nil))
	cfg.ExternalSocialWorker = true
	rejected(Run(t.Context(), cfg, nil))
	cfg.SocialProfileProjection = false
	if err := RunSocialWorker(t.Context(), cfg, nil); err == nil || !strings.Contains(err.Error(), "SOCIAL_PROFILE_PROJECTION") {
		t.Fatalf("pacing bypassed profile projection gate: %v", err)
	}
}

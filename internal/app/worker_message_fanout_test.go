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

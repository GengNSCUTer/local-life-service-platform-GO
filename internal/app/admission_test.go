package app

import (
	"strings"
	"testing"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/config"
)

func TestAdmissionSocialOnly(t *testing.T) {
	shared := config.Config{
		SeckillRedisCluster: []string{"localhost:7000"}, SeckillRedisSharded: true,
		SeckillPendingLimit: 2048, SeckillOutboxLimit: 128, SeckillMaxPendingAge: 1500 * time.Millisecond,
		SeckillAdmission: config.SeckillAdmission{ReserveEnabled: true, AdaptiveEnabled: true, HotVoucher: 9900,
			HotPending: 256, HotOutbox: 96, HotAge: 500 * time.Millisecond},
		ExternalTradeWorker: true,
	}
	if err := shared.ValidateSeckillAdmission(); err != nil {
		t.Fatal(err)
	}
	social := socialOnlyConfig(shared)
	if err := social.ValidateSeckillAdmission(); err != nil || len(social.SeckillRedisCluster) != 0 ||
		social.SeckillAdmission != (config.SeckillAdmission{}) {
		t.Fatalf("Social API retained Trade dependencies: %v", err)
	}
	// Missing Kafka configuration stops both Social paths before any I/O.
	for _, err := range []error{RunSocialWorker(t.Context(), shared, nil), RunWorker(t.Context(), shared, nil)} {
		if err == nil || !strings.Contains(err.Error(), "KAFKA_BROKERS") {
			t.Fatalf("unexpected Social Worker configuration error: %v", err)
		}
	}
	shared.SeckillRedisCluster = nil
	if err := RunTradeWorker(t.Context(), shared, nil); err == nil || !strings.Contains(err.Error(), "V2 Redis Cluster") {
		t.Fatalf("Trade Worker missed invalid admission: %v", err)
	}
}

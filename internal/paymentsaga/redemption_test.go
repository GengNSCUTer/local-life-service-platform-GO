package paymentsaga

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
)

func TestRedemptionPolicyWire(t *testing.T) {
	order, id := rand.Text(), rand.Text()
	request := NewEvent(Request, order, id, 500)
	closeV1 := NewCloseEvent(Close, order, id, 500, 1)
	closeV2 := NewCloseEvent(Close, order, id, 500, 2)
	wechat := request.UseVersion(2)
	wechat.Channel, wechat.ExpiresAt = "wechatpay", time.Now().Add(time.Minute).Unix()
	wechatClose := closeV2
	wechatClose.Channel, wechatClose.ExpiresAt = wechat.Channel, wechat.ExpiresAt
	for _, tc := range []struct {
		name, topic string
		event       Event
		pilot       bool
	}{
		{"v1", Commands, request, true},
		{"v2 retry", CommandsV2, request.UseVersion(2).WithAttempt(2), true},
		{"legacy close", CommandsV2, closeV1, true},
		{"v2 close", CommandsV2, closeV2, true},
		{"wechat", CommandsV2, wechat, false},
		{"wechat close", CommandsV2, wechatClose, false},
		{"refund", Commands, NewEvent(Refund, order, id, 500), false},
		{"capture", Results, NewEvent(Capture, order, id, 500), false},
		{"closed", ResultsV2, NewCloseEvent(Closed, order, id, 500, 1), false},
		{"refunded", Results, NewEvent(Refunded, order, id, 500), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, policy := range []string{"", SingleShopV1, "unknown"} {
				event := tc.event
				event.RedemptionPolicy = policy
				payload, err := json.Marshal(event)
				if err != nil {
					t.Fatal(err)
				}
				if bytes.Contains(payload, []byte(`"redemption_policy"`)) != (policy != "") {
					t.Fatalf("unexpected policy encoding %s", payload)
				}
				got, err := decode(kafka.Message{Key: []byte(order), Value: payload}, tc.topic)
				if policy == "" || (policy == SingleShopV1 && tc.pilot) {
					if err != nil || got.RedemptionPolicy != policy || got.PaymentVersion() != event.PaymentVersion() || got.AttemptNumber() != event.AttemptNumber() {
						t.Fatalf("decode %s: %+v, %v", payload, got, err)
					}
				} else if !errors.Is(err, ErrInvalid) {
					t.Fatalf("unexpected acceptance %s: %v", payload, err)
				}
			}
		})
	}
}

func TestRedemptionReplayFingerprint(t *testing.T) {
	fingerprint := func(e Event) []byte {
		t.Helper()
		got, err := canonicalFingerprint(e)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	event := NewEvent(Request, rand.Text(), rand.Text(), 500)
	legacy := fingerprint(event)
	event.RedemptionPolicy = SingleShopV1
	pilot := fingerprint(event)
	event.Trace = map[string]string{"x-request-id": rand.Text()}
	event.OccurredAt = event.OccurredAt.Add(time.Minute)
	if bytes.Equal(legacy, pilot) || !bytes.Equal(pilot, fingerprint(event)) {
		t.Fatal("replay must distinguish policy changes while ignoring transport changes")
	}
}

package codec

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/seckill"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/voucher"
)

func TestRedemptionFields(t *testing.T) {
	from := time.Date(2027, 4, 1, 12, 0, 0, 123000000, time.UTC)
	in := voucher.WriteRequest{ShopID: 10, BeginTime: from.Add(-time.Hour), EndTime: from}
	if DecodeCreate(EncodeCreate(in, true, "key")).Redemption != nil {
		t.Fatal("legacy voucher became redeemable")
	}
	in.Redemption = &voucher.RedemptionWindow{From: from, Until: from.Add(time.Hour)}
	got := DecodeCreate(EncodeCreate(in, true, "key"))
	if got.Redemption == nil || *got.Redemption != *in.Redemption || got.EndTime != in.EndTime {
		t.Fatal("sale and redemption times did not round trip")
	}

	for _, state := range []string{"", "available", "not_yet_valid", "expired", "redeemed", "void"} {
		wire := EncodeOrder(seckill.Order{ID: "a", RedemptionStatus: state})
		order := DecodeOrder(wire)
		body, err := json.Marshal(order)
		if err != nil || order.RedemptionStatus != state || (wire.RedemptionStatus == nil) != (state == "") ||
			strings.Contains(string(body), "redemptionStatus") != (state != "") {
			t.Errorf("bad order status %q: %s, %v", state, body, err)
		}
	}
}

package main

import (
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
)

func TestBalancedPlanPreservesRoundRobinAcrossStages(t *testing.T) {
	vouchers, err := parseVouchers(9900, 3, 8, "")
	if err != nil {
		t.Fatal(err)
	}
	plan, err := buildPlan("2@1,3@2", 8, 3, vouchers)
	if err != nil {
		t.Fatal(err)
	}
	for i, slot := range plan.slots {
		wantStage := uint32(1)
		if i >= 2 {
			wantStage = 2
		}
		want := requestSlot{wantStage, uint32(i + 1), uint32(i % 3), uint32(i/3 + 1)}
		if slot != want || plan.vouchers[slot.voucherIndex].id != uint64(9900+i%3) {
			t.Fatalf("slot %d = %+v, want %+v", i, slot, want)
		}
	}
	var demand strings.Builder
	if err := plan.writeDemand(&demand); err != nil || demand.String() != "9900\t3\n9901\t3\n9902\t2\n" {
		t.Fatalf("balanced demand = %q, %v", demand.String(), err)
	}
}

func TestWeightedPlan(t *testing.T) {
	const requests = 90_000
	vouchers, err := parseVouchers(9900, 100, requests, "9900:28,9916:1,9901:1")
	if err != nil {
		t.Fatal(err)
	}
	plan, err := buildPlan("3000@30", requests, 84_000, vouchers)
	if err != nil {
		t.Fatal(err)
	}
	var demand strings.Builder
	if err := plan.writeDemand(&demand); err != nil || demand.String() != "9900\t84000\n9916\t3000\n9901\t3000\n" {
		t.Fatalf("weighted demand = %q, %v", demand.String(), err)
	}

	var users [3]uint32
	for i, slot := range plan.slots {
		users[slot.voucherIndex]++
		if slot.sequence != uint32(i+1) || slot.userID != users[slot.voucherIndex] {
			t.Fatalf("unexpected slot %d = %+v", i, slot)
		}
		if (i+1)%30 == 0 {
			cycles := uint32(i+1) / 30
			if users != [3]uint32{28 * cycles, cycles, cycles} {
				t.Fatalf("uneven distribution after %d requests: %v", i+1, users)
			}
		}
	}
	again, err := buildPlan("", requests, 84_000, vouchers)
	if err != nil || !slices.Equal(again.slots, plan.slots) || !slices.Equal(again.demand, plan.demand) {
		t.Fatalf("demand-only planning disagrees with scheduled planning: %v", err)
	}
	if _, err := buildPlan("3000@30", requests, 83_999, vouchers); err == nil {
		t.Fatal("accepted a hot voucher with too few users")
	}
}

func TestInvalidVoucherInputs(t *testing.T) {
	var tooMany []string
	for i := 1; i <= maxWeightedVouchers+1; i++ {
		tooMany = append(tooMany, fmt.Sprintf("%d:1", i))
	}
	for _, weights := range []string{
		"1:2,1:3", "1:2,01:3", "0:2", "-1:2", "1:-3", "2:0", "1:1.5", "1:2:3",
		"1:", ":1", "1", "1:2,", "1:3, 2:1", "18446744073709551616:1", "1:9223372036854775808",
		strings.Join(tooMany, ","),
	} {
		if _, err := parseVouchers(9900, 1, 1000, weights); err == nil {
			t.Errorf("accepted invalid weights %q", weights)
		}
	}
	if _, err := parseVouchers(math.MaxUint64, 2, 2, ""); err == nil {
		t.Fatal("accepted overflowing voucher range")
	}
	if _, err := parseVouchers(0, 0, 1, "1:1,2:1"); err == nil {
		t.Fatal("accepted more vouchers than requests")
	}
}

func TestInvalidPlans(t *testing.T) {
	for _, tc := range []struct {
		weights, schedule string
		requests, users   int
	}{
		{"1:1", "1@1", 2, 2},
		{"1:1", "2@1", 1, 2},
		{"1:1", "1@9223372036854775807", 1, 1},
		{"1:1", "", maxPlannedRequests + 1, maxPlannedRequests + 1},
		{"1:1,2:1", "3@1", 3, 1},
		{"1:100,2:1", "3@1", 3, 3}, // The second voucher receives no requests.
		{"1:9223372036854775807,2:1", "", 2, 2},
		{"1:7000000000000000000,2:2000000000000000000", "", 4, 4},
	} {
		vouchers, err := parseVouchers(0, 0, tc.requests, tc.weights)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := buildPlan(tc.schedule, tc.requests, tc.users, vouchers); err == nil {
			t.Errorf("accepted invalid plan %+v", tc)
		}
	}
}

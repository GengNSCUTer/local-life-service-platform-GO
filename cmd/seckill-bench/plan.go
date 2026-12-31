package main

import (
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
)

// Match the largest scheduled run supported by the local order fixture.
const (
	maxPlannedRequests  = 10_000_000
	maxWeightedVouchers = 100
)

type voucher struct {
	id     uint64
	weight int64
}

// A slot keeps a reference into the same voucher table used for both HTTP
// endpoints and logs. No endpoint, session token or response text is copied.
type requestSlot struct {
	stage, sequence, voucherIndex, userID uint32
}

type requestPlan struct {
	stages   []stage
	vouchers []voucher
	demand   []int
	slots    []requestSlot
}

func parseVouchers(first uint64, count, requests int, weights string) ([]voucher, error) {
	if weights == "" {
		if first == 0 || count < 1 || count > requests || uint64(count-1) > math.MaxUint64-first {
			return nil, fmt.Errorf("invalid voucher range starting at %d with %d activities", first, count)
		}
		vouchers := make([]voucher, count)
		for i := range vouchers {
			vouchers[i] = voucher{id: first + uint64(i), weight: 1}
		}
		return vouchers, nil
	}

	var vouchers []voucher
	seen := make(map[uint64]bool)
	for part := range strings.SplitSeq(weights, ",") {
		key, value, ok := strings.Cut(part, ":")
		id, idErr := strconv.ParseUint(key, 10, 64)
		weight, weightErr := strconv.ParseUint(value, 10, 63)
		if !ok || idErr != nil || weightErr != nil || id == 0 || weight == 0 {
			return nil, fmt.Errorf("invalid voucher weight %q, expected positive id:weight", part)
		}
		if len(vouchers) >= maxWeightedVouchers {
			return nil, fmt.Errorf("voucher-weights supports at most %d activities", maxWeightedVouchers)
		}
		if seen[id] {
			return nil, fmt.Errorf("duplicate voucher ID %d", id)
		}
		seen[id] = true
		vouchers = append(vouchers, voucher{id: id, weight: int64(weight)})
	}
	if len(vouchers) > requests {
		return nil, fmt.Errorf("%d vouchers for only %d requests", len(vouchers), requests)
	}
	return vouchers, nil
}

func buildPlan(schedule string, requests, users int, vouchers []voucher) (*requestPlan, error) {
	if requests < 1 || requests > maxPlannedRequests || users < 1 || len(vouchers) == 0 || (requests-1)/len(vouchers) >= users {
		return nil, fmt.Errorf("cannot schedule %d unique requests across %d vouchers with %d users", requests, len(vouchers), users)
	}
	stages := []stage{{Rate: 1, Seconds: requests}} // Demand-only planning without a schedule.
	if schedule != "" {
		var err error
		stages, err = parseSchedule(schedule, requests)
		if err != nil {
			return nil, err
		}
	}
	var total int64
	equal := true
	for _, v := range vouchers {
		if v.weight > math.MaxInt64-total {
			return nil, fmt.Errorf("voucher weight sum overflows int64")
		}
		total += v.weight
		equal = equal && v.weight == vouchers[0].weight
	}

	plan := &requestPlan{stages: stages, vouchers: vouchers, demand: make([]int, len(vouchers)), slots: make([]requestSlot, requests)}
	current := make([]int64, len(vouchers))
	index := 0
	for i, spec := range stages {
		for range spec.Rate * spec.Seconds {
			chosen := index % len(vouchers)
			if !equal {
				// Smooth weighted round-robin. Ties follow input order and
				// credits carry over to the next stage, just like user IDs.
				chosen = 0
				for j, v := range vouchers {
					if current[j] > math.MaxInt64-v.weight {
						return nil, fmt.Errorf("voucher %d scheduling credit overflows int64", v.id)
					}
					current[j] += v.weight
					if current[j] > current[chosen] {
						chosen = j
					}
				}
				current[chosen] -= total
			}
			plan.demand[chosen]++
			if plan.demand[chosen] > users {
				return nil, fmt.Errorf("voucher %d requires more than %d unique users", vouchers[chosen].id, users)
			}
			plan.slots[index] = requestSlot{uint32(i + 1), uint32(index + 1), uint32(chosen), uint32(plan.demand[chosen])}
			index++
		}
	}
	for i, v := range vouchers {
		if plan.demand[i] == 0 {
			return nil, fmt.Errorf("no requests assigned to voucher %d", v.id)
		}
	}
	return plan, nil
}

func (p *requestPlan) writeDemand(w io.Writer) error {
	for i, v := range p.vouchers {
		if _, err := fmt.Fprintf(w, "%d\t%d\n", v.id, p.demand[i]); err != nil {
			return err
		}
	}
	return nil
}

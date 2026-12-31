package main

import (
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const maxScheduleDelay = 250 * time.Millisecond

type stage struct {
	Rate    int `json:"targetRPS"`
	Seconds int `json:"seconds"`
}

func parseSchedule(input string, requests int) ([]stage, error) {
	var stages []stage
	remaining := requests
	for _, part := range strings.Split(input, ",") {
		rateText, secondsText, ok := strings.Cut(part, "@")
		rate, rateErr := strconv.Atoi(rateText)
		seconds, secondsErr := strconv.Atoi(secondsText)
		if !ok || rateErr != nil || secondsErr != nil || rate < 1 || rate > 1_000_000 || seconds < 1 || seconds > remaining/rate {
			return nil, fmt.Errorf("invalid schedule stage %q for %d remaining requests", part, remaining)
		}
		stages = append(stages, stage{rate, seconds})
		remaining -= rate * seconds
	}
	if remaining != 0 {
		return nil, fmt.Errorf("schedule is %d requests short", remaining)
	}
	return stages, nil
}

type stageStats struct {
	stage
	StartSecond  int    `json:"startSecond"`
	Scheduled    int    `json:"scheduled"`
	Sent         int    `json:"sent"`
	Late         int    `json:"lateOver20ms"`
	Dropped      int    `json:"dropped"`
	Accepted     int    `json:"accepted"`
	SoldOut      int    `json:"soldOut"`
	Duplicate    int    `json:"duplicate"`
	Backpressure int    `json:"backpressure"`
	Rejected     int    `json:"otherRejected"`
	Timeouts     int    `json:"timeouts"`
	Errors       int    `json:"errors"`
	P95          int    `json:"p95Ms"`
	P99          int    `json:"p99Ms"`
	FirstError   string `json:"firstError,omitempty"`
}

type stageMeasurements struct {
	stats      stageStats
	outcomes   [outcomeCount]atomic.Int64
	latency    [maxLatencyMS + 1]atomic.Int64
	late       atomic.Int64
	firstError sync.Once
}

type secondStats struct {
	Sent     int `json:"sent"`
	Accepted int `json:"accepted"`
}

type scheduleReport struct {
	Started time.Time     `json:"startedAt"`
	Elapsed float64       `json:"elapsedSeconds"`
	Results stageStats    `json:"total"`
	Stages  []stageStats  `json:"stages"`
	Seconds []secondStats `json:"perSecond"`
}

func runSchedule(client *http.Client, plan *requestPlan, endpoints, tokens []string, workers int, results []requestResult) scheduleReport {
	var report scheduleReport
	measurements := make([]stageMeasurements, len(plan.stages))
	for i, spec := range plan.stages {
		measurements[i].stats = stageStats{stage: spec, StartSecond: report.Results.Seconds, Scheduled: spec.Rate * spec.Seconds}
		report.Results.Seconds += spec.Seconds
		report.Results.Scheduled += spec.Rate * spec.Seconds
	}
	// The HTTP timeout and dispatch tolerance bound the trailing buckets. The
	// last bucket also catches any clock/scheduler delay while recording replies.
	seconds := make([]struct{ sent, accepted atomic.Int64 }, report.Results.Seconds+7)
	second := func(now time.Time) int {
		return min(int(now.Sub(report.Started)/time.Second), len(seconds)-1)
	}
	active := make(chan struct{}, workers)
	var requests sync.WaitGroup
	index := 0
	report.Started = time.Now()
	for i := range measurements {
		m := &measurements[i]
		stageStart := report.Started.Add(time.Duration(m.stats.StartSecond) * time.Second)
		for slot := range m.stats.Scheduled {
			// Sleep in 1 ms batches. A sub-millisecond sleep per request
			// cannot reliably produce the 100 µs spacing of the peak stage.
			whole, fraction := slot/m.stats.Rate, slot%m.stats.Rate
			deadline := stageStart.Add(time.Duration(whole)*time.Second + time.Duration(fraction)*time.Second/time.Duration(m.stats.Rate))
			if wait := time.Until(deadline); wait > 0 {
				time.Sleep(max(wait, time.Millisecond))
			}
			entry := plan.slots[index]
			index++
			if time.Since(deadline) > maxScheduleDelay {
				continue
			}
			select {
			case active <- struct{}{}:
				requests.Go(func() {
					defer func() { <-active }()
					began := time.Now()
					if began.Sub(deadline) > maxScheduleDelay {
						return
					}
					if began.Sub(deadline) > 20*time.Millisecond {
						m.late.Add(1)
					}
					seconds[second(began)].sent.Add(1)
					result, message := send(client, endpoints[entry.voucherIndex], tokens[entry.userID-1])
					ended := time.Now()
					if results != nil {
						record := &results[entry.sequence-1]
						record.outcome = result
						if result.hasOrderID() {
							copy(record.orderID[:], message)
						}
					}
					if result == accepted {
						seconds[second(ended)].accepted.Add(1)
					} else if result == timedOut || result == systemError {
						m.firstError.Do(func() { m.stats.FirstError = message })
					}
					m.outcomes[result].Add(1)
					bucket := min(int((ended.Sub(began)+time.Millisecond-1)/time.Millisecond), maxLatencyMS)
					m.latency[bucket].Add(1)
				})
			default:
			}
		}
	}
	requests.Wait()
	report.Elapsed = time.Since(report.Started).Seconds()
	var overall counts
	for i := range measurements {
		m := &measurements[i]
		s := &m.stats
		s.Accepted, s.SoldOut, s.Duplicate = int(m.outcomes[accepted].Load()), int(m.outcomes[soldOut].Load()), int(m.outcomes[duplicate].Load())
		s.Backpressure, s.Rejected = int(m.outcomes[backpressure].Load()), int(m.outcomes[otherRejection].Load())
		s.Timeouts, s.Errors = int(m.outcomes[timedOut].Load()), int(m.outcomes[systemError].Load())
		s.Sent = s.Accepted + s.SoldOut + s.Duplicate + s.Backpressure + s.Rejected + s.Timeouts + s.Errors
		s.Dropped, s.Late = s.Scheduled-s.Sent, int(m.late.Load())
		var window counts
		for bucket := range window.latencies {
			window.latencies[bucket] = int(m.latency[bucket].Load())
			overall.latencies[bucket] += window.latencies[bucket]
		}
		s.P95, s.P99 = window.percentile(s.Sent, 95), window.percentile(s.Sent, 99)
		report.Stages = append(report.Stages, *s)
		t := &report.Results
		t.Sent += s.Sent
		t.Dropped += s.Dropped
		t.Late += s.Late
		t.Accepted += s.Accepted
		t.SoldOut += s.SoldOut
		t.Duplicate += s.Duplicate
		t.Backpressure += s.Backpressure
		t.Rejected += s.Rejected
		t.Timeouts += s.Timeouts
		t.Errors += s.Errors
		if t.FirstError == "" {
			t.FirstError = s.FirstError
		}
	}
	report.Results.P95 = overall.percentile(report.Results.Sent, 95)
	report.Results.P99 = overall.percentile(report.Results.Sent, 99)
	for i := range min(int(report.Elapsed)+1, len(seconds)) {
		s := &seconds[i]
		report.Seconds = append(report.Seconds, secondStats{Sent: int(s.sent.Load()), Accepted: int(s.accepted.Load())})
	}
	return report
}

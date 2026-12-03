// seckill-bench sends a fixed number of requests to a local test activity.
package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"sync"
	"time"
)

const maxLatencyMS = 5001

type counts struct {
	Accepted   int `json:"accepted"`
	SoldOut    int `json:"soldOut"`
	Duplicate  int `json:"duplicate"`
	Errors     int `json:"errors"`
	latencies  [maxLatencyMS + 1]int
	firstError string
}

func main() {
	target := flag.String("target", "http://127.0.0.1:8080", "base URL of the local test API")
	voucher := flag.Uint64("voucher-id", 0, "activity ID")
	vouchers := flag.Int("vouchers", 1, "activities starting at voucher-id")
	schedule := flag.String("schedule", "", "comma-separated rate@seconds stages, e.g. 250@20,500@20")
	rate := flag.Int("rate", 0, "offered requests per second, zero for unlimited")
	requests := flag.Int("requests", 1_000_000, "total requests")
	workers := flag.Int("workers", 256, "maximum concurrent requests")
	users := flag.Int("users", 16_384, "number of sequentially numbered test sessions")
	orderIDsPath := flag.String("accepted-ids", "", "optional TSV of accepted order IDs, voucher IDs, and user IDs in schedule mode")
	prefix := flag.String("token-prefix", "bench-", "prefix of the seeded Redis session tokens")
	flag.Parse()
	base, err := url.Parse(*target)
	if err != nil || base.Scheme != "http" || base.User != nil || base.Path != "" || base.RawQuery != "" || base.Fragment != "" {
		log.Fatal("target must be an HTTP origin on a loopback IP")
	}
	if ip := net.ParseIP(base.Hostname()); ip == nil || !ip.IsLoopback() {
		log.Fatal("target must use a loopback IP")
	}
	if *voucher == 0 || *requests < 1 || *workers < 1 || *users < 1 || *workers > *requests || *vouchers < 1 || *vouchers > *requests || *rate < 0 || *rate > 1_000_000 || uint64(*vouchers-1) > ^uint64(0)-*voucher {
		log.Fatal("provide a positive activity ID and positive requests, workers, and users")
	}

	transport := &http.Transport{MaxIdleConns: *workers, MaxIdleConnsPerHost: *workers, MaxConnsPerHost: *workers}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 5 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	endpoints := make([]string, *vouchers)
	for i := range endpoints {
		endpoints[i] = base.String() + "/voucher-order/seckill/" + strconv.FormatUint(*voucher+uint64(i), 10)
	}
	tokens := make([]string, *users)
	for i := range tokens {
		tokens[i] = "Bearer " + *prefix + strconv.Itoa(i+1)
	}

	if *schedule != "" {
		stages, err := parseSchedule(*schedule, *requests)
		if err != nil {
			log.Fatal(err)
		}
		if *rate != 0 {
			log.Fatal("schedule and rate are mutually exclusive")
		}
		if (*requests-1)/len(endpoints) >= len(tokens) {
			log.Fatal("scheduled runs require a unique user/activity pair for every request")
		}
		var ids []string
		if *orderIDsPath != "" {
			ids = make([]string, *requests)
		}
		report := runSchedule(client, stages, endpoints, tokens, *workers, ids)
		if *orderIDsPath != "" {
			if err := writeAcceptedIDs(*orderIDsPath, ids, *voucher, len(endpoints)); err != nil {
				log.Fatal(err)
			}
		}
		if err := json.NewEncoder(os.Stdout).Encode(report); err != nil {
			log.Fatal(err)
		}
		return
	}

	if *orderIDsPath != "" {
		log.Fatal("accepted-ids requires schedule mode")
	}
	started := time.Now()
	partials := make(chan counts, *workers)
	var active sync.WaitGroup
	for worker := range *workers {
		active.Go(func() {
			var result counts
			for i := worker; i < *requests; i += *workers {
				if *rate > 0 {
					seconds, fraction := i / *rate, i%*rate
					deadline := started.Add(time.Duration(seconds)*time.Second + time.Duration(fraction)*time.Second/time.Duration(*rate))
					time.Sleep(time.Until(deadline))
				}
				start := time.Now()
				result.send(client, endpoints[i%len(endpoints)], tokens[(i/len(endpoints))%len(tokens)])
				bucket := min(int((time.Since(start)+time.Millisecond-1)/time.Millisecond), maxLatencyMS)
				result.latencies[bucket]++
			}
			partials <- result
		})
	}
	active.Wait()
	close(partials)
	elapsed := time.Since(started).Seconds()
	var result counts
	for partial := range partials {
		result.Accepted += partial.Accepted
		result.SoldOut += partial.SoldOut
		result.Duplicate += partial.Duplicate
		result.Errors += partial.Errors
		for bucket, count := range partial.latencies {
			result.latencies[bucket] += count
		}
		if result.firstError == "" {
			result.firstError = partial.firstError
		}
	}
	output := struct {
		counts
		Requests int     `json:"requests"`
		Workers  int     `json:"workers"`
		Users    int     `json:"users"`
		Seconds  float64 `json:"seconds"`
		RPS      float64 `json:"requestsPerSecond"`
		P50      int     `json:"p50Ms"`
		P95      int     `json:"p95Ms"`
		P99      int     `json:"p99Ms"`
	}{result, *requests, *workers, *users, elapsed, float64(*requests) / elapsed,
		result.percentile(*requests, 50), result.percentile(*requests, 95), result.percentile(*requests, 99)}
	if err := json.NewEncoder(os.Stdout).Encode(output); err != nil {
		log.Fatal(err)
	}
	if result.Errors > 0 {
		log.Fatal(result.firstError)
	}
}

func writeAcceptedIDs(path string, ids []string, firstVoucher uint64, vouchers int) error {
	file, err := os.Create(path)
	if err != nil {
		return err
	}
	defer file.Close()
	out := bufio.NewWriter(file)
	for index, id := range ids {
		if id == "" {
			continue
		}
		if _, err := fmt.Fprintf(out, "%s\t%d\t%d\n", id, firstVoucher+uint64(index%vouchers), index/vouchers+1); err != nil {
			return err
		}
	}
	return out.Flush()
}

func (c *counts) send(client *http.Client, endpoint, token string) {
	outcome, message := send(client, endpoint, token)
	switch outcome {
	case accepted:
		c.Accepted++
	case soldOut:
		c.SoldOut++
	case duplicate:
		c.Duplicate++
	default:
		c.recordError(message)
	}
}

type responseOutcome int

const (
	accepted responseOutcome = iota
	soldOut
	duplicate
	backpressure
	otherRejection
	timedOut
	systemError
	outcomeCount
)

func send(client *http.Client, endpoint, token string) (responseOutcome, string) {
	request, err := http.NewRequest(http.MethodPost, endpoint, nil)
	if err != nil {
		return systemError, err.Error()
	}
	request.Header.Set("Authorization", token)
	response, err := client.Do(request)
	if err != nil {
		return requestFailure(err)
	}
	defer response.Body.Close()
	var body struct {
		Success bool   `json:"success"`
		Message string `json:"errorMsg"`
		Data    struct {
			OrderID string `json:"orderId"`
		} `json:"data"`
	}
	if err := json.NewDecoder(io.LimitReader(response.Body, 4096)).Decode(&body); err != nil {
		return requestFailure(err)
	}
	if response.StatusCode == http.StatusAccepted && body.Success && body.Data.OrderID != "" {
		return accepted, body.Data.OrderID
	}
	message := fmt.Sprintf("unexpected HTTP %d %q", response.StatusCode, body.Message)
	switch {
	case response.StatusCode == http.StatusConflict && body.Message == "sold out":
		return soldOut, message
	case response.StatusCode == http.StatusConflict && body.Message == "already submitted" && body.Data.OrderID != "":
		return duplicate, message
	case response.StatusCode == http.StatusServiceUnavailable && body.Message == "seckill temporarily overloaded" && response.Header.Get("Retry-After") == "1":
		return backpressure, message
	case response.StatusCode >= 400 && response.StatusCode < 500:
		return otherRejection, message
	default:
		return systemError, message
	}
}

func requestFailure(err error) (responseOutcome, string) {
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return timedOut, err.Error()
	}
	return systemError, err.Error()
}

func (c *counts) recordError(message string) {
	c.Errors++
	if c.firstError == "" {
		c.firstError = message
	}
}

func (c *counts) percentile(total, percentile int) int {
	rank := (total*percentile + 99) / 100
	for bucket, count := range c.latencies {
		rank -= count
		if rank <= 0 {
			return bucket
		}
	}
	return maxLatencyMS
}

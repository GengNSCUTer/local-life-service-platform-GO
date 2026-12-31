//go:build messagebench

package social

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// Record the lower bound inside the transaction without doing file I/O
// under SQL locks. The durable write precedes enqueue's successful return.
func traceMessageFanoutReady(ctx context.Context, eventID string) {
	t, _ := ctx.Value(messageTraceKey{}).(*messageTrace)
	if t == nil {
		return
	}
	if t.EventID != eventID || t.Type != "special_post" || !t.enqueueReady.IsZero() {
		t.bench.fail("enqueue_identity")
		return
	}
	t.enqueueReady = time.Now()
}

func traceMessageFanoutEnqueue(ctx context.Context, eventID string, err error) {
	t, _ := ctx.Value(messageTraceKey{}).(*messageTrace)
	if t == nil {
		return
	}
	if t.EventID != eventID || t.Type != "special_post" {
		t.bench.fail("enqueue_identity")
		return
	}
	t.bench.write(time.Now(), "enqueue", messageBenchResult(err), t, nil)
}

// Each poller owns one stream. Its claim can race the return to the
// enqueuing goroutine, and Redis work can overlap a later SQL page.
type messageFanoutBench struct {
	*messageBench
	worker int
	pacing bool
}

type fanoutBenchRecord struct {
	Stage      string `json:"stage"`
	Result     string `json:"result"`
	PID        int    `json:"pid"`
	Worker     int    `json:"worker"`
	Pacing     bool   `json:"pacingEnabled"`
	Generation string `json:"generation"`
	AtNS       int64  `json:"atNs"`
	*fanoutBenchPage
}

type fanoutBenchPage struct {
	EventID     string `json:"eventId"`
	Shard       uint8  `json:"shard"`
	After       uint64 `json:"after"`
	Last        uint64 `json:"last"`
	Viewers     int    `json:"viewers"`
	Inserted    bool   `json:"inserted"`
	ShardDone   bool   `json:"shardDone"`
	JobDone     bool   `json:"jobDone"`
	StartedNS   int64  `json:"startedNs"`
	ClaimedNS   int64  `json:"claimedNs"`
	DelayUS     int64  `json:"nextDelayUs"`
	DueUS       int64  `json:"dbDueUs"`
	ClaimUS     int64  `json:"dbClaimUs"`
	ReadyNS     int64  `json:"readyNs"`
	CommittedNS int64  `json:"committedNs"`
	CacheResult string `json:"cacheResult"`
	messageCacheTrace
}

func startMessageFanoutBench(worker int, pacing bool) *messageFanoutBench {
	b := openMessageBench("message-fanout-", strconv.Itoa(worker)+"-")
	if b == nil {
		return nil
	}
	f := &messageFanoutBench{messageBench: b, worker: worker, pacing: pacing}
	f.emit(time.Now(), "start", "ok", nil)
	return f
}

func (b *messageFanoutBench) stop() {
	if b != nil {
		b.emit(time.Now(), "stop", "ok", nil)
		b.close()
	}
}

func (b *messageFanoutBench) emit(at time.Time, stage, result string, page *fanoutBenchPage) {
	if b.failed {
		return
	}
	row := fanoutBenchRecord{Stage: stage, Result: result, PID: os.Getpid(), Worker: b.worker, Pacing: b.pacing,
		Generation: b.generation, AtNS: at.UnixNano(), fanoutBenchPage: page}
	if b.encoder.Encode(row) != nil {
		b.fail("write")
	}
}

func (b *messageFanoutBench) page(p messageFanoutPage, err error) {
	if b == nil || b.failed || !strings.HasPrefix(p.EventID, "p7-") {
		return
	}
	if len(p.EventID) > 64 || !probeEventID.MatchString(p.EventID) {
		b.fail("fanout_identity")
		return
	}
	row := &fanoutBenchPage{EventID: p.EventID, Shard: p.Shard, After: p.After, Last: p.After,
		StartedNS: p.Started.UnixNano(), CacheResult: "skipped"}
	if !p.Claimed.IsZero() {
		row.ClaimedNS = p.Claimed.UnixNano()
		row.DueUS, row.ClaimUS = p.DueUS, p.ClaimUS
	}
	// A rollback or ambiguous commit does not establish any cursor advance.
	if err == nil && !p.Committed.IsZero() {
		row.DelayUS = p.DelayUS
		row.ReadyNS, row.CommittedNS = p.Ready.UnixNano(), p.Committed.UnixNano()
		row.Last, row.Viewers, row.Inserted = p.Last, p.Viewers, p.Inserted
		row.ShardDone, row.JobDone = p.ShardDone, p.JobDone
		if p.Inserted || p.CacheErr != nil {
			row.CacheResult = messageBenchResult(p.CacheErr)
			row.messageCacheTrace = p.cacheTrace
		}
	}
	b.emit(p.Finished, "page", messageBenchResult(err), row)
}

// Each character corresponds to one candidate in the page's ascending order.
// DEL is atomic for both keys. A reply of 1 cannot identify which key existed.
// A missing reply is unknown, even when the server may have applied the DEL.
type messageCacheAttempt struct {
	AtNS    int64  `json:"atNs"`
	Result  string `json:"result"`
	Deleted string `json:"deleted"`
}

type messageCacheTrace struct {
	Attempts []messageCacheAttempt `json:"cacheAttempts,omitempty"`
	Check    *messageCacheCheck    `json:"cacheCheck,omitempty"`
}

type messageCacheCheck struct {
	StartedNS  int64  `json:"startedNs"`
	FinishedNS int64  `json:"finishedNs"`
	Commands   int    `json:"commands"`
	First      string `json:"first"`
	Unread     string `json:"unread"`
}

func (p *messageFanoutPage) recordInvalidation(cmds []redis.Cmder, err error) {
	if !probeEventID.MatchString(p.EventID) || (err == nil && len(p.cacheTrace.Attempts) == 0) {
		return
	}
	at := time.Now().UnixNano()
	deleted := []byte(strings.Repeat("?", p.Viewers))
	hasError := false
	for i, cmd := range cmds {
		if cmd.Err() != nil {
			hasError = true
			continue
		}
		if n, ok := cmd.(*redis.IntCmd); ok && i < len(deleted) && n.Val() >= 0 && n.Val() <= 2 {
			deleted[i] = '0' + byte(n.Val())
		}
	}
	// A rejected pipeline may leave every command at its zero value.
	if err != nil && !hasError {
		for i := range deleted {
			deleted[i] = '?'
		}
	}
	p.cacheTrace.Attempts = append(p.cacheTrace.Attempts, messageCacheAttempt{at, messageBenchResult(err), string(deleted)})
}

// Diagnostics are read-only, single-flight per process, and outside the
// measured DEL window. They never establish an HTTP observation or clear an
// error. The payload, cache key and any reservation token stay in memory.
var messageInspection = make(chan struct{}, 1)

func (p *messageFanoutPage) inspectInvalidation(ctx context.Context, s *Service, viewers []uint64, target uint64) {
	if !probeEventID.MatchString(p.EventID) || len(viewers) == 0 || len(viewers) > messageBatchSize || s.notificationCache == nil {
		return
	}
	check := &messageCacheCheck{StartedNS: time.Now().UnixNano()}
	p.cacheTrace.Check = check
	defer func() { check.FinishedNS = time.Now().UnixNano() }()
	select {
	case messageInspection <- struct{}{}:
		defer func() { <-messageInspection }()
	default:
		return
	}
	op, cancel := context.WithTimeout(ctx, messageCacheTimeout)
	defer cancel()
	pipe := s.notificationCache.Pipeline()
	first := make([]*redis.StringCmd, len(viewers))
	unread := make([]*redis.StringCmd, len(viewers))
	for i, id := range viewers {
		first[i] = pipe.Get(op, messageCacheKey(id, "first"))
		unread[i] = pipe.Get(op, messageCacheKey(id, "unread"))
	}
	check.Commands = 2 * len(viewers)
	_, _ = pipe.Exec(op)
	var pages, counts strings.Builder
	for i, id := range viewers {
		pages.WriteByte(inspectMessageKey(first[i], id, target))
		counts.WriteByte(inspectMessageKey(unread[i], id, 0))
	}
	check.First, check.Unread = pages.String(), counts.String()
}

func inspectMessageKey(cmd *redis.StringCmd, viewer, target uint64) byte {
	raw, err := cmd.Bytes()
	if errors.Is(err, redis.Nil) {
		return '-'
	}
	if err != nil {
		return '?'
	}
	var entry messageCacheEntry
	// Invalid payloads may also be pending reservations.
	if json.Unmarshal(raw, &entry) != nil || entry.Viewer != viewer || string(entry.Data) == "null" {
		return '?'
	}
	if target == 0 {
		var count uint64
		if json.Unmarshal(entry.Data, &count) == nil {
			return 'C'
		}
		return '?'
	}
	var page MessagePage
	if json.Unmarshal(entry.Data, &page) != nil || !page.validFor(viewer) {
		return '?'
	}
	for _, m := range page.List {
		if m.Type == "special_post" && m.TargetID == target {
			return 'Y'
		}
	}
	return 'N'
}

//go:build messagebench

package social

import (
	"context"
	"os"
	"strconv"
	"strings"
	"time"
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
}

type fanoutBenchRecord struct {
	Stage      string `json:"stage"`
	Result     string `json:"result"`
	PID        int    `json:"pid"`
	Worker     int    `json:"worker"`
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
	ReadyNS     int64  `json:"readyNs"`
	CommittedNS int64  `json:"committedNs"`
	CacheResult string `json:"cacheResult"`
}

func startMessageFanoutBench(worker int) *messageFanoutBench {
	b := openMessageBench("message-fanout-", strconv.Itoa(worker)+"-")
	if b == nil {
		return nil
	}
	f := &messageFanoutBench{messageBench: b, worker: worker}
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
	row := fanoutBenchRecord{Stage: stage, Result: result, PID: os.Getpid(), Worker: b.worker,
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
	}
	// A rollback or ambiguous commit does not establish any cursor advance.
	if err == nil && !p.Committed.IsZero() {
		row.ReadyNS, row.CommittedNS = p.Ready.UnixNano(), p.Committed.UnixNano()
		row.Last, row.Viewers, row.Inserted = p.Last, p.Viewers, p.Inserted
		row.ShardDone, row.JobDone = p.ShardDone, p.JobDone
		if p.Inserted || p.CacheErr != nil {
			row.CacheResult = messageBenchResult(p.CacheErr)
		}
	}
	b.emit(p.Finished, "page", messageBenchResult(err), row)
}

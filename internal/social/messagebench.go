//go:build messagebench

package social

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/segmentio/kafka-go"
)

const messageBenchEnabled = true

// The messages consumer owns the file and processes one group at a time.
// Write each line immediately so a killed worker leaves its completed pages.
// A missing stop or an error marker means the trace is incomplete.
type messageBench struct {
	generation string
	path       string
	file       *os.File
	encoder    *json.Encoder
	failed     bool
}

func startMessageBench(topic string) *messageBench {
	if topic != messageTopic {
		return nil
	}
	b := openMessageBench("message-worker-", "")
	if b != nil {
		b.write(time.Now(), "start", "ok", nil, nil)
	}
	return b
}

func openMessageBench(prefix, worker string) *messageBench {
	dir := os.Getenv("HMDP_MESSAGE_BENCH_DIR")
	if dir == "" {
		return nil
	}
	b := &messageBench{generation: fmt.Sprintf("%d-%s%d", os.Getpid(), worker, time.Now().UnixNano())}
	if info, err := os.Lstat(dir); err != nil || !filepath.IsAbs(dir) || !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		b.fail("directory")
		return nil
	}
	b.path = filepath.Join(dir, prefix+b.generation)
	f, err := os.OpenFile(b.path+".jsonl", os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		b.fail("open")
		return nil
	}
	b.file, b.encoder = f, json.NewEncoder(f)
	return b
}

func (b *messageBench) stop() {
	if b == nil {
		return
	}
	b.write(time.Now(), "stop", "ok", nil, nil)
	b.close()
}

func (b *messageBench) close() {
	if err := b.file.Close(); err != nil {
		b.fail("close")
	}
}

// Never leak input, error text or environment values, or turn a tracing
// failure into a business retry.
func (b *messageBench) fail(reason string) {
	if b.failed {
		return
	}
	b.failed = true
	fmt.Fprintf(os.Stderr, "HMDP_MESSAGE_BENCH_ERROR generation=%s reason=%s\n", b.generation, reason)
	if b.path != "" {
		if marker, err := os.OpenFile(b.path+".error", os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600); err == nil {
			marker.Close()
		}
	}
}

// No payload, viewer or business identifier from a non-probe message is
// exposed. Offsets are contiguous from FirstOffset. A fetched probe outside
// this window can only be the one held over for the next iteration.
type messageWindow struct {
	FirstOffset int64             `json:"firstOffset"`
	FetchNS     []int64           `json:"fetchNs"`
	FillNS      int64             `json:"fillNs,omitempty"`
	NextProbeNS int64             `json:"nextProbeNs,omitempty"`
	Background  *messageLookahead `json:"background,omitempty"`
}

type messageLookahead struct {
	Partition int   `json:"partition"`
	Offset    int64 `json:"offset"`
	FetchNS   int64 `json:"fetchNs"`
}

func traceMessageGroup(group []fetchedMessage, fill time.Time, pending *fetchedMessage) {
	var window *messageWindow
	for _, item := range group {
		if item.trace == nil {
			continue
		}
		if window == nil {
			window = &messageWindow{FirstOffset: group[0].message.Offset}
			for _, member := range group {
				window.FetchNS = append(window.FetchNS, member.at.UnixNano())
			}
			if !fill.IsZero() {
				window.FillNS = fill.UnixNano()
			}
			if pending != nil && pending.trace != nil {
				window.NextProbeNS = pending.at.UnixNano()
			} else if pending != nil && pending.ordinary {
				// This may be the first slot of a later probe group. Its
				// real fetch precedes the current group's acknowledgment.
				window.Background = &messageLookahead{pending.message.Partition, pending.message.Offset, pending.at.UnixNano()}
			}
		}
		item.trace.window = window
	}
}

type messageTrace struct {
	window        *messageWindow
	bench         *messageBench
	page          int
	commitStarted time.Time
	enqueueReady  time.Time
	EventID       string `json:"eventId"`
	Type          string `json:"type"`
	Partition     int    `json:"partition"`
	Offset        int64  `json:"offset"`
	KafkaNS       int64  `json:"kafkaNs"`
	HandleAttempt int    `json:"handleAttempt"`
	CommitAttempt int    `json:"commitAttempt"`
}

type messageBenchPage struct {
	ExecDoneNS       int64 `json:"execDoneNs,omitempty"`
	GroupReadyNS     int64 `json:"groupReadyNs,omitempty"`
	CommittedNS      int64 `json:"groupCommittedNs,omitempty"`
	CacheAtNS        int64 `json:"cacheStartedNs,omitempty"`
	GroupCacheDoneNS int64 `json:"groupCacheDoneNs,omitempty"`
	trace            *messageTrace
	start            time.Time
	cacheStart       time.Time
	Page             int    `json:"page"`
	After            uint64 `json:"after"`
	Last             uint64 `json:"last"`
	Viewers          int    `json:"viewers"`
	Inserted         bool   `json:"inserted"`
	StartedNS        int64  `json:"startedNs"`
	SQLNS            int64  `json:"sqlNs"`
	CacheNS          int64  `json:"cacheNs"`
}

type messageBenchRecord struct {
	Window     *messageWindow `json:"window,omitempty"`
	Stage      string         `json:"stage"`
	Result     string         `json:"result"`
	PID        int            `json:"pid"`
	Generation string         `json:"generation"`
	AtNS       int64          `json:"atNs"`
	CallNS     *int64         `json:"callNs,omitempty"`
	ReadyNS    int64          `json:"readyNs,omitempty"`
	*messageTrace
	*messageBenchPage
}

func (b *messageBench) write(at time.Time, stage, result string, trace *messageTrace, page *messageBenchPage) {
	if b.failed {
		return
	}
	row := messageBenchRecord{
		Stage: stage, Result: result, PID: os.Getpid(), Generation: b.generation, AtNS: at.UnixNano(),
		messageTrace: trace, messageBenchPage: page,
	}
	if stage == "handle_start" && trace.HandleAttempt == 1 {
		row.Window = trace.window
	}
	if stage == "commit_end" {
		// Exclude the synchronous commit_start write from Kafka wait time.
		ns := at.Sub(trace.commitStarted).Nanoseconds()
		row.CallNS = &ns
	}
	if stage == "enqueue" && !trace.enqueueReady.IsZero() {
		row.ReadyNS = trace.enqueueReady.UnixNano()
	}
	if err := b.encoder.Encode(row); err != nil {
		b.fail("write")
	}
}

// Keep the allowlist in sync with cmd/message-probe. Neither the Kafka key
// alone nor an arbitrary user-controlled string qualifies as an event ID.
var probeEventID = regexp.MustCompile(`^p7-(control|same|cross)-(10000|100000)-[0-9]{6}-[0-9]+$`)

func (b *messageBench) fetched(m *kafka.Message) *messageTrace {
	return b.fetchedAt(m, time.Now())
}

func (b *messageBench) fetchedAt(m *kafka.Message, at time.Time) *messageTrace {
	if b == nil || b.failed {
		return nil
	}
	keyProbe := bytes.HasPrefix(m.Key, []byte("p7-"))
	if !keyProbe && !bytes.Contains(m.Value, []byte("p7-")) {
		return nil
	}
	var e messageEvent
	err := json.Unmarshal(m.Value, &e)
	if !keyProbe && !strings.HasPrefix(e.EventID, "p7-") {
		return nil
	}
	if err != nil || m.Topic != messageTopic || string(m.Key) != e.EventID || len(e.EventID) > 64 ||
		!probeEventID.MatchString(e.EventID) || (e.Type != "like" && e.Type != "special_post") ||
		m.Partition < 0 || m.Offset < 0 || m.Time.IsZero() {
		b.fail("probe")
		return nil
	}
	t := &messageTrace{bench: b, EventID: e.EventID, Type: e.Type, Partition: m.Partition, Offset: m.Offset, KafkaNS: m.Time.UnixNano()}
	b.write(at, "fetch", "ok", t, nil)
	return t
}

func messageBenchResult(err error) string {
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, errInvalidSocialEvent):
		return "invalid"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	default:
		return "error"
	}
}

type messageTraceKey struct{}

func (t *messageTrace) startHandle(ctx context.Context) context.Context {
	if t == nil {
		return ctx
	}
	t.HandleAttempt++
	t.enqueueReady = time.Time{}
	t.page = 0
	t.bench.write(time.Now(), "handle_start", "started", t, nil)
	return context.WithValue(ctx, messageTraceKey{}, t)
}

func (t *messageTrace) endHandle(err error) {
	if t != nil {
		t.bench.write(time.Now(), "handle_end", messageBenchResult(err), t, nil)
	}
}

func (t *messageTrace) startCommit() {
	if t != nil {
		t.CommitAttempt++
		t.bench.write(time.Now(), "commit_start", "started", t, nil)
		t.commitStarted = time.Now()
	}
}

func (t *messageTrace) endCommit(err error) {
	if t != nil {
		t.bench.write(time.Now(), "commit_end", messageBenchResult(err), t, nil)
	}
}

func startMessageBenchPage(ctx context.Context, after uint64) messageBenchPage {
	t, _ := ctx.Value(messageTraceKey{}).(*messageTrace)
	if t == nil {
		return messageBenchPage{}
	}
	t.page++
	at := time.Now()
	return messageBenchPage{trace: t, Page: t.page, After: after, start: at, StartedNS: at.UnixNano()}
}

func (p *messageBenchPage) sqlDone() {
	if p.trace != nil {
		at := time.Now()
		p.SQLNS = at.Sub(p.start).Nanoseconds()
		if p.trace.window != nil && len(p.trace.window.FetchNS) > 1 {
			p.ExecDoneNS = at.UnixNano()
		}
	}
}

func (p *messageBenchPage) groupCommitted(ready, committed, cacheStart, cacheDone time.Time) {
	p.GroupReadyNS, p.CommittedNS = ready.UnixNano(), committed.UnixNano()
	// Use the actual shared pipeline interval, excluding per-record trace writes.
	p.CacheAtNS, p.GroupCacheDoneNS = cacheStart.UnixNano(), cacheDone.UnixNano()
	p.CacheNS = cacheDone.Sub(cacheStart).Nanoseconds()
}

func (p *messageBenchPage) startCache() {
	if p.trace != nil {
		p.cacheStart = time.Now()
	}
}

// Viewers counts candidates, not new rows. Inserted means RowsAffected > 0.
// Cache invalidation is best effort. Its elapsed time does not prove success
// or visibility, which is measured independently through GET /messages.
func (p *messageBenchPage) finish(viewers []uint64, inserted bool, err error) {
	if p.trace == nil {
		return
	}
	at := time.Now()
	if !p.cacheStart.IsZero() {
		p.CacheNS = at.Sub(p.cacheStart).Nanoseconds()
	}
	p.Viewers, p.Inserted = len(viewers), inserted
	if len(viewers) > 0 {
		p.Last = viewers[len(viewers)-1]
	}
	p.trace.bench.write(at, "batch", messageBenchResult(err), p.trace, p)
}

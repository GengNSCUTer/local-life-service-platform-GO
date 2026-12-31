//go:build messagebench

package social

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
)

func benchMessage() kafka.Message {
	return kafka.Message{
		Topic: messageTopic, Time: time.Unix(1720000000, 0),
		Key:   []byte("p7-cross-10000-000001-2"),
		Value: []byte(`{"eventId":"p7-cross-10000-000001-2","type":"special_post","receiverId":0,"senderId":1,"targetId":2,"extra":"secret"}`),
	}
}

func privateBenchDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	return dir
}

func newMessageBench(t *testing.T) *messageBench {
	t.Helper()
	b := startMessageBench(messageTopic)
	if b == nil || b.failed {
		t.Fatal("no trace")
	}
	return b
}

func TestMessageBenchTrace(t *testing.T) {
	dir := privateBenchDir(t)
	t.Setenv("HMDP_MESSAGE_BENCH_DIR", dir)
	b := newMessageBench(t)
	m := benchMessage()
	trace := b.fetched(&m)
	if trace == nil {
		t.Fatal("probe skipped")
	}
	ctx := trace.startHandle(t.Context())
	p := startMessageBenchPage(ctx, 0)
	p.sqlDone()
	p.startCache()
	p.finish([]uint64{30001, 30002}, true, nil)
	p = startMessageBenchPage(ctx, 30002)
	p.sqlDone()
	p.finish(nil, false, context.DeadlineExceeded)
	trace.endHandle(errors.New("secret"))
	ctx = trace.startHandle(t.Context())
	p = startMessageBenchPage(ctx, 0)
	p.sqlDone()
	p.finish([]uint64{30001, 30002}, false, nil)
	trace.endHandle(nil)
	trace.startCommit()
	trace.endCommit(context.Canceled)
	trace.startCommit()
	trace.endCommit(nil)
	b.stop()

	path := filepath.Join(dir, "message-worker-"+b.generation+".jsonl")
	info, err := os.Stat(path)
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatalf("trace permissions: %v %v", info, err)
	}
	raw, err := os.ReadFile(path)
	if err != nil || bytes.Contains(raw, []byte("secret")) {
		t.Fatalf("missing trace or leaked payload/error: %v", err)
	}
	lines := bytes.Split(bytes.TrimSuffix(raw, []byte("\n")), []byte("\n"))
	expected := []string{
		"start/ok", "fetch/ok", "handle_start/started", "batch/ok", "batch/timeout", "handle_end/error",
		"handle_start/started", "batch/ok", "handle_end/ok", "commit_start/started", "commit_end/canceled",
		"commit_start/started", "commit_end/ok", "stop/ok",
	}
	if len(lines) != len(expected) {
		t.Fatalf("got %d lines", len(lines))
	}
	for i, line := range lines {
		var r struct {
			Stage, Result, EventID, Generation, Type             string
			AtNS, KafkaNS, StartedNS                             int64
			PID, HandleAttempt, CommitAttempt, Page, After, Last int
			Partition, Offset, Viewers, SQLNS, CacheNS, CallNS   *int64
			Inserted                                             *bool
		}
		if err := json.Unmarshal(line, &r); err != nil || r.Stage+"/"+r.Result != expected[i] ||
			r.AtNS <= 0 || r.PID != os.Getpid() || r.Generation != b.generation {
			t.Fatalf("bad record %d %s: %v", i, line, err)
		}
		if i == 0 || i == len(lines)-1 {
			continue
		}
		if r.EventID != string(m.Key) || r.Type != "special_post" || r.KafkaNS != m.Time.UnixNano() ||
			r.Partition == nil || *r.Partition != 0 || r.Offset == nil || *r.Offset != 0 {
			t.Fatalf("missing identity: %s", line)
		}
		if (r.Stage == "commit_end") != (r.CallNS != nil) || (r.CallNS != nil && *r.CallNS < 0) {
			t.Fatalf("bad commit timing: %s", line)
		}
		if r.Stage == "batch" {
			if r.Viewers == nil || r.Inserted == nil || r.SQLNS == nil || r.CacheNS == nil || r.StartedNS <= 0 ||
				r.StartedNS > r.AtNS || *r.SQLNS < 0 || *r.CacheNS < 0 {
				t.Fatalf("missing batch data: %s", line)
			}
			if i == 4 {
				if r.Page != 2 || r.After != 30002 || *r.Viewers != 0 || *r.Inserted || *r.CacheNS != 0 {
					t.Fatalf("failed page: %s", line)
				}
			} else if r.Page != 1 || r.After != 0 || r.Last != 30002 || *r.Viewers != 2 || *r.Inserted != (i == 3) {
				t.Fatalf("first or replayed page: %s", line)
			}
		}
		if (i >= 6 && r.HandleAttempt != 2) || (i >= 11 && r.CommitAttempt != 2) {
			t.Fatalf("missing retry: %s", line)
		}
	}
	restart := newMessageBench(t)
	restart.stop()
	if restart.generation == b.generation || restart.path == b.path {
		t.Fatal("restart reused a generation")
	}
}

func TestMessageBenchFanout(t *testing.T) {
	var disabled *messageFanoutBench
	disabled.page(messageFanoutPage{}, nil)
	disabled.stop()
	t.Setenv("HMDP_MESSAGE_BENCH_DIR", "")
	if startMessageFanoutBench(0, false) != nil {
		t.Fatal("implicit fanout tracing")
	}
	t.Setenv("HMDP_MESSAGE_BENCH_DIR", privateBenchDir(t))
	b := newMessageBench(t)
	m := benchMessage()
	tr := b.fetched(&m)
	ctx := tr.startHandle(t.Context())
	traceMessageFanoutReady(ctx, tr.EventID)
	traceMessageFanoutEnqueue(ctx, tr.EventID, nil)
	tr.endHandle(nil)
	tr.startCommit()
	tr.endCommit(nil)
	b.stop()
	raw, err := os.ReadFile(b.path + ".jsonl")
	if err != nil || !bytes.Contains(raw, []byte(`"stage":"enqueue"`)) ||
		!bytes.Contains(raw, []byte(`"readyNs":`)) || bytes.Contains(raw, []byte("secret")) {
		t.Fatalf("missing enqueue trace: %v", err)
	}
	f := startMessageFanoutBench(1, true)
	if f == nil {
		t.Fatal("missing poller trace")
	}
	f.page(messageFanoutPage{EventID: "ordinary"}, nil)
	now := time.Now()
	p := messageFanoutPage{Started: now, Claimed: now, Ready: now, Committed: now, Finished: now,
		EventID: tr.EventID, Shard: 1, After: 0, Last: 30001, Viewers: 1, Inserted: true, ShardDone: true, JobDone: true,
		CacheErr: errors.New("secret")}
	f.page(p, nil)
	p.Committed = time.Time{}
	f.page(p, context.DeadlineExceeded)
	f.stop()
	raw, err = os.ReadFile(f.path + ".jsonl")
	if err != nil || bytes.Contains(raw, []byte("secret")) {
		t.Fatalf("missing or unsafe poller trace: %v", err)
	}
	rows := bytes.Split(bytes.TrimSpace(raw), []byte("\n"))
	if len(rows) != 4 {
		t.Fatalf("unexpected poller rows: %d", len(rows))
	}
	for i, line := range rows {
		var row struct {
			Stage, Result, CacheResult, Generation string
			CommittedNS, Last                      int64
			JobDone                                bool
			Worker                                 int
			PacingEnabled                          bool
		}
		if json.Unmarshal(line, &row) != nil || row.Worker != 1 || !row.PacingEnabled || row.Generation != f.generation ||
			row.Stage != []string{"start", "page", "page", "stop"}[i] {
			t.Fatal("bad poller identity")
		}
		if i == 1 && (row.Result != "ok" || row.CacheResult != "error" || !row.JobDone ||
			row.Last != 30001 || row.CommittedNS != now.UnixNano()) {
			t.Fatal("cache error obscured SQL result")
		}
		if i == 2 && (row.Result != "timeout" || row.JobDone || row.Last != 0 || row.CommittedNS != 0) {
			t.Fatal("rolled-back work counted as delivered")
		}
	}
}

func TestMessageBenchFilter(t *testing.T) {
	t.Setenv("HMDP_MESSAGE_BENCH_DIR", "")
	if startMessageBench(messageTopic) != nil {
		t.Fatal("enabled without directory")
	}
	dir := privateBenchDir(t)
	t.Setenv("HMDP_MESSAGE_BENCH_DIR", dir)
	if err := os.Chmod(dir, 0750); err != nil {
		t.Fatal(err)
	}
	if startMessageBench(messageTopic) != nil {
		t.Fatal("trace enabled for a shared directory")
	}
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if startMessageBench(blogTopic) != nil {
		t.Fatal("enabled on feed")
	}
	b := newMessageBench(t)
	defer b.stop()
	m := kafka.Message{Topic: messageTopic, Key: []byte("normal"), Value: []byte(`{"eventId":"normal"}`)}
	trace := b.fetched(&m)
	if trace != nil || b.failed || trace.startHandle(t.Context()) != t.Context() {
		t.Fatal("ordinary event affected")
	}
	if messageBenchResult(errInvalidSocialEvent) != "invalid" {
		t.Fatal("invalid event treated as delivered")
	}
}

func TestMessageBenchRejectsBadSamples(t *testing.T) {
	t.Setenv("HMDP_MESSAGE_BENCH_DIR", privateBenchDir(t))
	for i, corrupt := range []func(*kafka.Message){
		func(m *kafka.Message) { m.Key = []byte("normal") },
		func(m *kafka.Message) { m.Key = []byte("p7-cross-10000-000001-3") },
		func(m *kafka.Message) { m.Value = []byte("{") },
		func(m *kafka.Message) { m.Topic = blogTopic },
		func(m *kafka.Message) { m.Time = time.Time{} },
		func(m *kafka.Message) { m.Offset = -1 },
	} {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			b := newMessageBench(t)
			m := benchMessage()
			corrupt(&m)
			if b.fetched(&m) != nil || !b.failed {
				t.Fatal("invalid probe accepted")
			}
			b.stop()
			if _, err := os.Stat(b.path + ".error"); err != nil {
				t.Fatal(err)
			}
			raw, err := os.ReadFile(b.path + ".jsonl")
			if err != nil || bytes.Count(raw, []byte("\n")) != 1 || bytes.Contains(raw, []byte("secret")) {
				t.Fatalf("unexpected records: %v", err)
			}
		})
	}
	b := newMessageBench(t)
	if err := b.file.Close(); err != nil {
		t.Fatal(err)
	}
	m := benchMessage()
	b.fetched(&m)
	if _, err := os.Stat(b.path + ".error"); !b.failed || err != nil {
		t.Fatalf("write failure lost: %v", err)
	}
}

func TestMessageBenchCacheEvidence(t *testing.T) {
	p := messageFanoutPage{EventID: "p7-cross-10000-000001-2", Viewers: 2}
	cmds := []redis.Cmder{redis.NewIntResult(1, nil), redis.NewIntResult(0, context.DeadlineExceeded)}
	p.recordInvalidation(cmds, context.DeadlineExceeded)
	cmds[1] = redis.NewIntResult(2, nil)
	p.recordInvalidation(cmds, nil)
	a := p.cacheTrace.Attempts
	if len(a) != 2 || a[0].Deleted != "1?" || a[0].Result != "timeout" || a[1].Deleted != "12" || a[1].Result != "ok" {
		t.Fatalf("wrong failed attempt evidence: %+v", a)
	}
	p.cacheTrace = messageCacheTrace{}
	p.recordInvalidation(cmds, context.Canceled)
	if p.cacheTrace.Attempts[0].Deleted != "??" {
		t.Fatal("unconfirmed pipeline reported a reply")
	}
	for _, tc := range []struct {
		raw    string
		err    error
		target uint64
		want   byte
	}{
		{"", redis.Nil, 7, '-'}, {"", context.DeadlineExceeded, 7, '?'}, {"secret", nil, 7, '?'},
		{`{"viewer":1,"data":3}`, nil, 0, 'C'},
		{`{"viewer":2,"data":3}`, nil, 0, '?'},
		{`{"viewer":1,"data":{"list":[]}}`, nil, 7, 'N'},
		{`{"viewer":1,"data":{"list":[{"receiverId":1,"id":1,"type":"special_post","targetId":7}]}}`, nil, 7, 'Y'},
	} {
		if got := inspectMessageKey(redis.NewStringResult(tc.raw, tc.err), 1, tc.target); got != tc.want {
			t.Fatalf("cache classification got %c want %c", got, tc.want)
		}
	}
}

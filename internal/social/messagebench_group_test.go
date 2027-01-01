//go:build messagebench

package social

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
)

func TestMessageGroupBackgroundBoundary(t *testing.T) {
	trace := &messageTrace{}
	first := fetchedMessage{message: groupRecord(11, groupLike("test")), at: time.Now(), trace: trace, ordinary: true}
	pending := fetchedMessage{message: groupRecord(12, groupLike("private-text")), at: first.at.Add(2 * time.Millisecond), ordinary: true}
	traceMessageGroup([]fetchedMessage{first}, first.at, &pending)
	w := trace.window
	if w == nil || w.NextProbeNS != 0 || w.Background == nil || *w.Background != (messageLookahead{0, 12, pending.at.UnixNano()}) {
		t.Fatal("missing background fetch metadata")
	}
	raw, err := json.Marshal(w)
	if err != nil || bytes.Contains(raw, []byte("private-text")) {
		t.Fatal("non-probe payload in trace")
	}
	pending.ordinary = false
	traceMessageGroup([]fetchedMessage{first}, first.at, &pending)
	if trace.window.Background != nil {
		t.Fatal("non-ordinary event claimed as a group leader")
	}
}

func TestMessageGroupTrace(t *testing.T) {
	dir := privateBenchDir(t)
	t.Setenv("HMDP_MESSAGE_BENCH_DIR", dir)
	for _, mode := range []string{"ok", "second"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			bench := newMessageBench(t)
			tx := &groupTransaction{fail: mode}
			s := &Service{db: newGroupDB(t, tx), logger: slog.Default(), messageFanoutWorkers: 1}
			first := groupRecord(31, groupLike("p7-same-10000-000001-1"))
			other := groupRecord(32, groupLike("p7-same-10000-000002-1"))
			private := groupRecord(33, groupLike("private-text"))
			special := benchMessage()
			special.Offset = 34
			r := &groupReader{queue: []kafka.Message{first, other, private, special}}
			var group []fetchedMessage
			for range 3 {
				m, err := fetchSocialMessage(ctx, r, bench)
				if err != nil {
					t.Fatal(err)
				}
				group = append(group, m)
			}
			pending, err := fetchSocialMessage(ctx, r, bench)
			if err != nil {
				t.Fatal(err)
			}
			traceMessageGroup(group, group[0].at, &pending)
			stream := socialStream{topic: messageTopic, handle: func(context.Context, []byte) error { return nil }}
			s.processMessageGroup(ctx, r, stream, group)
			bench.stop()
			raw, err := os.ReadFile(bench.path + ".jsonl")
			if err != nil || bytes.Contains(raw, []byte("private-text")) {
				t.Fatal("missing trace or leaked non-probe data")
			}
			var fetches, pages, failures, acks, retries int
			var ready, committed, cacheStart, cacheDone, cacheNS int64
			for _, line := range bytes.Split(bytes.TrimSpace(raw), []byte("\n")) {
				var row struct {
					GroupCacheDoneNS, CacheNS                                                           int64
					Stage, Result                                                                       string
					Offset, AtNS, StartedNS, ExecDoneNS, GroupReadyNS, GroupCommittedNS, CacheStartedNS int64
					Window                                                                              *messageWindow
					Inserted                                                                            bool
					HandleAttempt                                                                       int
				}
				if err := json.Unmarshal(line, &row); err != nil {
					t.Fatal(err)
				}
				switch row.Stage {
				case "fetch":
					fetches++
					when := pending.at
					if row.Offset != 34 {
						when = group[row.Offset-31].at
					}
					if row.AtNS != when.UnixNano() {
						t.Fatal("fetch timestamp changed")
					}
				case "handle_start":
					if fetches != 3 {
						t.Fatal("late prefetch trace")
					}
					if row.HandleAttempt > 1 {
						retries++
						if row.Window != nil {
							t.Fatal("old transaction on retry")
						}
						continue
					}
					w := row.Window
					if w == nil || w.FirstOffset != 31 || len(w.FetchNS) != 3 || w.NextProbeNS != pending.at.UnixNano() {
						t.Fatal("missing group members")
					}
				case "batch":
					pages++
					if mode == "ok" {
						if pages == 1 {
							ready, committed = row.GroupReadyNS, row.GroupCommittedNS
							cacheStart, cacheDone, cacheNS = row.CacheStartedNS, row.GroupCacheDoneNS, row.CacheNS
						}
						if row.Inserted != (pages == 1) || row.StartedNS > row.ExecDoneNS || row.ExecDoneNS > ready ||
							row.GroupReadyNS != ready || row.GroupCommittedNS != committed || ready > committed ||
							committed > cacheStart || cacheStart > cacheDone || cacheDone > row.AtNS ||
							row.CacheStartedNS != cacheStart || row.GroupCacheDoneNS != cacheDone || row.CacheNS != cacheNS {
							t.Fatal("incorrect transaction, cache or RowsAffected trace")
						}
					} else if row.Result != "error" || row.Inserted || row.GroupCommittedNS != 0 || row.CacheStartedNS != 0 || row.GroupCacheDoneNS != 0 {
						t.Fatal("rollback reported durable work")
					}
				case "handle_end":
					if row.Result != "ok" {
						failures++
					}
				case "commit_end":
					if row.Offset != 31+int64(acks) || pages != 2 {
						t.Fatal("out-of-order ack")
					}
					acks++
				}
			}
			if pages != 2 || acks != 2 || (mode == "ok" && retries+failures != 0) || (mode == "second" && (retries != 2 || failures != 2)) {
				t.Fatalf("pages=%d acks=%d retries=%d failures=%d", pages, acks, retries, failures)
			}
		})
	}
}

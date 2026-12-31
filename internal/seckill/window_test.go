package seckill

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/segmentio/kafka-go"
)

func TestOrderWindowMode(t *testing.T) {
	for _, tc := range []struct {
		slots, requested int
		batch            bool
		want             int
	}{
		{0, 8, true, 0}, {1, 8, true, 1}, {4, 8, false, 4},
		{4, 0, true, 4}, {4, 1, true, 1}, {4, 8, true, 8},
	} {
		if got := orderWindow(tc.slots, tc.requested, tc.batch); got != tc.want {
			t.Errorf("%+v got %d", tc, got)
		}
	}
}

func windowFetch(t *testing.T, size int) func(context.Context) (kafka.Message, error) {
	next := 0
	return func(context.Context) (kafka.Message, error) {
		if next >= size {
			t.Fatalf("unexpected fetch after %d messages", next)
		}
		next++
		return kafka.Message{Offset: int64(99 + next)}, nil
	}
}

func TestOrderWindowCommitErrorAndReplay(t *testing.T) {
	for _, size := range []int{4, 8} {
		t.Run(strconv.Itoa(size), func(t *testing.T) {
			s := &Service{logger: slog.New(slog.DiscardHandler)}
			slots := make(chan struct{}, 4)
			var commits []int64
			var confirmed []int64
			for run := range 2 {
				ctx, cancel := context.WithCancel(t.Context())
				batch := func(_ context.Context, msgs []kafka.Message) batchDecision {
					if len(msgs) != size || len(slots) != 1 {
						t.Fatalf("batch size=%d slots used=%d", len(msgs), len(slots))
					}
					if run == 0 {
						for _, m := range msgs {
							confirmed = append(confirmed, m.Offset)
						}
						return batchOK
					}
					return batchFallback(&mysql.MySQLError{Number: 1062})
				}
				replayed := make(chan int64, size)
				process := func(_ context.Context, m kafka.Message) bool {
					replayed <- m.Offset
					return slices.Contains(confirmed, m.Offset)
				}
				commit := func(next int64) error {
					commits = append(commits, next)
					if run == 0 {
						return errors.New("commit response lost")
					}
					if len(replayed) != size {
						t.Fatal("commit before full replay")
					}
					cancel()
					return nil
				}
				s.processOrderWindows(ctx, slots, size, windowFetch(t, size), process, commit, batch)
				cancel()
				if len(slots) != 0 {
					t.Fatal("leaked slot")
				}
			}
			next := int64(100 + size)
			if !slices.Equal(commits, []int64{next, next}) {
				t.Fatalf("commits=%v", commits)
			}
		})
	}
}

func TestOrderWindowFirstRecordDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		s := &Service{}
		registry := prometheus.NewRegistry()
		s.RegisterMetrics(registry, true)
		s.metrics.observeOrderConfig(4, 8, true)
		var first time.Time
		calls := 0
		fetch := func(fetchCtx context.Context) (kafka.Message, error) {
			calls++
			deadline, ok := fetchCtx.Deadline()
			if calls == 1 {
				if ok {
					t.Fatal("first fetch must not use fill timeout")
				}
				time.Sleep(time.Second)
				first = time.Now()
				return kafka.Message{Offset: 20}, nil
			}
			if !ok || deadline.Sub(first) != 10*time.Millisecond {
				t.Fatalf("deadline %v after first record", deadline.Sub(first))
			}
			if calls == 2 {
				time.Sleep(6 * time.Millisecond)
				return kafka.Message{Offset: 21}, nil
			}
			<-fetchCtx.Done()
			return kafka.Message{}, fetchCtx.Err()
		}
		commit := func(offset int64) error {
			if offset != 22 {
				t.Fatalf("commit %d", offset)
			}
			cancel()
			return nil
		}
		batch := func(_ context.Context, m []kafka.Message) batchDecision {
			if len(m) != 2 || time.Since(first) != 10*time.Millisecond {
				t.Fatal("unexpected partial fill")
			}
			return batchOK
		}
		s.processOrderWindows(ctx, make(chan struct{}, 4), 8, fetch, nil, commit, batch)
		if ctx.Err() == nil {
			t.Fatal("partial fill was not committed")
		}
		families, err := registry.Gather()
		if err != nil {
			t.Fatal(err)
		}
		seen := map[string]bool{}
		for _, family := range families {
			for _, metric := range family.GetMetric() {
				labels := map[string]string{}
				for _, pair := range metric.GetLabel() {
					labels[pair.GetName()] = pair.GetValue()
				}
				switch family.GetName() {
				case "hmdp_seckill_order_windows_total":
					seen["window"] = labels["size"] == "2" && labels["full"] == "false" && labels["decision"] == "batch" && metric.GetCounter().GetValue() == 1
				case "hmdp_seckill_step_duration_seconds":
					if labels["step"] == "order_window_fill" {
						seen["fill"] = metric.GetHistogram().GetSampleSum() == 0.01
					}
					if labels["step"] == "batch_slot_wait" {
						seen["slot"] = metric.GetHistogram().GetSampleCount() == 1
					}
				case "hmdp_seckill_order_consumer_config":
					if labels["setting"] == "window" {
						seen["config"] = metric.GetGauge().GetValue() == 8
					}
				}
			}
		}
		if !seen["window"] || !seen["fill"] || !seen["slot"] || !seen["config"] {
			t.Fatalf("observations: %v", seen)
		}
	})
}

func TestOrderWindowAbortsOnFetchError(t *testing.T) {
	for _, failure := range []error{context.DeadlineExceeded, errors.New("read failed")} {
		s := &Service{logger: slog.New(slog.DiscardHandler)}
		attempts := 0
		fetch := func(context.Context) (kafka.Message, error) {
			attempts++
			if attempts == 1 {
				return kafka.Message{Offset: 100}, nil
			}
			if attempts == 2 {
				return kafka.Message{Offset: 101}, failure
			}
			t.Fatal("continued on the reader after a failed fetch")
			return kafka.Message{Offset: 102}, nil
		}
		s.processOrderWindows(t.Context(), make(chan struct{}, 4), 8, fetch, nil,
			func(int64) error { t.Fatal("committed past fetch error"); return nil },
			func(context.Context, []kafka.Message) batchDecision {
				t.Fatal("processed partial window")
				return batchOK
			})
	}
}

func TestOrderWindowFallbackSharesSlots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &Service{}
		slots := make(chan struct{}, 4)
		var started atomic.Int32
		release := make(chan struct{})
		process := func(_ context.Context, message kafka.Message) bool {
			started.Add(1)
			<-release
			return message.Offset != 100
		}
		done := make(chan struct{})
		var committed bool
		go func() {
			defer close(done)
			s.processOrderWindows(t.Context(), slots, 8, windowFetch(t, 8), process,
				func(int64) error { committed = true; return errors.New("unexpected commit") }, s.processMySQLOrderBatch)
		}()
		synctest.Wait()
		if started.Load() != 4 || len(slots) != 4 {
			t.Errorf("started=%d slots=%d", started.Load(), len(slots))
		}
		close(release)
		<-done
		if committed || len(slots) != 0 || started.Load() != 8 {
			t.Fatal("failed fallback advanced offset or leaked work")
		}
	})
}

func TestOrderWindowRedisCleanupInterrupted(t *testing.T) {
	s := &Service{logger: slog.New(slog.DiscardHandler)}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	events := []orderEvent{{ID: "first"}, {ID: "second"}, {ID: "last"}}
	var finalized []string
	batch := func(ctx context.Context, messages []kafka.Message) batchDecision {
		return s.finalizeOrderBatch(ctx, messages, events, time.Now(), time.Now(), func(_ context.Context, id string) error {
			finalized = append(finalized, id)
			if id == "second" {
				cancel()
				return errors.New("Redis unavailable")
			}
			return nil
		})
	}
	slots := make(chan struct{}, 4)
	s.processOrderWindows(ctx, slots, 3, windowFetch(t, 3), nil, func(int64) error { t.Fatal("committed unfinished cleanup"); return nil }, batch)
	if len(slots) != 0 || !slices.Equal(finalized, []string{"first", "second"}) {
		t.Fatalf("cleanup=%v", finalized)
	}
}

func TestOrderWindowFailureReasons(t *testing.T) {
	for err, want := range map[error]batchDecision{nil: "ineligible", errInventoryMismatch: "stock_mismatch",
		context.DeadlineExceeded: "deadline", errors.New("SQL details"): "persist_error"} {
		if got := batchFallback(err); got != want {
			t.Errorf("%v classified as %s", err, got)
		}
	}
	for err, want := range map[error]string{context.DeadlineExceeded: "deadline", context.Canceled: "canceled",
		os.ErrDeadlineExceeded: "network_timeout", errors.New("unknown"): "other"} {
		if got := claimErrorReason(err); got != want {
			t.Errorf("%v classified as %s", err, got)
		}
	}
}

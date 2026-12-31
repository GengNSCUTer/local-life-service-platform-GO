package seckill

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
)

func TestAdmissionCommitLoss(t *testing.T) {
	a := admissionFixture()
	a.AdaptiveEnabled = true
	s := &Service{admission: a, feedback: newAdmissionFeedback(a, time.Minute)}
	reg := prometheus.NewRegistry()
	s.RegisterMetrics(reg, true)
	event := func(id uint64) orderEvent { return orderEvent{ID: activityShard(id).newOrderID(), VoucherID: id} }
	hot, ordinary, other := event(9900), event(9916), event(9901)
	legacy := orderEvent{ID: redisShard(0).newOrderID(), VoucherID: 9900}
	v3 := orderEvent{ID: redisShard(subShardStart).newOrderID(), VoucherID: 9900}
	now := time.Now()
	f := s.feedback
	const dropped = "hmdp_seckill_admission_feedback_dropped_total"
	s.observeOrderCommit(time.Time{}, now, errInventoryMismatch, hot, ordinary)
	s.observeOrderCommit(now, now, &mysql.MySQLError{Number: 1213}, hot)
	s.observeOrderCommit(now, now, sql.ErrTxDone, ordinary)
	s.observeOrderCommit(now, now, io.ErrUnexpectedEOF, legacy, v3, other)
	if f.loss.Load() || len(f.queue) != 0 || admissionCounter(t, reg, dropped) != 0 {
		t.Fatal("rollbacks or other shard commits contaminated feedback")
	}
	s.observeOrderCommit(now, now, io.ErrUnexpectedEOF, other, hot, ordinary)
	if !f.loss.Swap(false) || len(f.queue) != 0 || admissionCounter(t, reg, dropped) != 2 {
		t.Fatal("ambiguous batch did not invalidate exactly the affected shard samples")
	}
	s.observeOrderCommit(now, now, io.ErrUnexpectedEOF, ordinary)
	if !f.loss.Load() || len(f.queue) != 0 || admissionCounter(t, reg, dropped) != 3 {
		t.Fatal("ambiguous single commit counted as a confirmation")
	}
}

func TestAdmissionShutdown(t *testing.T) {
	for _, tc := range []struct {
		name                       string
		queued, buffered           int
		loss, timeout, unavailable bool
	}{
		{"empty", 0, 0, false, false, false},
		{"late confirmations", 128, 2, false, false, false},
		{"pending loss", 0, 0, true, false, false},
		{"loss with batch", 1, 1, true, false, false},
		{"drain timeout", 3 * admissionBatchSize, 1, false, true, false},
		{"unacknowledged marker", 1, 0, false, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := admissionFixture()
			a.AdaptiveEnabled = true
			cluster := redis.NewClusterClient(&redis.ClusterOptions{})
			t.Cleanup(func() { _ = cluster.Close() })
			s := New(nil, nil, nil, time.Minute, a, Layout{Sharded: true, Cluster: cluster})
			reg := prometheus.NewRegistry()
			s.RegisterMetrics(reg, true)
			f := s.feedback
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			batch := s.runAdmission(ctx)
			sample := func() confirmationSample { return confirmationSample{id: f.shard.newOrderID(), committed: time.Now()} }
			for range tc.buffered {
				batch = append(batch, sample())
			}
			for range tc.queued {
				f.queue <- sample()
			}
			f.loss.Store(tc.loss)
			attempts, markers, count := 0, 0, 0
			cluster.AddHook(reservationTestHook{process: func(op context.Context, c redis.Cmder) error {
				args := c.Args()
				if c.Name() != "evalsha" || args[1] != recordAdmissionSamples.Hash() {
					t.Fatalf("shutdown tried to publish or refresh a budget: %v", args)
				}
				deadline, bounded := op.Deadline()
				if !bounded || op.Err() != nil || time.Until(deadline) > 200*time.Millisecond {
					t.Fatal("unbounded or canceled shutdown write")
				}
				attempts++
				n := (len(args) - 8) / 3
				if n > admissionBatchSize {
					t.Fatal("oversized shutdown batch")
				}
				if args[7] == true {
					markers++
				}
				if tc.unavailable {
					return errors.New("Redis unavailable")
				}
				if tc.timeout && n > 0 {
					<-op.Done()
					return op.Err()
				}
				count += n
				c.(*redis.Cmd).SetVal(int64(n))
				return nil
			}})
			s.finishAdmission(ctx, batch)
			if len(f.queue) != 0 || f.loss.Load() != tc.unavailable {
				t.Fatalf("queued=%d unacknowledged=%v", len(f.queue), f.loss.Load())
			}
			if tc.timeout || tc.unavailable {
				if markers == 0 || attempts < 2 || admissionCounter(t, reg, "hmdp_seckill_admission_feedback_dropped_total") != float64(tc.queued+tc.buffered) {
					t.Fatalf("incomplete drain: attempts=%d markers=%d", attempts, markers)
				}
			} else if count != tc.queued+tc.buffered || (markers > 0) != tc.loss || (count == 0 && !tc.loss && attempts > 0) {
				t.Fatalf("flushed=%d markers=%d attempts=%d", count, markers, attempts)
			}
			if admissionCounter(t, reg, "hmdp_seckill_admission_fallbacks_total") != 0 {
				t.Fatal("attempt to mark loss was counted as a request fallback")
			}
		})
	}
}

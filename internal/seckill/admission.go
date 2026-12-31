package seckill

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
)

type Admission struct {
	OutboxLimit   int
	PendingLimit  int
	MaxPendingAge time.Duration

	ReserveEnabled  bool
	AdaptiveEnabled bool
	HotBatchBucket  bool
	HotVoucher      uint64
	HotPending      int
	HotOutbox       int
	HotAge          time.Duration
}

// The configured sale can still resolve to a legacy or persisted V3 route.
// Neither route uses the V2 shard's reserved capacity.
func (s *Service) hotAdmission(shard redisShard, voucherID uint64) bool {
	a := &s.admission
	return a.ReserveEnabled && voucherID == a.HotVoucher && voucherID != 0 &&
		shard == activityShard(voucherID) && s.shardRedis != nil && s.layout.Sharded &&
		!s.layout.SubShardsEnabled && !s.layout.RedisRebalance
}

const admissionBatchSize = 128

type confirmationSample struct {
	id         string
	committed  time.Time
	acceptedMS int64
}

type admissionFeedback struct {
	shard           redisShard
	version, budget string
	keys            []string
	queue           chan confirmationSample
	loss            atomic.Bool
}

func newAdmissionFeedback(a Admission, timeout time.Duration) *admissionFeedback {
	shard := activityShard(a.HotVoucher)
	version := fmt.Sprintf("v1:%d:%d:%d:%d:%d:%d:%d:%d", a.HotVoucher, a.PendingLimit, a.OutboxLimit, a.MaxPendingAge.Milliseconds(), a.HotPending, a.HotOutbox, a.HotAge.Milliseconds(), timeout.Milliseconds())
	prefix := shard.prefix() + "admission:" + version + ":"
	return &admissionFeedback{
		shard: shard, version: version, budget: prefix + "budget",
		keys:  []string{prefix + "confirmations", prefix + "budget", prefix + "loss", shard.timeouts()},
		queue: make(chan confirmationSample, 8192),
	}
}

// Estimate in-flight capacity at the measured confirmations/ms. The Redis
// window is capped at 65,536 samples, so even MaxInt64 ns converted to ms
// leaves the product below 2^60. All divisions round down except the reserve.
// Empty queue means age zero. Cold start and zero throughput keep R probes.
func (a Admission) hotBudget(confirmed, oldestMS int64) int64 {
	maxHot := int64(a.HotPending)
	reserve := (maxHot + 3) / 4
	ageLimit := a.HotAge.Milliseconds()
	gross := confirmed * ageLimit / 5000
	if oldestMS > ageLimit/2 {
		gross /= 2
	}
	return min(maxHot, max(reserve, gross-reserve))
}

func (s *Service) droppedSamples(n int) {
	s.feedback.loss.Store(true)
	if s.metrics != nil && s.metrics.admission != nil {
		s.metrics.admission.dropped.Add(float64(n))
	}
}

// Only the feedback goroutine calls flush. Redis latency, backpressure and
// retries here do not hold a transaction or participate in offset commits.
func (s *Service) flushAdmission(ctx context.Context, client redis.Scripter, samples []confirmationSample) {
	f := s.feedback
	lost := f.loss.Swap(false)
	if !lost && len(samples) == 0 {
		return
	}
	now := time.Now()
	args := make([]any, 2, 2+len(samples)*3)
	args[0], args[1] = now.UnixMilli(), lost
	for _, sample := range samples {
		elapsed := now.Sub(sample.committed)
		if elapsed < 0 || elapsed >= 5*time.Second || !ValidOrderID(sample.id) || sample.acceptedMS < 0 {
			s.droppedSamples(1)
			args[1] = true
			continue
		}
		args = append(args, sample.id, elapsed.Milliseconds(), sample.acceptedMS)
	}
	op, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	if err := recordAdmissionSamples.Run(op, client, f.keys[:3], args...).Err(); err != nil {
		// The write may have succeeded. Mark the window incomplete instead
		// of retrying with a new score and counting old work as new work.
		s.droppedSamples((len(args) - 2) / 3)
	}
}

// UpdateBudget samples a whole shard, including sales other than the hot
// voucher. The Redis snapshot timestamp fences competing Worker publications.
func (s *Service) UpdateBudget(ctx context.Context) error {
	if s.feedback == nil {
		return nil
	}
	return s.updateBudget(ctx, s.shardRedis)
}

func (s *Service) updateBudget(ctx context.Context, client redis.Scripter) (err error) {
	op, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	defer cancel()
	f := s.feedback
	var metrics *admissionMetrics
	if s.metrics != nil {
		metrics = s.metrics.admission
	}
	defer func() {
		if err != nil && metrics != nil {
			metrics.updates.WithLabelValues("failure").Inc()
		}
	}()
	snap, err := sampleAdmissionWindow.Run(op, client, f.keys, time.Now().UnixMilli(), s.pendingTimeout.Milliseconds()).Int64Slice()
	if err != nil {
		return err
	}
	if len(snap) != 3 || snap[0] <= 0 || snap[1] < 0 || snap[1] > 65536 || snap[2] < 0 {
		return errors.New("invalid admission snapshot")
	}
	// A full channel or an ambiguous write may have raced the snapshot.
	// Never renew this Worker's budget until the loss marker is acknowledged.
	if f.loss.Load() {
		return errors.New("admission sample loss pending")
	}
	budget := s.admission.hotBudget(snap[1], snap[2])
	published, err := publishAdmissionBudget.Run(op, client, f.keys[:3], snap[0], budget, f.version, s.admission.HotPending).Int()
	if err != nil {
		return err
	}
	if metrics != nil && published == 1 {
		metrics.feedback.WithLabelValues("confirmed_5s").Set(float64(snap[1]))
		metrics.feedback.WithLabelValues("hot_pending").Set(float64(budget))
		metrics.feedback.WithLabelValues("updated_at_ms").Set(float64(snap[0]))
		metrics.updates.WithLabelValues("success").Inc()
	}
	return nil
}

func (s *Service) runAdmission(ctx context.Context) []confirmationSample {
	send := time.NewTicker(50 * time.Millisecond)
	defer send.Stop()
	refresh := time.NewTicker(time.Second)
	defer refresh.Stop()
	batch := make([]confirmationSample, 0, admissionBatchSize)
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return batch
		case sample := <-s.feedback.queue:
			batch = append(batch, sample)
			if len(batch) < admissionBatchSize {
				continue
			}
		case <-send.C:
		case <-refresh.C:
			s.flushAdmission(ctx, s.shardRedis, batch)
			batch = batch[:0]
			if ctx.Err() == nil {
				_ = s.UpdateBudget(ctx)
			}
			continue
		}
		s.flushAdmission(ctx, s.shardRedis, batch)
		batch = batch[:0]
	}
	return batch
}

// RunWorkers calls this after all producers and the feedback goroutine exit.
// Flush only observations, without extending a budget during shutdown. If
// draining exceeds its deadline, reserve a separate attempt to mark the loss.
func (s *Service) finishAdmission(ctx context.Context, batch []confirmationSample) {
	f := s.feedback
	shutdown := context.WithoutCancel(ctx)
	drain, cancel := context.WithTimeout(shutdown, 300*time.Millisecond)
	defer cancel()
	for (len(batch) > 0 || len(f.queue) > 0) && drain.Err() == nil {
		for len(batch) < admissionBatchSize && len(f.queue) > 0 {
			batch = append(batch, <-f.queue)
		}
		s.flushAdmission(drain, s.shardRedis, batch)
		batch = batch[:0]
	}
	if remaining := len(batch) + len(f.queue); remaining > 0 {
		s.droppedSamples(remaining)
		for len(f.queue) > 0 {
			<-f.queue
		}
	}
	if f.loss.Load() {
		// flushAdmission bounds this independent attempt to 200 ms. A
		// transport failure leaves loss set, not an acknowledged fallback.
		s.flushAdmission(shutdown, s.shardRedis, nil)
		if f.loss.Load() && s.logger != nil {
			s.logger.Warn("admission feedback loss marker unconfirmed during shutdown")
		}
	}
}

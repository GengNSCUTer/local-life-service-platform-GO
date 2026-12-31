package seckill

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/segmentio/kafka-go"
)

const orderFillTimeout = 10 * time.Millisecond

func orderWindow(concurrency, requested int, mysqlBatch bool) int {
	if !mysqlBatch || concurrency <= 1 || requested <= 0 {
		return concurrency
	}
	return requested
}

func (s *Service) consumeOrderGroup(ctx context.Context, brokers []string, writer *kafka.Writer, concurrency, window int, mysqlBatch bool) {
	group, err := kafka.NewConsumerGroup(kafka.ConsumerGroupConfig{
		ID: orderGroup, Brokers: brokers, Topics: []string{orderTopic}, StartOffset: kafka.FirstOffset,
	})
	if err != nil {
		s.logger.Error("open seckill consumer group", "error", err)
		return
	}
	defer group.Close()
	// The member shares its DB work limit even when assigned several partitions.
	slots := make(chan struct{}, concurrency)
	for ctx.Err() == nil {
		generation, err := group.Next(ctx)
		if err != nil {
			if ctx.Err() == nil {
				s.logger.Warn("seckill consumer group will retry", "error", err)
				wait(ctx, time.Second)
			}
			continue
		}
		for _, assignment := range generation.Assignments[orderTopic] {
			generation.Start(func(assignmentCtx context.Context) {
				partitionCtx, cancel := context.WithCancel(assignmentCtx)
				defer cancel()
				stop := context.AfterFunc(ctx, cancel)
				defer stop()
				// Returning from Generation.Start ends this generation. Back off
				// on errors and resume at the broker's committed offset.
				defer func() {
					if partitionCtx.Err() == nil {
						wait(partitionCtx, 200*time.Millisecond)
					}
				}()
				reader := kafka.NewReader(kafka.ReaderConfig{
					Brokers: brokers, Topic: orderTopic, Partition: assignment.ID, MaxWait: 500 * time.Millisecond,
				})
				defer reader.Close()
				if err := reader.SetOffset(assignment.Offset); err != nil {
					s.logger.Warn("set seckill partition offset", "partition", assignment.ID, "error", err)
					return
				}
				process := func(ctx context.Context, message kafka.Message) bool {
					return s.retry(ctx, "process order", func(operation context.Context) error {
						return s.processMessage(operation, writer, message)
					})
				}
				commit := func(nextOffset int64) error {
					if err := assignmentCtx.Err(); err != nil {
						return err
					}
					if err := ctx.Err(); err != nil {
						return err
					}
					return generation.CommitOffsets(map[string]map[int]int64{orderTopic: {assignment.ID: nextOffset}})
				}
				var batch func(context.Context, []kafka.Message) batchDecision
				if mysqlBatch && window > 1 {
					batch = s.processMySQLOrderBatch
				}
				s.processOrderWindows(partitionCtx, slots, window, reader.FetchMessage, process, commit, batch)
			})
		}
	}
}

func (s *Service) processOrderWindows(ctx context.Context, slots chan struct{}, window int,
	fetch func(context.Context) (kafka.Message, error), process func(context.Context, kafka.Message) bool,
	commit func(int64) error, batch func(context.Context, []kafka.Message) batchDecision,
) {
	for ctx.Err() == nil {
		var pending sync.WaitGroup
		var failed atomic.Bool
		var fillStarted, deadline time.Time
		var nextOffset int64
		count := 0
		var messages []kafka.Message
		acquire := func(step string) bool {
			started := time.Now()
			select {
			case slots <- struct{}{}:
				if ctx.Err() != nil {
					<-slots
					s.metrics.observeStep(started, step, "canceled")
					return false
				}
				s.metrics.observeStep(started, step, "ok")
				return true
			case <-ctx.Done():
				s.metrics.observeStep(started, step, "canceled")
				return false
			}
		}
		dispatch := func(message kafka.Message) bool {
			if !acquire("order_slot_wait") {
				return false
			}
			pending.Go(func() {
				defer func() { <-slots }()
				s.metrics.observeAge(message.Time, "kafka_record_to_consumer")
				if ctx.Err() != nil || !process(ctx, message) {
					failed.Store(true)
				}
			})
			return true
		}
	fill:
		for count < window && ctx.Err() == nil {
			fetchCtx := ctx
			cancel := func() {}
			if count > 0 {
				if !time.Now().Before(deadline) {
					break
				}
				fetchCtx, cancel = context.WithDeadline(ctx, deadline)
			}
			started := time.Now()
			message, err := fetch(fetchCtx)
			outcome := operationOutcome(err)
			if count > 0 && errors.Is(err, context.DeadlineExceeded) && fetchCtx.Err() == context.DeadlineExceeded && ctx.Err() == nil {
				outcome = "fill_deadline"
			}
			cancel()
			s.metrics.observeStep(started, "kafka_fetch", outcome)
			if err != nil {
				if outcome == "fill_deadline" {
					break
				}
				// A failed fetch may have advanced the reader. Never commit a
				// later offset from this assignment, even after a partial fill.
				if ctx.Err() == nil {
					s.logger.Warn("seckill partition fetch failed", "error", err)
				}
				pending.Wait()
				return
			}
			if count == 0 {
				fillStarted = time.Now()
				deadline = fillStarted.Add(orderFillTimeout)
			}
			count++
			nextOffset = message.Offset + 1
			if batch != nil {
				messages = append(messages, message)
			} else if !dispatch(message) {
				break fill
			}
		}
		if len(messages) > 0 && ctx.Err() == nil {
			s.metrics.observeStep(fillStarted, "order_window_fill", "ok")
			if !acquire("batch_slot_wait") {
				return
			}
			decision := batch(ctx, messages)
			<-slots
			s.metrics.observeWindow(count, window, decision)
			if decision == batchInterrupted || ctx.Err() != nil {
				return
			}
			if decision != batchOK {
				for _, message := range messages {
					if !dispatch(message) {
						break
					}
				}
			}
		}
		pending.Wait()
		if ctx.Err() != nil || failed.Load() {
			return
		}
		if count == 0 {
			continue
		}
		// The broker resumes at the offset after the fully processed window.
		started := time.Now()
		err := commit(nextOffset)
		s.observe(started, "kafka_commit", operationOutcome(err))
		if err != nil {
			s.retryMetric("commit offset")
			s.logger.Warn("seckill partition offset commit failed", "error", err)
			return
		}
	}
}

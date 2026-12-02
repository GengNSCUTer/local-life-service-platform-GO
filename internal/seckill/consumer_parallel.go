package seckill

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/segmentio/kafka-go"
)

func (s *Service) consumeOrderGroup(ctx context.Context, brokers []string, writer *kafka.Writer, concurrency int, mysqlBatch bool) {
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
					return generation.CommitOffsets(map[string]map[int]int64{orderTopic: {assignment.ID: nextOffset}})
				}
				var batch func(context.Context, []kafka.Message) bool
				if mysqlBatch && concurrency > 1 {
					batch = s.processMySQLOrderBatch
				}
				s.processOrderWindows(partitionCtx, slots, reader.FetchMessage, process, commit, batch)
			})
		}
	}
}

func (s *Service) processOrderWindows(ctx context.Context, slots chan struct{},
	fetch func(context.Context) (kafka.Message, error), process func(context.Context, kafka.Message) bool,
	commit func(int64) error, batch func(context.Context, []kafka.Message) bool,
) {
	const fillTimeout = 10 * time.Millisecond
	for ctx.Err() == nil {
		var pending sync.WaitGroup
		var failed atomic.Bool
		var deadline time.Time
		var nextOffset int64
		count := 0
		var messages []kafka.Message
		dispatch := func(message kafka.Message) bool {
			select {
			case slots <- struct{}{}:
			case <-ctx.Done():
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
		for count < cap(slots) && ctx.Err() == nil {
			fetchCtx := ctx
			cancel := func() {}
			if count > 0 {
				fetchCtx, cancel = context.WithDeadline(ctx, deadline)
			}
			started := time.Now()
			message, err := fetch(fetchCtx)
			cancel()
			outcome := operationOutcome(err)
			if count > 0 && errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
				outcome = "fill_deadline"
			}
			s.metrics.observeStep(started, "kafka_fetch", outcome)
			if err != nil {
				if outcome == "error" && ctx.Err() == nil {
					s.logger.Warn("seckill partition fetch will retry", "error", err)
					wait(ctx, 200*time.Millisecond)
				}
				break
			}
			if count == 0 {
				deadline = time.Now().Add(fillTimeout)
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
			select {
			case slots <- struct{}{}:
				processed := batch(ctx, messages)
				<-slots
				if !processed {
					for _, message := range messages {
						if !dispatch(message) {
							break
						}
					}
				}
			case <-ctx.Done():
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

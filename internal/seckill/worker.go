package seckill

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/platform/observe"
	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"gorm.io/gorm"
)

const (
	orderTopic      = "hmdp.seckill.order.v1"
	deadLetterTopic = "hmdp.seckill.order.dlq.v1"
)

func CreateTopics(ctx context.Context, client *kafka.Client) error {
	response, err := client.CreateTopics(ctx, &kafka.CreateTopicsRequest{Topics: []kafka.TopicConfig{
		{Topic: orderTopic, NumPartitions: 3, ReplicationFactor: -1},
		{Topic: deadLetterTopic, NumPartitions: 1, ReplicationFactor: -1},
	}})
	if err != nil {
		return err
	}
	for topic, topicErr := range response.Errors {
		if topicErr != nil && !errors.Is(topicErr, kafka.TopicAlreadyExists) {
			return fmt.Errorf("create topic %s: %w", topic, topicErr)
		}
	}
	return nil
}

// RunWorkers returns after all loops and their Kafka clients have stopped.
func (s *Service) RunWorkers(ctx context.Context, brokers []string, client *kafka.Client, transport *kafka.Transport,
	relayWorkers, consumerWorkers, relayBatch, commitBatch, orderConcurrency int, mysqlBatch bool, started func()) error {
	var workers sync.WaitGroup
	s.refreshRoutes(ctx)
	workers.Go(func() { s.watchRoutes(ctx) })
	var relayCursor, timeoutCursor atomic.Uint64
	workers.Go(func() { s.measuredWorker("expiration", func() { s.expireReservations(ctx, &timeoutCursor) }) })
	workers.Go(func() { s.measuredWorker("compensation", func() { s.reconcileResolutions(ctx) }) })
	if s.shardRedis != nil {
		workers.Go(func() { s.measuredWorker("redis_rebalance", func() { s.rebalanceStock(ctx) }) })
	}
	if !s.retry(ctx, "provision topics", func(operation context.Context) error {
		return CreateTopics(operation, client)
	}) {
		workers.Wait()
		return nil
	}
	if relayWorkers < 1 {
		relayWorkers = 1
	}
	if consumerWorkers < 1 {
		consumerWorkers = 1
	}
	writer := &kafka.Writer{
		Addr: kafka.TCP(brokers...), Transport: transport, Balancer: &kafka.Hash{},
		RequiredAcks: kafka.RequireAll, BatchSize: 64, BatchTimeout: 10 * time.Millisecond, MaxAttempts: 3,
		ReadTimeout: 3 * time.Second, WriteTimeout: 3 * time.Second,
	}
	readers := make([]*kafka.Reader, 0, consumerWorkers)
	for i := 0; i < relayWorkers; i++ {
		workers.Go(func() { s.measuredWorker("relay", func() { s.relay(ctx, writer, &relayCursor, max(relayBatch, 1)) }) })
	}
	for i := 0; i < consumerWorkers; i++ {
		if orderConcurrency > 0 {
			workers.Go(func() {
				s.measuredWorker("consumer", func() { s.consumeOrderGroup(ctx, brokers, writer, orderConcurrency, mysqlBatch) })
			})
			continue
		}
		reader := kafka.NewReader(kafka.ReaderConfig{
			Brokers: brokers, Topic: orderTopic, GroupID: orderGroup,
			StartOffset: kafka.FirstOffset, MaxWait: 500 * time.Millisecond,
		})
		readers = append(readers, reader)
		workers.Go(func() { s.measuredWorker("consumer", func() { s.consume(ctx, reader, writer, commitBatch) }) })
	}
	dlqReader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: brokers, Topic: deadLetterTopic, GroupID: dlqGroup,
		StartOffset: kafka.FirstOffset, MaxWait: time.Second,
	})
	workers.Go(func() { s.measuredWorker("dlq", func() { s.reconcile(ctx, dlqReader) }) })
	started()
	workers.Wait()
	closeErrs := []error{dlqReader.Close(), writer.Close()}
	for _, reader := range readers {
		closeErrs = append(closeErrs, reader.Close())
	}
	return errors.Join(closeErrs...)
}

func (s *Service) relay(ctx context.Context, writer *kafka.Writer, cursor *atomic.Uint64, batchSize int) {
	for ctx.Err() == nil {
		operation, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		err := s.pollQueues(operation, cursor, func(shard redisShard) error {
			return s.publishOnShard(operation, writer, shard, batchSize)
		})
		cancel()
		switch {
		case err == nil:
			continue
		case errors.Is(err, redis.Nil):
			wait(ctx, 100*time.Millisecond)
		default:
			s.retryMetric("relay")
			s.logger.Warn("seckill relay will retry", "error", err)
			wait(ctx, time.Second)
		}
	}
}

// Rotate the starting shard across pollers. An empty or unavailable shard does not stop other queues.
func (s *Service) pollQueues(ctx context.Context, cursor *atomic.Uint64, poll func(redisShard) error) error {
	routes := s.routes()
	start := int((cursor.Add(1) - 1) % uint64(len(routes)))
	var firstErr error
	for i := range routes {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := poll(routes[(start+i)%len(routes)])
		if err == nil {
			return nil
		}
		if firstErr == nil && !errors.Is(err, redis.Nil) {
			firstErr = err
		}
	}
	if firstErr != nil {
		return firstErr
	}
	return redis.Nil
}

func (s *Service) publishOnShard(ctx context.Context, writer *kafka.Writer, shard redisShard, batchSize int) error {
	if shard >= subShardStart && s.shardRedis == nil {
		return errRedisSubShardUnavailable
	}
	client := s.redisFor(shard)
	claimCtx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	started := time.Now()
	ids, err := claimOutbox.Run(claimCtx, client, []string{shard.outbox()}, 15000, batchSize).StringSlice()
	cancel()
	if err == nil && len(ids) == 0 {
		err = redis.Nil
	}
	outcome := operationOutcome(err)
	if errors.Is(err, redis.Nil) {
		outcome = "empty"
	}
	s.metrics.observeStep(started, "relay_claim", outcome)
	if err != nil {
		return err
	}

	started = time.Now()
	keys := make([]string, len(ids))
	for i, id := range ids {
		keys[i] = shard.prefix() + "order:" + id
	}
	values, err := client.MGet(ctx, keys...).Result()
	s.metrics.observeStep(started, "relay_load_reservation", operationOutcome(err))
	if err != nil {
		return fmt.Errorf("load outbox batch on shard %d: %w", shard, err)
	}
	messages := make([]kafka.Message, 0, len(ids))
	spans := make([]trace.Span, 0, len(ids))
	published := make([]any, 0, len(ids))
	var batchErr error
	for i, id := range ids {
		if orderShard(id) != shard {
			err := s.retireUnreadableReservation(ctx, shard, id)
			batchErr = errors.Join(batchErr, err)
			continue
		}
		var event orderEvent
		value, _ := values[i].(string)
		payload := []byte(value)
		if json.Unmarshal(payload, &event) != nil || !event.valid(id) {
			event, payload, err = s.reservation(ctx, id)
			if errors.Is(err, errUnreadableReservation) {
				err = s.retireUnreadableReservation(ctx, shard, id)
				batchErr = errors.Join(batchErr, err)
				continue
			}
			if err != nil {
				batchErr = errors.Join(batchErr, fmt.Errorf("load outbox event %s: %w", id, err))
				continue
			}
		}
		s.metrics.observeAge(event.CreatedAt, "reservation_to_relay")
		message, span := relayMessage(ctx, event, payload)
		messages = append(messages, message)
		spans = append(spans, span)
		published = append(published, id)
	}
	if len(messages) == 0 {
		return batchErr
	}

	started = time.Now()
	err = writer.WriteMessages(ctx, messages...)
	s.observe(started, "kafka_publish", operationOutcome(err))
	if err == nil {
		for _, span := range spans {
			span.AddEvent("kafka.publish_acknowledged")
		}
		// An ambiguous or partial publish leaves the lease in place for safe replay.
		started = time.Now()
		err = client.ZRem(ctx, shard.outbox(), published...).Err()
		s.metrics.observeStep(started, "relay_remove", operationOutcome(err))
	}
	for _, span := range spans {
		if err != nil {
			span.SetStatus(codes.Error, "outbox publish or cleanup failed")
		}
		span.End()
	}
	if err != nil {
		batchErr = errors.Join(batchErr, fmt.Errorf("publish or clean outbox batch on shard %d: %w", shard, err))
	}
	return batchErr
}

func relayMessage(ctx context.Context, event orderEvent, payload []byte) (kafka.Message, trace.Span) {
	ctx, span := observe.StartSpan(observe.RestoreTrace(ctx, event.TraceHeaders), "outbox.publish", trace.SpanKindProducer)
	if span.IsRecording() {
		span.SetAttributes(attribute.String("order.id", event.ID), attribute.String("messaging.destination.name", orderTopic))
	}
	// This time also covers producer batching when measuring age at consumption.
	message := kafka.Message{Topic: orderTopic, Key: []byte(event.ID), Value: payload, Time: time.Now()}
	for key, value := range observe.TraceHeaders(ctx) {
		message.Headers = append(message.Headers, kafka.Header{Key: key, Value: []byte(value)})
	}
	return message, span
}

func (s *Service) expireReservations(ctx context.Context, cursor *atomic.Uint64) {
	for ctx.Err() == nil {
		operation, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		err := s.pollQueues(operation, cursor, func(shard redisShard) error { return s.expireOnShard(operation, shard) })
		cancel()
		switch {
		case err == nil:
			continue
		case errors.Is(err, redis.Nil):
			wait(ctx, 100*time.Millisecond)
		default:
			s.retryMetric("expiration")
			s.logger.Warn("seckill timeout worker will retry", "error", err)
			wait(ctx, time.Second)
		}
	}
}

func (s *Service) expireOnShard(ctx context.Context, shard redisShard) error {
	if shard >= subShardStart && s.shardRedis == nil {
		return errRedisSubShardUnavailable
	}
	claimCtx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	id, err := claimDue.Run(claimCtx, s.redisFor(shard), []string{shard.timeouts()}, 15000).Text()
	cancel()
	if err != nil {
		return err
	}
	if orderShard(id) != shard {
		return s.retireUnreadableReservation(ctx, shard, id)
	}
	event, _, err := s.reservation(ctx, id)
	if errors.Is(err, errUnreadableReservation) {
		return s.retireUnreadableReservation(ctx, shard, id)
	}
	if err != nil {
		return err
	}
	order, err := s.cancelOrder(ctx, event, reasonPendingTimeout)
	if err != nil {
		return err
	}
	if order.Status == statusConfirmed {
		return s.finalize(ctx, id)
	}
	appliedReason, err := s.syncResolution(ctx, event)
	if shard >= subShardStart && appliedReason == reasonInventoryMismatch && errors.Is(err, errReservationMismatch) {
		return s.finalizeOnShard(ctx, shard, id)
	}
	return err
}

func (s *Service) retireUnreadableReservation(ctx context.Context, shard redisShard, id string) error {
	_, err := loadOrder(ctx, s.db, id)
	if errors.Is(err, ErrOrderNotFound) {
		if err := s.db.WithContext(ctx).Exec(`
			INSERT INTO seckill_reservation_anomalies (order_id) VALUES (?)
			ON DUPLICATE KEY UPDATE order_id = order_id
		`, id).Error; err != nil {
			return err
		}
		s.logger.Warn("unreadable Redis reservation requires manual review", "order_id", id)
	} else if err != nil {
		return err
	}
	// Remove the queue entries only after preserving the audit record or finding a stored order.
	return s.finalizeOnShard(ctx, shard, id)
}

func (s *Service) reconcileResolutions(ctx context.Context) {
	for ctx.Err() == nil {
		operation, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		events, err := s.pendingResolutions(operation, 20)
		cancel()
		if err != nil {
			s.logger.Warn("seckill compensation scan will retry", "error", err)
			wait(ctx, time.Second)
			continue
		}
		if len(events) == 0 {
			wait(ctx, 500*time.Millisecond)
			continue
		}
		for _, event := range events {
			if ctx.Err() != nil {
				return
			}
			operation, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
			_, err := s.syncResolution(operation, event)
			cancel()
			if err != nil {
				s.logger.Warn("seckill Redis compensation will retry", "order_id", event.ID, "error", err)
			}
		}
		wait(ctx, 500*time.Millisecond)
	}
}

func (s *Service) consume(ctx context.Context, reader *kafka.Reader, writer *kafka.Writer, batchSize int) {
	const flushInterval = 20 * time.Millisecond
	batchSize = max(batchSize, 1)
	batch := make([]kafka.Message, 0, batchSize)
	var deadline time.Time
	commit := func(operation context.Context) error {
		started := time.Now()
		err := reader.CommitMessages(operation, batch...)
		s.observe(started, "kafka_commit", operationOutcome(err))
		if err == nil {
			clear(batch)
			batch = batch[:0]
		}
		return err
	}
	flush := func() bool {
		return len(batch) == 0 || s.retry(ctx, "commit offset", commit)
	}
	defer func() {
		if len(batch) == 0 {
			return
		}
		operation, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := commit(operation); err != nil {
			s.retryMetric("final offset commit")
			s.logger.Warn("final seckill offset commit failed", "error", err)
		}
	}()

	for ctx.Err() == nil {
		fetchCtx := ctx
		cancel := func() {}
		waitingForFlush := len(batch) > 0
		if waitingForFlush {
			fetchCtx, cancel = context.WithDeadline(ctx, deadline)
		}
		started := time.Now()
		message, err := reader.FetchMessage(fetchCtx)
		cancel()
		if err != nil {
			deadlineReached := waitingForFlush && errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil
			outcome := "error"
			if deadlineReached {
				outcome = "flush_deadline"
			}
			s.metrics.observeStep(started, "kafka_fetch", outcome)
			if ctx.Err() != nil || !flush() {
				return
			}
			if deadlineReached {
				continue
			}
			s.logger.Warn("seckill fetch will retry", "error", err)
			wait(ctx, time.Second)
			continue
		}
		s.metrics.observeStep(started, "kafka_fetch", "ok")
		s.metrics.observeAge(message.Time, "kafka_record_to_consumer")
		if !s.retry(ctx, "process order", func(operation context.Context) error {
			return s.processMessage(operation, writer, message)
		}) {
			return
		}
		// Only fully processed messages enter the batch, in partition order.
		if len(batch) == 0 {
			deadline = time.Now().Add(flushInterval)
		}
		batch = append(batch, message)
		if (len(batch) == batchSize || !time.Now().Before(deadline)) && !flush() {
			return
		}
	}
}

func startOrderMessageSpan(ctx context.Context, message kafka.Message, options ...trace.SpanStartOption) (context.Context, trace.Span) {
	var headers map[string]string
	for _, header := range message.Headers {
		if (header.Key != "traceparent" && header.Key != "tracestate") || len(header.Value) > 512 {
			continue
		}
		if headers == nil {
			headers = make(map[string]string, 2)
		}
		headers[header.Key] = string(header.Value)
	}
	ctx, span := observe.StartSpan(observe.RestoreTrace(ctx, headers), "kafka.process_order", trace.SpanKindConsumer, options...)
	if span.IsRecording() {
		span.SetAttributes(attribute.Int("messaging.destination.partition.id", message.Partition), attribute.Int64("messaging.kafka.offset", message.Offset))
	}
	return ctx, span
}

func (s *Service) processMessage(ctx context.Context, writer *kafka.Writer, message kafka.Message) (processErr error) {
	ctx, span := startOrderMessageSpan(ctx, message)
	defer func() {
		if processErr != nil {
			span.SetStatus(codes.Error, "order processing failed")
		}
		span.End()
	}()
	var event orderEvent
	reason := reasonInvalidEvent
	if err := json.Unmarshal(message.Value, &event); err == nil && event.valid(string(message.Key)) {
		started := time.Now()
		if span.IsRecording() {
			span.SetAttributes(attribute.String("order.id", event.ID))
		}
		dbCtx, dbSpan := observe.StartSpan(ctx, "mysql.persist_order", trace.SpanKindClient)
		err := s.persistOrder(dbCtx, event)
		if err != nil {
			dbSpan.SetStatus(codes.Error, "order transaction failed")
		}
		dbSpan.End()
		outcome := operationOutcome(err)
		switch {
		case errors.Is(err, errOrderConflict):
			outcome = reasonOrderConflict
		case errors.Is(err, errInventoryMismatch):
			outcome = reasonInventoryMismatch
		}
		s.observe(started, "mysql_persist", outcome)
		switch {
		case err == nil:
			return s.finalizeOrderMessage(ctx, event.ID)
		case errors.Is(err, errOrderConflict):
			reason = reasonOrderConflict
		case errors.Is(err, errInventoryMismatch):
			reason = reasonInventoryMismatch
		default:
			return err
		}
	}
	// Offset commit waits for Kafka to confirm that the dead-letter record exists.
	started := time.Now()
	err := writer.WriteMessages(ctx, kafka.Message{
		Topic:   deadLetterTopic,
		Key:     []byte(fmt.Sprintf("%s/%d/%d", message.Topic, message.Partition, message.Offset)),
		Value:   message.Value,
		Headers: []kafka.Header{{Key: "reason", Value: []byte(reason)}},
	})
	outcome := reason
	if err != nil {
		outcome = "error"
	}
	s.observe(started, "kafka_dlq_publish", outcome)
	return err
}

func (s *Service) finalizeOrderMessage(ctx context.Context, id string) error {
	started := time.Now()
	err := s.finalize(ctx, id)
	s.observe(started, "redis_finalize", operationOutcome(err))
	return err
}

func (s *Service) reconcile(ctx context.Context, reader *kafka.Reader) {
	for ctx.Err() == nil {
		message, err := reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			s.logger.Warn("seckill DLQ fetch will retry", "error", err)
			wait(ctx, time.Second)
			continue
		}
		if !s.retry(ctx, "reconcile dead letter", func(operation context.Context) error {
			return s.reconcileDeadLetter(operation, message)
		}) {
			return
		}
		if !s.retry(ctx, "commit DLQ offset", func(operation context.Context) error {
			return reader.CommitMessages(operation, message)
		}) {
			return
		}
	}
}

func (s *Service) reconcileDeadLetter(ctx context.Context, message kafka.Message) error {
	reason := reasonInvalidEvent
	for _, header := range message.Headers {
		if header.Key == "reason" {
			switch string(header.Value) {
			case reasonInventoryMismatch, reasonOrderConflict:
				reason = string(header.Value)
			}
			break
		}
	}
	var event orderEvent
	outcome := "manual_review"
	if err := json.Unmarshal(message.Value, &event); err == nil && event.valid(event.ID) && reason != reasonInvalidEvent {
		var err error
		outcome, err = s.resolveDeadLetterOrder(ctx, event, reason)
		if err != nil {
			return err
		}
	}
	started := time.Now()
	err := s.recordDeadLetter(ctx, message, event, reason, outcome)
	if err != nil {
		outcome = "error"
	}
	s.observe(started, "mysql_dlq_audit", outcome)
	return err
}

func (s *Service) resolveDeadLetterOrder(ctx context.Context, event orderEvent, reason string) (string, error) {
	var activity Activity
	err := s.db.WithContext(ctx).Table("seckill_activities").Select("id").Take(&activity, "id = ?", event.VoucherID).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return "manual_review", nil
	}
	if err != nil {
		return "", err
	}
	order, err := s.cancelOrder(ctx, event, reason)
	if errors.Is(err, ErrOrderNotFound) || errors.Is(err, ErrOrderState) {
		return "manual_review", nil
	}
	if err != nil {
		return "", err
	}
	if order.Status == statusConfirmed {
		return "already_persisted", s.finalize(ctx, event.ID)
	}
	appliedReason, err := s.syncResolution(ctx, event)
	if errors.Is(err, errReservationMismatch) {
		if orderShard(event.ID) >= subShardStart && appliedReason == reasonInventoryMismatch {
			return "manual_review", s.finalize(ctx, event.ID)
		}
		return "manual_review", nil
	}
	if err != nil {
		return "", err
	}
	if appliedReason == reasonInventoryMismatch {
		return "inventory_reconciled", nil
	}
	return "compensated", nil
}

func (s *Service) recordDeadLetter(ctx context.Context, message kafka.Message, event orderEvent, reason, outcome string) error {
	var orderID any
	if orderIDPattern.MatchString(event.ID) {
		orderID = event.ID
	}
	// Empty Kafka keys and tombstone payloads still need a durable audit row.
	return s.db.WithContext(ctx).Exec(`
		INSERT INTO seckill_dead_letters
			(dlq_partition, dlq_offset, source_key, order_id, voucher_id, user_id, reason, outcome, payload)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON DUPLICATE KEY UPDATE id = id
	`, message.Partition, message.Offset, string(message.Key[:min(len(message.Key), 255)]), orderID, nullableID(event.VoucherID),
		nullableID(event.UserID), reason, outcome, string(message.Value)).Error
}

func nullableID(value uint64) any {
	if value == 0 {
		return nil
	}
	return value
}

func (s *Service) retry(ctx context.Context, name string, run func(context.Context) error) bool {
	for delay := 200 * time.Millisecond; ; delay = min(2*delay, 5*time.Second) {
		operation, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		err := run(operation)
		cancel()
		if err == nil {
			return true
		}
		s.retryMetric(name)
		s.logger.Warn("seckill consumer will retry", "operation", name, "error", err)
		if !wait(ctx, delay) {
			return false
		}
	}
}

func wait(ctx context.Context, duration time.Duration) bool {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

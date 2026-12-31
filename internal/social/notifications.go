package social

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/segmentio/kafka-go"
	"gorm.io/gorm"
)

const (
	blogTopic        = "hmdp.social.blog-published.v1"
	messageTopic     = "hmdp.social.messages.v1"
	notificationPull = 1
)

type socialStream struct {
	topic, group string
	publish      func(context.Context, socialPublisher) error
	handle       func(context.Context, []byte) error
}

var errInvalidSocialEvent = errors.New("invalid social event")

type publishedBlog struct {
	BlogID    uint64    `json:"blogId"`
	AuthorID  uint64    `json:"authorId"`
	CreatedAt time.Time `json:"createdAt"`
}

func (s *Service) RunWorkers(ctx context.Context, brokers []string, client *kafka.Client, transport *kafka.Transport, started func()) (runErr error) {
	local, stop := context.WithCancel(ctx)
	var workers sync.WaitGroup
	defer func() { stop(); workers.Wait() }()
	workers.Go(func() { s.counterWorker(local) })
	workers.Go(func() { s.rankWorker(local) })
	workers.Go(func() { s.pruneFanout(local) })
	for i := range s.messageFanoutWorkers {
		workers.Go(func() { s.messageFanoutWorker(local, i) })
	}
	for range s.fanoutWorkers {
		workers.Go(func() { s.fanoutWorker(local) })
	}
	// Keep the original Feed group and offsets across the notification migration.
	streams := []socialStream{
		{blogTopic, "hmdp-social-notifications-v1", s.publishNext, s.handlePublishedBlog},
		{messageTopic, "hmdp-social-messages-v1", s.publishNextMessages, s.handleMessage},
	}
	topics := make([]kafka.TopicConfig, 0, len(streams))
	for _, stream := range streams {
		topics = append(topics, kafka.TopicConfig{Topic: stream.topic, NumPartitions: 3, ReplicationFactor: -1})
	}
	for ctx.Err() == nil {
		operation, cancel := context.WithTimeout(ctx, 3*time.Second)
		result, err := client.CreateTopics(operation, &kafka.CreateTopicsRequest{Topics: topics})
		cancel()
		if err == nil {
			for _, stream := range streams {
				if topicErr := result.Errors[stream.topic]; topicErr != nil && !errors.Is(topicErr, kafka.TopicAlreadyExists) {
					err = topicErr
					break
				}
			}
		}
		if err == nil {
			break
		}
		s.logger.Warn("create social Kafka topics", "error", err)
		if !wait(ctx, 2*time.Second) {
			return nil
		}
	}
	if ctx.Err() != nil {
		return nil
	}
	for _, stream := range streams {
		writer := &kafka.Writer{Addr: kafka.TCP(brokers...), Transport: transport, Topic: stream.topic,
			RequiredAcks: kafka.RequireAll, Balancer: &kafka.Hash{}, BatchTimeout: 10 * time.Millisecond,
			ReadTimeout: 3 * time.Second, WriteTimeout: 3 * time.Second, MaxAttempts: 3}
		reader := kafka.NewReader(kafka.ReaderConfig{Brokers: brokers, Topic: stream.topic, GroupID: stream.group,
			StartOffset: kafka.FirstOffset, MaxWait: 500 * time.Millisecond})
		defer func() { runErr = errors.Join(runErr, reader.Close(), writer.Close()) }()
		workers.Go(func() { s.relay(local, writer, stream) })
		workers.Go(func() { s.consume(local, reader, stream) })
	}
	started()
	workers.Wait()
	return nil
}

func (s *Service) handlePublishedBlog(ctx context.Context, raw []byte) error {
	var event publishedBlog
	if err := json.Unmarshal(raw, &event); err != nil || event.AuthorID == 0 || event.BlogID == 0 || event.CreatedAt.IsZero() {
		return errInvalidSocialEvent
	}
	operation, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return s.enqueueFanout(operation, event)
}

func (s *Service) relay(ctx context.Context, writer *kafka.Writer, stream socialStream) {
	for ctx.Err() == nil {
		operation, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := stream.publish(operation, writer)
		cancel()
		if err == nil {
			continue
		}
		if !errors.Is(err, gorm.ErrRecordNotFound) && ctx.Err() == nil {
			s.logger.Warn("retry social outbox", "topic", stream.topic, "error", err)
		}
		delay := time.Second
		if errors.Is(err, gorm.ErrRecordNotFound) {
			delay = 100 * time.Millisecond
		}
		wait(ctx, delay)
	}
}

func (s *Service) consume(ctx context.Context, reader *kafka.Reader, stream socialStream) {
	var bench *messageBench
	if messageBenchEnabled {
		bench = startMessageBench(stream.topic)
		defer bench.stop()
	}
	if s.messageFanoutWorkers > 0 && stream.topic == messageTopic {
		s.consumeMessageGroups(ctx, reader, stream, bench)
		return
	}
	for ctx.Err() == nil {
		message, err := reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() == nil {
				s.logger.Warn("read social Kafka event", "topic", stream.topic, "error", err)
			}
			wait(ctx, time.Second)
			continue
		}
		trace := bench.fetched(&message)
		s.consumeOne(ctx, reader, stream, message, trace)
	}
}

func (s *Service) consumeOne(ctx context.Context, reader messageReader, stream socialStream, message kafka.Message, trace *messageTrace) {
	for ctx.Err() == nil {
		err := stream.handle(trace.startHandle(ctx), message.Value)
		trace.endHandle(err)
		if err == nil {
			break
		}
		if errors.Is(err, errInvalidSocialEvent) {
			s.logger.Warn("invalid social Kafka event", "topic", stream.topic, "partition", message.Partition, "offset", message.Offset)
			break
		}
		s.logger.Warn("retry social Kafka event", "topic", stream.topic, "partition", message.Partition, "offset", message.Offset, "error", err)
		wait(ctx, time.Second)
	}
	s.commitOne(ctx, reader, stream.topic, message, trace)
}

func (s *Service) commitOne(ctx context.Context, reader messageReader, topic string, message kafka.Message, trace *messageTrace) {
	for ctx.Err() == nil {
		operation, cancel := context.WithTimeout(ctx, 5*time.Second)
		trace.startCommit()
		err := reader.CommitMessages(operation, message)
		trace.endCommit(err)
		cancel()
		if err == nil {
			break
		}
		s.logger.Warn("retry social Kafka offset", "topic", topic, "error", err)
		wait(ctx, time.Second)
	}
}

func (s *Service) notifyBatch(ctx context.Context, event publishedBlog, last, end uint64) ([]uint64, error) {
	var followers []uint64
	err := s.db.WithContext(ctx).Table("social_follows").Where("follow_user_id = ? AND user_id > ? AND user_id <= ?", event.AuthorID, last, end).
		Order("user_id").Limit(fanoutBatchSize).Pluck("user_id", &followers).Error
	if err != nil || len(followers) == 0 {
		return followers, err
	}
	return followers, s.pushFeedEvent(ctx, event, followers)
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

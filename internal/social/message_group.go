package social

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"time"

	"github.com/segmentio/kafka-go"
	"gorm.io/gorm"
)

const (
	messageGroupLimit = 8
	messageGroupWait  = time.Millisecond
)

type messageReader interface {
	FetchMessage(context.Context) (kafka.Message, error)
	CommitMessages(context.Context, ...kafka.Message) error
}

type fetchedMessage struct {
	message  kafka.Message
	trace    *messageTrace
	at       time.Time
	event    messageEvent
	ordinary bool
}

func fetchSocialMessage(ctx context.Context, reader messageReader, bench *messageBench) (fetchedMessage, error) {
	m, err := reader.FetchMessage(ctx)
	if err != nil {
		return fetchedMessage{}, err
	}
	at := time.Now()
	trace := bench.fetchedAt(&m, at)
	event, valid := decodeMessageEvent(m.Value)
	ordinary := valid && event.Type != "special_post" && m.Topic == messageTopic && m.Partition >= 0 && m.Offset >= 0
	return fetchedMessage{m, trace, at, event, ordinary}, nil
}

// Only the first fetch blocks. A boundary belongs to the next group even
// when the deadline races a successful fetch. Never drop a returned record.
func collectMessageGroup(ctx context.Context, reader messageReader, bench *messageBench, first fetchedMessage) ([]fetchedMessage, *fetchedMessage, error) {
	group := make([]fetchedMessage, 1, messageGroupLimit)
	group[0] = first
	if !first.ordinary {
		traceMessageGroup(group, time.Time{}, nil)
		return group, nil, nil
	}
	start := time.Now()
	deadline := start.Add(messageGroupWait)
	fill, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	var pending *fetchedMessage
	var failure error
	for len(group) < messageGroupLimit && fill.Err() == nil && time.Now().Before(deadline) {
		next, err := fetchSocialMessage(fill, reader, bench)
		if err != nil {
			if !errors.Is(err, context.DeadlineExceeded) {
				failure = err
			}
			break
		}
		if !next.ordinary || next.at.After(deadline) || next.message.Partition != first.message.Partition ||
			next.message.Offset != group[len(group)-1].message.Offset+1 {
			pending = &next
			break
		}
		group = append(group, next)
	}
	traceMessageGroup(group, start, pending)
	return group, pending, failure
}

func (s *Service) consumeMessageGroups(ctx context.Context, reader messageReader, stream socialStream, bench *messageBench) {
	var pending *fetchedMessage
	for ctx.Err() == nil {
		var first fetchedMessage
		if pending != nil {
			first, pending = *pending, nil
		} else {
			m, err := fetchSocialMessage(ctx, reader, bench)
			if err != nil {
				if ctx.Err() == nil {
					s.logger.Warn("read social Kafka event", "topic", stream.topic, "error", err)
					wait(ctx, time.Second)
				}
				continue
			}
			first = m
		}
		group, next, err := collectMessageGroup(ctx, reader, bench, first)
		pending = next
		if ctx.Err() != nil {
			return
		}
		s.processMessageGroup(ctx, reader, stream, group)
		if err != nil && ctx.Err() == nil {
			s.logger.Warn("read social Kafka event", "topic", stream.topic, "error", err)
			wait(ctx, time.Second)
		}
	}
}

// SQL commits the entire group before any DEL. Kafka still acknowledges one
// record at a time. On rollback or ambiguous commit, retry in original order
// through the single-record path, including its permanent error policy.
func (s *Service) processMessageGroup(ctx context.Context, reader messageReader, stream socialStream, group []fetchedMessage) {
	written := false
	if len(group) > 1 {
		err := s.persistMessageGroup(ctx, group)
		written = err == nil
		if err != nil && ctx.Err() == nil {
			s.logger.Warn("retry social messages individually", "partition", group[0].message.Partition,
				"offset", group[0].message.Offset, "count", len(group), "result", "transaction failed")
		}
	}
	for _, item := range group {
		if ctx.Err() != nil {
			return
		}
		if written {
			s.commitOne(ctx, reader, stream.topic, item.message, item.trace)
		} else {
			s.consumeOne(ctx, reader, stream, item.message, item.trace)
		}
	}
}

func (s *Service) persistMessageGroup(ctx context.Context, group []fetchedMessage) error {
	var handles [messageGroupLimit]context.Context
	var pages [messageGroupLimit]messageBenchPage
	var inserted [messageGroupLimit]bool
	for i, item := range group {
		handles[i] = item.trace.startHandle(ctx)
	}
	op, cancel := context.WithTimeout(ctx, 5*time.Second)
	var attempted int
	var ready time.Time
	err := s.db.WithContext(op).Transaction(func(tx *gorm.DB) error {
		for i, item := range group {
			pages[i] = startMessageBenchPage(handles[i], 0)
			attempted++
			wrote, err := insertOrdinaryMessage(tx, item.event)
			pages[i].sqlDone()
			if err != nil {
				return err
			}
			inserted[i] = wrote
		}
		ready = time.Now()
		return nil
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	committed := time.Now()
	cancel()
	var cacheStart, cacheDone time.Time
	if err == nil {
		// All inserts are durable. Duplicate events also invalidate reservations.
		// Keep first-seen order without allocating a map for at most eight IDs.
		var ids [messageGroupLimit]uint64
		viewers := ids[:0]
		for _, item := range group {
			if id := item.event.ReceiverID; !slices.Contains(viewers, id) {
				viewers = append(viewers, id)
			}
		}
		if messageBenchEnabled {
			cacheStart = time.Now()
		}
		// A cache failure is logged by the helper. It cannot undo the commit.
		_ = s.invalidateMessagePage(ctx, viewers)
		if messageBenchEnabled {
			cacheDone = time.Now()
		}
	}
	for i, item := range group {
		if i < attempted {
			page := &pages[i]
			if err == nil {
				page.groupCommitted(ready, committed, cacheStart, cacheDone)
			}
			page.finish([]uint64{item.event.ReceiverID}, err == nil && inserted[i], err)
		}
		item.trace.endHandle(err)
	}
	return err
}

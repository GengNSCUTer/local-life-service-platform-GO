package social

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"
	"gorm.io/gorm"
)

type feedChange struct {
	UserID, PublicationRevision uint64
}

type feedSources uint8

const (
	feedFromPush feedSources = 1 << iota
	feedFromPull
)

type feedLink struct {
	event    feedEvent
	sources  feedSources
	conflict bool
}

type feedChain map[uint64]feedLink

func (chain feedChain) add(event feedEvent, source feedSources) {
	link, exists := chain[event.Revision]
	if exists && link.event != event {
		link.conflict = true
	}
	link.event = event
	link.sources |= source
	chain[event.Revision] = link
}

// Only the snapshot head and its predecessors prove coverage. Newer events
// may already be visible in Redis, and shard revisions can have gaps.
func (chain feedChain) trace(head, floor uint64) ([]uint64, feedSources, bool) {
	var ids []uint64
	var sources feedSources
	seen := make(map[uint64]bool)
	for head > floor {
		link, ok := chain[head]
		event := link.event
		if !ok || link.conflict || event.Previous >= head || event.ID == 0 || seen[event.ID] {
			return nil, 0, false
		}
		seen[event.ID] = true
		ids = append(ids, event.ID)
		sources |= link.sources
		head = event.Previous
	}
	return ids, sources, true
}

func (s *Service) feedChains(ctx context.Context, viewer uint64, changes []feedChange) map[uint64]feedChain {
	if s.notificationCache == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
	defer cancel()
	pipe := s.notificationCache.Pipeline()
	push := pipe.ZRevRange(ctx, feedPushKey(viewer), 0, feedEventLimit-1)
	pulls := make(map[uint64]*redis.StringSliceCmd, len(changes))
	chains := make(map[uint64]feedChain, len(changes))
	for _, change := range changes {
		author := change.UserID
		pulls[author] = pipe.ZRevRange(ctx, feedPullKey(author), 0, feedEventLimit-1)
		chains[author] = make(feedChain)
	}
	// A failed command need not invalidate complete chains from other keys.
	started := time.Now()
	_, err := pipe.Exec(ctx)
	s.observeInboxRedis("feed_chain", started, err)
	if push.Err() == nil {
		for _, raw := range push.Val() {
			if event, ok := parseFeedEvent(raw); ok && chains[event.Author] != nil {
				chains[event.Author].add(event, feedFromPush)
			}
		}
	}
	for author, pull := range pulls {
		if pull.Err() != nil {
			continue
		}
		for _, raw := range pull.Val() {
			if event, ok := parseFeedEvent(raw); ok && event.Author == author {
				chains[author].add(event, feedFromPull)
			}
		}
	}
	return chains
}

func (s *Service) feedDeltaIDs(ctx context.Context, tx *gorm.DB, viewer uint64, prev *inboxClock, changes []feedChange) ([]uint64, error) {
	if len(changes) == 0 {
		return nil, nil
	}
	chains := s.feedChains(ctx, viewer, changes)
	var ids, missing []uint64
	var sources feedSources
	for _, change := range changes {
		author := change.UserID
		fresh, used, ok := chains[author].trace(change.PublicationRevision, prev.Revision[author%publicationShards])
		if !ok {
			missing = append(missing, author)
			continue
		}
		ids = append(ids, fresh...)
		sources |= used
	}
	if sources&feedFromPush != 0 {
		s.inboxMetric("events_push")
	}
	if sources&feedFromPull != 0 {
		s.inboxMetric("events_pull")
	}
	if len(missing) == 0 {
		s.inboxMetric("events_complete")
		return mergeFeedIDs(feedWindowSize, ids), nil
	}
	s.inboxMetric("events_fallback")
	started := time.Now()
	fallback, err := authorFeedIDsLimit(tx, missing, 0, feedWindowSize)
	s.observeInboxSQL("merge", started)
	if err != nil {
		return nil, err
	}
	return mergeFeedIDs(feedWindowSize, ids, fallback), nil
}

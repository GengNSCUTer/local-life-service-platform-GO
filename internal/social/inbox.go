package social

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
	"slices"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
	"gorm.io/gorm"
)

const clockInboxProofTTL = 3 * time.Minute

var errInboxRebuild = errors.New("notification page needs a rebuild")

var replaceInboxProof = redis.NewScript(`
local current = redis.call('GET', KEYS[1]) or ''
if current == ARGV[1] then
    return redis.call('SET', KEYS[1], ARGV[2], 'PX', ARGV[3])
end
return false
`)

// inboxProof tracks the notification page and its publication snapshot.
type inboxProof struct {
	Clock   *inboxClock `json:"clock,omitempty"`
	Push    []uint64    `json:"push"`
	Pull    []uint64    `json:"pull"`
	payload string
	missing bool
}

func inboxProofKey(viewer uint64) string {
	return "social:inbox-proof:notifications:" + strconv.FormatUint(viewer, 10) + ":clock"
}

func (s *Service) inboxPage(ctx context.Context, viewer uint64) ([]blogView, error) {
	items, err := s.loadInboxPage(ctx, viewer, false)
	if !errors.Is(err, errInboxRebuild) {
		return items, err
	}
	return s.rebuildNotificationPage(ctx, viewer)
}

// NewInboxWarmer reads just the Social data needed to build notification proofs.
func NewInboxWarmer(db *gorm.DB, cache, notificationCache *redis.Client, logger *slog.Logger, maxConnections int) *Service {
	s := New(db, cache, logger)
	s.skipAuthorProfiles = true
	s.ConfigureNotificationCache(notificationCache)
	s.ConfigureNotificationRebuild(maxConnections)
	return s
}

// WarmNotificationPage uses the same snapshot and Redis proof as normal reads.
func (s *Service) WarmNotificationPage(ctx context.Context, viewer uint64) error {
	if _, err := s.inboxPage(ctx, viewer); err != nil {
		return err
	}
	proof := s.readInboxProof(ctx, viewer)
	if proof.Clock == nil {
		return errors.New("notification cache proof was not stored")
	}
	return nil
}

func (s *Service) rebuildNotificationPage(ctx context.Context, viewer uint64) ([]blogView, error) {
	waitCtx, cancel := context.WithTimeout(ctx, 1200*time.Millisecond)
	defer cancel()
	for {
		done := make(chan struct{})
		flight, loaded := s.notificationBuilds.LoadOrStore(viewer, done)
		if !loaded {
			defer func() {
				s.notificationBuilds.Delete(viewer)
				close(done)
			}()
			break
		}
		s.inboxMetric(true, "coalesced")
		select {
		case <-waitCtx.Done():
			s.inboxMetric(true, "overload")
			return nil, errNotificationRebuildBusy
		case <-flight.(chan struct{}):
			items, err := s.loadInboxPage(ctx, viewer, false)
			if !errors.Is(err, errInboxRebuild) {
				return items, err
			}
		}
	}
	select {
	case s.notificationReads <- struct{}{}:
	default:
		select {
		case s.notificationQueue <- struct{}{}:
			defer func() { <-s.notificationQueue }()
		default:
			s.inboxMetric(true, "overload")
			return nil, errNotificationRebuildBusy
		}
		select {
		case s.notificationReads <- struct{}{}:
		case <-waitCtx.Done():
			s.inboxMetric(true, "overload")
			return nil, errNotificationRebuildBusy
		}
	}
	defer func() { <-s.notificationReads }()
	return s.loadInboxPage(ctx, viewer, true)
}

func (s *Service) loadInboxPage(ctx context.Context, viewer uint64, allowRebuild bool) ([]blogView, error) {
	proof := s.readInboxProof(ctx, viewer)
	if proof.Clock == nil && !allowRebuild {
		return nil, errInboxRebuild
	}
	var refreshed inboxProof
	var items []blogView
	repair := proof.missing
	cutoff := time.Now().Add(-notificationRetention)
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		started := time.Now()
		clock, err := loadInboxClock(tx, viewer)
		if err != nil {
			s.observeInboxSQL("version", started)
			return err
		}
		authors, reusable, err := clock.changes(tx, viewer, proof.Clock)
		s.observeInboxSQL("version", started)
		if err != nil {
			return err
		}
		refreshed.Clock = clock
		started = time.Now()
		cached, reused := s.inboxProofRows(tx, proof, viewer, reusable)
		if reusable && len(proof.Push)+len(proof.Pull) != 0 {
			s.observeInboxSQL("details", started)
		}
		switch {
		case reused && len(authors) == 0:
			items = cached
			s.inboxMetric(true, "hit")
			if *clock != *proof.Clock {
				refreshed.Push, refreshed.Pull = proof.Push, proof.Pull
			} else {
				refreshed = inboxProof{}
			}
			return nil
		case reused:
			started = time.Now()
			items, err = s.mergeNotificationChanges(tx, viewer, cached, authors)
			s.observeInboxSQL("merge", started)
			s.inboxMetric(true, "delta")
		default:
			if !allowRebuild {
				return errInboxRebuild
			}
			started = time.Now()
			s.inboxMetric(true, "authority")
			items, err = s.boundedNotificationHead(tx, viewer, cutoff)
			s.observeInboxSQL("rebuild", started)
			repair = true
		}
		if err == nil {
			for _, item := range items {
				if item.NotificationMode == notificationPull || item.CreatedAt.Before(cutoff) {
					refreshed.Pull = append(refreshed.Pull, item.ID)
				} else {
					refreshed.Push = append(refreshed.Push, item.ID)
				}
			}
		}
		return err
	}, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, err
	}
	if s.notificationCache == nil {
		return items, nil
	}
	if repair || refreshed.Clock != nil {
		recent := make([]blogView, 0, len(items))
		for _, row := range items {
			if !row.CreatedAt.Before(cutoff) && (repair || !slices.Contains(proof.Push, row.ID)) {
				recent = append(recent, row)
			}
		}
		s.repairNotificationCache(ctx, viewer, recent)
	}
	if refreshed.Clock != nil {
		cacheCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		defer cancel()
		payload, _ := json.Marshal(refreshed)
		ttl := clockInboxProofTTL + time.Duration(viewer%30)*time.Second
		_ = replaceInboxProof.Run(cacheCtx, s.notificationCache, []string{inboxProofKey(viewer)}, proof.payload, payload, ttl.Milliseconds()).Err()
	}
	return items, nil
}

func (s *Service) readInboxProof(ctx context.Context, viewer uint64) inboxProof {
	if s.notificationCache == nil {
		return inboxProof{}
	}
	cacheCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	payload, err := s.notificationCache.Get(cacheCtx, inboxProofKey(viewer)).Result()
	var proof inboxProof
	if err != nil || json.Unmarshal([]byte(payload), &proof) != nil || proof.Clock == nil {
		return inboxProof{payload: payload}
	}
	proof.payload = payload
	if len(proof.Push)+len(proof.Pull) > notificationLimit {
		return inboxProof{payload: payload}
	}
	if len(proof.Push) > 0 {
		args := make([]any, 2, 2+len(proof.Push))
		args[0], args[1] = "ZMSCORE", notificationKey(viewer)
		for _, id := range proof.Push {
			args = append(args, strconv.FormatUint(id, 10))
		}
		// ZMSCORE returns nil per missing member (including a partial loss).
		values, err := s.notificationCache.Do(cacheCtx, args...).Slice()
		proof.missing = err != nil || len(values) != len(proof.Push) || slices.Contains(values, nil)
	}
	return proof
}

func (s *Service) inboxProofRows(tx *gorm.DB, proof inboxProof, viewer uint64, reusable bool) ([]blogView, bool) {
	if !reusable {
		return nil, false
	}
	total := len(proof.Push) + len(proof.Pull)
	items := make([]blogView, 0, total)
	if total == 0 {
		return items, true
	}
	ids := append(proof.Push, proof.Pull...)
	query := s.blogsQuery(tx, viewer).Select(s.blogColumns()+", b.notification_mode").Where("b.id IN ?", ids).
		Joins("JOIN social_follows f ON f.follow_user_id = b.user_id AND f.user_id = ?", viewer).
		Where("b.create_time >= TIMESTAMPADD(SECOND, ?, CURRENT_TIMESTAMP)", -int(notificationRetention/time.Second))
	err := query.Order("b.create_time DESC, b.id DESC").Find(&items).Error
	return items, err == nil && len(items) == total
}

// Unchanged authors can contribute only IDs that were already on the old
// page. Each changed author can contribute at most one page of candidates.
func (s *Service) mergeNotificationChanges(tx *gorm.DB, viewer uint64, cached []blogView, authors []uint64) ([]blogView, error) {
	fresh, err := s.notificationHeadForAuthors(tx, viewer, authors)
	if err != nil {
		return nil, err
	}
	items := append(cached, fresh...)
	slices.SortFunc(items, func(a, b blogView) int {
		if !a.CreatedAt.Equal(b.CreatedAt) {
			return b.CreatedAt.Compare(a.CreatedAt)
		}
		if a.ID > b.ID {
			return -1
		}
		if a.ID < b.ID {
			return 1
		}
		return 0
	})
	items = slices.CompactFunc(items, func(a, b blogView) bool { return a.ID == b.ID })
	return items[:min(notificationLimit, len(items))], nil
}

func (s *Service) inboxMetric(notifications bool, result string) {
	if s.metrics == nil {
		return
	}
	name := "feed"
	if notifications {
		name = "notifications"
	}
	s.metrics.notificationCache.WithLabelValues(name + "_" + result).Inc()
}

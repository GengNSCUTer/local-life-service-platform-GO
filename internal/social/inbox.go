package social

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"slices"
	"strconv"
	"time"

	"gorm.io/gorm"
)

const inboxFollowLimit = 2000
const inboxProofTTL = time.Minute

// Fanout writes one bounded push inbox per viewer. Feed and notifications use
// separate proofs because their ordering and retention rules differ.
type inboxProof struct {
	Version string      `json:"version,omitempty"`
	Clock   *inboxClock `json:"clock,omitempty"`
	Push    []uint64    `json:"push"`
	Pull    []uint64    `json:"pull"`
}

func (s *Service) inboxProofKey(viewer uint64, notifications bool) string {
	kind := "feed"
	if notifications {
		kind = "notifications"
	}
	key := "social:inbox-proof:" + kind + ":" + strconv.FormatUint(viewer, 10)
	if s.inboxClocks {
		key += ":clock"
	}
	return key
}

func inboxVersion(db *gorm.DB, viewer uint64) (string, error) {
	var authors []struct{ UserID, Revision uint64 }
	err := db.Raw(`SELECT f.follow_user_id AS user_id, COALESCE(a.revision, 0) AS revision
		FROM social_follows f LEFT JOIN social_author_revisions a ON a.user_id = f.follow_user_id
		WHERE f.user_id = ? ORDER BY f.follow_user_id LIMIT 2001`, viewer).Scan(&authors).Error
	if err != nil || len(authors) > inboxFollowLimit {
		return "", err
	}
	// The complete author list is itself a membership version. A different
	// follow set or any committed publication changes this fingerprint.
	digest := sha256.New()
	var entry [16]byte
	for _, author := range authors {
		binary.BigEndian.PutUint64(entry[:8], author.UserID)
		binary.BigEndian.PutUint64(entry[8:], author.Revision)
		digest.Write(entry[:])
	}
	return hex.EncodeToString(digest.Sum(nil)), nil
}

func (s *Service) inboxAuthoritative(db *gorm.DB, viewer uint64, notifications bool) ([]blogView, error) {
	if notifications {
		if s.inboxClocks {
			// Reserve most database connections for cache hits and other routes.
			select {
			case s.notificationReads <- struct{}{}:
				defer func() { <-s.notificationReads }()
			default:
				s.inboxMetric(true, "overload")
				return nil, errNotificationRebuildBusy
			}
			items, err := notificationRecentWindow(db, viewer, 1024)
			if err != nil || len(items) == notificationLimit {
				return items, err
			}
			if len(items) >= 32 {
				items, err = notificationRecentWindow(db, viewer, 4096)
				if err != nil || len(items) == notificationLimit {
					return items, err
				}
			}
		}
		return notificationHead(db, viewer)
	}
	if s.adaptiveFeedReads {
		return adaptiveFeedPage(db, viewer, 0)
	}
	items := make([]blogView, 0, pageSize+1)
	head := feedPrimaryIDs(db, viewer, 0, 0)
	err := blogsQuery(db, viewer).Select(blogViewColumns+", b.notification_mode").
		Joins("JOIN (?) AS head ON head.id = b.id", head).Order("b.id DESC").Find(&items).Error
	return items, err
}

func (s *Service) inboxPage(ctx context.Context, viewer uint64, notifications bool) ([]blogView, error) {
	var refreshed inboxProof
	var items []blogView
	cutoff := time.Now().Add(-notificationRetention)
	key := s.inboxProofKey(viewer, notifications)
	// Read Redis before opening a transaction so an unavailable cache cannot occupy
	// a MySQL connection. The transaction checks that the proof still matches.
	proof := s.readInboxProof(ctx, key, viewer, notifications)
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		authors, reusable, err := s.validateInboxProof(tx, viewer, proof, &refreshed)
		if err != nil {
			return err
		}
		cached, reused := inboxProofRows(tx, proof, viewer, notifications, reusable)
		switch {
		case reused && len(authors) == 0:
			items = cached
			s.inboxMetric(notifications, "hit")
			refreshed = inboxProof{}
			return nil
		case reused:
			items, err = mergeInboxChanges(tx, viewer, notifications, cached, authors)
			s.inboxMetric(notifications, "delta")
		default:
			s.inboxMetric(notifications, "authority")
			items, err = s.inboxAuthoritative(tx, viewer, notifications)
		}
		if err == nil && refreshed.valid() {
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
	if err == nil && refreshed.valid() {
		// Both endpoints share the fanout ZSET. Older Feed posts keep their IDs
		// in the proof and stay outside the notification retention window.
		recent := make([]blogView, 0, len(items))
		for _, row := range items {
			if !row.CreatedAt.Before(cutoff) {
				recent = append(recent, row)
			}
		}
		s.repairNotificationCache(ctx, viewer, recent)
		cacheCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		defer cancel()
		payload, _ := json.Marshal(refreshed)
		_ = s.notificationCache.Set(cacheCtx, key, payload, inboxProofTTL).Err()
	}
	return items, err
}

func (proof inboxProof) valid() bool { return proof.Version != "" || proof.Clock != nil }

func (s *Service) validateInboxProof(tx *gorm.DB, viewer uint64, proof inboxProof, refreshed *inboxProof) ([]uint64, bool, error) {
	if s.inboxClocks {
		clock, err := loadInboxClock(tx, viewer)
		if err != nil {
			return nil, false, err
		}
		refreshed.Clock = clock
		return clock.changes(tx, viewer, proof.Clock)
	}
	version, err := inboxVersion(tx, viewer)
	refreshed.Version = version
	return nil, version != "" && proof.Version == version, err
}

func (s *Service) readInboxProof(ctx context.Context, key string, viewer uint64, notifications bool) inboxProof {
	cacheCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	payload, err := s.notificationCache.Get(cacheCtx, key).Bytes()
	var proof inboxProof
	if err != nil || json.Unmarshal(payload, &proof) != nil || !proof.valid() {
		return inboxProof{}
	}
	limit := pageSize + 1
	if notifications {
		limit = notificationLimit
	}
	total := len(proof.Push) + len(proof.Pull)
	if total > limit {
		return inboxProof{}
	}
	if len(proof.Push) > 0 {
		args := make([]any, 2, 2+len(proof.Push))
		args[0], args[1] = "ZMSCORE", notificationKey(viewer)
		for _, id := range proof.Push {
			args = append(args, strconv.FormatUint(id, 10))
		}
		// ZMSCORE returns nil per missing member (including a partial loss).
		values, err := s.notificationCache.Do(cacheCtx, args...).Slice()
		if err != nil || len(values) != len(proof.Push) {
			return inboxProof{}
		}
		for _, score := range values {
			if score == nil {
				return inboxProof{}
			}
		}
	}
	return proof
}

func inboxProofRows(tx *gorm.DB, proof inboxProof, viewer uint64, notifications, reusable bool) ([]blogView, bool) {
	if !reusable {
		return nil, false
	}
	total := len(proof.Push) + len(proof.Pull)
	items := make([]blogView, 0, total)
	if total == 0 {
		return items, true
	}
	ids := append(proof.Push, proof.Pull...)
	query := blogsQuery(tx, viewer).Select(blogViewColumns+", b.notification_mode").Where("b.id IN ?", ids).
		Joins("JOIN social_follows f ON f.follow_user_id = b.user_id AND f.user_id = ?", viewer)
	if notifications {
		query = query.Where("b.create_time >= TIMESTAMPADD(SECOND, ?, CURRENT_TIMESTAMP)", -int(notificationRetention/time.Second)).Order("b.create_time DESC")
	}
	err := query.Order("b.id DESC").Find(&items).Error
	return items, err == nil && len(items) == total
}

// Unchanged authors can contribute only IDs that were already on the old
// page. Each changed author can contribute at most one page of candidates.
func mergeInboxChanges(tx *gorm.DB, viewer uint64, notifications bool, cached []blogView, authors []uint64) ([]blogView, error) {
	limit := pageSize + 1
	var fresh []blogView
	if notifications {
		limit = notificationLimit
		var err error
		fresh, err = notificationHeadForAuthors(tx, viewer, authors)
		if err != nil {
			return nil, err
		}
	} else {
		ids, err := authorFeedIDs(tx, authors, 0)
		if err != nil {
			return nil, err
		}
		if err := blogsQuery(tx, viewer).Select(blogViewColumns+", b.notification_mode").Where("b.id IN ?", ids).Find(&fresh).Error; err != nil {
			return nil, err
		}
	}
	items := append(cached, fresh...)
	slices.SortFunc(items, func(a, b blogView) int {
		if notifications && !a.CreatedAt.Equal(b.CreatedAt) {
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
	return items[:min(limit, len(items))], nil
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

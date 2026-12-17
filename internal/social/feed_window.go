package social

import (
	"context"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"errors"
	"hash/crc32"
	"strconv"
	"time"

	"gorm.io/gorm"
)

const feedWindowSize = 51

type feedWindow struct {
	Clock *inboxClock `json:"clock"`
	IDs   []uint64    `json:"ids"`
	CRC   uint32      `json:"crc32"`
}

func feedWindowKey(viewer uint64) string {
	return "social:feed:window:v1:" + strconv.FormatUint(viewer, 10)
}

func (w feedWindow) encode(viewer uint64) string {
	if w.Clock == nil || len(w.IDs) > feedWindowSize {
		return ""
	}
	if w.IDs == nil {
		w.IDs = []uint64{}
	}
	data := make([]byte, 0, 8*(2+publicationShards+len(w.IDs)))
	data = binary.BigEndian.AppendUint64(data, viewer)
	data = binary.BigEndian.AppendUint64(data, w.Clock.Follow)
	for _, revision := range w.Clock.Revision {
		data = binary.BigEndian.AppendUint64(data, revision)
	}
	for i, id := range w.IDs {
		if id == 0 || (i > 0 && id >= w.IDs[i-1]) {
			return ""
		}
		data = binary.BigEndian.AppendUint64(data, id)
	}
	w.CRC = crc32.ChecksumIEEE(data)
	payload, _ := json.Marshal(w)
	return string(payload)
}

func decodeFeedWindow(viewer uint64, raw string) feedWindow {
	var w feedWindow
	// Compare canonical JSON too. Unmarshal silently pads or truncates fixed arrays.
	if len(raw) == 0 || len(raw) > 4096 || json.Unmarshal([]byte(raw), &w) != nil || w.encode(viewer) != raw {
		return feedWindow{}
	}
	return w
}

func feedWindowPage(ids []uint64, before uint64) ([]uint64, bool) {
	full := len(ids) == feedWindowSize
	for before != 0 && len(ids) > 0 && ids[0] >= before {
		ids = ids[1:]
	}
	return ids[:min(len(ids), pageSize+1)], !full || len(ids) >= pageSize+1
}

func (s *Service) windowFeed(ctx context.Context, viewer, before uint64) ([]blogView, error) {
	key := feedWindowKey(viewer)
	var raw string
	if s.notificationCache != nil {
		cacheCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		raw, _ = s.notificationCache.Get(cacheCtx, key).Result()
		cancel()
	}
	window := decodeFeedWindow(viewer, raw)
	var items []blogView
	var write bool
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		started := time.Now()
		clock, err := loadInboxClock(tx, viewer)
		if err != nil {
			s.observeInboxSQL("version", started)
			return err
		}
		changes, reusable, err := clock.feedChanges(tx, viewer, window.Clock)
		s.observeInboxSQL("version", started)
		if err != nil {
			return err
		}

		result := "hit"
		switch {
		case !reusable && before != 0:
			// A cold cursor cannot populate the head window.
		case !reusable:
			result = "authority"
			started = time.Now()
			window.IDs, err = s.adaptiveFeedIDs(tx, viewer, 0, feedWindowSize)
			s.observeInboxSQL("rebuild", started)
			if err != nil {
				return err
			}
		case len(changes) > 0:
			result = "delta"
			fresh, err := s.feedDeltaIDs(ctx, tx, viewer, window.Clock, changes)
			if err != nil {
				return err
			}
			window.IDs = mergeFeedIDs(feedWindowSize, window.IDs, fresh)
		}
		ids, covered := feedWindowPage(window.IDs, before)
		if before != 0 && (!reusable || !covered) {
			result = "cursor_fallback"
			started = time.Now()
			ids, err = s.adaptiveFeedIDs(tx, viewer, before, pageSize+1)
			s.observeInboxSQL("rebuild", started)
			if err != nil {
				return err
			}
		}
		started = time.Now()
		items, err = s.windowRows(tx, viewer, ids)
		if len(ids) > 0 {
			s.observeInboxSQL("details", started)
		}
		if err != nil || len(items) != len(ids) {
			s.inboxMetric(false, "authority")
			started = time.Now()
			items, err = s.adaptiveFeedPage(tx, viewer, before)
			s.observeInboxSQL("rebuild", started)
			return err
		}
		s.inboxMetric(false, result)
		write = (reusable || before == 0) && (window.Clock == nil || *clock != *window.Clock)
		window.Clock = clock
		return nil
	}, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, err
	}
	if write && s.notificationCache != nil {
		if payload := window.encode(viewer); payload != "" {
			cacheCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
			defer cancel()
			ttl := clockInboxProofTTL + time.Duration(viewer%30)*time.Second
			_ = replaceInboxProof.Run(cacheCtx, s.notificationCache, []string{key}, raw, payload, ttl.Milliseconds()).Err()
		}
	}
	return items, nil
}

func (s *Service) windowRows(tx *gorm.DB, viewer uint64, ids []uint64) ([]blogView, error) {
	items, ok := s.inboxProofRows(tx, inboxProof{Push: ids}, viewer, false, true)
	if !ok {
		return nil, errors.New("feed window details unavailable")
	}
	return items, nil
}

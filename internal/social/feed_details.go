package social

import (
	"context"
	"encoding/json"
	"slices"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/common/profileevent"
	"gorm.io/gorm"
)

// Only immutable fields share a wire format with public detail entries.
type feedBody struct {
	ID      uint64 `json:"id"`
	UserID  uint64 `json:"userId"`
	Title   string `json:"title"`
	Images  string `json:"images"`
	Content string `json:"content"`
}

func bodyOf(b blogView) feedBody {
	return feedBody{b.ID, b.UserID, b.Title, b.Images, b.Content}
}

func (s *Service) feedBodies(ctx context.Context, ids []uint64) map[uint64]feedBody {
	if !s.detailCache {
		return nil
	}
	hits := make(map[uint64]feedBody, len(ids))
	var keys []string
	var pending []uint64
	for _, id := range ids {
		if s.detailL1 != nil {
			slot := &s.detailL1[id%uint64(len(s.detailL1))]
			slot.mu.Lock()
			if slot.item.ID == id && time.Now().Before(slot.expires) {
				hits[id] = bodyOf(slot.item)
			}
			slot.mu.Unlock()
			if _, ok := hits[id]; ok {
				continue
			}
		}
		key, _ := detailCacheKeys(id)
		keys = append(keys, key, key+":feed")
		pending = append(pending, id)
	}
	if len(keys) == 0 || s.cache == nil {
		return hits
	}
	op, cancel := context.WithTimeout(ctx, 75*time.Millisecond)
	defer cancel()
	values, err := s.cache.MGet(op, keys...).Result()
	if err != nil {
		return hits
	}
	for i, id := range pending {
		// A negative or invalid public entry forces SQL even if a feed copy exists.
		value := values[2*i]
		if value == nil {
			value = values[2*i+1]
		}
		var body feedBody
		if raw, ok := value.(string); ok && json.Unmarshal([]byte(raw), &body) == nil && body.ID == id && body.UserID != 0 && body.Title != "" && body.Content != "" {
			hits[id] = body
		}
	}
	return hits
}

func (s *Service) windowRows(tx *gorm.DB, viewer uint64, ids []uint64) ([]blogView, error) {
	items := make([]blogView, 0, len(ids))
	if len(ids) == 0 {
		return items, nil
	}
	hits := s.feedBodies(tx.Statement.Context, ids)
	cols := "b.id, b.shop_id, b.user_id, COALESCE(b.liked,0) AS liked, COALESCE(b.comments,0) AS comments, b.create_time, b.notification_mode, (l.user_id IS NOT NULL) AS is_like"
	var args []any
	if len(hits) == 0 {
		cols += ", b.title, b.images, b.content"
	} else {
		pairs := make([][]any, 0, len(hits))
		for id, body := range hits {
			pairs = append(pairs, []any{id, body.UserID})
		}
		for _, field := range []string{"title", "images", "content"} {
			cols += ", CASE WHEN (b.id,b.user_id) IN ? THEN '' ELSE b." + field + " END AS " + field
			args = append(args, pairs)
		}
	}
	q := tx.Table("tb_blog AS b").
		Joins("JOIN social_follows f ON f.follow_user_id = b.user_id AND f.user_id = ?", viewer).
		Joins("LEFT JOIN social_blog_likes l ON l.blog_id = b.id AND l.user_id = ?", viewer)
	projected := s.profiles != nil && s.profileProjection
	if s.joinsAuthorProfiles() {
		q = q.Joins("LEFT JOIN tb_user u ON u.id = b.user_id")
		cols += ", u.nick_name AS name, u.icon AS icon"
	} else if projected {
		q = q.Joins("LEFT JOIN " + projectionTable + " p ON p.id = b.user_id")
		cols += ", p.nick_name AS name, p.icon AS icon, p.profile_deleted, (p.id IS NOT NULL) AS has_profile"
	}
	type View = blogView
	var rows []struct {
		View
		HasProfile, ProfileDeleted bool
	}
	started := time.Now()
	err := q.Select(cols, args...).Where("b.id IN ?", ids).Order("b.id DESC").Find(&rows).Error
	s.observeInboxSQL("details", started)
	if err != nil {
		return nil, err
	}
	for _, row := range rows {
		b := row.View
		b.windowRow = true
		b.missingProfile = s.profiles != nil && !row.HasProfile
		if row.ProfileDeleted {
			b.Name, b.Icon = profileevent.DeletedName, ""
		}
		if body, ok := hits[b.ID]; ok && body.UserID == b.UserID {
			b.Title, b.Images, b.Content = body.Title, body.Images, body.Content
		} else {
			b.fillBody = s.detailCache
		}
		items = append(items, b)
	}
	return items, nil
}

// feedRows returns one complete window or replaces it with a legacy page.
func (s *Service) finishFeed(ctx context.Context, items []blogView) error {
	if len(items) == 0 || !items[0].windowRow {
		return s.hydrate(ctx, items)
	}
	var ids []uint64
	for _, b := range items {
		if b.missingProfile && b.UserID != 0 && !slices.Contains(ids, b.UserID) {
			ids = append(ids, b.UserID)
		}
	}
	if len(ids) > 0 {
		if s.profileProjection && s.metrics != nil {
			s.metrics.profileMisses.Add(float64(len(ids)))
		}
		op, cancel := context.WithTimeout(ctx, 600*time.Millisecond)
		profiles, err := s.batchRemoteProfiles(op, ids)
		cancel()
		if err != nil {
			return err
		}
		for i, b := range items {
			if b.missingProfile {
				p := profiles[b.UserID]
				items[i].Name, items[i].Icon = p.NickName, p.Icon
			}
		}
	}
	if s.detailCache && s.cache != nil {
		pipe := s.cache.Pipeline()
		for _, b := range items {
			if b.fillBody {
				key, _ := detailCacheKeys(b.ID)
				payload, _ := json.Marshal(bodyOf(b))
				pipe.Set(ctx, key+":feed", payload, 10*time.Second)
			}
		}
		if pipe.Len() > 0 {
			op, cancel := context.WithTimeout(ctx, 75*time.Millisecond)
			defer cancel()
			_, _ = pipe.Exec(op)
		}
	}
	return nil
}

package social

import (
	"context"
	"strconv"
	"time"
)

// Profile filtering precedes truncation, including when a whole batch was deleted.
func (s *Service) RecentLikes(ctx context.Context, blog uint64) ([]profile, error) {
	const batch = 64
	type candidate struct {
		UserID    uint64
		CreatedAt time.Time
	}
	out := make([]profile, 0, 5)
	var cursor *candidate
	for len(out) < 5 {
		var candidates []candidate
		query := s.db.WithContext(ctx).Table("social_blog_likes").Select("user_id, created_at").Where("blog_id = ?", blog)
		if cursor != nil {
			query = query.Where("created_at < ? OR (created_at = ? AND user_id < ?)", cursor.CreatedAt, cursor.CreatedAt, cursor.UserID)
		}
		if err := query.Order("created_at DESC, user_id DESC").Limit(batch).Find(&candidates).Error; err != nil {
			return nil, err
		}
		if len(candidates) == 0 {
			break
		}
		ids := make([]uint64, len(candidates))
		for i, row := range candidates {
			ids[i] = row.UserID
		}
		rows, err := s.batchProfiles(ctx, ids)
		if err != nil {
			return nil, err
		}
		for _, id := range ids {
			if row, exists := rows[id]; exists {
				out = append(out, row)
			}
			if len(out) == 5 {
				return out, nil
			}
		}
		if len(candidates) < batch {
			break
		}
		cursor = &candidates[len(candidates)-1]
	}
	return out, nil
}

type commonPage struct {
	List        []profile `json:"list"`
	NextAfterID uint64    `json:"nextAfterId,omitempty"`
}

func (s *Service) Common(ctx context.Context, viewer, other, after uint64, limit int) (any, error) {
	maxRows := limit
	if maxRows == 0 {
		maxRows = maxCachedFollows
	}
	items := make([]profile, 0, min(maxRows+1, 128))
	for len(items) <= maxRows {
		const batch = 128
		var ids []uint64
		err := s.db.WithContext(ctx).Table("social_follows AS a").
			Joins("STRAIGHT_JOIN social_follows b ON b.user_id = ? AND b.follow_user_id = a.follow_user_id", other).
			Where("a.user_id = ? AND a.follow_user_id > ?", viewer, after).
			Order("a.follow_user_id").Limit(batch).Pluck("a.follow_user_id", &ids).Error
		if err != nil {
			return nil, err
		}
		if len(ids) == 0 {
			break
		}
		rows, err := s.batchProfiles(ctx, ids)
		if err != nil {
			return nil, err
		}
		for _, id := range ids {
			if row, exists := rows[id]; exists {
				items = append(items, row)
			}
			if len(items) > maxRows {
				break
			}
		}
		if len(ids) < batch {
			break
		}
		after = ids[len(ids)-1]
	}
	if limit == 0 {
		if len(items) > maxRows {
			return nil, errCommonFollowsPageRequired
		}
		return items, nil
	}
	if len(items) > limit {
		return commonPage{items[:limit], items[limit-1].ID}, nil
	}
	return commonPage{List: items}, nil
}

func (s *Service) Feed(ctx context.Context, viewer, before uint64) (feedPage, error) {
	items, err := s.windowFeed(ctx, viewer, before)
	if err == nil {
		err = s.finishFeed(ctx, items)
	}
	return makeFeedPage(items), err
}

// Notifications serves legacy clients a read-only slice of the followed Feed.
// It neither updates the Feed cursor nor reads or acknowledges messages.
func (s *Service) Notifications(ctx context.Context, viewer uint64) ([]blogView, error) {
	if viewer == 0 {
		return nil, errMessageLogin
	}
	// Imported posts can have IDs that do not follow publication order.
	items := make([]blogView, 0, 100)
	err := s.blogsQuery(s.db.WithContext(ctx), viewer).
		Joins("JOIN social_follows f ON f.follow_user_id = b.user_id AND f.user_id = ?", viewer).
		Where("b.create_time >= CURRENT_TIMESTAMP - INTERVAL 30 DAY").
		Order("b.create_time DESC, b.id DESC").Limit(100).Find(&items).Error
	if err == nil {
		err = s.hydrate(ctx, items)
	}
	return items, err
}

func (s *Service) IsFollowing(ctx context.Context, viewer, id uint64) (bool, error) {
	var count int64
	err := s.db.WithContext(ctx).Table("social_follows").Where("user_id = ? AND follow_user_id = ?", viewer, id).Count(&count).Error
	return count > 0, err
}

func (s *Service) ListBlogs(ctx context.Context, viewer, author uint64, page int) ([]blogView, error) {
	items := make([]blogView, 0)
	err := s.blogs(ctx, viewer).Where("b.user_id = ?", author).Order("b.id DESC").Offset((page - 1) * pageSize).Limit(pageSize).Find(&items).Error
	if err == nil {
		err = s.hydrate(ctx, items)
	}
	return items, err
}

func validPage(current string) (int, bool) {
	n, err := strconv.Atoi(current)
	return n, err == nil && n >= 1 && n <= 10000
}

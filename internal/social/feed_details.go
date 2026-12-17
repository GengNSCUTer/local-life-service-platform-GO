package social

import (
	"context"
	"slices"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/common/profileevent"
	"gorm.io/gorm"
)

func (s *Service) windowRows(tx *gorm.DB, viewer uint64, ids []uint64) ([]blogView, error) {
	items := make([]blogView, 0, len(ids))
	if len(ids) == 0 {
		return items, nil
	}
	cols := s.blogColumns() + ", b.notification_mode"
	q := s.blogsQuery(tx, viewer).
		Joins("JOIN social_follows f ON f.follow_user_id = b.user_id AND f.user_id = ?", viewer)
	if s.profiles != nil && s.profileProjection {
		q = q.Joins("LEFT JOIN " + projectionTable + " p ON p.id = b.user_id")
		cols += ", p.nick_name AS name, p.icon AS icon, p.profile_deleted, (p.id IS NOT NULL) AS has_profile"
	}
	type View = blogView
	var rows []struct {
		View
		HasProfile, ProfileDeleted bool
	}
	started := time.Now()
	err := q.Select(cols).Where("b.id IN ?", ids).Order("b.id DESC").Find(&rows).Error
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
		items = append(items, b)
	}
	return items, nil
}

// windowFeed marks every windowRows result, including pages built from SQL IDs.
// If the row count differs, adaptiveFeedPage replaces the entire page with
// unmarked SQL rows that need normal profile hydration.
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
	return nil
}

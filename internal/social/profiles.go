package social

import (
	"context"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/profileevent"
)

type ProfileSource interface {
	Exists(context.Context, uint64) (bool, error)
	Batch(context.Context, []uint64) (map[uint64]auth.Profile, error)
}

func (s *Service) ConfigureAccounts(profiles ProfileSource, shopExists func(context.Context, uint64) (bool, error)) {
	s.profiles, s.shopExists = profiles, shopExists
}

func (s *Service) hydrate(ctx context.Context, items []blogView) error {
	if s.profiles == nil || len(items) == 0 {
		return nil
	}
	ids := make([]uint64, 0, len(items))
	seen := make(map[uint64]bool, len(items))
	for _, row := range items {
		if row.UserID != 0 && !seen[row.UserID] {
			ids = append(ids, row.UserID)
			seen[row.UserID] = true
		}
	}
	if len(ids) == 0 {
		return nil
	}
	operation, cancel := context.WithTimeout(ctx, 600*time.Millisecond)
	defer cancel()
	profiles, err := s.batchProfiles(operation, ids)
	if err != nil {
		return err
	}
	for i := range items {
		profile := profiles[items[i].UserID]
		items[i].Name, items[i].Icon = profile.NickName, profile.Icon
	}
	return nil
}

func (s *Service) detailAuthor(ctx context.Context, item blogView, err error) (blogView, error) {
	if err != nil || s.profiles == nil {
		return item, err
	}
	rows := []blogView{item}
	err = s.hydrate(ctx, rows)
	return rows[0], err
}

func (s *Service) EnableProfileProjection() { s.profileProjection = true }

func (s *Service) batchProfiles(ctx context.Context, ids []uint64) (map[uint64]auth.Profile, error) {
	if !s.profileProjection || len(ids) == 0 {
		return s.batchRemoteProfiles(ctx, ids)
	}
	var rows []storedProfile
	if err := s.db.WithContext(ctx).Table(projectionTable).Select("id, nick_name, icon, profile_deleted").Where("id IN ?", ids).Find(&rows).Error; err != nil {
		return nil, err
	}
	profiles := make(map[uint64]auth.Profile, len(ids))
	for _, row := range rows {
		if row.ProfileDeleted {
			row.Profile.NickName, row.Profile.Icon = profileevent.DeletedName, ""
		}
		profiles[row.ID] = row.Profile
	}
	missing := make([]uint64, 0, len(ids)-len(rows))
	for _, id := range ids {
		if _, ok := profiles[id]; !ok {
			missing = append(missing, id)
		}
	}
	if len(missing) == 0 {
		return profiles, nil
	}
	if s.metrics != nil {
		s.metrics.profileMisses.Add(float64(len(missing)))
	}
	remote, err := s.batchRemoteProfiles(ctx, missing)
	if err != nil {
		return nil, err
	}
	for id, profile := range remote {
		profiles[id] = profile
	}
	return profiles, nil
}

func (s *Service) batchRemoteProfiles(ctx context.Context, ids []uint64) (map[uint64]auth.Profile, error) {
	if s.metrics != nil {
		s.metrics.profileCalls.WithLabelValues("batch").Inc()
	}
	return s.profiles.Batch(ctx, ids)
}

func (s *Service) userExists(ctx context.Context, id uint64) (bool, error) {
	if s.metrics != nil {
		s.metrics.profileCalls.WithLabelValues("exists").Inc()
	}
	return s.profiles.Exists(ctx, id)
}

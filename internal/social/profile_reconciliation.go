package social

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/GengNSCUTer/local-life-service-platform-GO/common/profileevent"
	"gorm.io/gorm"
)

type ProfileReconciliation struct {
	Checked         int      `json:"checked"`
	Missing         int      `json:"missing"`
	Behind          int      `json:"behind"`
	Conflict        int      `json:"conflict"`
	Ahead           int      `json:"ahead"`
	SocialOnly      int      `json:"socialOnly"`
	Repaired        int      `json:"repaired"`
	ConflictSamples []uint64 `json:"conflictSamples,omitempty"`
}

func ReconcileProfiles(ctx context.Context, db *gorm.DB, input io.Reader, repair bool) (ProfileReconciliation, error) {
	var result ProfileReconciliation
	var after uint64
	var batch []profileevent.Profile
	reconcile := func() error {
		if len(batch) == 0 {
			return nil
		}
		ids := make([]uint64, len(batch))
		for i, authority := range batch {
			ids[i] = authority.ID
		}
		var projected []storedProfile
		if err := db.WithContext(ctx).Table(projectionTable).Where("id IN ?", ids).Find(&projected).Error; err != nil {
			return err
		}
		upperID := ids[len(ids)-1]
		var unmatched int64
		if err := db.WithContext(ctx).Table(projectionTable).Where("id>? AND id<=? AND id NOT IN ?", after, upperID, ids).Count(&unmatched).Error; err != nil {
			return err
		}
		byID := make(map[uint64]storedProfile, len(projected))
		for _, row := range projected {
			byID[row.ID] = row
		}
		var updates []profileevent.Profile
		for _, authority := range batch {
			local, ok := byID[authority.ID]
			switch {
			case !ok:
				result.Missing++
				updates = append(updates, authority)
			case local.ProfileVersion < authority.Version:
				result.Behind++
				updates = append(updates, authority)
			case local.ProfileVersion > authority.Version:
				result.Ahead++
			case !local.matches(authority):
				result.Conflict++
				if len(result.ConflictSamples) < 100 {
					result.ConflictSamples = append(result.ConflictSamples, authority.ID)
				}
			}
		}
		result.SocialOnly += int(unmatched)
		if repair && len(updates) > 0 {
			var repaired int
			if err := db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
				for _, profile := range updates {
					applied := applyProfile(ctx, tx, profile)
					if applied.Error != nil {
						return applied.Error
					}
					if applied.RowsAffected > 0 {
						repaired++
					}
				}
				return nil
			}); err != nil {
				return err
			}
			result.Repaired += repaired
		}
		after = upperID
		batch = batch[:0]
		return nil
	}
	var last uint64
	_, err := readProfiles(input, func(profile profileevent.Profile) error {
		if profile.ID <= last {
			return errors.New("snapshot IDs must increase strictly")
		}
		last = profile.ID
		result.Checked++
		batch = append(batch, profile)
		if len(batch) == 200 {
			return reconcile()
		}
		return nil
	})
	if err != nil {
		return result, err
	}
	if err := reconcile(); err != nil {
		return result, err
	}
	var remaining int64
	if err := db.WithContext(ctx).Table(projectionTable).Where("id>?", after).Count(&remaining).Error; err != nil {
		return result, fmt.Errorf("count unmatched projection rows: %w", err)
	}
	result.SocialOnly += int(remaining)
	return result, nil
}

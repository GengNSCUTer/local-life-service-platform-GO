package user

import (
	"context"
	"database/sql"
	"errors"
	"unicode/utf8"

	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/profileevent"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

var (
	ErrProfileUpdatesDisabled = errors.New("profile updates are disabled")
	ErrProfileDeleted         = errors.New("public profile was deleted")
	ErrProfileFields          = errors.New("invalid public profile fields")
)

func (s *Service) EnableProfileMutations() { s.profileMutations = true }

func (s *Service) OwnPublicProfile(ctx context.Context, id uint64) (profileevent.Profile, error) {
	if s.accounts.profileOutbox {
		return s.ProfileSnapshot(ctx, id)
	}
	profile, err := s.accounts.lookup(ctx, "id=?", id)
	return profileevent.Profile{Profile: profile}, err
}

func (s *Service) ProfileSnapshot(ctx context.Context, id uint64) (profileevent.Profile, error) {
	return loadProfileSnapshot(s.accounts.db.WithContext(ctx), id)
}

func loadProfileSnapshot(db *gorm.DB, id uint64) (profileevent.Profile, error) {
	var row struct {
		ID             uint64
		NickName, Icon string
		ProfileVersion uint64
		ProfileDeleted bool
	}
	err := db.Table(userTable).Select("id, COALESCE(nick_name,'') nick_name, COALESCE(icon,'') icon, profile_version, profile_deleted").Take(&row, "id=?", id).Error
	return profileevent.Profile{Profile: auth.Profile{ID: row.ID, NickName: row.NickName, Icon: row.Icon}, Version: row.ProfileVersion, Deleted: row.ProfileDeleted}, err
}

func (s *Service) ChangeProfile(ctx context.Context, id uint64, nickName, icon *string, deleted bool) (profileevent.Profile, error) {
	var profile profileevent.Profile
	if !s.profileMutations || !s.accounts.profileOutbox {
		return profile, ErrProfileUpdatesDisabled
	}
	if !deleted && (nickName == nil && icon == nil || !validProfileField(nickName, 32) || !validProfileField(icon, 255)) {
		return profile, ErrProfileFields
	}
	err := s.accounts.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		current, err := loadProfileSnapshot(tx.Clauses(clause.Locking{Strength: "UPDATE"}), id)
		if err != nil {
			return err
		}
		profile = current
		if current.Deleted {
			if deleted {
				return nil
			}
			return ErrProfileDeleted
		}
		kind := profileevent.Upsert
		if deleted {
			profile.Deleted = true
			profile.NickName, profile.Icon = "", ""
			kind = profileevent.Delete
		} else {
			if nickName != nil {
				profile.NickName = *nickName
			}
			if icon != nil {
				profile.Icon = *icon
			}
			if current.Profile == profile.Profile {
				return nil
			}
		}
		profile.Version++
		if err := profile.Validate(); err != nil {
			return err
		}
		if err := tx.Table(userTable).Where("id=?", id).Updates(map[string]any{
			"nick_name": profile.NickName, "icon": profile.Icon, "profile_version": profile.Version, "profile_deleted": profile.Deleted,
		}).Error; err != nil {
			return err
		}
		return enqueueProfile(ctx, tx, profile, kind)
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	return profile, err
}

func validProfileField(value *string, limit int) bool {
	return value == nil || utf8.ValidString(*value) && utf8.RuneCountInString(*value) <= limit
}

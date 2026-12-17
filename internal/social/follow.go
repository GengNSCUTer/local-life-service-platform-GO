package social

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
	"gorm.io/gorm"
)

func (s *Service) changeFollow(ctx context.Context, viewer, target uint64, follow bool) error {
	if viewer == target {
		return errInvalidFollow
	}
	if follow && s.profiles != nil {
		exists, err := s.userExists(ctx, target)
		if err != nil {
			return err
		}
		if !exists {
			return errInvalidFollow
		}
	}
	return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// Serialize changes for this viewer before inspecting the relationship.
		if err := tx.Exec(`INSERT INTO social_follow_versions (user_id, revision) VALUES (?, 0)
			ON DUPLICATE KEY UPDATE revision = revision`, viewer).Error; err != nil {
			return err
		}
		var exists bool
		if err := tx.Raw(`SELECT EXISTS (SELECT 1 FROM social_follows WHERE user_id=? AND follow_user_id=?)`, viewer, target).Row().Scan(&exists); err != nil {
			return err
		}
		if exists == follow {
			return nil
		}
		if err := tx.Exec("UPDATE social_follow_versions SET revision=revision+1 WHERE user_id=?", viewer).Error; err != nil {
			return err
		}
		if !follow {
			if err := tx.Exec("DELETE FROM social_follows WHERE user_id = ? AND follow_user_id = ?", viewer, target).Error; err != nil {
				return err
			}
			return removeSpecialFollow(tx, viewer, target)
		}
		if s.profiles == nil {
			var account profile
			if err := tx.Table("tb_user").Select("id").Take(&account, "id = ?", target).Error; err != nil {
				if errors.Is(err, gorm.ErrRecordNotFound) {
					return errInvalidFollow
				}
				return err
			}
		}
		if err := tx.Exec("INSERT INTO social_follows (user_id, follow_user_id) VALUES (?, ?)", viewer, target).Error; err != nil {
			return err
		}
		return queueMessage(tx, viewer, target, target, "follow")
	})
}

func removeSpecialFollow(tx *gorm.DB, viewer, author uint64) error {
	return tx.Exec("DELETE FROM social_special_follows WHERE user_id=? AND follow_user_id=?", viewer, author).Error
}

func (s *Service) SetSpecialFollow(ctx context.Context, viewer, author uint64, enabled bool) error {
	if viewer == 0 {
		return errMessageLogin
	}
	if author == 0 || viewer == author {
		return RequestError{http.StatusBadRequest, "invalid special follow target"}
	}
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// Lock in the same order as unfollow: ordinary relationship, then subscription.
		var id uint64
		err := tx.Raw("SELECT user_id FROM social_follows WHERE user_id=? AND follow_user_id=? FOR UPDATE", viewer, author).Row().Scan(&id)
		if errors.Is(err, sql.ErrNoRows) {
			if enabled {
				return RequestError{http.StatusBadRequest, "follow the author before enabling reminders"}
			}
			return nil
		}
		if err != nil {
			return err
		}
		if !enabled {
			return removeSpecialFollow(tx, viewer, author)
		}
		// Take the first snapshot only after earlier publications on this shard
		// commit. Repeated enables must preserve the original cutoff.
		var revision, since uint64
		if err := tx.Raw("SELECT revision FROM social_publication_clocks WHERE shard=? FOR SHARE", author%publicationShards).Row().Scan(&revision); err != nil {
			return err
		}
		if err := tx.Raw("SELECT COALESCE(MAX(id),0) FROM tb_blog").Row().Scan(&since); err != nil {
			return err
		}
		return tx.Exec(`INSERT INTO social_special_follows (user_id,follow_user_id,since_blog_id)
			VALUES (?,?,?) ON DUPLICATE KEY UPDATE since_blog_id=since_blog_id`, viewer, author, since).Error
	})
	var issue RequestError
	if err != nil && !errors.As(err, &issue) {
		return errMessageStore
	}
	return err
}

var commonSets = redis.NewScript(`
if redis.call('SISMEMBER', KEYS[1], '0') == 0 or redis.call('SISMEMBER', KEYS[2], '0') == 0 then
    return nil
end
return redis.call('SINTER', KEYS[1], KEYS[2])
`)

const maxCachedFollows = 2000

var errCommonFollowsPageRequired = errors.New("common follows exceed 2000 entries; use limit and afterId")

func followSetKey(id, revision uint64) string {
	return fmt.Sprintf("social:{follows}:v1:%d:%d", id, revision)
}

func (s *Service) storeFollowSet(ctx context.Context, db *gorm.DB, id uint64, key string) (bool, error) {
	var ids []uint64
	if err := db.Table("social_follows").Where("user_id = ?", id).Limit(maxCachedFollows+1).Pluck("follow_user_id", &ids).Error; err != nil {
		return false, err
	}
	if len(ids) > maxCachedFollows {
		return false, nil
	}
	members := make([]any, 1, 1+len(ids))
	members[0] = "0"
	for _, member := range ids {
		members = append(members, strconv.FormatUint(member, 10))
	}
	_, err := s.cache.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
		pipe.Del(ctx, key)
		pipe.SAdd(ctx, key, members...)
		pipe.Expire(ctx, key, 5*time.Minute)
		return nil
	})
	return err == nil, err
}

func commonProfileQuery(db *gorm.DB) *gorm.DB {
	return db.Table("tb_user AS u").Select("u.id, COALESCE(u.nick_name, '') AS nick_name, COALESCE(u.icon, '') AS icon")
}

func commonFollowPageQuery(db *gorm.DB, viewer, other, after uint64, limit int) *gorm.DB {
	return db.Table("social_follows AS a").
		Select("u.id, COALESCE(u.nick_name, '') AS nick_name, COALESCE(u.icon, '') AS icon").
		Joins("STRAIGHT_JOIN social_follows b ON b.user_id = ? AND b.follow_user_id = a.follow_user_id", other).
		Joins("STRAIGHT_JOIN tb_user u ON u.id = a.follow_user_id").
		Where("a.user_id = ? AND a.follow_user_id > ?", viewer, after).
		Order("a.follow_user_id").Limit(limit + 1)
}

func (s *Service) commonFollows(ctx context.Context, viewer, other uint64) ([]profile, error) {
	items := make([]profile, 0)
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var versions []struct{ UserID, Revision uint64 }
		if err := tx.Table("social_follow_versions").Where("user_id IN ?", []uint64{viewer, other}).Find(&versions).Error; err != nil {
			return err
		}
		byID := make(map[uint64]uint64, len(versions))
		for _, v := range versions {
			byID[v.UserID] = v.Revision
		}
		keys := []string{followSetKey(viewer, byID[viewer]), followSetKey(other, byID[other])}
		cacheCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
		defer cancel()
		members, err := commonSets.Run(cacheCtx, s.cache, keys).StringSlice()
		if errors.Is(err, redis.Nil) {
			for i, id := range []uint64{viewer, other} {
				ready, err := s.cache.SIsMember(cacheCtx, keys[i], "0").Result()
				if err == nil && !ready {
					ready, err = s.storeFollowSet(cacheCtx, tx, id, keys[i])
				}
				if err != nil || !ready {
					return commonFollowPageQuery(tx, viewer, other, 0, maxCachedFollows).Find(&items).Error
				}
			}
			members, err = commonSets.Run(cacheCtx, s.cache, keys).StringSlice()
		}
		if err != nil {
			return commonFollowPageQuery(tx, viewer, other, 0, maxCachedFollows).Find(&items).Error
		}
		ids := make([]uint64, 0, len(members))
		for _, member := range members {
			if id, err := strconv.ParseUint(member, 10, 64); err == nil && id != 0 {
				ids = append(ids, id)
			}
		}
		if len(ids) == 0 {
			return nil
		}
		return commonProfileQuery(tx).Where("u.id IN ?", ids).Order("u.id").Find(&items).Error
	}, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err == nil && len(items) > maxCachedFollows {
		return nil, errCommonFollowsPageRequired
	}
	return items, err
}

func (s *Service) commonFollowsPage(ctx context.Context, viewer, other, after uint64, limit int) ([]profile, error) {
	items := make([]profile, 0, limit+1)
	err := commonFollowPageQuery(s.db.WithContext(ctx), viewer, other, after, limit).Find(&items).Error
	return items, err
}

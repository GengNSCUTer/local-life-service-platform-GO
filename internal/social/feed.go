package social

import (
	"context"
	"database/sql"
	"slices"
	"strings"

	"gorm.io/gorm"
)

const feedProbeSpan = 4096
const feedAuthorBatch = 64
const feedAuthorFallbackLimit = 2000

func feedPrimaryIDs(db *gorm.DB, viewer, before, floor uint64) *gorm.DB {
	query := db.Table("tb_blog AS candidate FORCE INDEX (PRIMARY)").Select("STRAIGHT_JOIN candidate.id").
		Joins("JOIN social_follows candidate_follow ON candidate_follow.follow_user_id = candidate.user_id AND candidate_follow.user_id = ?", viewer).
		Where("EXISTS (SELECT 1 FROM social_follows available WHERE available.user_id = ?)", viewer).
		Order("candidate.id DESC").Limit(pageSize + 1)
	if before != 0 {
		query = query.Where("candidate.id < ?", before)
	}
	if floor != 0 {
		query = query.Where("candidate.id >= ?", floor)
	}
	return query
}

func mergeFeedIDs(limit int, groups ...[]uint64) []uint64 {
	if limit <= 0 {
		return nil
	}
	ids := slices.Concat(groups...)
	slices.Sort(ids)
	ids = slices.Compact(ids)
	slices.Reverse(ids)
	return ids[:min(limit, len(ids))]
}

// Constant author predicates let MySQL start each range directly at the cursor.
// Any author can contribute at most one full page to a global page.
func authorFeedIDs(tx *gorm.DB, authors []uint64, before uint64) ([]uint64, error) {
	ids := make([]uint64, 0, pageSize+1)
	for chunk := range slices.Chunk(authors, feedAuthorBatch) {
		var query strings.Builder
		query.WriteString("SELECT id FROM (")
		args := make([]any, 0, len(chunk)*2)
		for i, author := range chunk {
			if i != 0 {
				query.WriteString(" UNION ALL ")
			}
			query.WriteString("(SELECT id FROM tb_blog FORCE INDEX (idx_blog_author) WHERE user_id = ?")
			args = append(args, author)
			if before != 0 {
				query.WriteString(" AND id < ?")
				args = append(args, before)
			}
			query.WriteString(" ORDER BY id DESC LIMIT 11)")
		}
		query.WriteString(") AS author_candidates ORDER BY id DESC LIMIT 11")
		var group []uint64
		if err := tx.Raw(query.String(), args...).Scan(&group).Error; err != nil {
			return nil, err
		}
		ids = mergeFeedIDs(pageSize+1, ids, group)
	}
	return ids, nil
}

func (s *Service) adaptiveFeed(ctx context.Context, viewer, before uint64) ([]blogView, error) {
	var items []blogView
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var err error
		items, err = s.adaptiveFeedPage(tx, viewer, before)
		return err
	}, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	return items, err
}

func (s *Service) adaptiveFeedPage(tx *gorm.DB, viewer, before uint64) ([]blogView, error) {
	items := make([]blogView, 0, pageSize+1)
	followed := tx.Table("social_follows").Where("user_id = ?", viewer).Order("follow_user_id")
	var authors []uint64
	if err := followed.Limit(33).Pluck("follow_user_id", &authors).Error; err != nil || len(authors) == 0 {
		return items, err
	}
	var ids []uint64
	if len(authors) > 32 {
		anchor := before
		if anchor == 0 {
			if err := tx.Raw("SELECT COALESCE(MAX(id), 0) FROM tb_blog").Scan(&anchor).Error; err != nil {
				return nil, err
			}
		}
		floor := uint64(0)
		if anchor > feedProbeSpan {
			floor = anchor - feedProbeSpan
		}
		if err := feedPrimaryIDs(tx, viewer, before, floor).Pluck("candidate.id", &ids).Error; err != nil {
			return nil, err
		}
		if floor != 0 && len(ids) < pageSize+1 {
			// Skip authors without any older posts before issuing per-author probes.
			if err := followed.Where(`EXISTS (SELECT 1 FROM tb_blog b FORCE INDEX (idx_blog_author)
				WHERE b.user_id = social_follows.follow_user_id AND b.id < ? LIMIT 1)`, floor).
				Limit(feedAuthorFallbackLimit+1).Pluck("follow_user_id", &authors).Error; err != nil {
				return nil, err
			}
			if len(authors) <= feedAuthorFallbackLimit {
				older, err := authorFeedIDs(tx, authors, floor)
				if err != nil {
					return nil, err
				}
				ids = append(ids, older...)
				ids = ids[:min(len(ids), pageSize+1)]
			} else if err := feedPrimaryIDs(tx, viewer, before, 0).Pluck("candidate.id", &ids).Error; err != nil {
				return nil, err
			}
		}
	} else {
		var err error
		ids, err = authorFeedIDs(tx, authors, before)
		if err != nil {
			return nil, err
		}
	}
	if len(ids) == 0 {
		return items, nil
	}
	err := s.blogsQuery(tx, viewer).Select(s.blogColumns()+", b.notification_mode").Where("b.id IN ?", ids).Order("b.id DESC").Find(&items).Error
	return items, err
}

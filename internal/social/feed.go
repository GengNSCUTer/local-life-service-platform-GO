package social

import (
	"database/sql"
	"errors"
	"slices"
	"strconv"
	"strings"

	"gorm.io/gorm"
)

const feedProbeSpan = 4096
const feedAuthorBatch = 64
const feedAuthorFallbackLimit = 2000

func feedPrimaryIDsLimit(db *gorm.DB, viewer, before, floor uint64, limit int) *gorm.DB {
	query := db.Table("tb_blog AS candidate FORCE INDEX (PRIMARY)").Select("STRAIGHT_JOIN candidate.id").
		Joins("JOIN social_follows candidate_follow ON candidate_follow.follow_user_id = candidate.user_id AND candidate_follow.user_id = ?", viewer).
		Where("EXISTS (SELECT 1 FROM social_follows available WHERE available.user_id = ?)", viewer).
		Order("candidate.id DESC").Limit(limit)
	if before != 0 {
		query = query.Where("candidate.id < ?", before)
	}
	if floor != 0 {
		query = query.Where("candidate.id >= ?", floor)
	}
	return query
}

// The fast probe spans IDs, which can have arbitrarily large gaps. If it
// falls short, bound one more range by rows in the same RR snapshot. The
// offset counts all blogs, including those from authors we do not follow.
// A zero floor means the remaining table fits in the probe.
func olderFeedIDs(tx *gorm.DB, viewer, before uint64, limit int) ([]uint64, uint64, error) {
	var floor uint64
	err := tx.Raw(`SELECT id FROM tb_blog FORCE INDEX (PRIMARY)
		WHERE id < ? ORDER BY id DESC LIMIT 1 OFFSET ?`, before, feedProbeSpan-1).Row().Scan(&floor)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, 0, err
	}
	var ids []uint64
	err = feedPrimaryIDsLimit(tx, viewer, before, floor, limit).Pluck("candidate.id", &ids).Error
	return ids, floor, err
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
func authorFeedIDsLimit(tx *gorm.DB, authors []uint64, before uint64, limit int) ([]uint64, error) {
	if limit <= 0 {
		return nil, nil
	}
	orderLimit := " ORDER BY id DESC LIMIT " + strconv.Itoa(limit)
	ids := make([]uint64, 0, limit)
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
			query.WriteString(orderLimit + ")")
		}
		query.WriteString(") AS author_candidates" + orderLimit)
		var group []uint64
		if err := tx.Raw(query.String(), args...).Scan(&group).Error; err != nil {
			return nil, err
		}
		ids = mergeFeedIDs(limit, ids, group)
	}
	return ids, nil
}

func (s *Service) adaptiveFeedPage(tx *gorm.DB, viewer, before uint64) ([]blogView, error) {
	items := make([]blogView, 0, pageSize+1)
	ids, err := s.adaptiveFeedIDs(tx, viewer, before, pageSize+1)
	if err != nil || len(ids) == 0 {
		return items, err
	}
	err = s.blogsQuery(tx, viewer).Select(s.blogColumns()+", b.notification_mode").Where("b.id IN ?", ids).Order("b.id DESC").Find(&items).Error
	return items, err
}

func (s *Service) adaptiveFeedIDs(tx *gorm.DB, viewer, before uint64, limit int) ([]uint64, error) {
	if limit <= 0 {
		return nil, nil
	}
	followed := tx.Table("social_follows").Where("user_id = ?", viewer).Order("follow_user_id")
	var authors []uint64
	if err := followed.Limit(33).Pluck("follow_user_id", &authors).Error; err != nil || len(authors) == 0 {
		return nil, err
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
		if err := feedPrimaryIDsLimit(tx, viewer, before, floor, limit).Pluck("candidate.id", &ids).Error; err != nil {
			return nil, err
		}
		if floor != 0 && len(ids) < limit {
			// Each lower bound is inclusive here and exclusive in the
			// next query, so disjoint descending pages concatenate directly.
			older, nextFloor, err := olderFeedIDs(tx, viewer, floor, limit-len(ids))
			if err != nil {
				return nil, err
			}
			ids = append(ids, older...)
			floor = nextFloor
		}
		if floor != 0 && len(ids) < limit {
			// Skip authors without any older posts before issuing per-author probes.
			if err := followed.Where(`EXISTS (SELECT 1 FROM tb_blog b FORCE INDEX (idx_blog_author)
				WHERE b.user_id = social_follows.follow_user_id AND b.id < ? LIMIT 1)`, floor).
				Limit(feedAuthorFallbackLimit+1).Pluck("follow_user_id", &authors).Error; err != nil {
				return nil, err
			}
			var older []uint64
			var err error
			if len(authors) <= feedAuthorFallbackLimit {
				older, err = authorFeedIDsLimit(tx, authors, floor, limit-len(ids))
			} else {
				err = feedPrimaryIDsLimit(tx, viewer, floor, 0, limit-len(ids)).Pluck("candidate.id", &older).Error
			}
			if err != nil {
				return nil, err
			}
			ids = append(ids, older...)
		}

		return ids, nil
	}
	return authorFeedIDsLimit(tx, authors, before, limit)
}

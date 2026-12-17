package social

import (
	"errors"
	"strings"

	"gorm.io/gorm"
)

const publicationShards = 32
const inboxChangeLimit = 512
const inboxChangedAuthorLimit = 16

type inboxClock struct {
	Follow   uint64                    `json:"follow"`
	Revision [publicationShards]uint64 `json:"revision"`
}

func advancePublication(tx *gorm.DB, author uint64, event *feedEvent) error {
	shard := author % publicationShards
	updated := tx.Exec("UPDATE social_publication_clocks SET revision = revision + 1 WHERE shard = ?", shard)
	if updated.Error != nil {
		return updated.Error
	}
	if updated.RowsAffected != 1 {
		return errors.New("publication clock shard is missing")
	}
	if event != nil {
		// Insert first so concurrent new authors never lock the same empty
		// primary-key gap with FOR UPDATE before trying to insert into it.
		if err := tx.Exec(`INSERT INTO social_author_revisions (user_id, revision) VALUES (?, 1)
			ON DUPLICATE KEY UPDATE revision = revision + 1`, author).Error; err != nil {
			return err
		}
		// Earlier shop/follower reads may have established an old RR snapshot.
		// Keep the previous publication revision intact until this current read.
		if err := tx.Raw(`SELECT c.revision, a.publication_revision
			FROM social_publication_clocks c
			JOIN social_author_revisions a ON a.user_id = ?
			WHERE c.shard = ? FOR UPDATE`, author, shard).Row().Scan(&event.Revision, &event.Previous); err != nil {
			return err
		}
		return tx.Exec("UPDATE social_author_revisions SET publication_revision = ? WHERE user_id = ?", event.Revision, author).Error
	}
	return tx.Exec(`INSERT INTO social_author_revisions (user_id, revision, publication_revision)
		SELECT ?, 1, clock.revision FROM social_publication_clocks clock WHERE clock.shard = ?
		ON DUPLICATE KEY UPDATE social_author_revisions.revision = social_author_revisions.revision + 1,
		publication_revision = clock.revision`, author, shard).Error
}

func loadInboxClock(tx *gorm.DB, viewer uint64) (*inboxClock, error) {
	var rows []struct {
		Shard            uint8
		Revision, Follow uint64
	}
	if err := tx.Raw(`SELECT c.shard, c.revision,
		COALESCE((SELECT revision FROM social_follow_versions WHERE user_id = ?), 0) AS follow
		FROM social_publication_clocks c ORDER BY c.shard`, viewer).Scan(&rows).Error; err != nil {
		return nil, err
	}
	if len(rows) != publicationShards {
		return nil, errors.New("publication clock shards are missing")
	}
	clock := &inboxClock{Follow: rows[0].Follow}
	for i, row := range rows {
		if int(row.Shard) != i {
			return nil, errors.New("unexpected publication clock shard")
		}
		clock.Revision[i] = row.Revision
	}
	return clock, nil
}

// The clocks and author revisions come from the same snapshot as the page.
// A shard advances in the publishing transaction, so no earlier revision can
// become visible after a later one. Inspect only revisions newer than the proof.
func (clock *inboxClock) feedChanges(tx *gorm.DB, viewer uint64, prev *inboxClock) ([]feedChange, bool, error) {
	if prev == nil || prev.Follow != clock.Follow {
		return nil, false, nil
	}
	var changes uint64
	var ranges []string
	var args []any
	for shard, revision := range clock.Revision {
		previous := prev.Revision[shard]
		if revision < previous {
			return nil, false, nil
		}
		if revision == previous {
			continue
		}
		// Only the threshold matters. Summing at most 513 per shard avoids
		// overflow even when multiple revisions approach MaxUint64.
		changes += min(revision-previous, inboxChangeLimit+1)
		ranges = append(ranges, "(a.publication_shard = ? AND a.publication_revision > ?)")
		args = append(args, shard, previous)
	}
	if changes == 0 {
		return nil, true, nil
	}
	predicate := strings.Join(ranges, " OR ")
	if changes > inboxChangeLimit {
		return boundedAuthorChanges(tx, viewer, predicate, args)
	}
	args = append(args, viewer, inboxChangedAuthorLimit+1)
	var authors []feedChange
	query := `SELECT a.user_id, a.publication_revision FROM social_author_revisions a FORCE INDEX (idx_author_publication)
		STRAIGHT_JOIN social_follows f ON f.follow_user_id = a.user_id
		WHERE (` + predicate + `) AND f.user_id = ? LIMIT ?`
	err := tx.Raw(query, args...).Scan(&authors).Error
	return authors, len(authors) <= inboxChangedAuthorLimit, err
}

// Each author has one revision row, even after many publications. Limit the
// entire range union before filtering follows. The extra row proves overflow.
func boundedAuthorChanges(tx *gorm.DB, viewer uint64, predicate string, args []any) ([]feedChange, bool, error) {
	query := `SELECT candidate.user_id, candidate.publication_revision, f.follow_user_id IS NOT NULL AS followed
		FROM (SELECT a.user_id, a.publication_revision
			FROM social_author_revisions a FORCE INDEX (idx_author_publication)
			WHERE ` + predicate + ` LIMIT ?) AS candidate
		LEFT JOIN social_follows f ON f.user_id = ? AND f.follow_user_id = candidate.user_id`
	var rows []struct {
		UserID, PublicationRevision uint64
		Followed                    bool
	}
	args = append(args, inboxChangeLimit+1, viewer)
	if err := tx.Raw(query, args...).Scan(&rows).Error; err != nil {
		return nil, false, err
	}
	if len(rows) > inboxChangeLimit {
		return nil, false, nil
	}
	var authors []feedChange
	for _, row := range rows {
		if row.Followed {
			if len(authors) == inboxChangedAuthorLimit {
				return nil, false, nil
			}
			authors = append(authors, feedChange{UserID: row.UserID, PublicationRevision: row.PublicationRevision})
		}
	}
	return authors, true, nil
}

func (clock *inboxClock) changes(tx *gorm.DB, viewer uint64, prev *inboxClock) ([]uint64, bool, error) {
	changes, reusable, err := clock.feedChanges(tx, viewer, prev)
	var authors []uint64
	for _, change := range changes {
		authors = append(authors, change.UserID)
	}
	return authors, reusable, err
}

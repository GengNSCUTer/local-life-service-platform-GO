package social

import (
	"cmp"
	"database/sql"
	"math"
	"os"
	"slices"
	"strings"
	"testing"

	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

func TestInboxClockReuseWithoutQuery(t *testing.T) {
	prev := inboxClock{Follow: 7}
	prev.Revision[31] = 1
	current := prev
	check := func(before *inboxClock, want bool) {
		t.Helper()
		changes, ok, err := current.feedChanges(nil, 9, before)
		if err != nil || ok != want || len(changes) != 0 {
			t.Fatalf("changes=%v reusable=%t err=%v, want reusable=%t", changes, ok, err, want)
		}
	}
	check(nil, false)
	check(&prev, true)
	current.Follow++
	check(&prev, false)
	current = prev
	current.Revision[0] = math.MaxUint64
	current.Revision[31] = 0
	check(&prev, false)
}

func TestInboxClockAuthorBoundsMySQL(t *testing.T) {
	dsn := os.Getenv("HMDP_SOCIAL_TEST_DSN")
	if dsn == "" {
		t.Skip("requires isolated MySQL")
	}
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	// One transaction pins the connection. These tables shadow any migrated
	// tables only on this connection and disappear when the pool closes.
	tx := db.WithContext(t.Context()).Begin(&sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if tx.Error != nil {
		t.Fatal(tx.Error)
	}
	defer tx.Rollback()
	exec := func(query string, args ...any) {
		t.Helper()
		if err := tx.Exec(query, args...).Error; err != nil {
			t.Fatal(err)
		}
	}
	exec(`CREATE TEMPORARY TABLE social_author_revisions (
  user_id BIGINT UNSIGNED PRIMARY KEY,
  publication_shard TINYINT UNSIGNED GENERATED ALWAYS AS (MOD(user_id,32)) VIRTUAL,
  publication_revision BIGINT UNSIGNED NOT NULL,
  INDEX idx_author_publication (publication_shard,publication_revision)
 ) ENGINE=InnoDB`)
	exec(`CREATE TEMPORARY TABLE social_follows (
  user_id BIGINT UNSIGNED NOT NULL, follow_user_id BIGINT UNSIGNED NOT NULL,
  PRIMARY KEY (user_id,follow_user_id)
 ) ENGINE=InnoDB`)

	var prev, current inboxClock
	check := func(name string, viewer uint64, reusable bool, want []feedChange) {
		t.Helper()
		got, ok, err := current.feedChanges(tx, viewer, &prev)
		if err != nil || ok != reusable {
			t.Fatalf("%s feed: reusable=%t err=%v", name, ok, err)
		}
		ids, ok, err := current.changes(tx, viewer, &prev)
		if err != nil || ok != reusable {
			t.Fatalf("%s notifications: reusable=%t err=%v", name, ok, err)
		}
		if !reusable {
			return
		}
		slices.SortFunc(got, func(a, b feedChange) int { return cmp.Compare(a.UserID, b.UserID) })
		slices.Sort(ids)
		if !slices.Equal(got, want) || len(ids) != len(want) {
			t.Fatalf("%s: feed=%v notifications=%v want=%v", name, got, ids, want)
		}
		for i, change := range want {
			if ids[i] != change.UserID {
				t.Fatalf("%s: notifications=%v want=%v", name, ids, want)
			}
		}
	}

	// One hot author, a followed row exactly at the previous boundary,
	// and another author's update followed only by a different viewer.
	exec("INSERT INTO social_author_revisions (user_id,publication_revision) VALUES (1,520),(33,7),(65,519)")
	exec("INSERT INTO social_follows VALUES (9,1),(9,33),(10,65)")
	prev.Revision[1] = 7
	current.Revision[1] = 520
	check("hot author", 9, true, []feedChange{{1, 520}})
	check("no follows", 11, true, nil)

	// MaxUint64 + 1 would wrap to zero and incorrectly skip both changes.
	prev = inboxClock{}
	current.Revision[1] = math.MaxUint64
	current.Revision[2] = 1
	exec("UPDATE social_author_revisions SET publication_revision=? WHERE user_id=1", uint64(math.MaxUint64))
	exec("INSERT INTO social_author_revisions (user_id,publication_revision) VALUES (2,1)")
	exec("INSERT INTO social_follows VALUES (10,2)")
	check("overflow", 10, true, []feedChange{{2, 1}, {65, 519}})

	exec("DELETE FROM social_follows")
	exec("DELETE FROM social_author_revisions")
	var rows []string
	var args []any
	var want []feedChange
	for i := uint64(0); i < 512; i++ {
		author := i/2*publicationShards + i%2 + 1
		revision := i/2 + 1
		rows = append(rows, "(?,?)")
		args = append(args, author, revision)
		if i < 16 {
			want = append(want, feedChange{author, revision})
		}
	}
	exec("INSERT INTO social_author_revisions (user_id,publication_revision) VALUES "+strings.Join(rows, ","), args...)
	exec("INSERT INTO social_follows SELECT 9,user_id FROM social_author_revisions ORDER BY user_id LIMIT 16")
	exec("INSERT INTO social_follows SELECT 10,user_id FROM social_author_revisions ORDER BY user_id LIMIT 17")
	current.Revision[1], current.Revision[2] = 256, 256
	check("512 posts, 16 followed", 9, true, want)
	check("512 posts, 17 followed", 10, false, nil)

	// One repeat pushes the sum over 512 while each shard is below it.
	current.Revision[1]++
	exec("UPDATE social_author_revisions SET publication_revision=257 WHERE user_id=1")
	want[0].PublicationRevision = 257
	check("512 authors, 16 followed", 9, true, want)
	check("512 authors, 17 followed", 10, false, nil)
	current.Revision[2]++
	exec("INSERT INTO social_author_revisions (user_id,publication_revision) VALUES (?,257)", 256*publicationShards+2)
	check("513 authors, 16 followed", 9, false, nil)
	check("513 authors, none followed", 11, false, nil)
}

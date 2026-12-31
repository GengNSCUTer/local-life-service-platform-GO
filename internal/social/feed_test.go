package social

import (
	"database/sql"
	"os"
	"slices"
	"strings"
	"testing"

	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func TestMergeFeedIDs(t *testing.T) {
	old := []uint64{9, 100, 9, 2}
	fresh := []uint64{10, ^uint64(0), 100}
	for _, tc := range []struct {
		limit int
		want  []uint64
	}{
		{0, nil},
		{3, []uint64{^uint64(0), 100, 10}},
		{11, []uint64{^uint64(0), 100, 10, 9, 2}},
	} {
		if got := mergeFeedIDs(tc.limit, old, nil, fresh); !slices.Equal(got, tc.want) {
			t.Fatalf("limit %d: got %v, want %v", tc.limit, got, tc.want)
		}
	}
	if !slices.Equal(old, []uint64{9, 100, 9, 2}) || !slices.Equal(fresh, []uint64{10, ^uint64(0), 100}) {
		t.Fatal("merge modified input IDs")
	}
	if len(mergeFeedIDs(11)) != 0 {
		t.Fatal("expected empty page")
	}
}

// The same primary-key query serves the first, older and final tail ranges.
// Inspect the SQL and bound arguments without opening a network connection.
func TestFeedProbeBounds(t *testing.T) {
	db, err := gorm.Open(mysql.New(mysql.Config{SkipInitializeWithVersion: true}),
		&gorm.Config{DisableAutomaticPing: true, DryRun: true})
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	const maxID = ^uint64(0)
	for _, tc := range []struct {
		before, floor uint64
		limit         int
		want          []any
	}{
		{0, maxID - feedProbeSpan, 51, []any{uint64(8), uint64(8), maxID - feedProbeSpan, 51}},
		{maxID - feedProbeSpan, 37, 9, []any{uint64(8), uint64(8), maxID - feedProbeSpan, uint64(37), 9}},
		{37, 0, 1, []any{uint64(8), uint64(8), uint64(37), 1}},
	} {
		var ids []uint64
		q := feedPrimaryIDsLimit(db, 8, tc.before, tc.floor, tc.limit).Pluck("candidate.id", &ids)
		stmt := q.Statement.SQL.String()
		if q.Error != nil || !slices.Equal(q.Statement.Vars, tc.want) ||
			strings.Contains(stmt, "candidate.id < ?") != (tc.before != 0) ||
			strings.Contains(stmt, "candidate.id >= ?") != (tc.floor != 0) ||
			!strings.Contains(stmt, "ORDER BY candidate.id DESC LIMIT ?") {
			t.Fatalf("unexpected query %s args=%v err=%v", stmt, q.Statement.Vars, q.Error)
		}
	}
}

func TestFeedProbeRangesMySQL(t *testing.T) {
	dsn := os.Getenv("HMDP_FEED_TEST_DSN")
	if dsn == "" {
		t.Skip("requires the isolated Feed test database")
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{Logger: logger.Discard})
	must(err)
	pool, err := db.DB()
	must(err)
	defer pool.Close()
	tx := db.WithContext(t.Context()).Begin(&sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	must(tx.Error)
	defer tx.Rollback()
	var database string
	must(tx.Raw("SELECT DATABASE()").Row().Scan(&database))
	if database != "hmdp_stage7_feed_tests" {
		t.Fatal("requires a dedicated stage7 Feed database")
	}

	// Keep all fixture rows uncommitted. The sparse viewers follow only
	// the two endpoints of the middle range. Every other row in that range
	// is separated from its neighbours by more than one numeric probe span.
	const (
		top        uint64 = 990_000_000_000
		firstFloor        = top - feedProbeSpan
		rowFloor   uint64 = 950_000_000_000
		base       uint64 = 900_000_000_000
		author     uint64 = 980_000
		active            = author + 3000
	)
	type post struct {
		ID, UserID             uint64
		ShopID                 int
		Title, Content, Images string
	}
	var posts []post
	add := func(id, user uint64) {
		posts = append(posts, post{ID: id, UserID: user, ShopID: 1, Title: "probe"})
	}
	for i := range uint64(feedAuthorFallbackLimit + 1) {
		add(base+i, author+i)
	}
	add(rowFloor, author)
	for i := uint64(1); i < feedProbeSpan-1; i++ {
		add(rowFloor+i*10000, active)
	}
	add(firstFloor-1, author+1)
	add(firstFloor, author)
	add(top-1, author+1)
	add(top, author)
	must(tx.Table("tb_blog").CreateInBatches(&posts, 256).Error)

	type follow struct{ UserID, FollowUserID uint64 }
	viewerForProbe := func(n uint64) uint64 { return 970000 + n }
	var follows []follow
	for _, n := range []uint64{10, 33, 100, 500, 2000, 2001} {
		for i := range n {
			id := author + i
			if i == n-1 && n != 33 && n != 2001 {
				id = active
			}
			follows = append(follows, follow{viewerForProbe(n), id})
		}
	}
	must(tx.Table("social_follows").CreateInBatches(&follows, 256).Error)

	ids, floor, err := olderFeedIDs(tx, viewerForProbe(33), firstFloor, feedWindowSize)
	must(err)
	if floor != rowFloor || !slices.Equal(ids, []uint64{firstFloor - 1, rowFloor}) {
		t.Fatalf("exactly 4096 rows with holes: floor=%d ids=%v", floor, ids)
	}
	ids, floor, err = olderFeedIDs(tx, viewerForProbe(33), rowFloor, feedWindowSize)
	must(err)
	if floor != 0 || len(ids) != 33 || ids[0] != base+32 || ids[32] != base {
		t.Fatalf("fewer than 4096 older rows: floor=%d ids=%v", floor, ids)
	}

	trace := &feedRecoverySQL{Interface: logger.Discard}
	reader := tx.Session(&gorm.Session{Logger: trace})
	s := &Service{}
	check := func(n, before uint64, limit int) []uint64 {
		t.Helper()
		viewer := viewerForProbe(n)
		var want []uint64
		must(tx.Raw(`SELECT b.id FROM social_follows f JOIN tb_blog b ON b.user_id = f.follow_user_id
			WHERE f.user_id = ? AND (? = 0 OR b.id < ?) ORDER BY b.id DESC LIMIT ?`,
			viewer, before, before, limit).Scan(&want).Error)
		trace.selects, trace.probes = 0, 0
		got, err := s.adaptiveFeedIDs(reader, viewer, before, limit)
		must(err)
		if !slices.Equal(got, want) {
			t.Fatalf("following=%d before=%d limit=%d got=%v want=%v", n, before, limit, got, want)
		}
		return got
	}
	for _, n := range []uint64{10, 33, 100, 500, 2000, 2001} {
		check(n, 0, feedWindowSize)
		if n >= 100 && n <= 2000 && trace.probes != 0 {
			t.Fatalf("%d follows: unnecessary per-author fallback", n)
		}
		if (n == 33 || n == 2001) && trace.probes == 0 {
			t.Fatalf("%d follows: sparse tail did not reach exact fallback", n)
		}
		for _, cursor := range []uint64{top, firstFloor + 1, firstFloor, firstFloor - 1, rowFloor + 1, rowFloor, base + 1, base} {
			check(n, cursor, pageSize+1)
		}
		var cursor uint64
		for range 6 {
			page := check(n, cursor, pageSize+1)
			if len(page) <= pageSize {
				break
			}
			cursor = page[pageSize-1]
		}
	}
	check(2000, 0, 3)
	if trace.selects != 3 {
		t.Fatalf("dense head should need only follows, MAX and one primary scan, got %d SELECTs", trace.selects)
	}
}

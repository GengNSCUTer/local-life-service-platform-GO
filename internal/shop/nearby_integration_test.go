package shop

import (
	"cmp"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

// Use an isolated Shop database (004_shop.sql and 008_shop_geo_versions.sql,
// parseTime=true) and an isolated Redis with GEOSEARCH support.
func TestNearbyCandidatesMySQLRedis(t *testing.T) {
	dsn, addr := os.Getenv("HMDP_SHOP_TEST_DSN"), os.Getenv("HMDP_SHOP_TEST_REDIS_ADDR")
	if dsn == "" || addr == "" {
		t.Skip("set HMDP_SHOP_TEST_DSN and HMDP_SHOP_TEST_REDIS_ADDR for isolated Shop integration")
	}
	ctx := t.Context()
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	cache := redis.NewClient(&redis.Options{Addr: addr, Password: os.Getenv("REDIS_PASSWORD")})
	defer cache.Close()
	tx := db.WithContext(ctx).Begin()
	if tx.Error != nil {
		t.Fatal(tx.Error)
	}
	defer tx.Rollback()
	s := New(tx, cache, slog.Default(), 0)
	q := candidateTestQuery()
	q.TypeID = (1 << 40) + uint64(rand.Uint32())
	key := fmt.Sprintf("shop:geo:{%d}:0", q.TypeID)
	keys := []string{key, key + ":ready", key + ":build"}
	defer func() { cache.Del(ctx, keys...) }()

	var rows []Record
	add := func(meters float64, price *uint64) {
		rows = append(rows, Record{TypeID: q.TypeID, X: longitudeAt(meters), AvgPrice: price})
	}
	for i := range 134 {
		if i%2 == 0 {
			add(0, nil)
		} else {
			add(0, new(uint64(9)))
		}
	}
	for i := range 303 {
		add(float64(10+8*((i*11)%303)), new(uint64(9+i%4)))
	}
	for i := range 90 {
		add(3000+float64(44-i)/1000, new(uint64(10)))
	}
	add(3000, new(uint64(11)))
	add(4000, new(uint64(10)))
	if err := tx.Table(shopTable).CreateInBatches(&rows, 100).Error; err != nil {
		t.Fatal(err)
	}
	// All points are east of the origin on the equator. Longitude alone
	// provides a full-order reference independent of the production ranker.
	slices.SortFunc(rows, func(a, b Record) int {
		if c := cmp.Compare(a.X, b.X); c != 0 {
			return c
		}
		return cmp.Compare(a.ID, b.ID)
	})
	read := func(query CandidateQuery, cursor string) CandidatePage {
		t.Helper()
		page, err := s.NearbyCandidates(ctx, query, cursor)
		if err != nil {
			t.Fatal(err)
		}
		if len(page.Items) > 50 {
			t.Fatalf("batch returned %d items", len(page.Items))
		}
		token := page.NextCursor
		if token == "" && len(page.Items) > 0 {
			token = page.Items[0].Cursor
		}
		if batch, _, ok := strings.Cut(token, "."); ok {
			keys = append(keys, cursorKey+batch)
		}
		return page
	}
	verify := func(query CandidateQuery, matches func(*uint64) bool) {
		t.Helper()
		var want, got []uint64
		for _, row := range rows {
			if row.X <= longitudeAt(3000) && matches(row.AvgPrice) {
				want = append(want, row.ID)
			}
		}
		cursor := ""
		for batch := 0; ; batch++ {
			if batch > len(rows)/50 {
				t.Fatal("candidate scan failed to terminate")
			}
			page := read(query, cursor)
			if query.MinPrice != nil && batch < 2 && (len(page.Items) != 0 || page.NextCursor == "") {
				t.Fatalf("filtered batch %d did not advance", batch)
			}
			for _, item := range page.Items {
				got = append(got, item.ID)
			}
			cursor = page.NextCursor
			if cursor == "" {
				if len(page.Items) > 0 && page.Items[len(page.Items)-1].Cursor != "" {
					t.Fatal("final shop has a continuation")
				}
				break
			}
		}
		if !slices.Equal(got, want) {
			t.Fatalf("full scan got %v, want %v", got, want)
		}
	}
	verify(q, func(*uint64) bool { return true })
	legacy, err := s.Nearby(ctx, q.TypeID, q.X, q.Y, (len(rows)-1)/geoPageSize+1)
	if err != nil || len(legacy) == 0 || legacy[len(legacy)-1].ID != rows[len(rows)-1].ID {
		t.Fatalf("legacy 5 km scan lost the shop at 4 km: %+v, %v", legacy, err)
	}
	filter := q
	filter.MinPrice, filter.MaxPrice = new(uint64(10)), new(uint64(11))
	verify(filter, func(p *uint64) bool { return p != nil && (*p == 10 || *p == 11) })
	first := read(q, "")
	if len(first.Items) != 50 || first.Items[49].Cursor != first.NextCursor {
		t.Fatalf("first batch = %+v", first)
	}
	resume := first.Items[9].Cursor
	if page := read(q, resume); len(page.Items) != 50 || page.Items[0].ID != rows[10].ID {
		t.Fatalf("partial batch resume = %+v", page)
	}
	if page, err := s.candidatePage(ctx, q, 0, len(rows)+10); err != nil || len(page.Items) != 0 || page.next != 0 {
		t.Fatalf("past end = %+v, %v", page, err)
	}
	checkErr := func(query CandidateQuery, token string, want error) {
		t.Helper()
		if _, err := s.NearbyCandidates(ctx, query, token); !errors.Is(err, want) {
			t.Fatalf("cursor error = %v, want %v", err, want)
		}
	}
	checkErr(filter, resume, ErrCandidateCursor)
	checkErr(q, resume+"A", ErrCandidateCursor)
	batch, _, _ := strings.Cut(resume, ".")
	if ttl, err := cache.TTL(ctx, cursorKey+batch).Result(); err != nil || ttl <= 0 || ttl > 5*time.Minute {
		t.Fatalf("cursor TTL = %v, %v", ttl, err)
	}
	if err := s.shops.update(ctx, rows[0].ID, Patch{AvgPrice: new(uint64(12))}); err != nil {
		t.Fatal(err)
	}
	checkErr(q, resume, ErrGeoChanged)
	if err := cache.Del(ctx, cursorKey+batch).Err(); err != nil {
		t.Fatal(err)
	}
	checkErr(q, resume, ErrCandidateCursor)

	// Simulate a revision change between the coordinate and detail queries.
	changed := false
	if err := db.Callback().Query().After("gorm:query").Register("test:change_geo_revision", func(result *gorm.DB) {
		if _, ok := result.Statement.Dest.(*[]candidatePoint); ok && !changed {
			changed = true
			result.AddError(bumpGeo(tx, q.TypeID))
		}
	}); err != nil {
		t.Fatal(err)
	}
	nextKey := fmt.Sprintf("shop:geo:{%d}:1", q.TypeID)
	keys = append(keys, nextKey, nextKey+":ready", nextKey+":build")
	checkErr(q, "", ErrGeoChanged)
}

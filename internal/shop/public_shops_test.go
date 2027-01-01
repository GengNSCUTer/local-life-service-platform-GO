package shop

import (
	"cmp"
	"errors"
	"log/slog"
	"math"
	"os"
	"slices"
	"testing"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/voucher"
	"github.com/redis/go-redis/v9"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

// TestPublicShops checks the pinned Shanghai OSM import and a rollback-only mock voucher.
// The launcher uses its own private Unix sockets. Reads may populate Redis.
func TestPublicShops(t *testing.T) {
	dir := os.Getenv("HMDP_PUBLIC_SHOPS_FIXTURE")
	if dir == "" {
		t.Skip("run scripts/public_shops_verify.py with the pinned PBF")
	}
	db, err := gorm.Open(mysql.Open("root@unix("+dir+"/mysql.sock)/hmdp_public_shops?parseTime=true"), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	cache := redis.NewClient(&redis.Options{Network: "unix", Addr: dir + "/public.sock"})
	defer cache.Close()
	s := New(db, cache, slog.Default(), 0)
	ctx := t.Context()
	categories, err := s.Types(ctx)
	if err != nil || len(categories) != 1 || categories[0].ID != 1 || categories[0].Name == nil || *categories[0].Name != "上海餐饮" {
		t.Fatalf("categories: %v %v", categories, err)
	}
	all, err := s.List(ctx, 1, "", 0, 200, 0)
	if err != nil || len(all) != 136 {
		t.Fatalf("category count=%d err=%v", len(all), err)
	}
	hits, err := s.List(ctx, 0, "南翔馒头", 0, 10, 0)
	if err != nil || len(hits) != 1 || hits[0].ID != 2485006011 {
		t.Fatalf("search: %v %v", hits, err)
	}
	origin, err := s.Detail(ctx, hits[0].ID)
	if err != nil || origin.Name != "南翔馒头店" || origin.Address != "上海市豫园路85号" || origin.X != 121.4871017 || origin.Images != "" {
		t.Fatalf("detail: %v %v", origin, err)
	}
	t.Logf("category=%s count=%d search=%s id=%d address=%s origin=(%.8f,%.8f)", *categories[0].Name, len(all), origin.Name, origin.ID, origin.Address, origin.X, origin.Y)

	// Independent spherical distance over all original, unquantized points.
	// Redis GEO's internal grid can shift a Shanghai point by < 1 metre.
	const rad = math.Pi / 180
	var want []NearbyShop
	for _, p := range all {
		a, b := math.Sin((p.Y-origin.Y)*rad/2), math.Sin((p.X-origin.X)*rad/2)
		d := 2 * 6372797.560856 * math.Asin(math.Sqrt(a*a+math.Cos(origin.Y*rad)*math.Cos(p.Y*rad)*b*b))
		if d <= 5000 {
			want = append(want, NearbyShop{p, d})
		}
	}
	slices.SortFunc(want, func(a, b NearbyShop) int { return cmp.Compare(a.Distance, b.Distance) })
	if len(want) != 97 {
		t.Fatalf("unexpected reference count %d", len(want))
	}
	offset := 0
	last := -1.0
	for page := 1; page <= 21; page++ {
		got, err := s.Nearby(ctx, 1, origin.X, origin.Y, page)
		if err != nil || len(got) != min(5, len(want)-offset) {
			t.Fatalf("page=%d count=%d err=%v", page, len(got), err)
		}
		for _, item := range got {
			expected := want[offset]
			if item.ID != expected.ID || item.Distance < last || math.Abs(item.Distance-expected.Distance) > 1 {
				t.Fatalf("offset=%d got=%d %.3fm want=%d %.3fm", offset, item.ID, item.Distance, expected.ID, expected.Distance)
			}
			t.Logf("page=%d rank=%d id=%d distance=%.2fm name=%s", page, offset+1, item.ID, item.Distance, item.Name)
			last = item.Distance
			offset++
		}
	}
	if offset != len(want) {
		t.Fatal("incomplete pages")
	}
	n, err := cache.ZCard(ctx, "shop:geo:{1}:0").Result()
	if err != nil || n != 136 {
		t.Fatalf("index count=%d err=%v", n, err)
	}
	t.Logf("GEO members=%d radius=5000m matches=%d pages=20 terminal_page=21", n, offset)
	t.Run("ordinary_voucher", func(t *testing.T) {
		tx := db.Begin()
		if tx.Error != nil {
			t.Fatal(tx.Error)
		}
		defer tx.Rollback()
		v := voucher.New(tx, slog.Default(), 1, nil)
		ctx := t.Context()
		r := voucher.WriteRequest{ShopID: origin.ID, Title: "Synthetic example voucher", PayValue: 600, ActualValue: 1000}
		id, err := v.Create(ctx, r, false, "public-demo", nil)
		if err != nil || id == 0 {
			t.Fatal(id, err)
		}
		again, err := v.Create(ctx, r, false, "public-demo", nil)
		if err != nil || again != id {
			t.Fatal(again, err)
		}
		rows, err := v.ListByShop(ctx, r.ShopID)
		if err != nil || len(rows) != 1 || rows[0].ID != id || rows[0].ShopID != r.ShopID || rows[0].Title != r.Title {
			t.Fatal(rows, err)
		}
		r.ShopID = 999999
		_, err = v.Create(ctx, r, false, "public-missing", nil)
		if !errors.Is(err, voucher.ErrUnknownShop) {
			t.Fatal(err)
		}
		missing, err := v.ListByShop(ctx, r.ShopID)
		if err != nil || len(missing) != 0 {
			t.Fatal(err)
		}
		t.Logf("synthetic voucher shop=2485006011 voucher=%d replay=%d listed=1 missing_shop=999999 rejected=true listed=0", id, again)
	})
}

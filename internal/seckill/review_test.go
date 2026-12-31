package seckill

import (
	"crypto/rand"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/platform/database"
)

func TestReviewGuard(t *testing.T) {
	ctx := t.Context()
	s := &Service{}
	if err := s.EnableGrowth(ctx); err == nil {
		t.Fatal("enabled without redemption")
	}
	for _, enabled := range []bool{false, true} {
		s.growthEnabled = enabled
		want := ErrRedemptionDisabled
		if enabled {
			want = ErrRedemptionForbidden
		}
		_, create := s.CreateReview(ctx, "", 0, 0, "", "")
		_, summary := s.ReviewSummary(ctx, 0, 0)
		record := s.RecordAfterSale(ctx, 0, 0, "", "", 0, "")
		for _, err := range []error{create, summary, record} {
			if !errors.Is(err, want) {
				t.Fatalf("got %v, want %v", err, want)
			}
		}
	}
	for _, stars := range []int{-1, 0, 1, 2, 3, 4, 5, 6, 257} {
		if ValidReview(stars, strings.Repeat("茶", 200), "review-1") != (stars >= 1 && stars <= 5) {
			t.Fatalf("stars %d", stars)
		}
	}
	for _, bad := range []string{"\x00", "\xff", "\n", strings.Repeat("茶", 201)} {
		if ValidReview(5, bad, "test") {
			t.Fatal("accepted bad comment")
		}
	}
	if !ValidReview(5, "", "review") || ValidReview(1, "", "") || ValidReview(1, "", "../bad") {
		t.Fatal("request ID or empty comment")
	}
	db, pool, err := database.Open(database.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if err := pool.Close(); err != nil {
		t.Fatal(err)
	}
	s = &Service{redemptionEnabled: true, db: db}
	if err := s.EnableGrowth(ctx); err == nil || !strings.Contains(err.Error(), "migration 034") || s.growthEnabled {
		t.Fatalf("bad startup %v", err)
	}
}

func newGrowthFixture(t *testing.T, buckets uint8) *redemptionFixture {
	t.Helper()
	if os.Getenv("HMDP_GROWTH_TEST_DSN") == "" {
		t.Skip("set HMDP_GROWTH_TEST_DSN to an isolated split Trade database migrated through 034")
	}
	t.Setenv("HMDP_REDEMPTION_TEST_DSN", os.Getenv("HMDP_GROWTH_TEST_DSN"))
	f := newRedemptionFixture(t, buckets, true)
	f.must(f.EnableGrowth(t.Context()))
	t.Cleanup(func() {
		for _, table := range []string{"voucher_reviews", "redemption_after_sales", "growth_operators", "growth_events", "growth_exposure_coverage"} {
			if err := f.db.Exec("DELETE FROM "+table+" WHERE shop_id=?", f.shop).Error; err != nil {
				t.Error(err)
			}
		}
	})
	return f
}

func TestReviewTrade(t *testing.T) {
	f := newGrowthFixture(t, 0)
	ctx := t.Context()
	first, other := f.orders[0], f.orders[1]
	key := rand.Text()
	create := func() (Review, error) { return f.CreateReview(ctx, first.ID, first.UserID, 5, "茶", key) }
	check := func(err, want error) {
		t.Helper()
		if !errors.Is(err, want) {
			t.Fatalf("got %v, want %v", err, want)
		}
	}
	_, err := create()
	check(err, ErrRedemptionConflict)
	for i := range f.orders {
		_, err = f.RedeemVoucher(ctx, f.staff, f.shop, f.code(i), rand.Text())
		f.must(err)
	}
	_, err = f.CreateReview(ctx, first.ID, other.UserID, 1, "", key)
	check(err, ErrRedemptionNotFound)
	_, err = f.CreateReview(ctx, first.ID, f.owner, 1, "", key)
	check(err, ErrRedemptionNotFound)
	var wg sync.WaitGroup
	results := make([]Review, 8)
	for i := range results {
		wg.Go(func() {
			var err error
			results[i], err = create()
			if err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	for _, got := range results {
		if got != results[0] || got.Stars != 5 || got.Comment != "茶" || got.CreatedAt.IsZero() {
			t.Fatalf("replay %+v", got)
		}
	}
	for _, body := range []Review{{Stars: 4, Comment: "茶"}, {Stars: 5, Comment: "茶2"}} {
		_, err = f.CreateReview(ctx, first.ID, first.UserID, body.Stars, body.Comment, key)
		check(err, ErrRedemptionConflict)
	}
	_, err = f.CreateReview(ctx, first.ID, first.UserID, 5, "茶", rand.Text())
	check(err, ErrRedemptionConflict)
	_, err = f.ReviewSummary(ctx, f.staff, f.shop)
	check(err, ErrRedemptionForbidden)
	operator := f.shop + 20
	f.must(f.db.Exec("INSERT INTO growth_operators (shop_id,actor_id,version) VALUES (?,?,7)", f.shop, operator).Error)
	report, reverse := rand.Text(), rand.Text()
	record := func(actor uint64, key string, version uint64, kind string) error {
		return f.RecordAfterSale(ctx, actor, f.shop, first.ID, key, version, kind)
	}
	check(record(f.owner, report, 1, "after_sale"), ErrRedemptionForbidden)
	check(record(operator, report, 2, "after_sale"), ErrRedemptionConflict)
	f.must(record(operator, report, 1, "after_sale"))
	check(record(operator, report, 2, "reversed"), ErrRedemptionConflict)
	summary, err := f.ReviewSummary(ctx, f.owner, f.shop)
	f.must(err)
	if summary.Total != 1 || summary.AfterSale != 1 || summary.Valid != 1 || summary.Stars[4] != 1 || *summary.Average != 5 {
		t.Fatalf("report %+v", summary)
	}
	f.must(record(operator, reverse, 2, "reversed"))
	f.must(record(operator, reverse, 2, "reversed"))
	f.must(record(operator, report, 1, "after_sale"))
	check(record(operator, rand.Text(), 3, "reversed"), ErrRedemptionConflict)
	retry, err := create()
	f.must(err)
	if retry != results[0] {
		t.Fatal("reversal changed original response")
	}
	f.must(f.RecordAfterSale(ctx, operator, f.shop, other.ID, rand.Text(), 1, "reversed"))
	_, err = f.CreateReview(ctx, other.ID, other.UserID, 1, "", key)
	check(err, ErrRedemptionConflict)
	summary, err = f.ReviewSummary(ctx, f.owner, f.shop)
	f.must(err)
	if summary.Total != 1 || summary.AfterSale != 1 || summary.Reversed != 1 || summary.Valid != 0 || summary.Stars != [5]uint64{} || summary.Average != nil {
		t.Fatalf("reversal %+v", summary)
	}
	f.check(3, "SELECT COUNT(*) FROM redemption_after_sales WHERE shop_id=? AND actor_id=? AND operator_version=7", f.shop, operator)
	f.check(2, "SELECT COUNT(*) FROM redemption_receipts WHERE shop_id=?", f.shop)
	f.check(2, "SELECT COUNT(*) FROM seckill_orders WHERE voucher_id=? AND payment_status='paid' AND status='confirmed'", f.voucher)
	f.must(f.db.Exec("UPDATE growth_operators SET active=0,version=version+1 WHERE shop_id=?", f.shop).Error)
	check(record(operator, report, 1, "after_sale"), ErrRedemptionForbidden)
}

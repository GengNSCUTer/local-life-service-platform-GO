package growth

import (
	"errors"
	"math"
	"net/netip"
	"os"
	"testing"
	"time"

	driver "github.com/go-sql-driver/mysql"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func TestMinimumPerArm(t *testing.T) {
	for _, tc := range []struct {
		variance, delta float64
		want            uint64
	}{
		{1, 1, 16}, {1, .1, 1571}, {.25, .5, 16}, {.001, 1, 1},
		{0, 1, 0}, {1, 0, 0}, {-1, -1, 0}, {1, -1, 0},
		{math.NaN(), 1, 0}, {1, math.NaN(), 0}, {math.Inf(1), 1, 0}, {1, math.Inf(1), 0},
		{1, math.SmallestNonzeroFloat64, 0}, {1, math.MaxFloat64, 0}, {math.MaxFloat64, 1, 0}, {1e18, 1, 0},
	} {
		got, err := MinPerArm(tc.variance, tc.delta)
		if got != tc.want || (tc.want == 0) != errors.Is(err, ErrInvalidExperiment) {
			t.Fatalf("MinPerArm(%g,%g) = %d, %v", tc.variance, tc.delta, got, err)
		}
	}
}

func TestFrozenAssignment(t *testing.T) {
	for _, tc := range []struct {
		shop, experiment, user uint64
		want                   string
	}{
		{1, 1, 1, Treatment}, {2, 1, 1, Control}, {1, 1, 2, Control}, {42, 71, 11, Control}, {42, 72, 11, Treatment},
		{math.MaxUint64, 1, 2, Treatment},
	} {
		if assignedArm(tc.shop, tc.experiment, tc.user) != tc.want {
			t.Fatalf("assignment changed for %+v", tc)
		}
	}
	cutoff := time.Date(2026, 12, 31, 16, 0, 0, 0, time.UTC)
	boundary := cutoff.AddDate(0, 0, -30)
	old := boundary.Add(-time.Millisecond)
	if !NewCustomer.eligible(cutoff, nil) || NewCustomer.eligible(cutoff, &old) ||
		!Recall.eligible(cutoff, &old) || Recall.eligible(cutoff, nil) || Recall.eligible(cutoff, &boundary) ||
		!OffPeak.eligible(cutoff, nil) || !OffPeak.eligible(cutoff, &boundary) ||
		OffPeak.eligible(cutoff, &cutoff) || Segment("unknown").eligible(cutoff, nil) {
		t.Fatal("segment boundary changed")
	}
}

func testSpec(now time.Time, id uint64) ExperimentSpec {
	return ExperimentSpec{ExperimentID: id, ShopID: id, VoucherID: id, OwnerVersion: 1, RuleVersion: 2,
		RequestID: "approval-1", OriginalCents: 1500, Segment: OffPeak, StartsAt: now.Add(time.Hour),
		ClaimUntil: now.Add(2 * time.Hour), ObserveUntil: now.Add(24 * time.Hour), HistoricalVariance: 1, MinimumDifference: 1}
}

func TestExperimentSpec(t *testing.T) {
	s := testSpec(time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC), 1)
	if n, err := s.validate(); n != 16 || err != nil {
		t.Fatalf("valid spec %d %v", n, err)
	}
	for i, change := range []func(*ExperimentSpec){
		func(s *ExperimentSpec) { s.Segment = "unknown" },
		func(s *ExperimentSpec) { s.RuleVersion = 0 },
		func(s *ExperimentSpec) { s.OwnerVersion = 0 },
		func(s *ExperimentSpec) { s.RequestID = "\n" },
		func(s *ExperimentSpec) { s.OriginalCents = 500 },
		func(s *ExperimentSpec) { s.OriginalCents = math.MaxUint64 },
		func(s *ExperimentSpec) { s.StartsAt = s.ClaimUntil },
		func(s *ExperimentSpec) { s.ObserveUntil = s.ClaimUntil.Add(-time.Millisecond) },
		func(s *ExperimentSpec) { s.ClaimUntil = s.ClaimUntil.Add(time.Nanosecond) },
		func(s *ExperimentSpec) { s.StartsAt = s.StartsAt.In(time.FixedZone("CST", 8*3600)) },
		func(s *ExperimentSpec) { s.HistoricalVariance = 0 },
	} {
		bad := s
		change(&bad)
		if _, err := bad.validate(); !errors.Is(err, ErrInvalidExperiment) {
			t.Fatalf("accepted invalid spec %d", i)
		}
	}
}

func experimentDB(t *testing.T) *gorm.DB {
	t.Helper()
	dsn := os.Getenv("HMDP_EXPERIMENT_TEST_DSN")
	if dsn == "" {
		t.Skip("set HMDP_EXPERIMENT_TEST_DSN to isolated split Trade migrated through 035")
	}
	cfg, err := driver.ParseDSN(dsn)
	if err != nil || cfg.Net != "tcp" || (cfg.DBName != "p3trade" && cfg.DBName != "p9trade") || !cfg.ParseTime || cfg.Loc != time.UTC {
		t.Fatal("experiment tests require isolated UTC p3trade or p9trade with parseTime=true")
	}
	addr, err := netip.ParseAddrPort(cfg.Addr)
	if err != nil || !addr.Addr().IsLoopback() || addr.Port() == 0 {
		t.Fatal("experiment tests require loopback TCP")
	}
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{Logger: logger.Discard})
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	pool.SetMaxOpenConns(12)
	t.Cleanup(func() { pool.Close() })
	return db
}

func seedExperiment(t *testing.T, db *gorm.DB) ExperimentSpec {
	t.Helper()
	now, err := tradeNow(db)
	if err != nil {
		t.Fatal(err)
	}
	s := testSpec(now, uint64(time.Now().UnixNano()))
	err = db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Exec("INSERT INTO merchant_shops (shop_id,owner_id) VALUES (?,?)", s.ShopID, s.ShopID).Error; err != nil {
			return err
		}
		if err := tx.Exec("INSERT INTO tb_voucher (shop_id,title,type,pay_value) VALUES (?,'experiment',1,?)", s.ShopID, s.OriginalCents).Error; err != nil {
			return err
		}
		if err := tx.Raw("SELECT LAST_INSERT_ID()").Row().Scan(&s.VoucherID); err != nil {
			return err
		}
		if err := tx.Exec(`INSERT INTO seckill_activities (id,total_stock,remaining_stock,starts_at,ends_at)
			VALUES (?,100,100,?,?)`, s.VoucherID, now.Add(-time.Hour), s.ClaimUntil).Error; err != nil {
			return err
		}
		if err := tx.Exec("INSERT INTO voucher_seckill_links (voucher_id) VALUES (?)", s.VoucherID).Error; err != nil {
			return err
		}
		if err := tx.Exec("INSERT INTO voucher_stock_init_tasks (voucher_id,status) VALUES (?,'ready')", s.VoucherID).Error; err != nil {
			return err
		}
		return tx.Exec(`INSERT INTO voucher_redemption_rules (voucher_id,shop_id,valid_from,valid_until)
			VALUES (?,?,?,?)`, s.VoucherID, s.ShopID, now.Add(-time.Hour), s.ObserveUntil).Error
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		err := db.Transaction(func(tx *gorm.DB) error {
			for _, q := range []string{
				"DELETE FROM growth_offers WHERE experiment_id=?",
				"DELETE FROM growth_assignments WHERE experiment_id=?",
				"DELETE FROM growth_rules WHERE experiment_id=?",
				"DELETE FROM growth_experiments WHERE id=?",
			} {
				if err := tx.Exec(q, s.ExperimentID).Error; err != nil {
					return err
				}
			}
			for _, q := range []string{
				"DELETE FROM seckill_order_claims WHERE voucher_id=?",
				"DELETE FROM seckill_orders WHERE voucher_id=?",
				"DELETE FROM voucher_redemption_rules WHERE voucher_id=?",
				"DELETE FROM voucher_seckill_links WHERE voucher_id=?",
				"DELETE FROM seckill_stock_buckets WHERE voucher_id=?",
				"DELETE FROM seckill_activities WHERE id=?",
				"DELETE FROM tb_voucher WHERE id=?",
			} {
				if err := tx.Exec(q, s.VoucherID).Error; err != nil {
					return err
				}
			}
			return tx.Exec("DELETE FROM merchant_shops WHERE shop_id=?", s.ShopID).Error
		})
		if err != nil {
			t.Error(err)
		}
	})
	return s
}

func TestAssignTransaction(t *testing.T) {
	db := experimentDB(t)
	s := seedExperiment(t, db)
	ctx := t.Context()
	publish := func(actor uint64, spec ExperimentSpec, ids ...uint64) error {
		return db.Transaction(func(tx *gorm.DB) error { return Assign(ctx, tx, actor, spec, ids) })
	}
	if err := Assign(ctx, db, s.ShopID, s, []uint64{1}); !errors.Is(err, ErrInvalidExperiment) {
		t.Fatalf("no transaction: %v", err)
	}
	if err := publish(s.ShopID+1, s, 1); !errors.Is(err, ErrIneligible) {
		t.Fatalf("wrong owner: %v", err)
	}
	invalid := s
	invalid.ClaimUntil = invalid.ClaimUntil.Add(time.Millisecond)
	if err := publish(s.ShopID, invalid, 1); !errors.Is(err, ErrIneligible) {
		t.Fatalf("outside sale: %v", err)
	}
	rollback := errors.New("approval rolled back")
	err := db.Transaction(func(tx *gorm.DB) error {
		if err := Assign(ctx, tx, s.ShopID, s, []uint64{1}); err != nil {
			return err
		}
		return rollback
	})
	if !errors.Is(err, rollback) {
		t.Fatal(err)
	}
	if err := publish(s.ShopID, s, 1, 2, 2, 3); err != nil {
		t.Fatal(err)
	}
	if err := publish(s.ShopID, s, 3, 2, 1); err != nil {
		t.Fatal(err)
	}
	if err := publish(s.ShopID, s, 1); !errors.Is(err, ErrConflict) {
		t.Fatalf("changed population: %v", err)
	}
	overlap := s
	overlap.ExperimentID++
	overlap.RequestID = "approval-2"
	if err := publish(s.ShopID, overlap, 1); !errors.Is(err, ErrConflict) {
		t.Fatalf("overlap: %v", err)
	}
	var count int
	if err := db.Raw(`SELECT COUNT(*) FROM growth_assignments a JOIN growth_rules r USING (experiment_id,rule_version)
		WHERE a.experiment_id=? AND r.min_per_arm=16 AND r.time_zone='Asia/Shanghai' AND r.treatment_pct=50`,
		s.ExperimentID).Row().Scan(&count); err != nil || count != 3 {
		t.Fatalf("assignment count %d %v", count, err)
	}
}

package seckill

import (
	"context"
	"crypto/rand"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/common/journalrpc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/paymentsaga"
)

func TestAnalysisDates(t *testing.T) {
	dates, err := AnalysisDates("2024-03-01")
	if err != nil || dates[0] != "2024-02-23" || dates[6] != "2024-02-29" || dates[7] != "2024-03-01" {
		t.Fatal(dates, err)
	}
	for _, bad := range []string{"1000-01-07", "2025-02-29", "2025-1-1"} {
		if _, err := AnalysisDates(bad); !errors.Is(err, ErrRedemptionInvalid) {
			t.Fatal("invalid date accepted")
		}
	}
}

func TestAnalysisHistoryTrade(t *testing.T) {
	f := newGrowthFixture(t, 0)
	const date = "2025-01-02"
	ctx := t.Context()
	if _, err := f.GetShopAnalysisHistory(ctx, f.staff, f.shop, date); !errors.Is(err, ErrRedemptionForbidden) {
		t.Fatal(err)
	}
	dates, err := AnalysisDates(date)
	f.must(err)
	day, err := shanghaiDay(dates[0])
	f.must(err)
	// The first day has a sufficient cohort and a real zero for payments.
	// The next day has a seal but no cohort. Other dates have no seal.
	for i := range 10 {
		f.must(f.db.Exec("INSERT INTO seckill_orders (id,voucher_id,user_id,status,created_at) VALUES (?,?,?,'confirmed',?)", rand.Text(), f.voucher, f.shop+100+uint64(i), day.start).Error)
	}
	f.must(f.db.Exec(`INSERT INTO growth_events(source,event_hash,shop_id,voucher_id,user_id,order_id,occurred_at)
 SELECT 'claimed',UNHEX(SHA2(id,256)),?,voucher_id,user_id,id,created_at FROM seckill_orders WHERE voucher_id=? AND created_at=?`, f.shop, f.voucher, day.start).Error)
	for _, label := range dates[:2] {
		f.must(f.db.Exec("INSERT INTO growth_exposure_coverage(shop_id,business_date,expected_count,sealed_at) VALUES(?,?,0,UTC_TIMESTAMP(3))", f.shop, label).Error)
	}
	t.Cleanup(func() {
		f.must(f.db.Exec("DELETE FROM payment_event_inbox WHERE order_id IN (SELECT id FROM seckill_orders WHERE voucher_id=?)", f.voucher).Error)
	})
	f.must(f.db.Exec(`INSERT INTO payment_event_inbox(event_id,order_id,topic,payload,fingerprint,state)
 SELECT CONCAT(CONVERT(? USING ascii) COLLATE ascii_bin,current_payment_id),id,?,'{}',UNHEX(SHA2(id,256)),'applied'
 FROM seckill_orders WHERE voucher_id=? AND current_payment_id IS NOT NULL`, paymentsaga.Capture+":", paymentsaga.Results, f.voucher).Error)
	pool, err := f.db.DB()
	f.must(err)
	pool.SetMaxOpenConns(1)
	calls := 0
	f.SetJournalReader(dailyReaderFunc(func(ctx context.Context, ids []string) ([]journalrpc.Journal, error) {
		calls++
		if len(ids) != 2 {
			t.Fatal("unexpected payment batch size", len(ids))
		}
		if calls == 2 {
			f.must(f.db.WithContext(ctx).Exec("UPDATE merchant_shops SET version=version+2 WHERE shop_id=?", f.shop).Error)
		}
		return []journalrpc.Journal{dailyTestJournal(1, ids[0], "capture", day.start.AddDate(0, 0, -5)), dailyTestJournal(2, ids[1], "capture", day.start.AddDate(0, 0, -5))}, nil
	}))
	h, err := f.GetShopAnalysisHistory(ctx, f.owner, f.shop, date)
	f.must(err)
	if calls != 1 || !h.Valid() || h.ShopID != f.shop || h.Days[0].Fallback != "" || h.Days[1].Fallback != "small_sample" || h.Days[2].Fallback != "differences" {
		t.Fatalf("unexpected history with %d payment reads: %+v", calls, h)
	}
	if stale, err := f.GetShopAnalysisHistory(ctx, f.owner, f.shop, date); !errors.Is(err, ErrRedemptionForbidden) || len(stale.Days) != 0 {
		t.Fatal("stale analysis history", err)
	}
}

func TestAnalysisHistoryExposuresTrade(t *testing.T) {
	f := newGrowthFixture(t, 0)
	dates, err := AnalysisDates("2025-01-02")
	f.must(err)
	var windows [analysisDays]dailyWindow
	for i, label := range dates {
		windows[i], err = shanghaiDay(label)
		f.must(err)
	}
	cutoff := windows[7].start.Add(time.Hour)
	for _, at := range []time.Time{
		windows[0].start.Add(-time.Millisecond), windows[0].start, windows[0].end.Add(-time.Millisecond),
		windows[1].start, windows[6].end.Add(-time.Millisecond), cutoff, cutoff.Add(time.Millisecond), windows[7].end,
	} {
		f.must(f.db.Exec(`INSERT INTO growth_events(source,event_hash,shop_id,voucher_id,user_id,occurred_at)
			VALUES ('exposure',UNHEX(SHA2(?,256)),?,?,?,?)`, rand.Text(), f.shop, f.voucher, f.owner, at).Error)
	}
	for i, n := range map[int]int{0: 2, 1: 1, 3: 0, 7: 1} {
		seal := cutoff
		if i == 7 {
			seal = cutoff.Add(time.Millisecond)
		}
		f.must(f.db.Exec("INSERT INTO growth_exposure_coverage(shop_id,business_date,expected_count,sealed_at) VALUES(?,?,?,?)", f.shop, dates[i], n, seal).Error)
	}

	tx := f.db.Begin()
	f.must(tx.Error)
	defer tx.Rollback()
	selects := func() int {
		var name string
		var count int
		f.must(tx.Raw("SHOW SESSION STATUS LIKE 'Com_select'").Row().Scan(&name, &count))
		return count
	}
	base := growthSnapshot{cutoff: cutoff}
	before := selects()
	got, err := base.historyExposures(tx, f.shop, dates, windows)
	f.must(err)
	after := selects()
	for i, label := range dates {
		want, err := base.withExposure(tx, f.shop, label, windows[i])
		f.must(err)
		if !reflect.DeepEqual(got[i], want) {
			t.Fatalf("%s: batch exposures %v seal %v; single day %v seal %v", label, got[i].exposures, got[i].exposureSealedAt, want.exposures, want.exposureSealedAt)
		}
	}
	legacy, batched := selects()-after, after-before
	t.Logf("daily SELECTs: %d, batched SELECTs: %d", legacy, batched)
	if batched != 2 || legacy != analysisDays*2 {
		t.Fatal("unexpected exposure query count")
	}
}

package seckill

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/merchantinsight"
	"gorm.io/gorm"
)

const analysisDays = 8

type ShopAnalysisHistory struct {
	ShopID    uint64
	Date      string
	Cutoff    time.Time
	Simulated bool
	Days      []ShopAnalysisDay
}

type ShopAnalysisDay struct {
	Date     string
	Fallback string
	Facts    []merchantinsight.Fact
}

// Calendar labels are independent of elapsed duration across Shanghai DST.
func AnalysisDates(date string) ([analysisDays]string, error) {
	var dates [analysisDays]string
	end, err := time.Parse(time.DateOnly, date)
	if err != nil || end.AddDate(0, 0, 1-analysisDays).Year() < 1000 {
		return dates, ErrRedemptionInvalid
	}
	for i := range dates {
		dates[i] = end.AddDate(0, 0, i+1-analysisDays).Format(time.DateOnly)
	}
	return dates, nil
}

func (h ShopAnalysisHistory) Valid() bool {
	dates, err := AnalysisDates(h.Date)
	if err != nil || h.ShopID == 0 || !h.Simulated || h.Cutoff.IsZero() || len(h.Days) != len(dates) {
		return false
	}
	for i, d := range h.Days {
		if d.Date != dates[i] {
			return false
		}
		switch d.Fallback {
		case "":
			day, err := shanghaiDay(d.Date)
			if err != nil || h.Cutoff.Before(day.end) || !merchantinsight.ValidHistoryFacts(d.Facts) {
				return false
			}
		case "differences", "unsealed", "financial_reversal", "inconsistent", "incomplete", "small_sample":
			if len(d.Facts) != 0 {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func (d ShopDashboard) historyDay(ctx context.Context) ShopAnalysisDay {
	report := merchantinsight.Build(ctx, d.analysisInput(), nil)
	if report.Fallback == "disabled" {
		return ShopAnalysisDay{Date: d.Date, Facts: report.Facts}
	}
	// A gap must not become an observed zero, even for known partial stages.
	return ShopAnalysisDay{Date: d.Date, Fallback: report.Fallback}
}

func (s *Service) GetShopAnalysisHistory(ctx context.Context, actorID, shopID uint64, date string) (ShopAnalysisHistory, error) {
	if !s.growthEnabled {
		return ShopAnalysisHistory{}, ErrRedemptionDisabled
	}
	if actorID == 0 {
		return ShopAnalysisHistory{}, ErrRedemptionForbidden
	}
	dates, err := AnalysisDates(date)
	if err != nil || shopID == 0 {
		return ShopAnalysisHistory{}, ErrRedemptionInvalid
	}
	ctx, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	db := s.db.WithContext(ctx)
	version, err := dailyOwner(db, actorID, shopID)
	if err != nil {
		return ShopAnalysisHistory{}, err
	}
	var windows [analysisDays]dailyWindow
	for i, label := range dates {
		windows[i], err = shanghaiDay(label)
		if err != nil {
			return ShopAnalysisHistory{}, err
		}
	}
	var snaps [analysisDays]growthSnapshot
	err = db.Transaction(func(tx *gorm.DB) error {
		base, err := readGrowthSnapshot(tx, shopID)
		if err != nil {
			return err
		}
		snaps, err = base.historyExposures(tx, shopID, dates, windows)
		return err
	}, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return ShopAnalysisHistory{}, err
	}
	// Each payment attempt appears in a single batch, after releasing Trade.
	journals, available, err := readDailyJournals(ctx, s.journalReader, snaps[0].attempts)
	if err != nil {
		return ShopAnalysisHistory{}, err
	}
	if err := ctx.Err(); err != nil {
		return ShopAnalysisHistory{}, err
	}
	evidence, err := snaps[0].prepareDashboard(shopID, journals, available)
	if err != nil {
		return ShopAnalysisHistory{}, err
	}
	out := ShopAnalysisHistory{ShopID: shopID, Date: date, Simulated: true, Cutoff: snaps[0].cutoff, Days: make([]ShopAnalysisDay, analysisDays)}
	for i, label := range dates {
		if err := ctx.Err(); err != nil {
			return ShopAnalysisHistory{}, err
		}
		d, err := snaps[i].dashboardDay(label, windows[i], evidence)
		if err != nil {
			return ShopAnalysisHistory{}, err
		}
		out.Days[i] = d.historyDay(ctx)
	}
	current, err := dailyOwner(db, actorID, shopID)
	if err != nil {
		return ShopAnalysisHistory{}, err
	}
	if current != version {
		return ShopAnalysisHistory{}, ErrRedemptionForbidden
	}
	return out, nil
}

// Keep the range on idx_growth_day. Bucket only after filtering, using
// Shanghai calendar boundaries rather than a fixed offset or 24-hour stride.
func (base growthSnapshot) historyExposures(tx *gorm.DB, shopID uint64, dates [analysisDays]string, windows [analysisDays]dailyWindow) ([analysisDays]growthSnapshot, error) {
	var snaps [analysisDays]growthSnapshot
	var bucket strings.Builder
	var args []any
	for i, w := range windows {
		snaps[i] = base
		if i < analysisDays-1 {
			fmt.Fprintf(&bucket, "WHEN occurred_at < ? THEN %d ", i)
			args = append(args, w.end)
		}
	}
	fmt.Fprintf(&bucket, "ELSE %d END", analysisDays-1)
	args = append(args, shopID, windows[0].start, windows[analysisDays-1].end, base.cutoff)
	var counts []struct {
		Bucket       int
		Views, Users uint64
	}
	err := tx.Raw("SELECT CASE "+bucket.String()+` AS bucket, COUNT(*) AS views, COUNT(DISTINCT user_id) AS users
		FROM growth_events WHERE shop_id=? AND source='exposure' AND occurred_at>=? AND occurred_at<? AND occurred_at<=?
		GROUP BY bucket`, args...).Scan(&counts).Error
	if err != nil {
		return snaps, err
	}
	for _, c := range counts {
		snaps[c.Bucket].exposures.Count = c.Views
		snaps[c.Bucket].exposures.Users = c.Users
	}

	// DATE is a calendar label. Avoid interpreting it as an instant in the driver timezone.
	var seals []struct {
		Label         string
		ExpectedCount uint64
		SealedAt      time.Time
	}
	err = tx.Raw(`SELECT CAST(business_date AS CHAR) AS label, expected_count, sealed_at
		FROM growth_exposure_coverage WHERE shop_id=? AND business_date IN ? AND sealed_at<=?`,
		shopID, dates[:], base.cutoff).Scan(&seals).Error
	if err != nil {
		return snaps, err
	}
	for _, seal := range seals {
		for i, date := range dates {
			if seal.Label == date {
				snaps[i].expected = &seal.ExpectedCount
				snaps[i].exposureSealedAt = seal.SealedAt
				break
			}
		}
	}
	return snaps, nil
}

package seckill

import (
	"context"
	"strconv"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/merchantinsight"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/platform/traffic/quota"
	"github.com/redis/go-redis/v9"
)

type ShopAnalysis struct {
	ShopID    uint64
	Date      string
	Cutoff    time.Time
	Simulated bool
	Report    merchantinsight.Report
}

// Valid checks the Shanghai business date before accepting a report over RPC.
// Differences take precedence over an unsealed day in the local report.
func (a ShopAnalysis) Valid() bool {
	day, err := shanghaiDay(a.Date)
	return err == nil && a.ShopID != 0 && a.Simulated && !a.Cutoff.IsZero() &&
		(a.Report.Fallback == "unsealed" || a.Report.Fallback == "differences" || !a.Cutoff.Before(day.end)) &&
		merchantinsight.ValidReport(a.Report)
}

func (s *Service) AnalyzeShop(ctx context.Context, actorID, shopID uint64, date string, reviewer merchantinsight.Reviewer) (ShopAnalysis, error) {
	if !s.growthEnabled {
		return ShopAnalysis{}, ErrRedemptionDisabled
	}
	if actorID == 0 {
		return ShopAnalysis{}, ErrRedemptionForbidden
	}
	if shopID == 0 {
		return ShopAnalysis{}, ErrRedemptionInvalid
	}
	if _, err := shanghaiDay(date); err != nil {
		return ShopAnalysis{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	db := s.db.WithContext(ctx)
	version, err := dailyOwner(db, actorID, shopID)
	if err != nil {
		return ShopAnalysis{}, err
	}
	d, err := s.GetShopDashboard(ctx, actorID, shopID, date)
	if err != nil {
		return ShopAnalysis{}, err
	}
	if reviewer != nil {
		reviewer = limitedReviewer{s.redis, actorID, reviewer}
	}
	return reviewDashboard(ctx, d, reviewer, func() error {
		current, err := dailyOwner(db, actorID, shopID)
		if err != nil {
			return err
		}
		if current != version {
			return ErrRedemptionForbidden
		}
		return nil
	})
}

// GetShopDashboard releases its snapshot before returning. Bind both sides
// of the model call to the original grant, even after revoke and re-grant.
func reviewDashboard(ctx context.Context, d ShopDashboard, reviewer merchantinsight.Reviewer, checkOwner func() error) (ShopAnalysis, error) {
	if !d.Simulated {
		return ShopAnalysis{}, ErrRedemptionDisabled
	}
	if err := checkOwner(); err != nil {
		return ShopAnalysis{}, err
	}
	report := merchantinsight.Build(ctx, d.analysisInput(), reviewer)
	if err := checkOwner(); err != nil {
		return ShopAnalysis{}, err
	}
	return ShopAnalysis{ShopID: d.ShopID, Date: d.Date, Cutoff: d.Cutoff, Simulated: d.Simulated, Report: report}, nil
}

func (d ShopDashboard) analysisInput() merchantinsight.Input {
	return merchantinsight.Input{
		Occurred: d.Occurred, Cohort: d.Cohort, Differences: len(d.Differences) > 0, Simulated: d.Simulated,
		ClosedAndSealed: d.exposureSealedAfterClose,
	}
}

// Build calls this only for eligible snapshots. Share one minute of quota
// per owner across shops and replicas, independently of checkout limits.
type limitedReviewer struct {
	cache *redis.Client
	actor uint64
	next  merchantinsight.Reviewer
}

func (r limitedReviewer) Review(ctx context.Context, facts []merchantinsight.Fact) ([]merchantinsight.Suggestion, error) {
	retry, err := quota.Take(ctx, r.cache, "merchant_analysis_owner", strconv.FormatUint(r.actor, 10), 1)
	if err != nil {
		return nil, err
	}
	if retry > 0 {
		return nil, merchantinsight.ErrRateLimited
	}
	return r.next.Review(ctx, facts)
}

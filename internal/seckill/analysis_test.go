package seckill

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/common/journalrpc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/growth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/merchantinsight"
	"github.com/redis/go-redis/v9"
)

type analysisReviewerFunc func(context.Context, []merchantinsight.Fact) ([]merchantinsight.Suggestion, error)

func (f analysisReviewerFunc) Review(ctx context.Context, facts []merchantinsight.Fact) ([]merchantinsight.Suggestion, error) {
	return f(ctx, facts)
}

func TestAnalyzeShopGuards(t *testing.T) {
	s := &Service{}
	_, err := s.AnalyzeShop(t.Context(), 42, 7, "2025-01-02", nil)
	if !errors.Is(err, ErrRedemptionDisabled) {
		t.Fatal(err)
	}
	s.growthEnabled = true
	_, err = s.AnalyzeShop(t.Context(), 0, 7, "2025-01-02", nil)
	if !errors.Is(err, ErrRedemptionForbidden) {
		t.Fatal(err)
	}
	_, err = s.AnalyzeShop(t.Context(), 42, 7, "2025-02-29", nil)
	if !errors.Is(err, ErrRedemptionInvalid) {
		t.Fatal(err)
	}
}

func TestAnalyzeShopRecheck(t *testing.T) {
	d := ShopDashboard{ShopID: 7, Date: "2025-01-02", Cutoff: time.Now(), Simulated: true, exposureSealedAfterClose: true,
		Occurred: growth.Funnel{NetCents: new(int64), NetRedemptions: new(int64), Refunded: &growth.Metric{}, FinancialReversal: &growth.Metric{}},
		Cohort:   growth.Funnel{Claimed: &growth.Metric{Users: 12, Count: 12}, Captured: &growth.Metric{Users: 10, Count: 10}, Redeemed: &growth.Metric{Users: 8, Count: 8}, DenominatorUsers: new(uint64(12)), FinancialReversal: &growth.Metric{}},
	}
	d.Simulated = false
	if row, err := reviewDashboard(t.Context(), d, nil, func() error { return nil }); !errors.Is(err, ErrRedemptionDisabled) || row.ShopID != 0 {
		t.Fatal("real payment snapshot entered analysis")
	}
	d.Simulated = true
	for _, tc := range []struct {
		denyAt, calls  int
		unsealed, diff bool
		fallback       string
	}{
		{1, 0, false, false, ""}, {2, 1, false, false, ""}, {0, 1, false, false, ""}, {0, 0, true, false, "unsealed"}, {0, 0, false, true, "differences"},
	} {
		d.exposureSealedAfterClose = !tc.unsealed
		d.Differences = nil
		if tc.diff {
			d.Differences = []GrowthDifference{{OrderRef: "secret"}}
		}
		checks, calls := 0, 0
		r := analysisReviewerFunc(func(ctx context.Context, facts []merchantinsight.Fact) ([]merchantinsight.Suggestion, error) {
			calls++
			return []merchantinsight.Suggestion{{Key: "refunds", Question: "退款是否集中在特定券种？"}}, nil
		})
		row, err := reviewDashboard(t.Context(), d, r, func() error {
			checks++
			if checks == tc.denyAt {
				return ErrRedemptionForbidden
			}
			return nil
		})
		if calls != tc.calls {
			t.Fatalf("unexpected review count %d", calls)
		}
		if tc.denyAt != 0 {
			if !errors.Is(err, ErrRedemptionForbidden) || row.ShopID != 0 || len(row.Report.Facts) != 0 {
				t.Fatal("stale grant disclosed analysis")
			}
		} else if err != nil || checks != 2 || row.ShopID != 7 || row.Report.Fallback != tc.fallback || !merchantinsight.ValidReport(row.Report) {
			t.Fatal("invalid analysis or missing authorization check", err, row.Report.Fallback)
		}
	}
}

type analysisQuotaHook struct {
	key     string
	offline bool
}

func (h *analysisQuotaHook) DialHook(next redis.DialHook) redis.DialHook { return next }
func (h *analysisQuotaHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}
func (h *analysisQuotaHook) ProcessHook(_ redis.ProcessHook) redis.ProcessHook {
	return func(_ context.Context, cmd redis.Cmder) error {
		if h.offline {
			return errors.New("quota offline")
		}
		key := cmd.Args()[3].(string)
		if !strings.HasPrefix(key, "traffic:limit:merchant_analysis_owner:") {
			return errors.New("wrong policy")
		}
		var retry int64
		if key == h.key {
			retry = 60
		}
		h.key = key
		cmd.(*redis.Cmd).SetVal(retry)
		return nil
	}
}
func TestAnalysisOwnerQuota(t *testing.T) {
	cache := redis.NewClient(&redis.Options{})
	defer cache.Close()
	hook := &analysisQuotaHook{}
	cache.AddHook(hook)
	calls := 0
	r := limitedReviewer{cache, 42, analysisReviewerFunc(func(context.Context, []merchantinsight.Fact) ([]merchantinsight.Suggestion, error) {
		calls++
		return nil, nil
	})}
	if _, err := r.Review(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Review(t.Context(), nil); !errors.Is(err, merchantinsight.ErrRateLimited) {
		t.Fatal("repeated request allowed")
	}
	r.actor++
	if _, err := r.Review(t.Context(), nil); err != nil || calls != 2 {
		t.Fatal("owner quotas not isolated")
	}
	hook.offline = true
	if _, err := r.Review(t.Context(), nil); err == nil || calls != 2 {
		t.Fatal("model invoked despite quota outage")
	}
}

func TestAnalyzeShopTrade(t *testing.T) {
	f := newGrowthFixture(t, 0)
	const date = "2025-01-02"
	if _, err := f.AnalyzeShop(t.Context(), f.staff, f.shop, date, nil); !errors.Is(err, ErrRedemptionForbidden) {
		t.Fatal("staff accessed analysis", err)
	}
	row, err := f.AnalyzeShop(t.Context(), f.owner, f.shop, date, nil)
	f.must(err)
	if row.ShopID != f.shop || row.Date != date || row.Report.Source != "local" || !merchantinsight.ValidReport(row.Report) {
		t.Fatal("owner analysis unavailable")
	}

	// Force a re-grant while Payment is consulted. One connection also
	// verifies the read snapshot was released before the external read.
	pool, err := f.db.DB()
	f.must(err)
	pool.SetMaxOpenConns(1)
	f.SetJournalReader(dailyReaderFunc(func(ctx context.Context, _ []string) ([]journalrpc.Journal, error) {
		f.must(f.db.WithContext(ctx).Exec("UPDATE merchant_shops SET version=version+2 WHERE shop_id=?", f.shop).Error)
		return nil, nil
	}))
	if stale, err := f.AnalyzeShop(t.Context(), f.owner, f.shop, date, nil); !errors.Is(err, ErrRedemptionForbidden) || stale.ShopID != 0 {
		t.Fatal("re-granted owner received an old snapshot", err)
	}
}

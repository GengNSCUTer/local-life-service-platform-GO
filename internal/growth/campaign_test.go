package growth

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"net/netip"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	driver "github.com/go-sql-driver/mysql"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func TestAuditAttemptParams(t *testing.T) {
	db, err := gorm.Open(mysql.New(mysql.Config{SkipInitializeWithVersion: true}), &gorm.Config{
		DisableAutomaticPing: true, DryRun: true, Logger: logger.Discard,
	})
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	attempt := [16]byte{0, 1, 2, 3, 15: 255}
	a := campaignAttempt{actor: 7, action: "preview", input: CampaignConfirmation{
		RequestID: "private-request", Form: CampaignForm{ShopID: 9, ExperimentID: 42, RuleVersion: 3},
	}}
	result := a.recordPending(db, attempt)
	if result.Error != nil {
		t.Fatal(result.Error)
	}
	query := strings.ReplaceAll(result.Statement.SQL.String(), "`", "")
	want := "INSERT INTO growth_campaign_audit (attempt_id,actor_id,request_hash,shop_id,experiment_id,rule_version,action,result) VALUES (?,?,?,?,?,?,?,?)"
	key := sha256.Sum256([]byte(a.input.RequestID))
	params := []any{attempt[:], a.actor, key[:], uint64(9), uint64(42), uint64(3), "preview", "pending"}
	if query != want || !reflect.DeepEqual(result.Statement.Vars, params) {
		t.Fatalf("pending audit: %s (%d bound parameters)", query, len(result.Statement.Vars))
	}
}

func TestCampaignBinding(t *testing.T) {
	_, s := assistantSample(t)
	p := campaignPolicy{Rules: s.rules, OriginalCents: 2500, HistoricalVariance: 1, MinimumDifference: 1,
		ValidFrom: s.rules.StartsAt.Add(-24 * time.Hour), Active: true}
	a := campaignAttempt{actor: 7, ownerVersion: 2, requestHash: sha256.Sum256([]byte("request")), formHash: sha256.Sum256([]byte("form"))}
	ids := []uint64{4, 7, 11}
	want, err := a.content(p, ids)
	if err != nil {
		t.Fatal(err)
	}
	for _, edit := range []func(*campaignAttempt, *campaignPolicy, []uint64){
		func(a *campaignAttempt, _ *campaignPolicy, _ []uint64) { a.actor++ },
		func(a *campaignAttempt, _ *campaignPolicy, _ []uint64) { a.ownerVersion++ },
		func(a *campaignAttempt, _ *campaignPolicy, _ []uint64) { a.requestHash[0]++ },
		func(a *campaignAttempt, _ *campaignPolicy, _ []uint64) { a.formHash[0]++ },
		func(_ *campaignAttempt, p *campaignPolicy, _ []uint64) { p.OriginalCents++ },
		func(_ *campaignAttempt, p *campaignPolicy, _ []uint64) { p.HistoricalVariance++ },
		func(_ *campaignAttempt, p *campaignPolicy, _ []uint64) { p.MinimumDifference++ },
		func(_ *campaignAttempt, p *campaignPolicy, _ []uint64) { p.Rules.RuleVersion++ },
		func(_ *campaignAttempt, p *campaignPolicy, _ []uint64) { p.Rules.ReferenceExperimentID++ },
		func(_ *campaignAttempt, p *campaignPolicy, _ []uint64) { p.Rules.Date = "2026-12-29" },
		func(_ *campaignAttempt, _ *campaignPolicy, ids []uint64) { ids[2]++ },
	} {
		copyAttempt, policy, population := a, p, append([]uint64(nil), ids...)
		edit(&copyAttempt, &policy, population)
		if got, err := copyAttempt.content(policy, population); err != nil || got == want {
			t.Fatal("unbound policy field", err)
		}
	}
	row := campaignApproval{nonce: make([]byte, 16), contentHash: want[:]}
	id, digest := row.proof()
	row.nonce[0]++
	nextID, nextDigest := row.proof()
	if len(id) != 32 || len(digest) != 64 || nextID == id || nextDigest == digest {
		t.Fatal("approval proof did not bind random nonce")
	}
}

func campaignDB(t *testing.T) *gorm.DB {
	t.Helper()
	dsn := os.Getenv("HMDP_CAMPAIGN_TEST_DSN")
	if dsn == "" {
		t.Skip("set HMDP_CAMPAIGN_TEST_DSN to isolated split p10trade through migration 036")
	}
	cfg, err := driver.ParseDSN(dsn)
	if err != nil || cfg.Net != "tcp" || cfg.DBName != "p10trade" || !cfg.ParseTime || cfg.Loc != time.UTC {
		t.Fatal("requires isolated UTC p10trade with parseTime=true")
	}
	addr, err := netip.ParseAddrPort(cfg.Addr)
	if err != nil || !addr.Addr().IsLoopback() || addr.Port() == 0 {
		t.Fatal("requires loopback TCP")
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

type campaignFixture struct {
	db   *gorm.DB
	spec ExperimentSpec
	form CampaignForm
}

func (f campaignFixture) exec(t *testing.T, query string, args ...any) {
	t.Helper()
	if err := f.db.Exec(query, args...).Error; err != nil {
		t.Fatal(err)
	}
}

func newCampaign(t *testing.T) campaignFixture {
	t.Helper()
	db := campaignDB(t)
	s := seedExperiment(t, db)
	f := campaignFixture{db: db, spec: s}
	t.Cleanup(func() {
		for _, q := range []string{
			"DELETE FROM growth_campaign_audit WHERE experiment_id=?",
			"DELETE FROM growth_campaign_approvals WHERE experiment_id=?",
			"DELETE FROM growth_campaign_candidates WHERE experiment_id=?",
			"DELETE FROM growth_campaign_policies WHERE experiment_id=?",
		} {
			if err := db.Exec(q, s.ExperimentID).Error; err != nil {
				t.Error(err)
			}
		}
	})
	f.exec(t, `INSERT INTO growth_campaign_policies
		(experiment_id,shop_id,voucher_id,rule_version,segment,original_cents,starts_at,claim_until,observe_until,
		historical_variance,minimum_difference,dashboard_date,expires_at)
		VALUES (?,?,?,?,?,?,?,?,?,?,?,UTC_DATE()-INTERVAL 2 DAY,?)`, s.ExperimentID, s.ShopID, s.VoucherID, s.RuleVersion,
		s.Segment, s.OriginalCents, s.StartsAt, s.ClaimUntil, s.ObserveUntil, s.HistoricalVariance, s.MinimumDifference, s.StartsAt)
	f.exec(t, `INSERT INTO growth_campaign_candidates (experiment_id,user_id) VALUES (?,98),(?,2),(?,13)`,
		s.ExperimentID, s.ExperimentID, s.ExperimentID)
	r, err := ReadCampaignRules(t.Context(), db, s.ShopID, s.ShopID, s.ExperimentID)
	if err != nil || r.RuleVersion != s.RuleVersion || r.BudgetCents != BudgetCents || r.ReferenceExperimentID != 0 {
		t.Fatal("invalid public rules", r, err)
	}
	f.form = r.Form()
	f.form.StartsAt = f.form.StartsAt.Add(time.Minute)
	f.form.ClaimUntil = f.form.ClaimUntil.Add(-time.Minute)
	return f
}

func (f campaignFixture) confirm(t *testing.T, request string) CampaignConfirmation {
	t.Helper()
	p, err := Preview(t.Context(), f.db, f.spec.ShopID, request, f.form)
	if err != nil || p.Form != f.form || p.RequestID != request || p.OriginalCents != f.spec.OriginalCents ||
		len(p.ApprovalID) != 32 || len(p.Digest) != 64 || !p.ExpiresAt.Before(f.form.StartsAt) {
		t.Fatal("invalid preview", err)
	}
	raw, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	for _, private := range []string{"ownerVersion", "userId", "candidate", "historicalVariance", "minimumDifference", "nonce"} {
		if strings.Contains(string(raw), private) {
			t.Fatal("leaked private policy", private)
		}
	}
	return CampaignConfirmation{RequestID: request, Form: p.Form, ApprovalID: p.ApprovalID, Digest: p.Digest, Confirmed: true}
}

func (f campaignFixture) count(t *testing.T, query string, want int) {
	t.Helper()
	var n int
	if err := f.db.Raw(query, f.spec.ExperimentID).Row().Scan(&n); err != nil || n != want {
		t.Fatalf("count %d want %d: %s %v", n, want, query, err)
	}
}

func (f campaignFixture) unpublished(t *testing.T) {
	t.Helper()
	for _, q := range []string{
		"SELECT COUNT(*) FROM growth_experiments WHERE id=?",
		"SELECT COUNT(*) FROM growth_rules WHERE experiment_id=?",
		"SELECT COUNT(*) FROM growth_assignments WHERE experiment_id=?",
		"SELECT COUNT(*) FROM growth_campaign_approvals WHERE experiment_id=? AND published_at IS NOT NULL",
		"SELECT COUNT(*) FROM growth_campaign_audit WHERE experiment_id=? AND result IN ('published','pending')",
	} {
		f.count(t, q, 0)
	}
}

func TestCampaignConcurrentReplay(t *testing.T) {
	f := newCampaign(t)
	ctx := t.Context()
	c := f.confirm(t, "same-request")
	if retry := f.confirm(t, c.RequestID); retry != c {
		t.Fatal("duplicate preview changed proof")
	}
	if _, err := ReplayCampaign(ctx, f.db, f.spec.ShopID, c); !errors.Is(err, ErrIneligible) {
		t.Fatal("receipt before publication", err)
	}
	f.unpublished(t)
	const n = 10
	type result struct {
		receipt CampaignReceipt
		err     error
	}
	results := make(chan result, n)
	start := make(chan struct{})
	for range n {
		go func() {
			<-start
			r, err := Publish(ctx, f.db, f.spec.ShopID, c)
			results <- result{r, err}
		}()
	}
	close(start)
	var want CampaignReceipt
	for i := range n {
		got := <-results
		if i == 0 {
			want = got.receipt
		}
		if got.err != nil || got.receipt != want || got.receipt.PublishedAt.IsZero() || got.receipt.RequestID != c.RequestID ||
			got.receipt.ShopID != f.spec.ShopID || got.receipt.ExperimentID != f.spec.ExperimentID || got.receipt.RuleVersion != f.form.RuleVersion {
			t.Errorf("inconsistent receipt %+v", got)
		}
	}
	f.count(t, "SELECT COUNT(*) FROM growth_campaign_approvals WHERE experiment_id=? AND published_at IS NOT NULL", 1)
	f.count(t, "SELECT COUNT(*) FROM growth_campaign_audit WHERE experiment_id=? AND result='published'", 1)
	f.count(t, "SELECT COUNT(*) FROM growth_campaign_audit WHERE experiment_id=? AND action='publish' AND result='replayed'", n-1)
	f.count(t, "SELECT COUNT(*) FROM growth_assignments WHERE experiment_id=? AND user_id IN (2,13,98)", 3)
	f.count(t, "SELECT COUNT(*) FROM growth_assignments WHERE experiment_id=?", 3)
	var from, until, observe time.Time
	err := f.db.Raw("SELECT starts_at,claim_until,observe_until FROM growth_experiments WHERE id=?", f.spec.ExperimentID).
		Row().Scan(&from, &until, &observe)
	if err != nil || from != f.form.StartsAt || until != f.form.ClaimUntil || observe != f.form.ObserveUntil {
		t.Fatal("approved window was not frozen", err)
	}
	f.exec(t, "UPDATE growth_campaign_policies SET active=FALSE WHERE experiment_id=?", f.spec.ExperimentID)
	for _, retry := range []func(context.Context, *gorm.DB, uint64, CampaignConfirmation) (CampaignReceipt, error){ReplayCampaign, Publish} {
		r, err := retry(ctx, f.db, f.spec.ShopID, c)
		if err != nil || r != want {
			t.Fatal("missing original receipt", err)
		}
		bad := c
		bad.Form.ClaimUntil = bad.Form.ClaimUntil.Add(-time.Millisecond)
		if _, err := retry(ctx, f.db, f.spec.ShopID, bad); !errors.Is(err, ErrConflict) {
			t.Fatal("altered replay", err)
		}
	}
	f.exec(t, "UPDATE merchant_shops SET version=version+1 WHERE shop_id=?", f.spec.ShopID)
	if _, err := ReplayCampaign(ctx, f.db, f.spec.ShopID, c); !errors.Is(err, ErrIneligible) {
		t.Fatal("old grant replayed receipt", err)
	}
	if _, err := Publish(ctx, f.db, f.spec.ShopID, c); !errors.Is(err, ErrIneligible) {
		t.Fatal("old grant replayed publication", err)
	}
}

func TestCampaignRejectsUnconfirmedAndChangedInput(t *testing.T) {
	f := newCampaign(t)
	ctx, owner := t.Context(), f.spec.ShopID
	if _, err := ReadCampaignRules(ctx, f.db, owner+1, owner, f.spec.ExperimentID); !errors.Is(err, ErrIneligible) {
		t.Fatal("another actor read policy", err)
	}
	if _, err := Preview(ctx, f.db, owner+1, "foreign", f.form); !errors.Is(err, ErrIneligible) {
		t.Fatal("another actor previewed", err)
	}
	bad := f.form
	bad.BudgetCents++
	if _, err := Preview(ctx, f.db, owner, "high-budget", bad); !errors.Is(err, ErrInvalidExperiment) {
		t.Fatal("excessive budget", err)
	}
	c := f.confirm(t, "confirm")
	if _, err := Preview(ctx, f.db, owner, c.RequestID, bad); !errors.Is(err, ErrConflict) {
		t.Fatal("reused preview ID for different content", err)
	}
	for _, tc := range []struct {
		edit func(*CampaignConfirmation)
		err  error
	}{
		{func(c *CampaignConfirmation) { c.Confirmed = false }, ErrInvalidExperiment},
		{func(c *CampaignConfirmation) { c.Digest = strings.Repeat("x", 64) }, ErrConflict},
		{func(c *CampaignConfirmation) { c.ApprovalID = strings.Repeat("x", 32) }, ErrConflict},
		{func(c *CampaignConfirmation) { c.RequestID = "unpreviewed" }, ErrIneligible},
		{func(c *CampaignConfirmation) { c.Form.DiscountCents++ }, ErrConflict},
		{func(c *CampaignConfirmation) { c.Form.ClaimUntil = c.Form.ClaimUntil.Add(-time.Minute) }, ErrConflict},
	} {
		changed := c
		tc.edit(&changed)
		if r, err := Publish(ctx, f.db, owner, changed); !errors.Is(err, tc.err) || r != (CampaignReceipt{}) {
			t.Fatal("bad confirmation", err)
		}
	}
	if _, err := Publish(ctx, f.db, owner+1, c); !errors.Is(err, ErrIneligible) {
		t.Fatal("cross-owner publication", err)
	}
	f.unpublished(t)
	f.count(t, "SELECT COUNT(*) FROM growth_campaign_audit WHERE experiment_id=? AND result='conflict'", 5)
	f.count(t, "SELECT COUNT(*) FROM growth_campaign_audit WHERE experiment_id=? AND result='denied'", 3)
	f.count(t, "SELECT COUNT(*) FROM growth_campaign_audit WHERE experiment_id=? AND result='invalid'", 2)
}

func TestCampaignRechecksTrustedFacts(t *testing.T) {
	for _, tc := range []struct {
		name, mutation string
		want           error
	}{
		{"candidate removed", "DELETE FROM growth_campaign_candidates WHERE experiment_id=? AND user_id=13", ErrConflict},
		{"candidate added", "INSERT INTO growth_campaign_candidates (experiment_id,user_id) VALUES (?,99)", ErrConflict},
		{"budget policy version", "UPDATE growth_campaign_policies SET rule_version=rule_version+1 WHERE experiment_id=?", ErrConflict},
		{"price policy", "UPDATE growth_campaign_policies SET original_cents=1600 WHERE experiment_id=?", ErrConflict},
		{"statistics", "UPDATE growth_campaign_policies SET historical_variance=2 WHERE experiment_id=?", ErrConflict},
		{"disabled", "UPDATE growth_campaign_policies SET active=FALSE WHERE experiment_id=?", ErrIneligible},
		{"revoked", "UPDATE merchant_shops SET active=FALSE,version=version+1 WHERE shop_id=?", ErrIneligible},
		{"regranted", "UPDATE merchant_shops SET version=version+2 WHERE shop_id=?", ErrIneligible},
		{"expired approval", `UPDATE growth_campaign_approvals SET created_at=UTC_TIMESTAMP(3)-INTERVAL 6 MINUTE,
			expires_at=UTC_TIMESTAMP(3)-INTERVAL 1 MINUTE WHERE experiment_id=?`, ErrApprovalExpired},
		{"expired policy", `UPDATE growth_campaign_policies SET valid_from=UTC_TIMESTAMP(3)-INTERVAL 1 HOUR,
			expires_at=UTC_TIMESTAMP(3)-INTERVAL 1 MINUTE WHERE experiment_id=?`, ErrApprovalExpired},
		{"real price", `UPDATE tb_voucher SET pay_value=2000 WHERE shop_id=?`, ErrIneligible},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newCampaign(t)
			c := f.confirm(t, "current")
			// seedExperiment uses the same synthetic shop and experiment ID.
			f.exec(t, tc.mutation, f.spec.ExperimentID)
			if _, err := Publish(t.Context(), f.db, f.spec.ShopID, c); !errors.Is(err, tc.want) {
				t.Fatal("changed facts accepted or wrong reason", err)
			}
			f.unpublished(t)
			var result string
			err := f.db.Raw("SELECT result FROM growth_campaign_audit WHERE experiment_id=? AND action='publish'",
				f.spec.ExperimentID).Row().Scan(&result)
			if err != nil || result != campaignFailure(tc.want) {
				t.Fatal("rejection missing from audit", result, err)
			}
		})
	}
}

func TestCampaignRollbackAfterAssign(t *testing.T) {
	f := newCampaign(t)
	c := f.confirm(t, "rollback")
	abort := errors.New("injected receipt write failure")
	// Hook only this test's private GORM pool. Fail after P9 inserted the
	// assignments, but before approval consumption and success auditing.
	callback := f.db.Callback().Raw()
	err := callback.Before("gorm:raw").Register("campaign:test-receipt", func(tx *gorm.DB) {
		if strings.HasPrefix(tx.Statement.SQL.String(), "UPDATE growth_campaign_approvals SET published_at=") {
			tx.AddError(abort)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Publish(t.Context(), f.db, f.spec.ShopID, c); !errors.Is(err, abort) {
		t.Fatal("receipt write did not roll back publication", err)
	}
	f.unpublished(t)
	f.count(t, "SELECT COUNT(*) FROM growth_campaign_audit WHERE experiment_id=? AND result='failed'", 1)
	if err := callback.Remove("campaign:test-receipt"); err != nil {
		t.Fatal(err)
	}
	if _, err := Publish(t.Context(), f.db, f.spec.ShopID, c); err != nil {
		t.Fatal("rolled-back request could not be retried", err)
	}
	f.count(t, "SELECT COUNT(*) FROM growth_assignments WHERE experiment_id=?", 3)
}

func TestCampaignCompetingApprovals(t *testing.T) {
	f := newCampaign(t)
	first := f.confirm(t, "first")
	second := f.confirm(t, "second")
	if first.ApprovalID == second.ApprovalID || first.Digest == second.Digest {
		t.Fatal("independent approvals share proof")
	}
	ctx := t.Context()
	start := make(chan struct{})
	results := make(chan error, 2)
	for _, c := range []CampaignConfirmation{first, second} {
		go func() {
			<-start
			_, err := Publish(ctx, f.db, f.spec.ShopID, c)
			results <- err
		}()
	}
	close(start)
	a, b := <-results, <-results
	if !(a == nil && errors.Is(b, ErrConflict) || b == nil && errors.Is(a, ErrConflict)) {
		t.Fatal("expected one publication and one conflict", a, b)
	}
	f.count(t, "SELECT COUNT(*) FROM growth_campaign_approvals WHERE experiment_id=? AND published_at IS NOT NULL", 1)
	f.count(t, "SELECT COUNT(*) FROM growth_campaign_audit WHERE experiment_id=? AND result='published'", 1)
	f.count(t, "SELECT COUNT(*) FROM growth_campaign_audit WHERE experiment_id=? AND result='conflict'", 1)
	f.count(t, "SELECT COUNT(*) FROM growth_assignments WHERE experiment_id=?", 3)
}

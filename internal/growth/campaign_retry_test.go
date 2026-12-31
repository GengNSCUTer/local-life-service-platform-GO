package growth

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"

	driver "github.com/go-sql-driver/mysql"
	"gorm.io/gorm"
)

func TestCampaignTargetSale(t *testing.T) {
	f := newCampaign(t)
	ctx, owner := t.Context(), f.spec.ShopID
	r, err := ReadCampaignRules(ctx, f.db, owner, owner, f.spec.ExperimentID)
	if err != nil {
		t.Fatal(err)
	}
	check := func(want bool) {
		t.Helper()
		got, err := CheckCampaignSale(ctx, f.db, owner, r)
		if err != nil || got != want {
			t.Fatalf("target availability=%v want=%v err=%v", got, want, err)
		}
	}
	check(true)
	if ok, err := CheckCampaignSale(ctx, f.db, owner+1, r); ok || !errors.Is(err, ErrIneligible) {
		t.Fatal("sale hint disclosed to another owner", err)
	}
	stale := r
	stale.RuleVersion++
	if ok, err := CheckCampaignSale(ctx, f.db, owner, stale); ok || !errors.Is(err, ErrConflict) {
		t.Fatal("sale checked against a changed policy", err)
	}
	id := r.VoucherID
	f.exec(t, "UPDATE tb_voucher SET pay_value=pay_value+1 WHERE id=?", id)
	check(false)
	f.exec(t, "UPDATE tb_voucher SET pay_value=pay_value-1 WHERE id=?", id)
	f.exec(t, "UPDATE seckill_activities SET remaining_stock=0 WHERE id=?", id)
	check(false)
	f.exec(t, "UPDATE seckill_activities SET stock_buckets=2 WHERE id=?", id)
	f.exec(t, "INSERT INTO seckill_stock_buckets (voucher_id,bucket,total_stock,remaining_stock) VALUES (?,0,50,1)", id)
	check(false)
	f.exec(t, "INSERT INTO seckill_stock_buckets (voucher_id,bucket,total_stock,remaining_stock) VALUES (?,1,50,0)", id)
	check(true)
	f.exec(t, "UPDATE seckill_stock_buckets SET remaining_stock=0 WHERE voucher_id=?", id)
	check(false)
	f.unpublished(t)
}

// Exercise concurrent first publication under the normal MySQL isolation
// level. Distinct shops can still hit the same empty experiment index gap.
func TestCampaignConcurrentShops(t *testing.T) {
	first, second := newCampaign(t), newCampaign(t)
	ctx := t.Context()
	start := make(chan struct{})
	results := make(chan error, 2)
	confirmations := [2]CampaignConfirmation{first.confirm(t, "shared-id"), second.confirm(t, "shared-id")}
	for i, f := range []campaignFixture{first, second} {
		go func() {
			<-start
			_, err := Publish(ctx, f.db, f.spec.ShopID, confirmations[i])
			results <- err
		}()
	}
	close(start)
	for range 2 {
		if err := <-results; err != nil {
			t.Error(err)
		}
	}
	for _, f := range []campaignFixture{first, second} {
		f.count(t, "SELECT COUNT(*) FROM growth_campaign_audit WHERE experiment_id=? AND action='publish'", 1)
		f.count(t, "SELECT COUNT(*) FROM growth_assignments WHERE experiment_id=?", 3)
	}
}

// Inject a statement failure at the last audit write, after P9 enrollment.
// GORM rolls back every such transaction before the next callback starts.
func TestCampaignDeadlockRetry(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		number                 uint16
		failures, wantAttempts int
		revoke                 bool
	}{
		{"retry", 1213, 1, 2, false},
		{"bounded", 1213, 10, 3, false},
		{"lock wait timeout", 1205, 1, 1, false},
		{"lost connection", 2013, 1, 1, false},
		{"grant changed", 1213, 1, 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newCampaign(t)
			c := f.confirm(t, "retry")
			attempts, owners := 0, 0
			if err := f.db.Callback().Raw().Before("gorm:raw").Register("campaign:deadlock", func(tx *gorm.DB) {
				if strings.HasPrefix(tx.Statement.SQL.String(), "UPDATE growth_campaign_audit SET") && tx.Statement.Vars[1] == "published" {
					attempts++
					if attempts <= tc.failures {
						tx.AddError(&driver.MySQLError{Number: tc.number})
					}
				}
			}); err != nil {
				t.Fatal(err)
			}
			if err := f.db.Callback().Row().Before("gorm:row").Register("campaign:grant", func(tx *gorm.DB) {
				if strings.HasPrefix(tx.Statement.SQL.String(), "SELECT version FROM merchant_shops") {
					owners++
					if tc.revoke && attempts == 1 && owners == 3 {
						f.exec(t, "UPDATE merchant_shops SET version=version+1 WHERE shop_id=?", f.spec.ShopID)
					}
				}
			}); err != nil {
				t.Fatal(err)
			}
			r, err := Publish(t.Context(), f.db, f.spec.ShopID, c)
			if attempts != tc.wantAttempts {
				t.Fatalf("attempts=%d want=%d err=%v", attempts, tc.wantAttempts, err)
			}
			f.count(t, "SELECT COUNT(*) FROM growth_campaign_audit WHERE experiment_id=? AND action='publish'", 1)
			if tc.revoke {
				if !errors.Is(err, ErrIneligible) {
					t.Fatal("retry reused a stale grant", err)
				}
			} else if tc.failures >= attempts {
				var mysqlErr *driver.MySQLError
				if !errors.As(err, &mysqlErr) || mysqlErr.Number != tc.number {
					t.Fatal("wrong terminal error", err)
				}
			} else {
				// Both the approval and Assign check the grant on each try.
				if err != nil || owners != 2*attempts || r.ExperimentID != f.spec.ExperimentID {
					t.Fatal("retry did not restart from owner authorization", owners, err)
				}
				f.count(t, "SELECT COUNT(*) FROM growth_assignments WHERE experiment_id=?", 3)
				return
			}
			if r != (CampaignReceipt{}) {
				t.Fatal("stale receipt from a rolled-back attempt")
			}
			f.unpublished(t)
		})
	}
}

// Simulate an ambiguous COMMIT response containing the same numeric error
// as a statement deadlock. A replay can recognize the already committed row.
type campaignCommitPool struct {
	*sql.DB
	commits int
}

func (p *campaignCommitPool) BeginTx(ctx context.Context, opts *sql.TxOptions) (gorm.ConnPool, error) {
	tx, err := p.DB.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return &campaignCommitTx{Tx: tx, pool: p}, nil
}

type campaignCommitTx struct {
	*sql.Tx
	pool *campaignCommitPool
}

func (tx *campaignCommitTx) Commit() error {
	tx.pool.commits++
	if err := tx.Tx.Commit(); err != nil {
		return err
	}
	return &driver.MySQLError{Number: 1213}
}

func TestCampaignNeverRetriesCommit(t *testing.T) {
	f := newCampaign(t)
	c := f.confirm(t, "commit")
	sqlDB, err := f.db.DB()
	if err != nil {
		t.Fatal(err)
	}
	pool := &campaignCommitPool{DB: sqlDB}
	db := f.db.Session(&gorm.Session{NewDB: true, Initialized: true})
	db.Statement.ConnPool = pool
	r, err := Publish(t.Context(), db, f.spec.ShopID, c)
	var mysqlErr *driver.MySQLError
	if !errors.As(err, &mysqlErr) || mysqlErr.Number != 1213 || pool.commits != 1 || r != (CampaignReceipt{}) {
		t.Fatal("ambiguous COMMIT was retried", pool.commits, err)
	}
	f.count(t, "SELECT COUNT(*) FROM growth_campaign_audit WHERE experiment_id=? AND result='published'", 1)
	if _, err := ReplayCampaign(t.Context(), f.db, f.spec.ShopID, c); err != nil {
		t.Fatal("receipt lost after committed transaction", err)
	}
}

func TestCampaignExpiryAfterAudit(t *testing.T) {
	for _, mode := range []string{"preview", "preview retry", "publish", "published receipt"} {
		t.Run(mode, func(t *testing.T) {
			f := newCampaign(t)
			ctx, owner := t.Context(), f.spec.ShopID
			var c CampaignConfirmation
			if mode != "preview" {
				c = f.confirm(t, "expiry")
			}
			var original CampaignReceipt
			if mode == "published receipt" {
				var err error
				original, err = Publish(ctx, f.db, owner, c)
				if err != nil {
					t.Fatal(err)
				}
			}
			// Advance only the next database clock read after the terminal
			// audit UPDATE. Earlier assignment and approval checks pass.
			finished, advanced := false, false
			if err := f.db.Callback().Raw().After("gorm:raw").Register("campaign:audit", func(tx *gorm.DB) {
				if strings.HasPrefix(tx.Statement.SQL.String(), "UPDATE growth_campaign_audit SET") {
					finished = true
				}
			}); err != nil {
				t.Fatal(err)
			}
			if err := f.db.Callback().Row().Before("gorm:row").Register("campaign:late-clock", func(tx *gorm.DB) {
				if finished && tx.Statement.SQL.String() == "SELECT UTC_TIMESTAMP(3)" {
					tx.Statement.SQL.WriteString(" + INTERVAL 6 MINUTE")
					advanced = true
				}
			}); err != nil {
				t.Fatal(err)
			}
			var err error
			switch mode {
			case "preview", "preview retry":
				_, err = Preview(ctx, f.db, owner, "expiry", f.form)
			case "publish":
				_, err = Publish(ctx, f.db, owner, c)
			case "published receipt":
				r, err := Publish(ctx, f.db, owner, c)
				if err != nil || r != original || !finished || advanced {
					t.Fatal("historical receipt was treated as a new publication", err)
				}
				return
			}
			if !advanced || !errors.Is(err, ErrApprovalExpired) {
				t.Fatal("expiry after audit was not checked", advanced, err)
			}
			f.unpublished(t)
			f.count(t, "SELECT COUNT(*) FROM growth_campaign_audit WHERE experiment_id=? AND result='expired'", 1)
			if mode == "preview" {
				f.count(t, "SELECT COUNT(*) FROM growth_campaign_approvals WHERE experiment_id=?", 0)
			}
		})
	}
}

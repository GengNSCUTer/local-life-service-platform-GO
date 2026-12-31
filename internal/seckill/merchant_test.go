package seckill

import (
	"errors"
	"strings"
	"testing"

	"gorm.io/gorm"
)

func TestMerchantStaffInput(t *testing.T) {
	// A nil database catches accidental access to a legacy or disabled schema.
	ctx := t.Context()
	for _, migrated := range []bool{false, true} {
		s := &Service{redemptionSchema: migrated}
		if _, err := s.SetMerchantStaff(ctx, 1, 2, 3, true, "key"); !errors.Is(err, ErrRedemptionDisabled) {
			t.Fatalf("disabled staff access: %v", err)
		}
	}
	s := &Service{redemptionSchema: true, redemptionEnabled: true}
	for _, key := range []string{"", ".", "..", "a b", "a,b", strings.Repeat("k", 129)} {
		if _, err := s.SetMerchantStaff(ctx, 1, 2, 3, false, key); !errors.Is(err, ErrRedemptionInvalid) {
			t.Fatalf("invalid key: %v", err)
		}
	}
	for _, tc := range []struct {
		actor, shop, target uint64
		want                error
	}{
		{0, 1, 2, ErrRedemptionForbidden},
		{1, 2, 1, ErrRedemptionForbidden},
		{1, 0, 2, ErrRedemptionInvalid},
		{1, 2, 0, ErrRedemptionInvalid},
	} {
		if _, err := s.SetMerchantStaff(ctx, tc.actor, tc.shop, tc.target, true, "key"); !errors.Is(err, tc.want) {
			t.Fatalf("got %v, want %v", err, tc.want)
		}
	}
}

func merchantFixture(t *testing.T) *redemptionFixture {
	t.Helper()
	f := newRedemptionFixture(t, 0, true)
	t.Cleanup(func() {
		for _, table := range []string{"merchant_authorization_audit", "merchant_staff"} {
			if err := f.db.Exec("DELETE FROM "+table+" WHERE shop_id IN (?,?)", f.shop, f.shop+1).Error; err != nil {
				t.Errorf("clean up %s: %v", table, err)
			}
		}
	})
	return f
}

func TestMerchantStaffReplay(t *testing.T) {
	f := merchantFixture(t)
	ctx := t.Context()
	target := f.staff + 1
	for _, tc := range []struct {
		key     string
		active  bool
		version uint64
		result  string
	}{
		{"never", false, 0, "unchanged"},
		{"grant", true, 1, "changed"},
		{"grant-again", true, 1, "unchanged"},
		{"revoke", false, 2, "changed"},
		{"revoke-again", false, 2, "unchanged"},
		{"grant", true, 1, "changed"},
		{"regrant", true, 3, "changed"},
		{"revoke", false, 2, "changed"},
	} {
		got, err := f.SetMerchantStaff(ctx, f.owner, f.shop, target, tc.active, tc.key)
		f.must(err)
		want := StaffAuthorization{ShopID: f.shop, UserID: target, RequestID: tc.key, Active: tc.active, Version: tc.version, Result: tc.result}
		if got != want {
			t.Fatalf("got %+v, want %+v", got, want)
		}
		if tc.key == "never" {
			f.check(0, "SELECT COUNT(*) FROM merchant_staff WHERE shop_id=? AND user_id=?", f.shop, target)
		}
	}
	f.check(1, "SELECT COUNT(*) FROM merchant_staff WHERE shop_id=? AND user_id=? AND active AND version=3", f.shop, target)
	f.check(6, "SELECT COUNT(*) FROM merchant_authorization_audit WHERE actor_id=? AND shop_id=? AND target_user_id=?", f.owner, f.shop, target)
	f.check(1, `SELECT COUNT(*) FROM merchant_authorization_audit WHERE actor_id=? AND request_id='revoke'
		AND action='revoke_staff' AND version=2 AND result='changed' AND created_at IS NOT NULL`, f.owner)

	for _, tc := range []struct {
		actor, shop, user uint64
		active            bool
		want              error
	}{
		{f.owner, f.shop + 1, target, true, ErrRedemptionConflict},
		{f.owner, f.shop, f.staff, true, ErrRedemptionConflict},
		{f.owner, f.shop, target, false, ErrRedemptionConflict},
		{f.staff, f.shop, target, true, ErrRedemptionForbidden},
		{f.owner, f.shop + 2, target, true, ErrRedemptionForbidden},
	} {
		_, err := f.SetMerchantStaff(ctx, tc.actor, tc.shop, tc.user, tc.active, "grant")
		if !errors.Is(err, tc.want) {
			t.Fatalf("got %v, want %v", err, tc.want)
		}
	}
	// A disabled shop and an old owner cannot retrieve even an old success.
	f.must(f.db.Exec("UPDATE merchant_shops SET active=false,version=version+1 WHERE shop_id=?", f.shop).Error)
	assertDenied := func() {
		t.Helper()
		if _, err := f.SetMerchantStaff(ctx, f.owner, f.shop, target, true, "grant"); !errors.Is(err, ErrRedemptionForbidden) {
			t.Fatalf("replayed without ownership: %v", err)
		}
	}
	assertDenied()
	f.must(f.db.Exec("UPDATE merchant_shops SET active=true,owner_id=?,version=version+1 WHERE shop_id=?", f.staff, f.shop).Error)
	assertDenied()
	// A different actor may independently use the same request ID.
	out, err := f.SetMerchantStaff(ctx, f.staff, f.shop, target, false, "grant")
	f.must(err)
	if out.Active || out.Version != 4 {
		t.Fatalf("incorrect new owner operation: %+v", out)
	}
	f.must(f.db.Exec("UPDATE merchant_shops SET owner_id=?,version=version+1 WHERE shop_id=?", f.owner, f.shop).Error)
	out, err = f.SetMerchantStaff(ctx, f.owner, f.shop, target, true, "grant")
	f.must(err)
	if !out.Active || out.Version != 1 {
		t.Fatalf("incorrect replay after rebinding: %+v", out)
	}
	f.check(1, "SELECT COUNT(*) FROM merchant_staff WHERE shop_id=? AND user_id=? AND NOT active AND version=4", f.shop, target)
}

func TestMerchantStaffConcurrentKeys(t *testing.T) {
	f := merchantFixture(t)
	type result struct {
		out StaffAuthorization
		err error
	}
	const n = 8
	start := make(chan struct{})
	results := make(chan result, n)
	ctx := t.Context()
	for i := range n {
		go func() {
			<-start
			out, err := f.SetMerchantStaff(ctx, f.owner, f.shop+uint64(i%2), f.staff+1, true, "race")
			results <- result{out, err}
		}()
	}
	close(start)
	var winner StaffAuthorization
	var wins int
	for range n {
		r := <-results
		if r.err == nil {
			if wins > 0 && r.out != winner {
				t.Errorf("inconsistent replay: %+v vs %+v", r.out, winner)
			}
			winner = r.out
			wins++
		} else if !errors.Is(r.err, ErrRedemptionConflict) {
			t.Errorf("unexpected concurrent grant error: %v", r.err)
		}
	}
	if wins != n/2 || !winner.Active || winner.Version != 1 || winner.Result != "changed" {
		t.Fatalf("unexpected winner %+v (%d grants)", winner, wins)
	}
	f.check(1, "SELECT COUNT(*) FROM merchant_authorization_audit WHERE actor_id=? AND request_id='race' AND shop_id=?", f.owner, winner.ShopID)
	f.check(1, "SELECT COUNT(*) FROM merchant_staff WHERE shop_id IN (?,?) AND user_id=?", f.shop, f.shop+1, f.staff+1)
}

// Commit a revoke and re-grant in separate transactions just before the
// scan locks its grant. No sleeps or scheduler assumptions are needed.
func TestMerchantStaffRevokeDuringScan(t *testing.T) {
	f := merchantFixture(t)
	ctx := t.Context()
	code := f.code(0)
	changed := false
	f.must(f.db.Callback().Query().After("gorm:query").Register("test:replace_grant", func(tx *gorm.DB) {
		if _, ok := tx.Statement.Dest.(*entitlement); !ok || changed {
			return
		}
		changed = true
		if _, err := f.SetMerchantStaff(ctx, f.owner, f.shop, f.staff, false, "revoke"); err != nil {
			tx.AddError(err)
			return
		}
		_, err := f.SetMerchantStaff(ctx, f.owner, f.shop, f.staff, true, "restore")
		if err != nil {
			tx.AddError(err)
		}
	}))
	if _, err := f.RedeemVoucher(ctx, f.staff, f.shop, code, "scan"); !changed || !errors.Is(err, ErrRedemptionForbidden) {
		t.Fatalf("stale scan: changed=%t err=%v", changed, err)
	}
	f.check(0, "SELECT COUNT(*) FROM redemption_receipts WHERE shop_id=?", f.shop)
	_, err := f.RedeemVoucher(ctx, f.staff, f.shop, code, "scan")
	f.must(err)
	f.check(1, "SELECT COUNT(*) FROM redemption_receipts WHERE shop_id=? AND authorization_version=9", f.shop)
	_, err = f.SetMerchantStaff(ctx, f.owner, f.shop, f.staff, false, "final")
	f.must(err)
	if _, err := f.GetRedemptionReceipt(ctx, f.staff, "scan"); !errors.Is(err, ErrRedemptionForbidden) {
		t.Fatalf("revoked user read receipt: %v", err)
	}
}

package growth

import (
	"crypto/rand"
	"testing"
	"time"
)

// Exercise the all-voucher scope with legacy, unsnapshotted prices and no
// exposure events. The isolated fixture rolls the entire replay back.
func TestEstimateReceiptScopeMySQL(t *testing.T) {
	db := experimentDB(t)
	s, other, foreign := seedExperiment(t, db), seedExperiment(t, db), seedExperiment(t, db)
	tx := db.Begin()
	if tx.Error != nil {
		t.Fatal(tx.Error)
	}
	defer tx.Rollback()
	exec := func(q string, args ...any) {
		t.Helper()
		if err := tx.Exec(q, args...).Error; err != nil {
			t.Fatal(err)
		}
	}
	const buyer = uint64(41)
	if err := Assign(t.Context(), tx, s.ShopID, s, []uint64{buyer}); err != nil {
		t.Fatal(err)
	}
	// Monday and Tuesday in Shanghai, with both endpoints tested.
	start := time.Date(2025, 1, 6, 6, 0, 0, 0, time.UTC)
	end := start.Add(48 * time.Hour)
	exec(`UPDATE growth_experiments SET published_at=?,starts_at=?,claim_until=?,observe_until=? WHERE id=?`,
		start.Add(-time.Hour), start, start.Add(time.Hour), end, s.ExperimentID)
	exec("UPDATE tb_voucher SET shop_id=? WHERE id=?", s.ShopID, other.VoucherID)
	exec("UPDATE voucher_redemption_rules SET shop_id=? WHERE voucher_id=?", s.ShopID, other.VoucherID)
	receipt := func(shop, voucher, user uint64, when time.Time) string {
		t.Helper()
		order, payment := rand.Text(), rand.Text()
		exec(`INSERT INTO seckill_orders(id,user_id,voucher_id,status,created_at,current_payment_id,payment_status)
			VALUES(?,?,?,'confirmed',?,?,'paid')`, order, user, voucher, when, payment)
		exec(`INSERT INTO trade_payment_attempts(order_id,payment_id,amount,status) VALUES(?,?,1500,'captured')`, order, payment)
		exec(`INSERT INTO voucher_entitlements(order_id,payment_id,user_id,shop_id,voucher_id,valid_from,valid_until,status,issued_at,redeemed_at)
			VALUES(?,?,?,?,?,?,?,'redeemed',?,?)`, order, payment, user, shop, voucher, start.Add(-time.Hour), end.Add(time.Hour), when, when)
		exec(`INSERT INTO redemption_receipts(entitlement_id,shop_id,actor_id,request_id,authorization_role,authorization_version,redeemed_at)
			SELECT id,shop_id,?,?,'owner',1,redeemed_at FROM voucher_entitlements WHERE order_id=?`, shop, rand.Text(), order)
		return order
	}
	receipt(s.ShopID, s.VoucherID, buyer, start)
	second := receipt(s.ShopID, other.VoucherID, buyer, start.Add(24*time.Hour))
	receipt(foreign.ShopID, foreign.VoucherID, buyer, start)
	receipt(s.ShopID, s.VoucherID, buyer+1, start)
	receipt(s.ShopID, s.VoucherID, buyer, end)
	receipt(s.ShopID, s.VoucherID, buyer, start.Add(-time.Millisecond))
	read := func() Report {
		t.Helper()
		snap, err := ReadExperimentSnapshot(tx, s.ShopID, s.ExperimentID)
		if err != nil {
			t.Fatal(err)
		}
		r, err := Estimate(t.Context(), snap)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	r := read()
	c, a := r.Control, r.Treatment
	if c.Users+a.Users != 1 || c.ObservedExposedUsers+a.ObservedExposedUsers != 0 || c.RedeemedUsers+a.RedeemedUsers != 1 ||
		c.OffPeak+a.OffPeak != 2 || c.AllDay+a.AllDay != 2 || c.PaidCents+a.PaidCents != 3000 || c.SubsidyCents+a.SubsidyCents != 0 {
		t.Fatalf("wrong shop, window or cohort: %+v", r)
	}
	exec("UPDATE trade_payment_attempts SET status='refunded' WHERE order_id=?", second)
	r = read()
	if r.Control.OffPeak+r.Treatment.OffPeak != 1 || r.Control.PaidCents+r.Treatment.PaidCents != 1500 {
		t.Fatalf("replay after refund: %+v", r)
	}
}

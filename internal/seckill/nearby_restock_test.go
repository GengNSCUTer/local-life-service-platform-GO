package seckill

import (
	"errors"
	"testing"
	"time"

	"gorm.io/gorm"
)

// The first page is committed before the merchant pauses. The remaining
// recipient must not receive a stale alert, even after the sale reopens.
func testNearbyRestockEligibility(t *testing.T) {
	f := newRestockFixture(t)
	ctx := t.Context()
	v, u := f.voucher, f.shop+100
	// Probe the batch read independently of the subscription queue lock.
	f.must(f.redemptionTransaction(ctx, func(tx *gorm.DB) error {
		_, eligible, err := activeRestockSale(tx, v)
		f.must(err)
		if !eligible {
			t.Fatal("new fixture must be eligible")
		}
		checkNearbyControlLocks(t, f)
		return nil
	}))
	a := f.reserveBuyer(f.shop+10, true)
	b := f.reserveBuyer(f.shop+11, true)
	for i := range restockBatchSize + 1 {
		f.subscribe(u+uint64(i), 1)
	}
	f.cancelBuyer(a)
	f.dispatch()
	f.check(restockBatchSize, "SELECT COUNT(*) FROM restock_alerts WHERE voucher_id=?", v)
	f.check(1, "SELECT COUNT(*) FROM restock_events WHERE order_id=? AND status='pending' AND cursor_seq=?", a.ID, restockBatchSize)
	f.must(f.db.Exec("UPDATE merchant_shops SET active=FALSE WHERE shop_id=?", f.shop).Error)
	f.dispatch()
	f.check(1, "SELECT COUNT(*) FROM restock_events WHERE order_id=? AND status='expired' AND cursor_seq=?", a.ID, restockBatchSize)
	f.must(f.db.Exec("UPDATE merchant_shops SET active=TRUE WHERE shop_id=?", f.shop).Error)

	c := f.reserveBuyer(f.shop+12, true)
	f.assertInventory(0)
	click := func(s *Service, id uint64, want bool) time.Time {
		t.Helper()
		page, err := s.ListRestockAlerts(ctx, id, 0)
		f.must(err)
		if len(page.Alerts) != 1 || page.Alerts[0].VoucherID != v {
			t.Fatalf("inbox %+v", page)
		}
		got, err := s.ClickRestockAlert(ctx, id, page.Alerts[0].ID)
		f.must(err)
		if got.ClickedAt == nil || got.SoldOutAtClick == nil || *got.SoldOutAtClick != want {
			t.Fatalf("click %+v, want soldOutAtClick=%t", got, want)
		}
		return *got.ClickedAt
	}
	soldOut := click(f.Service, u, true)
	for i, change := range []struct {
		query        string
		id           uint64
		closed, open any
	}{
		{"UPDATE merchant_shops SET active=? WHERE shop_id=?", f.shop, false, true},
		{"UPDATE tb_voucher SET status=? WHERE id=?", v, 2, 1},
		{"UPDATE voucher_stock_init_tasks SET status=? WHERE voucher_id=?", v, "pending", "ready"},
		{"UPDATE tb_voucher SET type=? WHERE id=?", v, 0, 1},
		{"UPDATE tb_voucher SET pay_value=? WHERE id=?", v, 0, 500},
	} {
		f.must(f.db.Exec(change.query, change.closed, change.id).Error)
		user := u + 1 + uint64(i)
		state, err := f.GetRestockSubscription(ctx, user, v)
		f.must(err)
		if !state.Active || state.Version != 1 {
			t.Fatalf("lost subscription %+v", state)
		}
		state, err = f.UnsubscribeRestock(ctx, user, v)
		f.must(err)
		if state.Active {
			t.Fatal("unable to unsubscribe")
		}
		for _, id := range []uint64{user, u + 100} {
			if _, err = f.SubscribeRestock(ctx, id, v); !errors.Is(err, ErrRestockConflict) {
				t.Fatalf("subscribed during %s: %v", change.query, err)
			}
		}
		if !click(f.Service, u, true).Equal(soldOut) {
			t.Fatal("existing click changed while sale was closed")
		}
		closed := click(f.Service, user, false)
		f.must(f.db.Exec(change.query, change.open, change.id).Error)
		if !click(f.Service, user, false).Equal(closed) {
			t.Fatal("existing click changed upon reopening")
		}
	}
	paused := New(f.db, nil, f.logger, time.Minute, Admission{}, f.layout)
	f.must(paused.EnablePayment(ctx, true, time.Hour))
	f.must(paused.EnableRedemption(ctx))
	f.must(paused.EnableRestock(ctx))
	click(paused, u+10, false)
	click(f.Service, u+10, false)

	// Closing a voucher must not block stock returns or keep retrying old events.
	f.must(f.db.Exec("UPDATE tb_voucher SET status=2 WHERE id=?", v).Error)
	f.cancelBuyer(b)
	f.cancelBuyer(c)
	f.dispatch()
	f.dispatch()
	f.check(3, "SELECT COUNT(*) FROM restock_events WHERE voucher_id=? AND status='expired'", v)
	f.check(0, "SELECT COUNT(*) FROM restock_events WHERE voucher_id=? AND status='pending'", v)
	f.check(restockBatchSize, "SELECT COUNT(*) FROM restock_alerts WHERE voucher_id=?", v)
	f.assertInventory(2)
}

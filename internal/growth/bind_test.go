package growth

import (
	"crypto/rand"
	"database/sql"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	driver "github.com/go-sql-driver/mysql"
	"gorm.io/gorm"
)

// At the first assignment read, another connection must already be
// excluded from the activity, but still free to lock this user's offer.
// NOWAIT makes the ordering observable without sleep-based scheduling.
func checkOfferLockOrder(t *testing.T, f claimFixture, user uint64, o Offer) {
	t.Helper()
	const name = "test:offer_lock_order"
	var checks, claims int
	probe := func(tx *gorm.DB) {
		sqlText := tx.Statement.SQL.String()
		if strings.Contains(sqlText, "FROM seckill_order_claims") && strings.Contains(sqlText, "FOR SHARE") {
			claims++
		}
		if !strings.Contains(sqlText, "JOIN growth_assignments") {
			return
		}
		checks++
		if checks == 1 && claims != 1 {
			t.Error("assignment locked before buyer claim read")
		}
		other := f.db.Begin()
		if other.Error != nil {
			t.Error(other.Error)
			return
		}
		defer other.Rollback()
		var id uint64
		err := other.Raw("SELECT id FROM seckill_activities WHERE id=? FOR UPDATE NOWAIT", o.VoucherID).Row().Scan(&id)
		var lock *driver.MySQLError
		if !errors.As(err, &lock) || lock.Number != 3572 {
			t.Errorf("activity not locked before assignment: %v", err)
		}
		if err := other.Raw("SELECT user_id FROM growth_offers WHERE offer_id=? FOR UPDATE NOWAIT", o.OfferID).Row().Scan(&id); err != nil || id != user {
			t.Errorf("offer locked before assignment: %v", err)
		}
	}
	if err := f.db.Callback().Row().Before("gorm:row").Register(name, probe); err != nil {
		t.Fatal(err)
	}
	defer f.db.Callback().Row().Remove(name)
	if retry, err := Claim(t.Context(), f.db, user, f.req); err != nil || retry != o {
		t.Fatalf("claim retry: %v", err)
	}
	err := f.db.Transaction(func(tx *gorm.DB) error {
		_, err := CheckOfferTx(tx, o.VoucherID, user, o.OfferID, o.RuleVersion)
		return err
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil || checks != 2 {
		t.Fatalf("offer lock probes=%d: %v", checks, err)
	}
}

func TestOfferBindingSerializesAndRollsBack(t *testing.T) {
	f := liveClaims(t)
	s, user := f.spec, f.buyers[0]
	o, err := Claim(t.Context(), f.db, user, f.req)
	if err != nil {
		t.Fatal(err)
	}
	checkOfferLockOrder(t, f, user, o)
	abort := errors.New("rollback after binding")
	bind := func(id string, buyer, version uint64, rollback bool) error {
		return f.db.Transaction(func(tx *gorm.DB) error {
			if err := tx.Exec(`INSERT INTO seckill_orders (id,voucher_id,user_id,status,created_at)
				VALUES (?,?,?,'confirmed',UTC_TIMESTAMP(3))`, id, s.VoucherID, buyer).Error; err != nil {
				return err
			}
			if err := BindOfferTx(tx, id, s.VoucherID, buyer, o.OfferID, version); err != nil {
				return err
			}
			if rollback {
				return abort
			}
			return nil
		}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	}
	for _, bad := range [][2]uint64{{user + 1, o.RuleVersion}, {user, o.RuleVersion - 1}} {
		if err := bind(rand.Text(), bad[0], bad[1], false); !errors.Is(err, ErrIneligible) {
			t.Fatalf("mismatched bind: %v", err)
		}
	}
	if err := bind(rand.Text(), user, o.RuleVersion, true); !errors.Is(err, abort) {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		err := f.db.Exec("DELETE FROM growth_order_bindings WHERE offer_id=?", o.OfferID).Error
		if err != nil {
			t.Error(err)
		}
	})
	results := make(chan error, 2)
	start := make(chan struct{})
	for range 2 {
		go func() { <-start; results <- bind(rand.Text(), user, o.RuleVersion, false) }()
	}
	close(start)
	a, b := <-results, <-results
	if !((a == nil && errors.Is(b, ErrConflict)) || (b == nil && errors.Is(a, ErrConflict))) {
		t.Fatalf("competing bindings: %v / %v", a, b)
	}
	var n int
	err = f.db.Raw(`SELECT COUNT(*) FROM growth_order_bindings b JOIN seckill_orders o ON o.id=b.order_id
		WHERE o.voucher_id=? AND o.original_cents=1500 AND o.payable_cents=1000`, s.VoucherID).Row().Scan(&n)
	if err != nil || n != 1 {
		t.Fatalf("bindings %d: %v", n, err)
	}
	f.checkBudget(t, 1)
}

func TestAssignSameShopNetReceipts(t *testing.T) {
	db := experimentDB(t)
	target, history, other := seedExperiment(t, db), seedExperiment(t, db), seedExperiment(t, db)
	now, err := tradeNow(db)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		segment Segment
		want    []uint64
	}{
		{NewCustomer, []uint64{1, 2, 3}}, {Recall, []uint64{4, 6}}, {OffPeak, []uint64{1, 2, 3, 4, 5, 6}},
	} {
		t.Run(string(tc.segment), func(t *testing.T) {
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
			s := target
			s.Segment = tc.segment
			exec("UPDATE tb_voucher SET shop_id=? WHERE id=?", s.ShopID, history.VoucherID)
			exec("UPDATE voucher_redemption_rules SET shop_id=? WHERE voucher_id=?", s.ShopID, history.VoucherID)
			exec("INSERT INTO growth_operators (shop_id,actor_id) VALUES (?,?)", s.ShopID, s.ShopID)
			receipt := func(shop, voucher, user uint64, days int, reverse bool) {
				order, payment := rand.Text(), rand.Text()
				when := now.AddDate(0, 0, -days)
				exec(`INSERT INTO seckill_orders (id,voucher_id,user_id,status,created_at,payment_status,current_payment_id)
					VALUES (?,?,?,'confirmed',?,'paid',?)`, order, voucher, user, when, payment)
				exec(`INSERT INTO trade_payment_attempts (order_id,payment_id,amount,status) VALUES (?,?,1500,'captured')`, order, payment)
				exec(`INSERT INTO voucher_entitlements (order_id,payment_id,user_id,shop_id,voucher_id,valid_from,valid_until,status,issued_at,redeemed_at)
					VALUES (?,?,?,?,?,?,?,'redeemed',?,?)`, order, payment, user, shop, voucher, when.Add(-time.Hour), when.Add(time.Hour), when, when)
				var id uint64
				if err := tx.Raw("SELECT LAST_INSERT_ID()").Row().Scan(&id); err != nil {
					t.Fatal(err)
				}
				exec(`INSERT INTO redemption_receipts (entitlement_id,shop_id,actor_id,request_id,authorization_role,authorization_version,redeemed_at)
					VALUES (?,?,?,?,'owner',1,?)`, id, shop, shop, order, when)
				if reverse {
					exec(`INSERT INTO redemption_after_sales (entitlement_id,shop_id,kind,version,actor_id,operator_version,request_hash,created_at)
						VALUES (?,?,'reversed',1,?,1,UNHEX(SHA2(?,256)),?)`, id, shop, shop, order, when.Add(time.Hour))
				}
			}
			receipt(other.ShopID, other.VoucherID, 2, 1, false)
			receipt(s.ShopID, history.VoucherID, 3, 1, true)
			receipt(s.ShopID, history.VoucherID, 4, 31, false)
			receipt(s.ShopID, history.VoucherID, 5, 1, false)
			receipt(s.ShopID, history.VoucherID, 6, 35, false)
			receipt(s.ShopID, history.VoucherID, 6, 3, true)
			ids := []uint64{1, 2, 3, 4, 5, 6}
			if err := Assign(t.Context(), tx, s.ShopID, s, ids); err != nil {
				t.Fatal(err)
			}
			// Later redemption must not expel a new user on an approval replay.
			receipt(s.ShopID, history.VoucherID, 1, 1, false)
			if err := Assign(t.Context(), tx, s.ShopID, s, ids); err != nil {
				t.Fatal(err)
			}
			var got []uint64
			err := tx.Raw("SELECT user_id FROM growth_assignments WHERE experiment_id=? ORDER BY user_id", s.ExperimentID).Scan(&got).Error
			if err != nil || !slices.Equal(got, tc.want) {
				t.Fatalf("assigned %v, want %v: %v", got, tc.want, err)
			}
		})
	}
}

// Establish an old approval snapshot, commit a receipt and a reversal from
// a second connection, then publish in the original transaction.
func TestAssignCurrentRead(t *testing.T) {
	db := experimentDB(t)
	s := seedExperiment(t, db)
	s.Segment = NewCustomer
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		for _, q := range []string{
			"DELETE FROM redemption_after_sales WHERE shop_id=?",
			"DELETE FROM growth_operators WHERE shop_id=?",
			"DELETE FROM redemption_receipts WHERE shop_id=?",
			"DELETE FROM voucher_entitlements WHERE shop_id=?",
		} {
			if err := db.Exec(q, s.ShopID).Error; err != nil {
				t.Error(err)
			}
		}
		if err := db.Exec(`DELETE p FROM trade_payment_attempts p JOIN seckill_orders o ON o.id=p.order_id WHERE o.voucher_id=?`, s.VoucherID).Error; err != nil {
			t.Error(err)
		}
	})
	when := s.StartsAt.Add(-90 * time.Minute)
	receipt := func(tx *gorm.DB, user uint64) uint64 {
		order, payment := rand.Text(), rand.Text()
		must(tx.Exec(`INSERT INTO seckill_orders (id,voucher_id,user_id,status,created_at,payment_status,current_payment_id)
			VALUES (?,?,?,'confirmed',?,'paid',?)`, order, s.VoucherID, user, when, payment).Error)
		must(tx.Exec("INSERT INTO trade_payment_attempts (order_id,payment_id,amount,status) VALUES (?,?,1500,'captured')", order, payment).Error)
		must(tx.Exec(`INSERT INTO voucher_entitlements (order_id,payment_id,user_id,shop_id,voucher_id,valid_from,valid_until,status,issued_at,redeemed_at)
			VALUES (?,?,?,?,?,?,?,'redeemed',?,?)`, order, payment, user, s.ShopID, s.VoucherID, when, s.ObserveUntil, when, when).Error)
		var id uint64
		must(tx.Raw("SELECT LAST_INSERT_ID()").Row().Scan(&id))
		must(tx.Exec(`INSERT INTO redemption_receipts (entitlement_id,shop_id,actor_id,request_id,authorization_role,authorization_version,redeemed_at)
			VALUES (?,?,?,?,'owner',1,?)`, id, s.ShopID, s.ShopID, order, when).Error)
		return id
	}
	var reversed uint64
	must(db.Transaction(func(tx *gorm.DB) error { reversed = receipt(tx, 2); return nil }))
	approval := db.Begin(&sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	must(approval.Error)
	defer approval.Rollback()
	checkSnapshot := func() {
		var count int
		must(approval.Raw("SELECT COUNT(*) FROM redemption_receipts WHERE shop_id=?", s.ShopID).Row().Scan(&count))
		if count != 1 {
			t.Fatalf("unexpected approval snapshot: %d", count)
		}
	}
	checkSnapshot()
	must(db.Transaction(func(tx *gorm.DB) error {
		receipt(tx, 1)
		must(tx.Exec("INSERT INTO growth_operators (shop_id,actor_id) VALUES (?,?)", s.ShopID, s.ShopID).Error)
		return tx.Exec(`INSERT INTO redemption_after_sales (entitlement_id,shop_id,kind,version,actor_id,operator_version,request_hash,created_at)
			VALUES (?,?,'reversed',1,?,1,UNHEX(SHA2(?,256)),?)`, reversed, s.ShopID, s.ShopID, rand.Text(), when.Add(time.Minute)).Error
	}))
	checkSnapshot()
	must(Assign(t.Context(), approval, s.ShopID, s, []uint64{1, 2, 3}))
	var users []uint64
	must(approval.Raw("SELECT user_id FROM growth_assignments WHERE experiment_id=? ORDER BY user_id", s.ExperimentID).Scan(&users).Error)
	if !slices.Equal(users, []uint64{2, 3}) {
		t.Fatalf("used stale history: %v", users)
	}
}

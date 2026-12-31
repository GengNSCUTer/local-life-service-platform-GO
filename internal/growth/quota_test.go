package growth

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"gorm.io/gorm"
)

func TestClaimWindow(t *testing.T) {
	s := testSpec(time.Now().UTC().Truncate(time.Millisecond), 1)
	if s.open(s.StartsAt.Add(-time.Millisecond)) || !s.open(s.StartsAt) ||
		!s.open(s.ClaimUntil.Add(-time.Millisecond)) || s.open(s.ClaimUntil) || s.open(s.ObserveUntil) {
		t.Fatal("expected half-open claim window")
	}
	req := ClaimRequest{1, 2, 3}
	for _, bad := range []ClaimRequest{{0, 2, 3}, {1, 0, 3}, {1, 2, 0}} {
		if _, err := Claim(t.Context(), &gorm.DB{}, 1, bad); !errors.Is(err, ErrIneligible) {
			t.Fatal(err)
		}
	}
	if _, err := Claim(t.Context(), &gorm.DB{}, 0, req); !errors.Is(err, ErrIneligible) {
		t.Fatal(err)
	}
}

type claimFixture struct {
	db      *gorm.DB
	spec    ExperimentSpec
	req     ClaimRequest
	buyers  []uint64
	control uint64
}

func liveClaims(t *testing.T) claimFixture {
	t.Helper()
	db := experimentDB(t)
	s := seedExperiment(t, db)
	s.Segment = NewCustomer
	f := claimFixture{db: db, spec: s, req: ClaimRequest{s.ExperimentID, s.VoucherID, s.RuleVersion}}
	var ids []uint64
	for id := uint64(1); len(f.buyers) < 61 || f.control == 0; id++ {
		ids = append(ids, id)
		if assignedArm(s.ShopID, s.ExperimentID, id) == Treatment {
			f.buyers = append(f.buyers, id)
		} else {
			f.control = id
		}
	}
	if err := db.Transaction(func(tx *gorm.DB) error { return Assign(t.Context(), tx, s.ShopID, s, ids) }); err != nil {
		t.Fatal(err)
	}
	f.rejected(t, f.buyers[0], f.req)
	// Synthetic historical replay in this private fixture only. The public
	// transaction has no clock override, and cannot backdate publication.
	f.exec(t, `UPDATE growth_experiments SET published_at=UTC_TIMESTAMP(3)-INTERVAL 30 MINUTE,
		starts_at=UTC_TIMESTAMP(3)-INTERVAL 15 MINUTE WHERE id=?`, s.ExperimentID)
	return f
}

func (f claimFixture) exec(t *testing.T, query string, args ...any) {
	t.Helper()
	if err := f.db.Exec(query, args...).Error; err != nil {
		t.Fatal(err)
	}
}

func (f claimFixture) rejected(t *testing.T, user uint64, req ClaimRequest) {
	t.Helper()
	if o, err := Claim(t.Context(), f.db, user, req); !errors.Is(err, ErrIneligible) || o != (Offer{}) {
		t.Fatalf("unexpected eligibility for %d: %v", user, err)
	}
}

func (f claimFixture) checkBudget(t *testing.T, want int) {
	t.Helper()
	var count, cents, offers, users, total int
	err := f.db.Raw(`SELECT e.reserved_count,e.reserved_cents,COUNT(o.offer_id),COUNT(DISTINCT o.user_id),
		COALESCE(SUM(o.discount_cents),0) FROM growth_experiments e
		LEFT JOIN growth_offers o ON e.id=o.experiment_id WHERE e.id=?
		GROUP BY e.id,e.reserved_count,e.reserved_cents`, f.spec.ExperimentID).Row().Scan(&count, &cents, &offers, &users, &total)
	if err != nil || count != want || offers != want || users != want || cents != want*500 || total != cents {
		t.Fatalf("ledger count=%d offers=%d users=%d reserved=%d total=%d: %v", count, offers, users, cents, total, err)
	}
	t.Logf("quota users=%d offers=%d reserved_cents=%d ledger_cents=%d", users, offers, cents, total)
}

type claimResult struct {
	user  uint64
	offer Offer
	err   error
}

func (f claimFixture) concurrent(t *testing.T, users []uint64) []claimResult {
	t.Helper()
	ctx := t.Context()
	start := make(chan struct{})
	results := make(chan claimResult, len(users))
	for _, u := range users {
		go func() {
			<-start
			o, err := Claim(ctx, f.db, u, f.req)
			results <- claimResult{u, o, err}
		}()
	}
	close(start)
	out := make([]claimResult, len(users))
	for i := range out {
		out[i] = <-results
	}
	return out
}

func TestClaimConcurrentQuota(t *testing.T) {
	f := liveClaims(t)
	rollback := errors.New("abort after debit")
	err := f.db.Transaction(func(tx *gorm.DB) error {
		if _, err := claimTx(tx, f.buyers[0], f.req); err != nil {
			return err
		}
		return rollback
	})
	if !errors.Is(err, rollback) {
		t.Fatal(err)
	}
	f.checkBudget(t, 0)
	offers := make(map[string]bool)
	exhausted := 0
	var retry claimResult
	for _, r := range f.concurrent(t, f.buyers[:61]) {
		if errors.Is(r.err, ErrQuotaExhausted) && r.offer == (Offer{}) {
			exhausted++
			continue
		}
		o := r.offer
		if r.err != nil || !offerPattern.MatchString(o.OfferID) || offers[o.OfferID] || o.OriginalCents != 1500 ||
			o.PayableCents != 1000 || o.DiscountCents != 500 || o.RuleVersion != f.req.RuleVersion ||
			o.VoucherID != f.req.VoucherID || o.ExperimentID != f.req.ExperimentID || !o.ExpiresAt.Equal(f.spec.ClaimUntil) {
			t.Fatalf("invalid offer for %d: %v", r.user, r.err)
		}
		offers[o.OfferID] = true
		retry = r
	}
	if exhausted != 1 || len(offers) != 60 {
		t.Fatalf("exhausted=%d issued=%d", exhausted, len(offers))
	}
	if o, err := Claim(t.Context(), f.db, retry.user, f.req); err != nil || o != retry.offer {
		t.Fatalf("retry at capacity: %v", err)
	}
	f.checkBudget(t, 60)
}

func TestClaimReplayAndEligibility(t *testing.T) {
	f := liveClaims(t)
	s := f.spec
	u := f.buyers[0]
	f.rejected(t, f.control, f.req)
	f.rejected(t, 1<<61, f.req)
	f.rejected(t, u, ClaimRequest{s.ExperimentID, s.VoucherID, s.RuleVersion - 1})
	f.rejected(t, u, ClaimRequest{s.ExperimentID, s.VoucherID + 1, s.RuleVersion})
	for _, p := range []struct {
		query          string
		invalid, valid any
		id             uint64
	}{
		{"UPDATE merchant_shops SET version=? WHERE shop_id=?", 2, 1, s.ShopID},
		{"UPDATE merchant_shops SET active=? WHERE shop_id=?", false, true, s.ShopID},
		{"UPDATE tb_voucher SET pay_value=? WHERE id=?", 1501, 1500, s.VoucherID},
		{"UPDATE tb_voucher SET status=? WHERE id=?", 2, 1, s.VoucherID},
		{"UPDATE seckill_activities SET remaining_stock=? WHERE id=?", 0, 100, s.VoucherID},
		{"UPDATE voucher_stock_init_tasks SET status=? WHERE voucher_id=?", "pending", "ready", s.VoucherID},
	} {
		f.exec(t, p.query, p.invalid, p.id)
		f.rejected(t, u, f.req)
		f.exec(t, p.query, p.valid, p.id)
	}
	f.exec(t, "UPDATE seckill_activities SET stock_buckets=2 WHERE id=?", s.VoucherID)
	f.exec(t, "INSERT INTO seckill_stock_buckets VALUES (?,0,50,0),(?,1,50,0)", s.VoucherID, s.VoucherID)
	f.rejected(t, u, f.req)
	f.exec(t, "UPDATE seckill_stock_buckets SET remaining_stock=1 WHERE voucher_id=? AND bucket=1", s.VoucherID)
	f.checkBudget(t, 0)
	var first Offer
	for i, r := range f.concurrent(t, []uint64{u, u, u, u, u, u, u, u}) {
		if i == 0 {
			first = r.offer
		}
		if r.err != nil || first != r.offer || first.OfferID == "" {
			t.Fatalf("duplicate changed: %v", r.err)
		}
	}
	// Existing purchases block a new claim but do not erase a receipt.
	for i, user := range f.buyers[:2] {
		id := fmt.Sprintf("offer-%d-%d", s.ExperimentID, i)
		f.exec(t, "INSERT INTO seckill_orders (id,voucher_id,user_id,status,created_at) VALUES (?,?,?,'confirmed',UTC_TIMESTAMP(3))", id, s.VoucherID, user)
		f.exec(t, "INSERT INTO seckill_order_claims (voucher_id,user_id,order_id) VALUES (?,?,?)", s.VoucherID, user, id)
	}
	f.rejected(t, f.buyers[1], f.req)
	f.exec(t, "UPDATE seckill_stock_buckets SET remaining_stock=0 WHERE voucher_id=?", s.VoucherID)
	if o, err := Claim(t.Context(), f.db, u, f.req); err != nil || o != first {
		t.Fatalf("retry after purchase: %v", err)
	}
	f.exec(t, "UPDATE growth_experiments SET claim_until=UTC_TIMESTAMP(3) WHERE id=?", s.ExperimentID)
	f.rejected(t, u, f.req)
	f.checkBudget(t, 1)
}

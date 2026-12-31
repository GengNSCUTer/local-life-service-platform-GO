package seckill

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"testing"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/growth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/paymentsaga"
	"github.com/gin-gonic/gin"
	driver "github.com/go-sql-driver/mysql"
	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func TestOfferEventContract(t *testing.T) {
	ctx := t.Context()
	s := new(Service)
	if s.EnableExperiment(ctx) == nil {
		t.Fatal("enabled without growth")
	}
	if _, err := s.ClaimOffer(ctx, 1, growth.ClaimRequest{}); !errors.Is(err, ErrExperimentDisabled) {
		t.Fatal(err)
	}
	o := rand.Text()
	for _, tc := range []struct {
		id   string
		v    uint64
		want string
	}{
		{"", 0, "offer_invalid"}, {"", 2, "offer_invalid"}, {o, 0, "offer_invalid"}, {"not-an-offer", 2, "offer_invalid"}, {o, 2, "experiment_disabled"},
	} {
		if got := s.SubmitWithOffer(ctx, 1, 2, tc.id, tc.v); got.Outcome != tc.want {
			t.Fatalf("got %s", got.Outcome)
		}
	}
	e := orderEvent{Version: 1, ID: rand.Text(), VoucherID: 1, UserID: 2, CreatedAt: time.Now().UTC()}
	if !e.valid(e.ID) {
		t.Fatal("legacy event rejected")
	}
	e.OfferID = o
	if e.valid(e.ID) {
		t.Fatal("legacy event carried an offer")
	}
	e.Version = 2
	e.ID = markExperimentID(e.ID, true)
	if e.valid(e.ID) {
		t.Fatal("accepted partial v2")
	}
	e.RuleVersion = 3
	if !e.valid(e.ID) {
		t.Fatal("valid v2 rejected")
	}
	raw, err := json.Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(deadLetterPayload(raw, e, reasonOrderConflict), []byte(o)) ||
		bytes.Contains(deadLetterPayload(raw, e, reasonInvalidEvent), []byte(o)) {
		t.Fatal("offer identifier in audit")
	}
}

type experimentFixture struct {
	*redemptionFixture
	buyer, plain uint64
	offer        growth.Offer
}

func newExperimentFixture(t *testing.T, buckets int) *experimentFixture {
	t.Helper()
	dsn, addr := os.Getenv("HMDP_EXPERIMENT_TEST_DSN"), os.Getenv("HMDP_SECKILL_TEST_REDIS_ADDR")
	if dsn == "" || addr == "" {
		t.Skip("set HMDP_EXPERIMENT_TEST_DSN and HMDP_SECKILL_TEST_REDIS_ADDR for isolated Trade 035 and worker-free Redis")
	}
	cfg, err := driver.ParseDSN(dsn)
	if err != nil || cfg.Net != "tcp" || !cfg.ParseTime || cfg.Loc != time.UTC || (cfg.DBName != "p3trade" && cfg.DBName != "p9trade") {
		t.Fatal("expected isolated UTC Trade 035")
	}
	for _, hp := range []string{cfg.Addr, addr} {
		a, err := netip.ParseAddrPort(hp)
		if err != nil || !a.Addr().IsLoopback() || a.Port() == 0 {
			t.Fatal("experiment fixtures require loopback endpoints")
		}
	}
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{Logger: logger.Discard})
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	pool.SetMaxOpenConns(6)
	cache := redis.NewClient(&redis.Options{Addr: addr, Password: os.Getenv("REDIS_PASSWORD")})
	t.Cleanup(func() { cache.Close(); pool.Close() })
	return initializeExperimentFixture(t, seedRedemptionInventory(t, db, cache, Layout{StockBuckets: buckets}))
}

func initializeExperimentFixture(t *testing.T, base *redemptionFixture) *experimentFixture {
	t.Helper()
	f := &experimentFixture{redemptionFixture: base}
	db := f.db
	var err error
	ctx := t.Context()
	f.must(f.EnableGrowth(ctx))
	f.must(f.EnableExperiment(ctx))
	f.must(db.Exec("UPDATE tb_voucher SET pay_value=1500 WHERE id=?", f.voucher).Error)
	t.Cleanup(func() {
		for _, q := range []string{
			"DELETE FROM growth_order_bindings WHERE order_id IN (SELECT id FROM seckill_orders WHERE voucher_id=?)",
			"DELETE FROM trade_payment_start_requests WHERE order_id IN (SELECT id FROM seckill_orders WHERE voucher_id=?)",
			"DELETE FROM seckill_dead_letters WHERE voucher_id=?",
			"DELETE FROM growth_events WHERE voucher_id=?",
			"DELETE FROM growth_offers WHERE experiment_id IN (SELECT id FROM growth_experiments WHERE voucher_id=?)",
			"DELETE FROM growth_assignments WHERE experiment_id IN (SELECT id FROM growth_experiments WHERE voucher_id=?)",
			"DELETE FROM growth_rules WHERE experiment_id IN (SELECT id FROM growth_experiments WHERE voucher_id=?)",
			"DELETE FROM growth_experiments WHERE voucher_id=?",
		} {
			if err := db.Exec(q, f.voucher).Error; err != nil {
				t.Error(err)
			}
		}
	})
	now := time.Now().UTC().Truncate(time.Millisecond)
	spec := growth.ExperimentSpec{ExperimentID: f.shop, ShopID: f.shop, VoucherID: f.voucher, OwnerVersion: 1, RuleVersion: 2,
		RequestID: "approved", OriginalCents: 1500, Segment: growth.OffPeak, StartsAt: now.Add(time.Minute),
		ClaimUntil: now.Add(30 * time.Minute), ObserveUntil: now.Add(time.Hour), HistoricalVariance: 1, MinimumDifference: 1}
	users := make([]uint64, 128)
	for i := range users {
		users[i] = uint64(i + 1)
	}
	f.must(db.Transaction(func(tx *gorm.DB) error { return growth.Assign(ctx, tx, f.owner, spec, users) }))
	f.must(db.Exec(`UPDATE growth_experiments SET published_at=UTC_TIMESTAMP(3)-INTERVAL 20 MINUTE,
		starts_at=GREATEST(UTC_TIMESTAMP(3)-INTERVAL 10 MINUTE,
			(SELECT starts_at FROM seckill_activities WHERE id=?)) WHERE id=?`, f.voucher, f.shop).Error)
	f.must(db.Raw("SELECT user_id FROM growth_assignments WHERE experiment_id=? AND arm='treatment' LIMIT 1", f.shop).Row().Scan(&f.buyer))
	f.must(db.Raw("SELECT user_id FROM growth_assignments WHERE experiment_id=? AND arm='control' AND MOD(user_id,2)<>MOD(?,2) LIMIT 1", f.shop, f.buyer).Row().Scan(&f.plain))
	f.offer, err = f.ClaimOffer(ctx, f.buyer, growth.ClaimRequest{ExperimentID: f.shop, VoucherID: f.voucher, RuleVersion: 2})
	f.must(err)
	return f
}

func (f *experimentFixture) buy() Submission {
	return f.SubmitWithOffer(f.t.Context(), f.voucher, f.buyer, f.offer.OfferID, f.offer.RuleVersion)
}

func (f *experimentFixture) accepted(r Submission) orderEvent {
	t := f.t
	t.Helper()
	if r.Outcome != "accepted" {
		t.Fatalf("reservation: %s", r.Outcome)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := f.finalize(ctx, r.OrderID); err != nil {
			t.Error(err)
		}
		if err := f.redisFor(orderShard(r.OrderID)).Del(ctx, orderShard(r.OrderID).prefix()+"resolution:"+r.OrderID).Err(); err != nil {
			t.Error(err)
		}
	})
	event, payload, err := f.reservation(t.Context(), r.OrderID)
	f.must(err)
	message, span := relayMessage(t.Context(), event, payload)
	span.End()
	var delivered orderEvent
	f.must(json.Unmarshal(message.Value, &delivered))
	if !delivered.valid(string(message.Key)) || delivered.OfferID != event.OfferID || delivered.RuleVersion != event.RuleVersion {
		t.Fatal("relay changed price choice")
	}
	return delivered
}

func TestExperimentMixedBatchAndPayment(t *testing.T) {
	f := newExperimentFixture(t, 2)
	ctx := t.Context()
	for _, result := range []Submission{
		f.SubmitWithOffer(ctx, f.voucher, f.plain, f.offer.OfferID, 2),
		f.SubmitWithOffer(ctx, f.voucher, f.buyer, rand.Text(), 2),
		f.SubmitWithOffer(ctx, f.voucher, f.buyer, f.offer.OfferID, 1),
	} {
		if result.Outcome != "offer_invalid" || result.OrderID != "" {
			t.Fatalf("unexpected admission: %s", result.Outcome)
		}
	}
	a := f.accepted(f.buy())
	b := f.accepted(f.Submit(ctx, f.voucher, f.plain))
	if a.Version != 2 || a.OfferID != f.offer.OfferID || b.Version != 1 || b.OfferID != "" {
		t.Fatal("incorrect order event version")
	}
	if f.buy().OrderID != a.ID || f.Submit(ctx, f.voucher, f.buyer).Outcome != "offer_conflict" ||
		f.SubmitWithOffer(ctx, f.voucher, f.plain, f.offer.OfferID, 2).Outcome != "offer_conflict" {
		t.Fatal("pending retry changed price")
	}
	f.must(f.redis.Del(ctx, orderKey(a.ID)).Err())
	backup, _, err := f.reservation(ctx, a.ID)
	f.must(err)
	if backup.OfferID != a.OfferID || backup.RuleVersion != a.RuleVersion {
		t.Fatal("backup lost offer")
	}
	for _, change := range []func(*orderEvent){
		func(e *orderEvent) { e.RuleVersion-- },
		func(e *orderEvent) { e.OfferID = rand.Text() },
		func(e *orderEvent) { e.Version = 1; e.OfferID = ""; e.RuleVersion = 0 },
	} {
		bad := a
		change(&bad)
		if err := f.persistOrder(ctx, bad); !errors.Is(err, errOrderConflict) {
			t.Fatalf("tampering: %v", err)
		}
	}
	wrong := a
	wrong.UserID++
	if err := f.persistOrder(ctx, wrong); !errors.Is(err, errUnsafeReservation) {
		t.Fatalf("wrong identity: %v", err)
	}
	f.must(f.db.Exec("UPDATE merchant_shops SET version=2 WHERE shop_id=?", f.shop).Error)
	batch := []orderEvent{b, a}
	if written, err := f.persistOrderBatch(ctx, batch); written || !errors.Is(err, errOrderConflict) {
		t.Fatalf("invalid mixed batch: %v %v", written, err)
	}
	f.check(0, "SELECT COUNT(*) FROM seckill_orders WHERE voucher_id=?", f.voucher)
	f.check(2, "SELECT SUM(remaining_stock) FROM seckill_stock_buckets WHERE voucher_id=?", f.voucher)
	f.must(f.db.Exec("UPDATE merchant_shops SET version=1 WHERE shop_id=?", f.shop).Error)
	written, err := f.persistOrderBatch(ctx, batch)
	f.must(err)
	if !written {
		t.Fatal("mixed batch not written")
	}
	for _, e := range batch {
		f.must(f.finalize(ctx, e.ID))
	}
	if written, _ := f.persistOrderBatch(ctx, batch); written {
		t.Fatal("replay wrote batch twice")
	}
	for _, e := range batch {
		f.must(f.persistOrder(ctx, e))
	}
	if f.buy().OrderID != a.ID || f.Submit(ctx, f.voucher, f.buyer).Outcome != "offer_conflict" ||
		f.SubmitWithOffer(ctx, f.voucher, f.plain, f.offer.OfferID, 2).Outcome != "offer_conflict" {
		t.Fatal("confirmed retry changed price")
	}
	f.check(1, "SELECT COUNT(*) FROM growth_order_bindings WHERE order_id=?", a.ID)
	f.check(0, "SELECT SUM(remaining_stock) FROM seckill_stock_buckets WHERE voucher_id=?", f.voucher)
	f.must(f.db.Exec("UPDATE tb_voucher SET pay_value=2800 WHERE id=?", f.voucher).Error)
	f.experimentEnabled = false
	f.must(f.persistOrder(ctx, a))
	for _, e := range batch {
		want := uint64(1500)
		if e.ID == a.ID {
			want = 1000
		}
		p, err := f.StartPayment(ctx, e.ID, e.UserID, "first")
		f.must(err)
		if p.Amount != want {
			t.Fatalf("first amount %d want %d", p.Amount, want)
		}
		apply := func(kind string) {
			f.must(f.db.Transaction(func(tx *gorm.DB) error { return f.ApplyPaymentResult(tx, p.event(kind, e.ID)) }))
		}
		apply(paymentsaga.Failed)
		p, err = f.StartPayment(ctx, e.ID, e.UserID, "second")
		f.must(err)
		if p.AttemptNo != 2 || p.Amount != want {
			t.Fatal("retry repriced order")
		}
		apply(paymentsaga.Capture)
		f.check(1, "SELECT COUNT(*) FROM trade_payment_attempts WHERE order_id=? AND status='captured' AND amount=?", e.ID, want)
		_, err = f.CancelOrder(ctx, e.ID, e.UserID)
		f.must(err)
		var payload []byte
		f.must(f.db.Raw("SELECT payload FROM payment_event_outbox WHERE event_id=?", paymentsaga.Refund+":"+p.PaymentID).Row().Scan(&payload))
		var refund paymentsaga.Event
		f.must(json.Unmarshal(payload, &refund))
		if refund.Amount != want {
			t.Fatal("refund repriced order")
		}
		apply(paymentsaga.Refunded)
		t.Logf("order=%s attempt=%d captured=%d refunded=%d", e.ID, p.AttemptNo, p.Amount, refund.Amount)
	}
	f.check(1, "SELECT COUNT(*) FROM growth_experiments WHERE id=? AND reserved_count=1 AND reserved_cents=500", f.shop)
}

func TestExperimentExpiredCompensation(t *testing.T) {
	f := newExperimentFixture(t, 0)
	ctx := t.Context()
	e := f.accepted(f.buy())
	f.must(f.db.Exec("UPDATE growth_experiments SET claim_until=UTC_TIMESTAMP(3) WHERE id=?", f.shop).Error)
	if err := f.persistOrder(ctx, e); !errors.Is(err, errOrderConflict) {
		t.Fatalf("expired offer: %v", err)
	}
	f.check(2, "SELECT remaining_stock FROM seckill_activities WHERE id=?", f.voucher)
	raw, err := json.Marshal(e)
	f.must(err)
	msg := kafka.Message{Offset: time.Now().UnixNano(), Value: deadLetterPayload(raw, e, reasonOrderConflict), Headers: []kafka.Header{{Key: "reason", Value: []byte(reasonOrderConflict)}}}
	for range 2 {
		f.must(f.reconcileDeadLetter(ctx, msg))
	}
	f.check(1, "SELECT COUNT(*) FROM seckill_dead_letters WHERE voucher_id=? AND outcome='compensated'", f.voucher)
	stock, err := f.redis.HGet(ctx, activityKey(f.voucher), "stock").Int()
	f.must(err)
	if stock != 2 || f.buy().Outcome != "offer_invalid" {
		t.Fatalf("expired compensation stock=%d", stock)
	}
	// An expired offer does not prevent an explicit plain purchase.
	full := f.accepted(f.Submit(ctx, f.voucher, f.buyer))
	for range 2 {
		f.must(f.persistOrder(ctx, full))
	}
	f.check(1, "SELECT COUNT(*) FROM seckill_orders WHERE id=? AND original_cents=1500 AND payable_cents=1500", full.ID)
	f.check(1, "SELECT COUNT(*) FROM growth_experiments WHERE id=? AND reserved_count=1 AND reserved_cents=500", f.shop)
}

func TestExperimentSingleOrderPriceChoice(t *testing.T) {
	f := newExperimentFixture(t, 0)
	ctx := t.Context()
	// A valid but unused offer must not change an explicit full-price order.
	f.experimentEnabled = false
	plain := f.accepted(f.Submit(ctx, f.voucher, f.buyer))
	f.experimentEnabled = true
	if experimentMarker(plain.ID) != 0 {
		t.Fatal("expected genuine pre-enable reservation")
	}
	if r := f.buy(); r.Outcome != "offer_conflict" || r.OrderID != "" {
		t.Fatalf("pending plain order accepted offer: %s", r.Outcome)
	}
	f.must(f.persistOrder(ctx, plain))
	f.must(f.finalize(ctx, plain.ID))
	if r := f.buy(); r.Outcome != "offer_conflict" || r.OrderID != "" {
		t.Fatalf("plain order accepted offer: %s", r.Outcome)
	}
	f.check(1, "SELECT COUNT(*) FROM seckill_orders WHERE id=? AND payable_cents=1500", plain.ID)
	_, err := f.CancelOrder(ctx, plain.ID, f.buyer)
	f.must(err)
	discounted := f.accepted(f.buy())
	f.experimentEnabled = false
	if err := f.persistOrder(ctx, discounted); !errors.Is(err, errOrderConflict) {
		t.Fatalf("disabled worker confirmed new offer: %v", err)
	}
	f.experimentEnabled = true
	// The unbucketed confirmation holds the exclusive activity lock. A
	// concurrent claim and purchase retry must both find the same receipt.
	start := make(chan struct{})
	result := make(chan error, 5)
	go func() { <-start; result <- f.persistOrder(ctx, discounted) }()
	for range 2 {
		go func() {
			<-start
			got := f.buy()
			if got.Outcome != "duplicate" || got.OrderID != discounted.ID {
				result <- errors.New("purchase retry: " + got.Outcome)
				return
			}
			result <- nil
		}()
		go func() {
			<-start
			got, err := f.ClaimOffer(ctx, f.buyer, growth.ClaimRequest{ExperimentID: f.shop, VoucherID: f.voucher, RuleVersion: f.offer.RuleVersion})
			if err == nil && got != f.offer {
				err = errors.New("claim retry changed offer")
			}
			result <- err
		}()
	}
	close(start)
	for range 5 {
		if err := <-result; err != nil {
			t.Error(err)
		}
	}
	if t.Failed() {
		t.FailNow()
	}
	f.must(f.finalize(ctx, discounted.ID))
	f.must(f.db.Exec("UPDATE growth_experiments SET claim_until=UTC_TIMESTAMP(3) WHERE id=?", f.shop).Error)
	f.must(f.persistOrder(ctx, discounted))
	if got := f.buy(); got.Outcome != "duplicate" || got.OrderID != discounted.ID {
		t.Fatalf("late replay: %s", got.Outcome)
	}
	forged := discounted
	forged.OfferID = rand.Text()
	if err := f.persistOrder(ctx, forged); !errors.Is(err, errOrderConflict) {
		t.Fatalf("changed offer replay: %v", err)
	}
	f.check(1, "SELECT COUNT(*) FROM seckill_orders WHERE id=? AND payable_cents=1000", discounted.ID)
	_, err = f.CancelOrder(ctx, discounted.ID, f.buyer)
	f.must(err)
	if got := f.buy(); got.Outcome != "offer_conflict" || got.OrderID != "" {
		t.Fatalf("cancelled offer reused: %s", got.Outcome)
	}
	f.check(1, "SELECT COUNT(*) FROM growth_order_bindings WHERE order_id=?", discounted.ID)
	f.check(1, "SELECT COUNT(*) FROM growth_experiments WHERE id=? AND reserved_cents=500", f.shop)
}

func TestLegacySubmitRejectsPriceParameters(t *testing.T) {
	for _, tc := range []struct{ query, body string }{{"?offerId=X", ""}, {"", `{"offerId":"X"}`}} {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Params = gin.Params{{Key: "id", Value: "1"}}
		c.Request = httptest.NewRequest(http.MethodPost, "/voucher-order/seckill/1"+tc.query, bytes.NewBufferString(tc.body))
		new(Service).submit(c)
		if w.Code != http.StatusBadRequest {
			t.Fatalf("unexpected status %d", w.Code)
		}
	}
}

func TestExperimentOrderMarkers(t *testing.T) {
	for shard := redisShard(0); shard <= 2*shardCount; shard++ {
		legacy := shard.newOrderID()
		n := len(legacy) - 26
		if !ValidOrderID(legacy) || experimentMarker(legacy) != 0 {
			t.Fatal("legacy identifier rejected")
		}
		for _, mark := range []byte{plainMarker, offerMarker} {
			id := markExperimentID(legacy, mark == offerMarker)
			if len(id) != len(legacy) || orderShard(id) != shard || id[:n] != legacy[:n] || id[n] != mark ||
				id[n+1:] != legacy[n+1:] || !ValidOrderID(id) || experimentMarker(id) != mark {
				t.Fatalf("bad route %d marker %c", shard, mark)
			}
			for _, bad := range []string{id[:n] + "1" + id[n+1:], id[:n+1] + "8" + id[n+2:], id[:len(id)-1]} {
				if ValidOrderID(bad) {
					t.Fatalf("invalid marker accepted on shard %d", shard)
				}
			}
			e := orderEvent{Version: 1, ID: id}
			if e.validPrice() != (mark == plainMarker) {
				t.Fatal("marker did not enforce price choice")
			}
			e.Version, e.OfferID, e.RuleVersion = 2, rand.Text(), 2
			if e.validPrice() != (mark == offerMarker) {
				t.Fatal("marker allowed a different price choice")
			}
		}
	}
}

func TestExperimentMarkedReservationGuards(t *testing.T) {
	f := newExperimentFixture(t, 2)
	ctx := t.Context()
	// Unmarked V1 attempts may be real orders from a rolling deployment.
	// Neither a synthetic event nor a copied payload without buyer ownership
	// permits a new full-price order.
	legacy := orderEvent{Version: 1, ID: rand.Text(), UserID: f.plain, VoucherID: f.voucher, CreatedAt: time.Now().UTC()}
	if err := f.persistOrder(ctx, legacy); !errors.Is(err, errUnsafeReservation) {
		t.Fatalf("unreserved legacy order: %v", err)
	}
	copied, err := json.Marshal(legacy)
	f.must(err)
	created, err := f.redis.SetNX(ctx, orderKey(legacy.ID), copied, time.Minute).Result()
	f.must(err)
	if !created {
		t.Fatal("legacy fixture collision")
	}
	wrote, err := f.persistOrderBatch(ctx, []orderEvent{legacy})
	f.must(f.redis.Del(ctx, orderKey(legacy.ID)).Err())
	if wrote || !errors.Is(err, errUnsafeReservation) {
		t.Fatalf("legacy payload without buyer: %v %v", wrote, err)
	}
	f.check(0, "SELECT COUNT(*) FROM seckill_orders WHERE voucher_id=?", f.voucher)
	f.experimentEnabled = false
	old := []orderEvent{f.accepted(f.Submit(ctx, f.voucher, f.plain)), f.accepted(f.Submit(ctx, f.voucher, f.buyer))}
	f.experimentEnabled = true
	if wrote, err := f.persistOrderBatch(ctx, old); err != nil || !wrote {
		t.Fatalf("legacy reservations lost: %v", err)
	}
	for _, e := range old {
		if experimentMarker(e.ID) != 0 {
			t.Fatal("unexpected legacy marker")
		}
		f.must(f.finalize(ctx, e.ID))
		f.must(f.persistOrder(ctx, e))
		f.check(1, "SELECT COUNT(*) FROM seckill_orders WHERE id=? AND original_cents=1500 AND payable_cents=1500", e.ID)
		cancelled, err := f.CancelOrder(ctx, e.ID, e.UserID)
		f.must(err)
		if cancelled.CompensationPending {
			t.Fatal("legacy compensation pending")
		}
	}
	discounted := f.accepted(f.buy())
	plain := f.accepted(f.Submit(ctx, f.voucher, f.plain))
	if experimentMarker(discounted.ID) != offerMarker || experimentMarker(plain.ID) != plainMarker {
		t.Fatal("pilot reservation missing price marker")
	}
	wrong := discounted
	wrong.VoucherID += 1 << 48
	if err := f.persistOrder(ctx, wrong); !errors.Is(err, errUnsafeReservation) {
		t.Fatalf("trusted nonexistent voucher: %v", err)
	}
	if wrote, err := f.persistOrderBatch(ctx, []orderEvent{wrong, plain}); wrote || !errors.Is(err, errUnsafeReservation) {
		t.Fatalf("batch trusted nonexistent voucher: %v", err)
	}
	if _, err := f.cancelOrder(ctx, wrong, reasonOrderConflict); !errors.Is(err, errUnsafeReservation) {
		t.Fatalf("wrong voucher cancellation: %v", err)
	}
	if got, err := f.resolveDeadLetterOrder(ctx, wrong, reasonOrderConflict); err != nil || got != "manual_review" {
		t.Fatalf("foreign DLQ: %s %v", got, err)
	}
	f.check(0, "SELECT COUNT(*) FROM seckill_orders WHERE id=?", discounted.ID)
	stripped := discounted
	stripped.Version, stripped.OfferID, stripped.RuleVersion = 1, "", 0
	if err := f.persistOrder(ctx, stripped); !errors.Is(err, errOrderConflict) {
		t.Fatalf("stripped offer: %v", err)
	}
	missing := discounted
	missing.Version, missing.RuleVersion = 0, 0
	if err := f.persistOrder(ctx, missing); !errors.Is(err, errOrderConflict) {
		t.Fatalf("missing fields: %v", err)
	}
	// Conflicting Redis copies cannot authorize lookup, cancellation or a
	// price choice, even when the incoming event matches one of the copies.
	raw, err := f.redis.Get(ctx, orderKey(discounted.ID)).Result()
	f.must(err)
	changed, err := json.Marshal(wrong)
	f.must(err)
	f.must(f.redis.Set(ctx, orderKey(discounted.ID), changed, 0).Err())
	if _, err := f.FindOrder(ctx, discounted.ID, f.buyer); !errors.Is(err, ErrOrderNotFound) {
		t.Fatalf("ambiguous lookup: %v", err)
	}
	if _, err := f.CancelOrder(ctx, discounted.ID, f.buyer); !errors.Is(err, ErrOrderNotFound) {
		t.Fatalf("ambiguous cancellation: %v", err)
	}
	if err := f.persistOrder(ctx, discounted); !errors.Is(err, errUnsafeReservation) {
		t.Fatalf("ambiguous confirmation: %v", err)
	}
	f.must(f.redis.Set(ctx, orderKey(discounted.ID), raw, 0).Err())
	f.experimentEnabled = false
	if err := f.persistOrder(ctx, stripped); !errors.Is(err, errOrderConflict) {
		t.Fatalf("disabled worker downgraded offer: %v", err)
	}
	if got := f.Submit(ctx, f.voucher, f.buyer); got.Outcome != "offer_conflict" || got.OrderID != "" {
		t.Fatalf("disabled plain retry: %s", got.Outcome)
	}
	if got := f.Submit(ctx, f.voucher, f.plain); got.Outcome != "duplicate" || got.OrderID != plain.ID {
		t.Fatalf("disabled matching retry: %s", got.Outcome)
	}
	if f.buy().Outcome != "experiment_disabled" {
		t.Fatal("disabled offer entry")
	}
	if wrote, err := f.persistOrderBatch(ctx, []orderEvent{plain, discounted}); wrote || !errors.Is(err, errOrderConflict) {
		t.Fatalf("disabled batch: %v", err)
	}
	for _, e := range []orderEvent{discounted, plain} {
		if err := f.persistOrder(ctx, e); !errors.Is(err, errOrderConflict) {
			t.Fatalf("disabled worker: %v", err)
		}
		pending, err := f.FindOrder(ctx, e.ID, e.UserID)
		f.must(err)
		if pending.Status != statusPending {
			t.Fatal("unavailable pending order after disable")
		}
		e.OfferID = "" // as sent to the DLQ
		if got, err := f.resolveDeadLetterOrder(ctx, e, reasonOrderConflict); err != nil || got != "compensated" {
			t.Fatalf("disabled compensation: %v %s", err, got)
		}
	}
	f.check(2, "SELECT COUNT(*) FROM seckill_orders WHERE voucher_id=? AND status='cancelled' AND payable_cents IS NULL", f.voucher)
	stock, err := f.redis.HGet(ctx, activityKey(f.voucher), "stock").Int()
	f.must(err)
	if stock != 2 {
		t.Fatalf("stock after compensation: %d", stock)
	}
}

func TestExperimentMarkedReplayGuards(t *testing.T) {
	f := newExperimentFixture(t, 0)
	ctx := t.Context()
	a, b := f.accepted(f.buy()), f.accepted(f.Submit(ctx, f.voucher, f.plain))
	for _, e := range []orderEvent{a, b} {
		f.must(f.persistOrder(ctx, e))
		f.must(f.finalize(ctx, e.ID))
	}
	f.experimentEnabled = false
	for _, e := range []orderEvent{a, b} {
		f.must(f.persistOrder(ctx, e))
		o, err := f.FindOrder(ctx, e.ID, e.UserID)
		f.must(err)
		if o.Status != statusConfirmed {
			t.Fatal("lost confirmed order")
		}
		wrong := e
		wrong.VoucherID++
		if err := f.persistOrder(ctx, wrong); !errors.Is(err, errUnsafeReservation) {
			t.Fatalf("wrong replay identity: %v", err)
		}
	}
	if got := f.Submit(ctx, f.voucher, a.UserID); got.Outcome != "offer_conflict" || got.OrderID != "" {
		t.Fatal("replay changed confirmed price")
	}
	if got := f.Submit(ctx, f.voucher, b.UserID); got.OrderID != b.ID || got.Outcome != "duplicate" {
		t.Fatal("lost confirmed plain order")
	}
	f.must(f.db.Exec("UPDATE seckill_orders SET original_cents=NULL,payable_cents=NULL WHERE id=?", b.ID).Error)
	if err := f.persistOrder(ctx, b); !errors.Is(err, errUnsafeReservation) {
		t.Fatalf("replay without price: %v", err)
	}
	if _, err := f.StartPayment(ctx, b.ID, b.UserID, ""); !errors.Is(err, errUnsafeReservation) {
		t.Fatalf("legacy fallback on missing snapshot: %v", err)
	}
	f.must(f.db.Exec("DELETE FROM growth_order_bindings WHERE order_id=?", a.ID).Error)
	if err := f.persistOrder(ctx, a); !errors.Is(err, errUnsafeReservation) {
		t.Fatalf("missing binding: %v", err)
	}
	if _, err := f.StartPayment(ctx, a.ID, a.UserID, ""); !errors.Is(err, errUnsafeReservation) {
		t.Fatalf("payment without binding: %v", err)
	}
	if _, err := f.CancelOrder(ctx, a.ID, a.UserID); !errors.Is(err, errUnsafeReservation) {
		t.Fatalf("cancellation without binding: %v", err)
	}
	f.check(2, "SELECT COUNT(*) FROM seckill_orders WHERE voucher_id=? AND status='confirmed'", f.voucher)
}

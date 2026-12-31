package seckill

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/paymentsaga"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func TestRedemptionPaymentGuards(t *testing.T) {
	// The legacy shared service never probes for migration 032 or accesses
	// its tables. A nil database makes any unintended query fail the test.
	legacy := new(Service)
	cmd := paymentsaga.Event{Kind: paymentsaga.Request}
	if err := legacy.setRedemptionPolicy(nil, 1, &cmd); err != nil || cmd.RedemptionPolicy != "" {
		t.Fatalf("legacy policy = %q, %v", cmd.RedemptionPolicy, err)
	}
	for _, s := range []*Service{{}, {paymentEnabled: true, paymentChannel: "wechatpay"}} {
		if err := s.EnableRedemption(t.Context()); !errors.Is(err, errRedemptionPayment) || s.redemptionEnabled {
			t.Fatalf("enabled pilot without simulated payment: %v", err)
		}
	}
	s := &Service{redemptionEnabled: true}
	if err := s.EnablePayment(t.Context(), true, 5*time.Minute, "wechatpay"); !errors.Is(err, errRedemptionPayment) {
		t.Fatalf("switched pilot to WeChat: %v", err)
	}
	forged := paymentsaga.Event{Kind: paymentsaga.Capture, RedemptionPolicy: paymentsaga.SingleShopV1}
	if err := s.ApplyPaymentResult(nil, forged); !errors.Is(err, paymentsaga.ErrInvalid) {
		t.Fatalf("accepted policy on a result: %v", err)
	}
	end := time.Now().UTC()
	rule := redemptionRule{ValidFrom: end.Add(-time.Hour), ValidUntil: end}
	if rule.expired(rule.ValidFrom.Add(-time.Hour)) || rule.expired(end.Add(-time.Millisecond)) || !rule.expired(end) {
		t.Fatal("payment may precede use, but the cutoff is exclusive")
	}
}

func TestRedemptionPolicyDuringShutdown(t *testing.T) {
	now := time.Now()
	rule := redemptionRule{ValidUntil: now.Add(time.Hour)}
	for _, enabled := range []bool{false, true} {
		for _, kind := range []string{paymentsaga.Request, paymentsaga.Close} {
			for _, at := range []time.Time{now, rule.ValidUntil} {
				cmd := paymentsaga.Event{Kind: kind}
				err := rule.applyPolicy(&cmd, enabled, at)
				if kind == paymentsaga.Request && (!enabled || at == rule.ValidUntil) {
					if !errors.Is(err, ErrPaymentState) || cmd.RedemptionPolicy != "" {
						t.Fatalf("allowed a new attempt during pause or after expiry: %+v, %v", cmd, err)
					}
				} else if err != nil || cmd.RedemptionPolicy != paymentsaga.SingleShopV1 {
					t.Fatalf("lost policy for %s, enabled=%v at %v: %+v, %v", kind, enabled, at, cmd, err)
				}
			}
		}
	}
}

func TestRedemptionTradeCapture(t *testing.T) {
	dsn := os.Getenv("HMDP_REDEMPTION_TEST_DSN")
	if dsn == "" {
		t.Skip("set HMDP_REDEMPTION_TEST_DSN to an isolated Trade database migrated through 032")
	}
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	for _, tc := range []struct {
		name                        string
		pilot, expired, cancelFirst bool
		buckets                     uint8
	}{
		{name: "retry and late debit", pilot: true},
		{name: "cancel before capture", pilot: true, cancelFirst: true},
		{name: "expired", pilot: true, expired: true},
		{name: "expired bucketed", pilot: true, expired: true, buckets: 2},
		{name: "legacy"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			tx := db.WithContext(ctx).Begin()
			must(tx.Error)
			defer tx.Rollback()
			s := &Service{db: tx}
			must(s.EnablePayment(ctx, true, 15*time.Minute))
			must(s.EnableRedemption(ctx))
			// Another split Trade instance has disabled the pilot. Its default
			// channel may differ from the channel saved on an existing attempt.
			other := &Service{db: tx}
			channel := "simulated"
			if tc.expired || !tc.pilot {
				channel = "wechatpay"
			}
			must(other.EnablePayment(ctx, true, 15*time.Minute, channel))
			must(other.DetectRedemptionSchema(ctx))
			now := time.Now().UTC().Truncate(time.Millisecond)
			from, until := now.Add(time.Hour), now.Add(2*time.Hour)
			if tc.expired {
				from, until = now.Add(-2*time.Hour), now.Add(-time.Hour)
			}
			shop := uint64(now.UnixNano())
			must(tx.Exec("INSERT INTO tb_voucher (shop_id,title,type,pay_value) VALUES (?, 'pilot', 1, 500)", shop).Error)
			var voucher uint64
			must(tx.Raw("SELECT LAST_INSERT_ID()").Row().Scan(&voucher))
			activity := Activity{ID: voucher, TotalStock: 2, RemainingStock: 2, StockBuckets: tc.buckets,
				StartsAt: now.Add(-4 * time.Hour), EndsAt: now.Add(-3 * time.Hour)}
			must(InsertActivity(tx, activity))
			must(tx.Exec("INSERT INTO voucher_seckill_links (voucher_id) VALUES (?)", voucher).Error)
			if tc.pilot {
				must(tx.Exec("INSERT INTO merchant_shops (shop_id, owner_id) VALUES (?, 1)", shop).Error)
				must(tx.Exec("INSERT INTO voucher_redemption_rules (voucher_id,shop_id,valid_from,valid_until) VALUES (?,?,?,?)", voucher, shop, from, until).Error)
			}
			order := Order{ID: rand.Text(), VoucherID: voucher, UserID: 7, Status: statusConfirmed, CreatedAt: activity.StartsAt}
			must(s.writeOrder(tx, order, tc.buckets))
			assertCount := func(want int, query string, args ...any) {
				t.Helper()
				var got int
				must(tx.Raw(query, args...).Row().Scan(&got))
				if got != want {
					t.Fatalf("got %d, want %d for %s", got, want, query)
				}
			}
			assertOrder := func(status, paymentStatus string) {
				t.Helper()
				got, err := loadOrder(ctx, tx, order.ID)
				must(err)
				if got.Status != status || got.PaymentStatus != paymentStatus {
					t.Fatalf("got %s/%s, want %s/%s", got.Status, got.PaymentStatus, status, paymentStatus)
				}
			}
			assertCommand := func(kind string, p Payment) {
				t.Helper()
				var payload []byte
				must(tx.Raw("SELECT payload FROM payment_event_outbox WHERE event_id=?", kind+":"+p.PaymentID).Row().Scan(&payload))
				var cmd paymentsaga.Event
				must(json.Unmarshal(payload, &cmd))
				policy := ""
				if tc.pilot && kind != paymentsaga.Refund {
					policy = paymentsaga.SingleShopV1
				}
				if cmd.RedemptionPolicy != policy || cmd.PaymentVersion() != p.ProtocolVersion || cmd.AttemptNumber() != p.AttemptNo || cmd.Amount != p.Amount {
					t.Fatalf("command = %+v, payment = %+v", cmd, p)
				}
			}
			apply := func(kind string, p Payment) {
				t.Helper()
				for range 2 {
					must(tx.Transaction(func(tx *gorm.DB) error { return other.ApplyPaymentResult(tx, p.event(kind, order.ID)) }))
				}
			}
			const noEntitlement = "SELECT COUNT(*) FROM voucher_entitlements WHERE order_id=?"
			starter := s
			if tc.pilot {
				if _, err := other.StartPayment(ctx, order.ID, order.UserID, "paused"); !errors.Is(err, ErrPaymentState) {
					t.Fatalf("disabled instance accepted a pilot payment: %v", err)
				}
				assertCount(0, "SELECT COUNT(*) FROM trade_payment_attempts WHERE order_id=?", order.ID)
			} else {
				starter = other
			}
			p, err := starter.StartPayment(ctx, order.ID, order.UserID, "first")
			if tc.expired {
				if !errors.Is(err, ErrPaymentState) {
					t.Fatalf("new attempt after expiry = %v", err)
				}
				assertOrder(statusConfirmed, paymentUnpaid)
				assertCount(0, "SELECT COUNT(*) FROM trade_payment_attempts WHERE order_id=?", order.ID)
				assertCount(0, "SELECT COUNT(*) FROM payment_event_outbox WHERE order_id=?", order.ID)
				// Reconstruct an in-flight v1 attempt that started before the cutoff.
				p = Payment{PaymentID: rand.Text(), Channel: "simulated", Amount: 500, ProtocolVersion: 1, AttemptNo: 1}
				must(tx.Exec("INSERT INTO trade_payment_attempts (order_id,payment_id,amount,protocol_version) VALUES (?,?,500,1)", order.ID, p.PaymentID).Error)
				must(tx.Exec("UPDATE seckill_orders SET current_payment_id=?,payment_status='pending',payment_due_at=? WHERE id=?", p.PaymentID, until, order.ID).Error)
				candidate, err := loadOrder(ctx, tx, order.ID)
				must(err)
				must(other.expirePayment(ctx, candidate))
				assertCommand(paymentsaga.Close, p)
			} else {
				must(err)
				assertCommand(paymentsaga.Request, p)
			}
			if tc.cancelFirst {
				_, err := s.cancelOrder(ctx, order.event(), reasonUserCancelled)
				must(err)
			}
			if tc.expired || tc.cancelFirst {
				apply(paymentsaga.Capture, p)
				assertOrder(statusCancelled, paymentRefunding)
				assertCommand(paymentsaga.Refund, p)
				apply(paymentsaga.Refunded, p)
				apply(paymentsaga.Capture, p)
				assertOrder(statusCancelled, paymentRefunded)
				assertCount(0, noEntitlement, order.ID)
				assertCount(0, "SELECT COUNT(*) FROM seckill_order_claims WHERE order_id=?", order.ID)
				assertCount(2, "SELECT "+BucketRemainingSQL+" FROM seckill_activities a WHERE a.id=?", voucher)
				reason := reasonUserCancelled
				if tc.expired {
					reason = reasonRedemptionExpired
				}
				assertCount(1, "SELECT COUNT(*) FROM seckill_order_resolutions WHERE order_id=? AND reason=? AND redis_synced=FALSE", order.ID, reason)
				assertCount(1, "SELECT COUNT(*) FROM trade_payment_attempts WHERE payment_id=? AND status='refunded'", p.PaymentID)
				return
			}
			if !tc.pilot {
				apply(paymentsaga.Capture, p)
				assertOrder(statusConfirmed, paymentPaid)
				assertCount(0, noEntitlement, order.ID)
				return
			}
			apply(paymentsaga.Failed, p)
			if _, err := other.StartPayment(ctx, order.ID, order.UserID, "retry"); !errors.Is(err, ErrPaymentState) {
				t.Fatalf("disabled instance retried a failed pilot payment: %v", err)
			}
			next, err := s.StartPayment(ctx, order.ID, order.UserID, "retry")
			must(err)
			if next.AttemptNo != 2 || next.PaymentID == p.PaymentID {
				t.Fatalf("invalid retry %+v", next)
			}
			assertCommand(paymentsaga.Request, next)
			replay, err := other.StartPayment(ctx, order.ID, order.UserID, "first")
			must(err)
			if replay.PaymentID != p.PaymentID {
				t.Fatal("first idempotency key returned a different attempt")
			}
			apply(paymentsaga.Capture, p)
			assertCommand(paymentsaga.Refund, p)
			assertOrder(statusConfirmed, paymentPending)
			assertCount(0, noEntitlement, order.ID)
			must(other.EnablePayment(ctx, true, 15*time.Minute, "wechatpay"))
			apply(paymentsaga.Capture, next)
			apply(paymentsaga.Refunded, p)
			apply(paymentsaga.Capture, p)
			assertOrder(statusConfirmed, paymentPaid)
			assertCount(1, "SELECT COUNT(*) FROM trade_payment_attempts WHERE payment_id=? AND status='refunded'", p.PaymentID)
			assertCount(1, `SELECT COUNT(*) FROM voucher_entitlements
				WHERE order_id=? AND payment_id=? AND user_id=? AND shop_id=? AND voucher_id=?
				AND valid_from=? AND valid_until=? AND status='available' AND version=1`, order.ID, next.PaymentID, order.UserID, shop, voucher, from, until)
			_, err = s.cancelOrder(ctx, order.event(), reasonUserCancelled)
			must(err)
			assertCommand(paymentsaga.Refund, next)
			apply(paymentsaga.Refunded, next)
			assertOrder(statusCancelled, paymentRefunded)
		})
	}
}

func TestRedemptionDisabledInstance(t *testing.T) {
	f := newRedemptionFixture(t, 0, true)
	ctx := t.Context()
	// Simulate an API instance with neither payment nor pilot endpoints enabled.
	other := &Service{db: f.db}
	f.must(other.DetectRedemptionSchema(ctx))
	used, unused := f.orders[0], f.orders[1]
	if got := other.Submit(ctx, f.voucher, f.staff); got.Outcome != "redemption_sales_closed" {
		t.Fatalf("disabled instance admitted a pilot reservation: %+v", got)
	}
	if got := other.Submit(ctx, f.voucher, used.UserID); got.Outcome != "duplicate" || got.OrderID != used.ID {
		t.Fatalf("disabled instance lost existing claim: %+v", got)
	}
	if _, err := other.IssueVoucherCode(ctx, used.ID, used.UserID); !errors.Is(err, ErrRedemptionDisabled) {
		t.Fatalf("disabled instance issued code: %v", err)
	}
	receipt, err := f.RedeemVoucher(ctx, f.owner, f.shop, f.code(0), "mixed")
	f.must(err)
	got, err := f.GetRedemptionReceipt(ctx, f.owner, "mixed")
	f.must(err)
	if got != receipt {
		t.Fatal("sales pause changed the original receipt")
	}
	if _, err := other.cancelOrder(ctx, used.event(), reasonUserCancelled); !errors.Is(err, ErrOrderState) {
		t.Fatalf("disabled instance cancelled redeemed order: %v", err)
	}
	f.check(0, "SELECT COUNT(*) FROM payment_event_outbox WHERE order_id=? AND event_id LIKE 'refund_requested:%'", used.ID)
	f.check(1, "SELECT COUNT(*) FROM voucher_entitlements WHERE order_id=? AND status='redeemed'", used.ID)

	cancelled, err := other.cancelOrder(ctx, unused.event(), reasonUserCancelled)
	f.must(err)
	if cancelled.RedemptionStatus != "void" || cancelled.PaymentStatus != paymentRefunding {
		t.Fatalf("unused entitlement was not voided and refunded: %+v", cancelled)
	}
	f.check(1, "SELECT COUNT(*) FROM voucher_entitlements WHERE order_id=? AND status='void'", unused.ID)
	f.check(1, "SELECT COUNT(*) FROM payment_event_outbox WHERE order_id=? AND event_id LIKE 'refund_requested:%'", unused.ID)
}

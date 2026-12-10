package payment

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/payment/channel"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/paymentsaga"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

type providerFixture struct {
	order                          channel.Order
	outcome                        string
	creates, closes, refundCreates int
	refund                         channel.Refund
	refundStatus                   string
}

func (f *providerFixture) QueryPayment(_ context.Context, id string) (channel.PaymentResult, error) {
	if f.outcome == "" {
		return channel.PaymentResult{}, channel.ErrNotFound
	}
	return channel.PaymentResult{OrderID: id, Amount: f.order.Amount, Currency: "CNY", Status: f.outcome, Reference: "wx-transaction-1"}, nil
}
func (f *providerFixture) CreatePayment(_ context.Context, order channel.Order) (string, error) {
	f.creates++
	f.order = order
	f.outcome = channel.Unpaid
	if f.creates == 1 {
		return "", channel.ErrUnknown
	}
	return "weixin://wxpay/bizpayurl?pr=test", nil
}
func (f *providerFixture) ClosePayment(_ context.Context, _ string) error {
	f.closes++
	f.outcome = channel.Closed
	return channel.ErrUnknown
}
func (f *providerFixture) CreateRefund(_ context.Context, refund channel.Refund) (channel.RefundResult, error) {
	f.refundCreates++
	f.refund = refund
	f.refundStatus = channel.Processing
	return channel.RefundResult{}, channel.ErrUnknown
}
func (f *providerFixture) QueryRefund(_ context.Context, id string) (channel.RefundResult, error) {
	if f.refundStatus == "" {
		return channel.RefundResult{}, channel.ErrNotFound
	}
	return channel.RefundResult{RefundID: id, Total: f.refund.Order.Amount, TransactionReference: "wx-transaction-1", PaymentResult: channel.PaymentResult{OrderID: f.refund.Order.ID, Amount: f.refund.Amount, Status: f.refundStatus, Currency: "CNY", Reference: "wx-" + id}}, nil
}

func TestProviderPaymentAndRefundRecovery(t *testing.T) {
	dsn := os.Getenv("HMDP_TEST_PROVIDER_DSN")
	if dsn == "" {
		t.Skip("run scripts/stage7-local.sh payment with HMDP_PAYMENT_PROVIDER_TEST=1")
	}
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { pool.Close() })
	ctx := t.Context()
	const id = "AAAAAAAAAAAAAAAAAAAAAAAAAA"
	provider := &providerFixture{}
	s := New(db)
	s.UseProvider("wechatpay", provider)
	if err := s.ConfigureAccountingMerchant(ctx, "1234567890"); err != nil {
		t.Fatal(err)
	}
	execute := func(result *gorm.DB) {
		t.Helper()
		if result.Error != nil {
			t.Fatal(result.Error)
		}
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	number := func(query string, args ...any) int {
		t.Helper()
		var result int
		must(db.Raw(query, args...).Row().Scan(&result))
		return result
	}
	request := paymentsaga.NewEvent(paymentsaga.Request, "123", id, 1500).UseVersion(2)
	request.Channel = "wechatpay"
	request.ExpiresAt = time.Now().Add(15 * time.Minute).Unix()
	must(db.Transaction(func(tx *gorm.DB) error { return s.ApplyCommand(tx, request) }, &sql.TxOptions{Isolation: sql.LevelReadCommitted}))
	must(s.reconcileChannel(ctx, id))
	if number("SELECT attempts FROM payment_channel_checks WHERE payment_id=?", id) != 1 {
		t.Fatal("timed out prepay was not rescheduled")
	}
	due := func() {
		execute(db.Exec("UPDATE payment_channel_checks SET next_check_at=UTC_TIMESTAMP(3) WHERE payment_id=?", id))
	}
	due()
	must(s.reconcileChannel(ctx, id))
	if provider.creates != 2 || number("SELECT COUNT(*) FROM payment_event_outbox WHERE event_id=?", paymentsaga.Checkout+":"+id) != 1 {
		t.Fatal("create retry did not recover checkout URL")
	}
	if _, err := s.Capture(ctx, id, "simulated-invalid", false, false); !errors.Is(err, ErrClosed) {
		t.Fatal("simulated capture accepted for external payment")
	}
	provider.outcome = channel.Paid
	due()
	must(s.reconcileChannel(ctx, id))
	result, err := provider.QueryPayment(ctx, id)
	must(err)
	notice := channel.Notification{ID: "pay-1", Payment: result}
	must(s.ReceiveNotification(ctx, "wechatpay", notice))
	must(s.ReceiveNotification(ctx, "wechatpay", notice))
	notice.ID = "bad-amount"
	notice.Payment.Amount++
	if err := s.ReceiveNotification(ctx, "wechatpay", notice); !errors.Is(err, channel.ErrInvalid) {
		t.Fatalf("bad callback amount: %v", err)
	}
	notice.ID = "bad-currency"
	notice.Payment.Amount--
	notice.Payment.Currency = "USD"
	if err := s.ReceiveNotification(ctx, "wechatpay", notice); !errors.Is(err, channel.ErrInvalid) {
		t.Fatalf("bad callback currency: %v", err)
	}
	if number("SELECT COUNT(*) FROM payment_callback_inbox") != 1 || number("SELECT COUNT(*) FROM payment_ledger WHERE kind='capture'") != 1 {
		t.Fatal("callback and query did not converge to one capture")
	}
	refund, err := s.RequestRefund(ctx, id, "first-refund", 700)
	must(err)
	must(s.reconcileProviderRefund(ctx, refund.RefundID))
	if number("SELECT attempts FROM payment_channel_refunds WHERE refund_id=?", refund.RefundID) != 1 {
		t.Fatal("refund timeout did not persist")
	}
	execute(db.Exec("UPDATE payment_channel_refunds SET next_check_at=UTC_TIMESTAMP(3) WHERE refund_id=?", refund.RefundID))
	must(s.reconcileProviderRefund(ctx, refund.RefundID))
	if number("SELECT COUNT(*) FROM refunds WHERE refund_id=? AND status='unknown'", refund.RefundID) != 1 {
		t.Fatal("uncertain refund did not retain reservation")
	}
	if _, err := s.RequestRefund(ctx, id, "exceeds", 900); !errors.Is(err, ErrRefundAmount) {
		t.Fatalf("refund exceeded available balance: %v", err)
	}
	provider.refundStatus = channel.Refunded
	refundResult, err := provider.QueryRefund(ctx, refund.RefundID)
	must(err)
	refundNotice := channel.Notification{ID: "refund-1", Refund: &refundResult}
	must(s.ReceiveNotification(ctx, "wechatpay", refundNotice))
	must(s.ReceiveNotification(ctx, "wechatpay", refundNotice))
	if number("SELECT SUM(amount) FROM payment_ledger WHERE kind='refund'") != 700 || provider.refundCreates != 1 {
		t.Fatal("refund recovery repeated the debit")
	}

	fullRequest := paymentsaga.NewEvent(paymentsaga.Refund, "123", id, 1500).UseVersion(2)
	fullRequest.Channel = "wechatpay"
	must(db.Transaction(func(tx *gorm.DB) error { return s.ApplyCommand(tx, fullRequest) }, &sql.TxOptions{Isolation: sql.LevelReadCommitted}))
	execute(db.Exec("UPDATE payment_event_outbox SET published_at=UTC_TIMESTAMP(3) WHERE event_id=?", paymentsaga.Capture+":"+id))
	must(s.applyDeferredRefund(ctx, id))
	if number("SELECT amount FROM refunds WHERE refund_id=? AND status='pending'", fullRequest.RefundID) != 800 {
		t.Fatal("cancellation did not reserve exactly the unpaid refund balance")
	}
	provider.refundStatus = ""
	must(s.reconcileProviderRefund(ctx, fullRequest.RefundID))
	execute(db.Exec("UPDATE payment_channel_refunds SET next_check_at=UTC_TIMESTAMP(3) WHERE refund_id=?", fullRequest.RefundID))
	provider.refundStatus = channel.Refunded
	must(s.reconcileProviderRefund(ctx, fullRequest.RefundID))
	if number("SELECT SUM(amount) FROM payment_ledger WHERE kind='refund'") != 1500 ||
		number("SELECT COUNT(*) FROM payment_deferred_refunds WHERE payment_id=?", id) != 0 ||
		number("SELECT COUNT(*) FROM payment_event_outbox WHERE event_id=?", paymentsaga.Refunded+":"+id) != 1 {
		t.Fatal("full channel refund did not settle remaining balance exactly once")
	}

	const expiredID = "BBBBBBBBBBBBBBBBBBBBBBBBBB"
	provider.outcome, provider.order.Amount = channel.Unpaid, 2200
	closeEvent := paymentsaga.NewCloseEvent(paymentsaga.Close, "124", expiredID, 2200, 2)
	closeEvent.Channel, closeEvent.ExpiresAt = "wechatpay", time.Now().Add(-time.Minute).Unix()
	must(db.Transaction(func(tx *gorm.DB) error { return s.ApplyCommand(tx, closeEvent) }, &sql.TxOptions{Isolation: sql.LevelReadCommitted}))
	must(s.reconcileChannel(ctx, expiredID))
	row, err := s.Find(ctx, expiredID)
	must(err)
	if row.Status != pending {
		t.Fatalf("timed-out close finalized before query: %s", row.Status)
	}
	execute(db.Exec("UPDATE payment_channel_checks SET next_check_at=UTC_TIMESTAMP(3) WHERE payment_id=?", expiredID))
	must(s.reconcileChannel(ctx, expiredID))
	row, err = s.Find(ctx, expiredID)
	must(err)
	if row.Status != closed || provider.closes != 1 {
		t.Fatalf("close was not reconciled: %s", row.Status)
	}
}

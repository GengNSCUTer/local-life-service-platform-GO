package payment

import (
	"crypto/rand"
	"errors"
	"os"
	"testing"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/paymentsaga"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func TestRejectInvalidRedemptionCommand(t *testing.T) {
	for _, cmd := range []paymentsaga.Event{
		{Kind: paymentsaga.Request, RedemptionPolicy: "unsupported"},
		{Kind: paymentsaga.Close, Channel: "wechatpay", RedemptionPolicy: paymentsaga.SingleShopV1},
		{Kind: paymentsaga.Refund, RedemptionPolicy: paymentsaga.SingleShopV1},
	} {
		if err := New(nil).ApplyCommand(nil, cmd); !errors.Is(err, paymentsaga.ErrInvalid) {
			t.Fatalf("invalid command %+v: %v", cmd, err)
		}
	}
}

func TestRedemptionPaymentCommands(t *testing.T) {
	dsn := os.Getenv("HMDP_REDEMPTION_PAYMENT_DSN")
	if dsn == "" {
		t.Skip("set HMDP_REDEMPTION_PAYMENT_DSN to an isolated Payment database migrated through 011")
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
	ctx := t.Context()
	tx := db.WithContext(ctx).Begin()
	if tx.Error != nil {
		t.Fatal(tx.Error)
	}
	defer tx.Rollback()
	s := New(tx)
	if err := s.CheckSchema(ctx); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name       string
		version    int
		closeFirst bool
		policy     string
	}{
		{"close first v1", 1, true, paymentsaga.SingleShopV1},
		{"request first v2", 2, false, paymentsaga.SingleShopV1},
		{"legacy", 1, false, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			id, order := rand.Text(), rand.Text()
			request := paymentsaga.NewEvent(paymentsaga.Request, order, id, 500).UseVersion(tc.version)
			closeCmd := paymentsaga.NewCloseEvent(paymentsaga.Close, order, id, 500, tc.version)
			request.RedemptionPolicy, closeCmd.RedemptionPolicy = tc.policy, tc.policy
			first, second := request, closeCmd
			if tc.closeFirst {
				first, second = second, first
			}
			apply := func(e paymentsaga.Event) error {
				return tx.Transaction(func(tx *gorm.DB) error { return s.ApplyCommand(tx, e) })
			}
			must(apply(first))
			conflict := second
			if tc.policy == "" {
				conflict.RedemptionPolicy = paymentsaga.SingleShopV1
			} else {
				conflict.RedemptionPolicy = ""
			}
			if err := apply(conflict); !errors.Is(err, paymentsaga.ErrInvalid) {
				t.Fatalf("accepted conflicting policy: %v", err)
			}
			must(apply(second))
			must(apply(first))
			payment, err := s.Capture(ctx, id, rand.Text(), false, false)
			must(err)
			if payment.Status != captured || payment.RedemptionPolicy != tc.policy {
				t.Fatalf("capture = %+v", payment)
			}
			if err := apply(conflict); !errors.Is(err, paymentsaga.ErrInvalid) {
				t.Fatalf("conflicting policy after capture: %v", err)
			}
			if tc.policy == "" {
				_, err := s.RequestRefund(ctx, id, rand.Text(), 100)
				must(err)
				return
			}
			for _, amount := range []uint64{100, 500} {
				if _, err := s.RequestRefund(ctx, id, rand.Text(), amount); !errors.Is(err, ErrRefundState) {
					t.Fatalf("independent refund of %d: %v", amount, err)
				}
			}
			// Full cancellation waits until the corresponding capture was published.
			must(tx.Exec("UPDATE payment_event_outbox SET published_at=UTC_TIMESTAMP(3) WHERE event_id=?", paymentsaga.Capture+":"+id).Error)
			refund := paymentsaga.NewEvent(paymentsaga.Refund, order, id, 500).UseVersion(tc.version)
			must(apply(refund))
			must(s.applyDeferredRefund(ctx, id))
			must(apply(refund))
			payment, err = s.Find(ctx, id)
			must(err)
			var count int
			must(tx.Raw("SELECT COUNT(*) FROM refunds WHERE payment_id=? AND purpose='full' AND status='succeeded' AND amount=500", id).Row().Scan(&count))
			if payment.Status != refunded || count != 1 {
				t.Fatalf("payment status %q, full refunds %d", payment.Status, count)
			}
		})
	}
}

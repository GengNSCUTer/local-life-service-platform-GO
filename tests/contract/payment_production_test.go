package contract

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"net"
	"os"
	"testing"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/payment/rpc/paymentpb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/paymentsaga"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type expiryFixture struct {
	ctx                context.Context
	tradeDB, paymentDB *sql.DB
	broker             net.Addr
	request            func(string, string, int, ...int) map[string]any
	provider           paymentpb.PaymentClient
	trusted            context.Context
	publish            func(string, paymentsaga.Event)
	paymentWorker      func(string) (func(), string)
	stopPayment        func()
	tradeWorker        func(string) func()
	stopTrade          func()
}

func verifyPaymentExpiry(t *testing.T, f expiryFixture) {
	t.Helper()
	execute := func(db *sql.DB, query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(f.ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	number := func(db *sql.DB, query string, args ...any) int {
		t.Helper()
		var result int
		if err := db.QueryRowContext(f.ctx, query, args...).Scan(&result); err != nil {
			t.Fatal(err)
		}
		return result
	}
	checkout := func(buyer int, startPayment bool) (string, string) {
		t.Helper()
		id := f.request("POST", "/voucher-order/seckill/"+os.Getenv("HMDP_STAGE08_VOUCHER"), buyer, 202)["orderId"].(string)
		awaitStage08(t, f.ctx, "new confirmed order with a payment deadline", func() bool {
			return number(f.tradeDB, "SELECT COUNT(*) FROM seckill_orders WHERE id=? AND status='confirmed' AND payment_due_at > UTC_TIMESTAMP(3)", id) == 1
		})
		if !startPayment {
			return id, ""
		}
		pid := f.request("POST", "/voucher-order/"+id+"/payment", buyer, 202)["paymentId"].(string)
		awaitStage08(t, f.ctx, "new pending payment", func() bool {
			row, err := f.provider.GetPayment(f.trusted, &paymentpb.PaymentID{Id: pid})
			return err == nil && row.Status == "pending"
		})
		return id, pid
	}
	state := func(id string, buyer int, orderStatus, paymentStatus string) {
		t.Helper()
		awaitStage08(t, f.ctx, orderStatus+"/"+paymentStatus, func() bool {
			row := f.request("GET", "/voucher-order/"+id, buyer, 200)
			return row["status"] == orderStatus && row["paymentStatus"] == paymentStatus
		})
	}
	capture := func(id, event string, suppressCallback bool) (*paymentpb.PaymentRecord, error) {
		return f.provider.Capture(f.trusted, &paymentpb.CaptureRequest{PaymentId: id, EventId: event, SuppressCallback: suppressCallback})
	}
	legacyOrder, _ := checkout(10, false)
	f.request("POST", "/voucher-order/"+legacyOrder+"/cancel", 10, 200, 202)
	f.stopTrade()
	legacy := rand.Text()
	// Use the pre-upgrade insert shape and keep its unpublished v1 request.
	legacyRequest := paymentsaga.NewEvent(paymentsaga.Request, legacyOrder, legacy, 1234)
	payload, err := json.Marshal(legacyRequest)
	if err != nil {
		t.Fatal(err)
	}
	execute(f.tradeDB, "UPDATE seckill_orders SET payment_status='pending', payment_due_at=NULL WHERE id=?", legacyOrder)
	execute(f.tradeDB, "INSERT INTO trade_payment_attempts (order_id,payment_id,amount) VALUES (?,?,1234)", legacyOrder, legacy)
	execute(f.tradeDB, "UPDATE seckill_orders SET current_payment_id = ? WHERE id = ?", legacy, legacyOrder)
	execute(f.tradeDB, "INSERT INTO payment_event_outbox (event_id,order_id,payload) VALUES (?,?,?)", legacyRequest.ID, legacyOrder, payload)
	f.tradeWorker("expiry-verification")
	if number(f.tradeDB, `SELECT COUNT(*) FROM seckill_orders WHERE id=? AND payment_due_at BETWEEN
		TIMESTAMPADD(MINUTE,14,UTC_TIMESTAMP(3)) AND TIMESTAMPADD(MINUTE,15,UTC_TIMESTAMP(3))`, legacyOrder) != 1 {
		t.Fatal("upgraded pending order did not acquire its grace window")
	}
	awaitStage08(t, f.ctx, "legacy payment published and consumed on v1", func() bool {
		return number(f.paymentDB, "SELECT COUNT(*) FROM payment_attempts WHERE payment_id=? AND protocol_version=1 AND status='pending'", legacy) == 1
	})
	missedOrder, missed := checkout(5, true)
	queryOrder, query := checkout(6, true)
	unpaidOrder, _ := checkout(7, false)
	paidRaceOrder, paidRace := checkout(8, true)
	closeOrder, closeID := checkout(9, true)
	f.stopPayment()
	for _, item := range []struct{ id, event string }{{missed, "missed-callback"}, {paidRace, "channel-paid-before-close"}} {
		row, err := capture(item.id, item.event, true)
		if err != nil || row.Status != "pending" {
			t.Fatalf("suppress callback: %v, %v", row, err)
		}
	}
	if number(f.paymentDB, "SELECT COUNT(*) FROM payment_ledger WHERE payment_id IN (?, ?)", missed, paidRace) != 0 {
		t.Fatal("ledger changed while callback and Payment Worker were absent")
	}
	execute(f.paymentDB, "UPDATE payment_channel_checks SET next_check_at=UTC_TIMESTAMP(3) WHERE payment_id=?", missed)
	execute(f.paymentDB, "UPDATE simulated_channel_payments SET query_blocked_until=TIMESTAMPADD(MINUTE,5,UTC_TIMESTAMP(3)) WHERE payment_id=?", query)
	execute(f.paymentDB, "UPDATE simulated_channel_payments SET close_blocked_until=TIMESTAMPADD(MINUTE,5,UTC_TIMESTAMP(3)) WHERE payment_id=?", closeID)
	execute(f.tradeDB, "UPDATE seckill_orders SET payment_due_at=TIMESTAMPADD(SECOND,-1,UTC_TIMESTAMP(3)) WHERE id IN (?,?,?,?,?)", queryOrder, unpaidOrder, paidRaceOrder, closeOrder, legacyOrder)
	awaitStage08(t, f.ctx, "durable close commands during Payment outage", func() bool {
		return number(f.tradeDB, "SELECT COUNT(*) FROM payment_event_outbox WHERE event_id IN (?,?,?,?) AND protocol_version=2 AND published_at IS NOT NULL",
			paymentsaga.Close+":"+query, paymentsaga.Close+":"+paidRace, paymentsaga.Close+":"+closeID, paymentsaga.Close+":"+legacy) == 4
	})
	f.request("POST", "/voucher-order/"+unpaidOrder+"/payment", 7, 409)
	f.request("POST", "/voucher-order/"+closeOrder+"/payment", 9, 409)
	stop, _ := f.paymentWorker("channel-checks")
	state(missedOrder, 5, "confirmed", "paid")
	state(paidRaceOrder, 8, "confirmed", "paid")
	state(unpaidOrder, 7, "cancelled", "closed")
	state(legacyOrder, 10, "cancelled", "closed")
	if number(f.tradeDB, "SELECT COUNT(*) FROM seckill_order_resolutions WHERE order_id=? AND reason='user_cancelled'", legacyOrder) != 1 {
		t.Fatal("legacy payment closure changed the existing inventory resolution")
	}
	awaitStage08(t, f.ctx, "unknown results rescheduled", func() bool {
		return number(f.paymentDB, `SELECT COUNT(*) FROM payment_channel_checks WHERE payment_id IN (?,?) AND close_requested
			AND attempts >= 1 AND next_check_at > UTC_TIMESTAMP(3)`, query, closeID) == 2
	})
	state(queryOrder, 6, "confirmed", "pending")
	state(closeOrder, 9, "confirmed", "pending")
	if number(f.tradeDB, "SELECT COUNT(*) FROM seckill_order_resolutions WHERE order_id IN (?,?)", queryOrder, closeOrder) != 0 {
		t.Fatal("stock released while channel status was unknown")
	}
	stop()
	execute(f.paymentDB, "UPDATE simulated_channel_payments SET query_blocked_until=NULL, close_blocked_until=NULL WHERE payment_id IN (?,?)", query, closeID)
	execute(f.paymentDB, "UPDATE payment_channel_checks SET next_check_at=UTC_TIMESTAMP(3) WHERE payment_id IN (?,?)", query, closeID)
	f.paymentWorker("channel-checks-resumed")
	state(queryOrder, 6, "cancelled", "closed")
	state(closeOrder, 9, "cancelled", "closed")
	if _, err := capture(closeID, "callback-after-close", false); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("capture after close: %v", err)
	}
	f.publish(paymentsaga.CommandsV2, paymentsaga.NewCloseEvent(paymentsaga.Close, closeOrder, closeID, 1234, 2))
	f.publish(paymentsaga.ResultsV2, paymentsaga.NewCloseEvent(paymentsaga.Closed, closeOrder, closeID, 1234, 2))
	awaitStage08Offsets(t, f.ctx, f.broker, paymentsaga.CommandsV2, "hmdp-payment-commands-v2")
	awaitStage08Offsets(t, f.ctx, f.broker, paymentsaga.ResultsV2, "hmdp-trade-payment-results-v2")
	awaitStage08(t, f.ctx, "exactly three compensated expired orders", func() bool {
		return number(f.tradeDB, "SELECT COUNT(*) FROM seckill_order_resolutions WHERE redis_synced AND reason='payment_timeout'") == 3
	})
	for _, check := range []struct {
		query string
		want  int
	}{
		{"SELECT COUNT(*) FROM payment_ledger WHERE kind='capture'", 6},
		{"SELECT COUNT(*) FROM payment_ledger WHERE kind='refund'", 3},
		{"SELECT COUNT(*) FROM payment_attempts WHERE status='closed'", 3},
		{"SELECT COUNT(*) FROM payment_channel_checks", 0},
		{"SELECT COUNT(*) FROM payment_event_outbox WHERE published_at IS NULL", 0},
	} {
		if got := number(f.paymentDB, check.query); got != check.want {
			t.Fatalf("%s = %d, want %d", check.query, got, check.want)
		}
	}
	t.Log("missed callback recovered, capture won close race, query and close timeouts retried, legacy v1 payment closed and three expired orders compensated")
}

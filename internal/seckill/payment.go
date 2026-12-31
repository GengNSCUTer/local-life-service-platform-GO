package seckill

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/paymentsaga"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	paymentUnpaid    = "unpaid"
	paymentPending   = "pending"
	paymentPaid      = "paid"
	paymentRefunding = "refunding"
	paymentRefunded  = "refunded"
	paymentClosed    = "closed"
	paymentFailed    = "failed"
)

var (
	ErrPaymentDisabled = errors.New("simulated payment is disabled")
	ErrPaymentState    = errors.New("order cannot start payment")
	paymentStartKey    = regexp.MustCompile(`^[a-zA-Z0-9_.:-]{1,96}$`)
)

type Payment struct {
	PaymentID       string `json:"paymentId"`
	Amount          uint64 `json:"amount"`
	Status          string `json:"status"`
	CheckoutURL     string `json:"checkoutUrl,omitempty"`
	Channel         string `json:"-"`
	AttemptNo       uint32 `json:"-"`
	ProtocolVersion int    `json:"-"`
}

func (s *Service) EnablePayment(ctx context.Context, expiry bool, timeout time.Duration, channels ...string) error {
	name := "simulated"
	if len(channels) == 1 && channels[0] != "" {
		name = channels[0]
	}
	if s.redemptionEnabled && name != "simulated" {
		return errRedemptionPayment
	}
	if name != "simulated" && (name != "wechatpay" || !expiry || timeout < 2*time.Minute) {
		return errors.New("WeChat Pay requires payment expiry of at least two minutes")
	}
	for _, query := range []string{"SELECT payment_status, payment_due_at, payment_close_requested_at, current_payment_id FROM seckill_orders LIMIT 0", "SELECT payment_id, attempt_no, checkout_url FROM trade_payment_attempts LIMIT 0"} {
		rows, err := s.db.WithContext(ctx).Raw(query).Rows()
		if err != nil {
			return fmt.Errorf("check Trade payment schema: %w", err)
		}
		if err := rows.Close(); err != nil {
			return err
		}
	}
	if err := paymentsaga.CheckOutbox(ctx, s.db); err != nil {
		return err
	}
	s.paymentEnabled = true
	s.paymentChannel = name
	if expiry {
		s.paymentTimeout = timeout
	}
	return nil
}

func ValidPaymentStartKey(key string) bool { return key == "" || paymentStartKey.MatchString(key) }

func (s *Service) StartPayment(ctx context.Context, orderID string, buyer uint64, key string) (Payment, error) {
	if !s.paymentEnabled {
		return Payment{}, ErrPaymentDisabled
	}
	if !ValidPaymentStartKey(key) {
		return Payment{}, ErrPaymentState
	}
	var payment Payment
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		order, err := lockPaymentOrder(tx, orderID)
		if err != nil {
			return err
		}
		if order.UserID != buyer {
			return ErrOrderNotFound
		}
		if experimentMarker(order.ID) != 0 {
			if _, err := storedChoice(tx, order); err != nil {
				return err
			}
		}
		if key != "" {
			err = tx.Table("trade_payment_attempts AS p").Select("p.*").
				Joins("JOIN trade_payment_start_requests r ON r.payment_id = p.payment_id").
				Take(&payment, "r.order_id = ? AND r.idempotency_key = ?", order.ID, key).Error
			if err == nil {
				if order.CurrentPaymentID != nil && *order.CurrentPaymentID == payment.PaymentID {
					payment.Status = order.PaymentStatus
				}
				if payment.Status != paymentPending || order.Status != statusConfirmed || order.PaymentCloseRequestedAt != nil ||
					(order.PaymentDueAt != nil && !order.PaymentDueAt.After(time.Now())) {
					payment.CheckoutURL = ""
				}
				return nil
			}
			if !errors.Is(err, gorm.ErrRecordNotFound) {
				return err
			}
		}
		if order.Status != statusConfirmed {
			return ErrPaymentState
		}
		now := time.Now()
		if order.PaymentCloseRequestedAt != nil ||
			((order.PaymentStatus == paymentUnpaid || order.PaymentStatus == paymentPending || order.PaymentStatus == paymentFailed) &&
				order.PaymentDueAt != nil && !order.PaymentDueAt.After(now)) {
			return ErrPaymentState
		}
		if order.PaymentStatus != paymentUnpaid {
			payment, err = loadTradePayment(tx, order.ID)
			if err != nil {
				return err
			}
			if order.PaymentStatus != paymentFailed || key == "" || order.PaymentDueAt == nil {
				payment.Status = order.PaymentStatus
				if payment.Status != paymentPending {
					payment.CheckoutURL = ""
				}
				return bindPaymentRequest(tx, order.ID, key, payment.PaymentID)
			}
			if payment.Status != paymentFailed && payment.Status != paymentClosed {
				return ErrPaymentState
			}
			payment.AttemptNo++
		} else if order.OriginalCents != nil || order.PayableCents != nil {
			if order.OriginalCents == nil || order.PayableCents == nil || *order.PayableCents == 0 || *order.PayableCents > *order.OriginalCents {
				return ErrPaymentState
			}
			payment = Payment{Amount: *order.PayableCents, AttemptNo: 1}
		} else {
			var voucher struct{ PayValue uint64 }
			if err := tx.Table("tb_voucher").Select("pay_value").Take(&voucher, "id = ?", order.VoucherID).Error; err != nil {
				if errors.Is(err, gorm.ErrRecordNotFound) {
					return ErrPaymentState
				}
				return err
			}
			payment = Payment{Amount: voucher.PayValue, AttemptNo: 1}
		}
		payment.PaymentID, payment.Status, payment.ProtocolVersion = rand.Text(), paymentPending, 1
		payment.CheckoutURL, payment.Channel = "", s.paymentChannel
		due := order.PaymentDueAt
		if s.paymentTimeout > 0 || payment.AttemptNo > 1 {
			payment.ProtocolVersion = 2
			if due == nil {
				due = s.paymentDeadline(now)
			}
		}
		if payment.Channel != "simulated" && (due == nil || !due.After(now.Add(time.Minute)) || payment.Amount == 0) {
			return ErrPaymentState
		}
		event := payment.event(paymentsaga.Request, order.ID)
		if event.Channel != "" {
			event.ExpiresAt = due.Unix()
		}
		if err := s.setRedemptionPolicy(tx, order.VoucherID, &event); err != nil {
			return err
		}
		if err := tx.Exec(`INSERT INTO trade_payment_attempts (order_id, payment_id, amount, protocol_version, attempt_no, channel)
			VALUES (?, ?, ?, ?, ?, ?)`, order.ID, payment.PaymentID, payment.Amount, payment.ProtocolVersion, payment.AttemptNo, payment.Channel).Error; err != nil {
			return err
		}
		if err := tx.Table("seckill_orders").Where("id = ?", order.ID).Update("current_payment_id", payment.PaymentID).Error; err != nil {
			return err
		}
		if err := bindPaymentRequest(tx, order.ID, key, payment.PaymentID); err != nil {
			return err
		}
		if err := updatePaymentState(tx, order, paymentPending, due); err != nil {
			return err
		}
		return paymentsaga.Enqueue(tx, event)
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if errors.Is(err, ErrOrderNotFound) {
		if order, findErr := s.findBuyerOrder(ctx, orderID, buyer); findErr == nil && order.Status == statusPending {
			return Payment{}, ErrPaymentState
		}
	}
	return payment, err
}

func bindPaymentRequest(tx *gorm.DB, orderID, key, paymentID string) error {
	if key == "" {
		return nil
	}
	return tx.Exec(`INSERT INTO trade_payment_start_requests (order_id, idempotency_key, payment_id) VALUES (?, ?, ?)`,
		orderID, key, paymentID).Error
}

func (payment Payment) event(kind, orderID string) paymentsaga.Event {
	event := paymentsaga.NewEvent(kind, orderID, payment.PaymentID, payment.Amount).
		UseVersion(payment.ProtocolVersion).WithAttempt(payment.AttemptNo)
	if payment.Channel != "simulated" {
		event.Channel = payment.Channel
	}
	return event
}

func (s *Service) ApplyPaymentResult(tx *gorm.DB, event paymentsaga.Event) error {
	if event.RedemptionPolicy != "" {
		return paymentsaga.ErrInvalid
	}
	if event.Kind == paymentsaga.Closed {
		ctx := tx.Statement.Context
		order, err := loadOrder(ctx, tx, event.OrderID)
		if err != nil {
			return err
		}
		activity, err := findInventoryLayout(ctx, tx, order.VoucherID)
		if err != nil {
			return err
		}
		if !activity.accepts(order.event()) {
			return paymentsaga.ErrInvalid
		}
		var cancelled Order
		return s.cancelOrderTx(tx, activity, order.event(), reasonPaymentTimeout, &event, &cancelled)
	}
	var redemption *captureRedemption
	if s.redemptionSchema && event.Kind == paymentsaga.Capture {
		var err error
		redemption, err = prepareCaptureRedemption(tx, event.OrderID)
		if err != nil {
			return err
		}
	}
	order, err := lockPaymentOrder(tx, event.OrderID)
	if err != nil {
		return err
	}
	payment, err := loadResultPayment(tx, event)
	if err != nil {
		return err
	}
	current := order.CurrentPaymentID != nil && *order.CurrentPaymentID == payment.PaymentID
	switch event.Kind {
	case paymentsaga.Checkout:
		if current && payment.Status == paymentPending && order.Status == statusConfirmed {
			return tx.Table("trade_payment_attempts").Where("payment_id=?", payment.PaymentID).Update("checkout_url", event.CheckoutURL).Error
		}
		return nil
	case paymentsaga.Failed:
		return markAttemptFailed(tx, order, payment, current, paymentFailed)
	case paymentsaga.Capture:
		switch payment.Status {
		case "captured", paymentRefunding, paymentRefunded:
			return nil
		}
		if !current || order.Status == statusCancelled {
			if current {
				return requestRefund(tx, order, payment)
			}
			return enqueueAttemptRefund(tx, order.ID, payment)
		}
		if order.Status == statusConfirmed {
			return completeCurrentCapture(tx, order, payment, redemption)
		}
	case paymentsaga.Refunded:
		if payment.Status == paymentRefunded {
			return nil
		}
		if payment.Status == paymentRefunding {
			if err := setAttemptStatus(tx, payment, paymentRefunded); err != nil {
				return err
			}
			if current && order.Status == statusCancelled {
				return updatePaymentState(tx, order, paymentRefunded, nil)
			}
			return nil
		}
	}
	return paymentsaga.ErrInvalid
}

func completeCurrentCapture(tx *gorm.DB, order Order, payment Payment, redemption *captureRedemption) error {
	if redemption != nil {
		if redemption.rule.VoucherID != order.VoucherID || !redemption.activity.accepts(order.event()) ||
			payment.Channel != "simulated" || (order.PaymentStatus != paymentPending && order.PaymentStatus != paymentFailed) {
			return paymentsaga.ErrInvalid
		}
		if redemption.rule.expired(time.Now()) {
			if err := requestRefund(tx, order, payment); err != nil {
				return err
			}
			return cancelLockedOrder(tx, redemption.activity, &order, reasonRedemptionExpired)
		}
		if err := redemption.rule.issue(tx, order, payment); err != nil {
			return err
		}
	}
	if err := setAttemptStatus(tx, payment, "captured"); err != nil {
		return err
	}
	return updatePaymentState(tx, order, paymentPaid, nil)
}

func markAttemptFailed(tx *gorm.DB, order Order, payment Payment, current bool, state string) error {
	if payment.Status != paymentPending {
		return nil
	}
	if err := setAttemptStatus(tx, payment, state); err != nil {
		return err
	}
	if current && order.PaymentStatus == paymentPending {
		return updatePaymentState(tx, order, paymentFailed, order.PaymentDueAt)
	}
	return nil
}

func loadResultPayment(tx *gorm.DB, event paymentsaga.Event) (Payment, error) {
	var payment Payment
	err := tx.Table("trade_payment_attempts").Take(&payment, "payment_id = ? AND order_id = ?", event.PaymentID, event.OrderID).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return payment, paymentsaga.ErrInvalid
	}
	name := event.Channel
	if name == "" {
		name = "simulated"
	}
	if err == nil && (payment.Channel != name || payment.Amount != event.Amount || payment.ProtocolVersion != event.PaymentVersion() || payment.AttemptNo != event.AttemptNumber()) {
		return payment, paymentsaga.ErrInvalid
	}
	return payment, err
}

func setAttemptStatus(tx *gorm.DB, payment Payment, status string) error {
	return tx.Table("trade_payment_attempts").Where("payment_id = ?", payment.PaymentID).Update("status", status).Error
}

func lockPaymentOrder(tx *gorm.DB, orderID string) (Order, error) {
	var order Order
	err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Table("seckill_orders").Take(&order, "id = ?", orderID).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return Order{}, ErrOrderNotFound
	}
	return order, err
}

func loadTradePayment(tx *gorm.DB, orderID string) (Payment, error) {
	var payment Payment
	err := tx.Table("trade_payment_attempts AS p").Select("p.*").
		Joins("JOIN seckill_orders o ON o.current_payment_id = p.payment_id").Take(&payment, "o.id = ?", orderID).Error
	return payment, err
}

func updatePaymentState(tx *gorm.DB, order Order, next string, due *time.Time) error {
	result := tx.Table("seckill_orders").Where("id = ? AND status = ? AND payment_status = ?", order.ID, order.Status, order.PaymentStatus).Updates(map[string]any{"payment_status": next, "payment_due_at": due, "payment_close_requested_at": nil})
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected != 1 {
		return fmt.Errorf("payment state changed for order %s", order.ID)
	}
	return nil
}

func requestRefund(tx *gorm.DB, order Order, payment Payment) error {
	if err := updatePaymentState(tx, order, paymentRefunding, nil); err != nil {
		return err
	}
	return enqueueAttemptRefund(tx, order.ID, payment)
}

func enqueueAttemptRefund(tx *gorm.DB, orderID string, payment Payment) error {
	if err := setAttemptStatus(tx, payment, paymentRefunding); err != nil {
		return err
	}
	return paymentsaga.Enqueue(tx, payment.event(paymentsaga.Refund, orderID))
}

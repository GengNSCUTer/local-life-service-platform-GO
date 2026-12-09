package seckill

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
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
)

var (
	ErrPaymentDisabled = errors.New("simulated payment is disabled")
	ErrPaymentState    = errors.New("order cannot start payment")
)

type Payment struct {
	PaymentID       string `json:"paymentId"`
	Amount          uint64 `json:"amount"`
	Status          string `json:"status" gorm:"-"`
	ProtocolVersion int    `json:"-"`
}

func (s *Service) EnablePayment(ctx context.Context, expiry bool, timeout time.Duration) error {
	for _, query := range []string{"SELECT payment_status, payment_due_at, payment_close_requested_at FROM seckill_orders LIMIT 0", "SELECT payment_id, protocol_version FROM trade_payments LIMIT 0"} {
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
	if expiry {
		s.paymentTimeout = timeout
	}
	return nil
}

func (s *Service) StartPayment(ctx context.Context, orderID string, buyer uint64) (Payment, error) {
	if !s.paymentEnabled {
		return Payment{}, ErrPaymentDisabled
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
		if order.Status != statusConfirmed {
			return ErrPaymentState
		}
		now := time.Now()
		if order.PaymentCloseRequestedAt != nil ||
			((order.PaymentStatus == paymentUnpaid || order.PaymentStatus == paymentPending) && order.PaymentDueAt != nil && !order.PaymentDueAt.After(now)) {
			return ErrPaymentState
		}
		if order.PaymentStatus != paymentUnpaid {
			payment, err = loadTradePayment(tx, orderID)
			payment.Status = order.PaymentStatus
			return err
		}
		var voucher struct{ PayValue uint64 }
		if err := tx.Table("tb_voucher").Select("pay_value").Take(&voucher, "id = ?", order.VoucherID).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return ErrPaymentState
			}
			return err
		}
		payment = Payment{PaymentID: rand.Text(), Amount: voucher.PayValue, Status: paymentPending, ProtocolVersion: 1}
		due := order.PaymentDueAt
		if s.paymentTimeout > 0 {
			payment.ProtocolVersion = 2
			if due == nil {
				due = s.paymentDeadline(now)
			}
		}
		if err := tx.Exec("INSERT INTO trade_payments (order_id, payment_id, amount, protocol_version) VALUES (?, ?, ?, ?)", orderID, payment.PaymentID, payment.Amount, payment.ProtocolVersion).Error; err != nil {
			return err
		}
		if err := updatePaymentState(tx, order, paymentPending, due); err != nil {
			return err
		}
		return paymentsaga.Enqueue(tx, paymentsaga.NewEvent(paymentsaga.Request, orderID, payment.PaymentID, payment.Amount).UseVersion(payment.ProtocolVersion))
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if errors.Is(err, ErrOrderNotFound) {
		if order, findErr := s.FindOrder(ctx, orderID, buyer); findErr == nil && order.Status == statusPending {
			return Payment{}, ErrPaymentState
		}
	}
	return payment, err
}

func (s *Service) ApplyPaymentResult(tx *gorm.DB, event paymentsaga.Event) error {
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
		return cancelOrderTx(tx, activity, order.event(), reasonPaymentTimeout, &event, &cancelled)
	}
	order, err := lockPaymentOrder(tx, event.OrderID)
	if err != nil {
		return err
	}
	payment, err := loadTradePayment(tx, event.OrderID)
	if err != nil {
		return err
	}
	if payment.PaymentID != event.PaymentID || payment.Amount != event.Amount || payment.ProtocolVersion != event.PaymentVersion() {
		return paymentsaga.ErrInvalid
	}
	switch event.Kind {
	case paymentsaga.Capture:
		switch order.PaymentStatus {
		case paymentPaid, paymentRefunding, paymentRefunded:
			return nil
		case paymentPending:
			switch order.Status {
			case statusConfirmed:
				return updatePaymentState(tx, order, paymentPaid, nil)
			case statusCancelled:
				return requestRefund(tx, order, payment)
			}
		}
	case paymentsaga.Refunded:
		if order.Status == statusCancelled {
			switch order.PaymentStatus {
			case paymentRefunded:
				return nil
			case paymentRefunding:
				return updatePaymentState(tx, order, paymentRefunded, nil)
			}
		}
	}
	return paymentsaga.ErrInvalid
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
	err := tx.Table("trade_payments").Take(&payment, "order_id = ?", orderID).Error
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
	return paymentsaga.Enqueue(tx, paymentsaga.NewEvent(paymentsaga.Refund, order.ID, payment.PaymentID, payment.Amount).UseVersion(payment.ProtocolVersion))
}

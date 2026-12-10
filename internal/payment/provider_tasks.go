package payment

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/payment/channel"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/paymentsaga"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

func (s *Service) UseProvider(name string, provider channel.Provider) {
	s.providerName, s.provider = name, provider
}

type providerPaymentTask struct {
	CloseRequested bool
	RetryTask      `gorm:"embedded"`
}

func (s *Service) reconcileProviderPayment(ctx context.Context, payment Payment) error {
	var task providerPaymentTask
	query := s.db.WithContext(ctx).Table("payment_channel_checks").Where("payment_id=? AND manual_at IS NULL AND next_check_at <= UTC_TIMESTAMP(3)", payment.PaymentID)
	if err := query.Take(&task).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil
		}
		return err
	}
	if task.expired() {
		return failTask(query, "next_check_at", task.RetryTask, errors.New("channel review age exceeded"))
	}
	if s.provider == nil || payment.Channel != s.providerName {
		return failTask(query.Where("attempts=?", task.Attempts), "next_check_at", task.RetryTask, errors.New("payment channel unavailable"))
	}
	order := channel.Order{ID: payment.PaymentID, Amount: payment.Amount, Currency: payment.Currency}
	if payment.ChannelExpiresAt != nil {
		order.Expires = *payment.ChannelExpiresAt
	}
	result, err := s.provider.QueryPayment(ctx, order.ID)
	var checkout string
	switch {
	case errors.Is(err, channel.ErrNotFound):
		if task.CloseRequested || !order.Expires.After(time.Now().Add(65*time.Second)) {
			// Keep querying through the order lifetime so an in-flight create cannot race a local close.
			if order.Expires.Add(time.Minute).After(time.Now()) {
				err = nil
				break
			}
			result = channel.PaymentResult{OrderID: order.ID, Amount: order.Amount, Currency: order.Currency, Status: channel.Closed}
			err = nil
		} else {
			checkout, err = s.provider.CreatePayment(ctx, order)
		}
	case err != nil:
	case result.OrderID != order.ID ||
		(result.Amount != 0 && result.Amount != order.Amount) || (result.Currency != "" && result.Currency != order.Currency):
		err = channel.ErrInvalid
	case (result.Status == channel.Unpaid && task.CloseRequested) || result.Status == channel.Failed:
		err = s.provider.ClosePayment(ctx, order.ID)
		if err == nil && (task.CloseRequested || result.Status == channel.Unpaid) {
			result.Status = channel.Closed
		}
	case result.Status == channel.Unpaid && payment.CheckoutURL == "" && order.Expires.After(time.Now().Add(65*time.Second)):
		checkout, err = s.provider.CreatePayment(ctx, order)
	}
	applyCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	return s.db.WithContext(applyCtx).Transaction(func(tx *gorm.DB) error {
		locked, lockErr := get(tx.Clauses(clause.Locking{Strength: "UPDATE"}), order.ID)
		if lockErr != nil || locked.Status != pending {
			return lockErr
		}
		due := tx.Table("payment_channel_checks").Where("payment_id=? AND close_requested=? AND attempts=? AND manual_at IS NULL AND next_check_at<=UTC_TIMESTAMP(3)", order.ID, task.CloseRequested, task.Attempts)
		if err != nil {
			return failTask(due, "next_check_at", task.RetryTask, err)
		}
		switch result.Status {
		case channel.Paid, channel.Closed, channel.Failed:
			if result.Status != channel.Paid {
				result.Amount, result.Currency = locked.Amount, locked.Currency
			}
			if err := tx.SavePoint("provider_payment").Error; err != nil {
				return err
			}
			if err := applyProviderPayment(tx, locked, result); err != nil {
				if rollbackErr := tx.RollbackTo("provider_payment").Error; rollbackErr != nil {
					return errors.Join(err, rollbackErr)
				}
				return failTask(due, "next_check_at", task.RetryTask, err)
			}
			return nil
		}
		if checkout != "" && locked.CheckoutURL == "" && !task.CloseRequested {
			if err := tx.Table("payment_attempts").Where("payment_id=?", order.ID).Update("checkout_url", checkout).Error; err != nil {
				return err
			}
			event := payment.event(paymentsaga.Checkout)
			event.CheckoutURL = checkout
			if err := paymentsaga.Enqueue(tx, event); err != nil {
				return err
			}
		}
		return due.Updates(map[string]any{"next_check_at": gorm.Expr(nextChannelCheck), "attempts": 0, "last_error": nil}).Error
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
}

type channelRefundTask struct {
	RefundID  string
	RetryTask `gorm:"embedded"`
}

func (s *Service) reconcileProviderRefund(ctx context.Context, id string) error {
	var task channelRefundTask
	query := s.db.WithContext(ctx).Table("payment_channel_refunds").Where("refund_id=? AND manual_at IS NULL AND next_check_at<=UTC_TIMESTAMP(3)", id)
	if err := query.Take(&task).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil
		}
		return err
	}
	var refund Refund
	if err := s.db.WithContext(ctx).Table("refunds").Take(&refund, "refund_id=?", id).Error; err != nil {
		return err
	}
	payment, err := get(s.db.WithContext(ctx), refund.PaymentID)
	if err != nil {
		return err
	}
	if s.provider == nil || payment.Channel != s.providerName {
		return failTask(query.Where("attempts=?", task.Attempts), "next_check_at", task.RetryTask, errors.New("refund channel unavailable"))
	}
	if task.expired() {
		return failTask(query, "next_check_at", task.RetryTask, errors.New("refund review age exceeded"))
	}
	result, err := s.provider.QueryRefund(ctx, id)
	if errors.Is(err, channel.ErrNotFound) {
		result, err = s.provider.CreateRefund(ctx, channel.Refund{ID: id, Order: channel.Order{ID: payment.PaymentID, Amount: payment.Amount, Currency: payment.Currency}, Amount: refund.Amount})
	}
	if err == nil && result.RefundID != id {
		err = channel.ErrInvalid
	}
	applyCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	return s.db.WithContext(applyCtx).Transaction(func(tx *gorm.DB) error {
		locked, lockErr := get(tx.Clauses(clause.Locking{Strength: "UPDATE"}), payment.PaymentID)
		if lockErr != nil {
			return lockErr
		}
		due := tx.Table("payment_channel_refunds").Where("refund_id=? AND attempts=? AND manual_at IS NULL AND next_check_at<=UTC_TIMESTAMP(3)", id, task.Attempts)
		if err != nil {
			return failTask(due, "next_check_at", task.RetryTask, err)
		}
		if err := tx.SavePoint("provider_refund").Error; err != nil {
			return err
		}
		if err := applyProviderRefund(tx, locked, result); err != nil {
			if rollbackErr := tx.RollbackTo("provider_refund").Error; rollbackErr != nil {
				return errors.Join(err, rollbackErr)
			}
			return failTask(due, "next_check_at", task.RetryTask, err)
		}
		return due.Updates(map[string]any{"next_check_at": gorm.Expr(nextChannelCheck), "attempts": 0, "last_error": nil}).Error
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
}

func applyProviderRefund(tx *gorm.DB, payment Payment, result channel.RefundResult) error {
	var refund Refund
	if err := tx.Table("refunds").Take(&refund, "refund_id=? AND payment_id=?", result.RefundID, payment.PaymentID).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return channel.ErrInvalid
		}
		return err
	}
	if result.OrderID != payment.PaymentID || result.Total != payment.Amount || result.Amount != refund.Amount || result.Currency != payment.Currency || !ValidCallbackID(result.Reference) {
		return channel.ErrInvalid
	}
	var captureReference string
	if err := tx.Raw("SELECT reference_id FROM payment_ledger WHERE payment_id=? AND kind='capture'", payment.PaymentID).Row().Scan(&captureReference); err != nil {
		return err
	}
	if result.TransactionReference != captureReference {
		return channel.ErrInvalid
	}
	if refund.ChannelReference != nil && *refund.ChannelReference != result.Reference {
		return channel.ErrInvalid
	}
	next := map[string]string{channel.Refunded: refundSucceeded, channel.Failed: failed, channel.Processing: refundUnknown}[result.Status]
	if next == "" {
		return channel.ErrUnknown
	}
	if refund.Status == failed || refund.Status == refundSucceeded {
		if next == refundUnknown || next == refund.Status {
			return nil
		}
		return channel.ErrInvalid
	}
	if next == refundSucceeded && refund.Amount > 0 {
		if err := recordMovement(tx, payment.PaymentID, "refund", refund.RefundID, refund.Amount, result.OccurredAt); err != nil {
			return err
		}
	}
	if err := tx.Table("refunds").Where("refund_id=?", refund.RefundID).Updates(map[string]any{"status": next, "channel_reference": result.Reference}).Error; err != nil {
		return err
	}
	if next == refundUnknown {
		return nil
	}
	if err := tx.Exec("DELETE FROM payment_channel_refunds WHERE refund_id=?", refund.RefundID).Error; err != nil {
		return err
	}
	if refund.Purpose == "full" {
		if next == failed {
			return tx.Table("payment_deferred_refunds").Where("payment_id=?", payment.PaymentID).
				Updates(map[string]any{"manual_at": gorm.Expr("UTC_TIMESTAMP(3)"), "last_error": "channel closed the full refund"}).Error
		}
		if err := finishFullRefund(tx, payment); err != nil {
			return err
		}
		return tx.Exec("DELETE FROM payment_deferred_refunds WHERE payment_id=?", payment.PaymentID).Error
	}
	return wakeDeferredRefund(tx, payment.PaymentID)
}

func reserveProviderRefund(tx *gorm.DB, refund Refund, purpose, key string) error {
	if err := insertRefund(tx, refund, purpose, key); err != nil {
		return err
	}
	return tx.Exec("INSERT INTO payment_channel_refunds (refund_id) VALUES (?)", refund.RefundID).Error
}

func requestProviderFullRefund(tx *gorm.DB, payment Payment, refundID string) error {
	var prior Refund
	err := tx.Table("refunds").Take(&prior, "refund_id=?", refundID).Error
	if err == nil {
		if prior.Status == failed {
			return fmt.Errorf("full refund %s was closed by the channel", refundID)
		}
		return errRefundsInFlight
	}
	if !errors.Is(err, gorm.ErrRecordNotFound) {
		return err
	}
	available, outstanding, err := refundBalance(tx, payment)
	if err != nil {
		return err
	}
	if outstanding {
		return errRefundsInFlight
	}
	if available == 0 {
		return completeFullRefund(tx, payment, refundID)
	}
	return reserveProviderRefund(tx, Refund{RefundID: refundID, PaymentID: payment.PaymentID, Amount: available, Status: pending}, "full", refundID)
}

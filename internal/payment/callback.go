package payment

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/payment/channel"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// ReceiveNotification stores verified callbacks and applies their effects in one transaction.
func (s *Service) ReceiveNotification(ctx context.Context, name string, notice channel.Notification) error {
	if !ValidCallbackID(notice.ID) {
		return channel.ErrInvalid
	}
	result := notice.Payment
	if notice.Refund != nil {
		result = notice.Refund.PaymentResult
	}
	// The stable callback fingerprint excludes the timestamp added to local accounting.
	fingerprint := notice
	fingerprint.Payment.OccurredAt = time.Time{}
	if fingerprint.Refund != nil {
		refund := *fingerprint.Refund
		refund.OccurredAt = time.Time{}
		fingerprint.Refund = &refund
	}
	canonical, err := json.Marshal(fingerprint)
	if err != nil {
		return err
	}
	digest := sha256.Sum256(canonical)
	return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		payment, err := get(tx.Clauses(clause.Locking{Strength: "UPDATE"}), result.OrderID)
		if err != nil {
			return err
		}
		if payment.Channel != name || payment.Currency != result.Currency {
			return channel.ErrInvalid
		}
		insert := tx.Exec(`INSERT INTO payment_callback_inbox (channel, callback_id, digest, payment_id)
			VALUES (?, ?, ?, ?) ON DUPLICATE KEY UPDATE callback_id=payment_callback_inbox.callback_id`, name, notice.ID, digest[:], payment.PaymentID)
		if insert.Error != nil {
			return insert.Error
		}
		var prior []byte
		if err := tx.Raw("SELECT digest FROM payment_callback_inbox WHERE channel=? AND callback_id=?", name, notice.ID).Row().Scan(&prior); err != nil {
			return err
		}
		if !bytes.Equal(prior, digest[:]) {
			return channel.ErrInvalid
		}
		if notice.Refund != nil {
			return applyProviderRefund(tx, payment, *notice.Refund)
		}
		if result.Status != channel.Paid {
			return channel.ErrInvalid
		}
		return applyProviderPayment(tx, payment, result)
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
}

func applyProviderPayment(tx *gorm.DB, payment Payment, result channel.PaymentResult) error {
	if result.OrderID != payment.PaymentID || result.Amount != payment.Amount || result.Currency != payment.Currency {
		return channel.ErrInvalid
	}
	switch result.Status {
	case channel.Paid:
		if !ValidCallbackID(result.Reference) {
			return channel.ErrInvalid
		}
		if payment.Status == captured || payment.Status == refunded {
			var reference string
			err := tx.Raw("SELECT reference_id FROM payment_ledger WHERE payment_id=? AND kind='capture'", payment.PaymentID).Row().Scan(&reference)
			if err == nil && reference != result.Reference {
				return channel.ErrInvalid
			}
			return err
		}
		return applyCapture(tx, &payment, result.Reference, result.OccurredAt)
	case channel.Closed:
		if payment.Status == pending {
			return applyClose(tx, payment)
		}
	case channel.Failed:
		if payment.Status == pending {
			return applyFailure(tx, payment)
		}
	default:
		return errors.New("payment outcome is not terminal")
	}
	return nil
}

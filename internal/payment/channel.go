package payment

import (
	"database/sql"
	"errors"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

var errChannelUnknown = errors.New("simulated channel result unknown")

// simulatedChannel uses the current Payment transaction. All operations for a
// payment take the payment_attempts lock before touching channel state.
type simulatedChannel struct{ tx *gorm.DB }

type channelPayment struct {
	Status           string
	CaptureReference string
	CapturedAt       sql.NullTime
	QueryBlocked     bool
	CloseBlocked     bool
}

func (c simulatedChannel) ensure(id string) error {
	return c.tx.Exec(`INSERT INTO simulated_channel_payments (payment_id) VALUES (?)
		ON DUPLICATE KEY UPDATE payment_id = simulated_channel_payments.payment_id`, id).Error
}

func (c simulatedChannel) QueryPayment(id string) (channelPayment, error) {
	var result channelPayment
	err := c.tx.Table("simulated_channel_payments").Clauses(clause.Locking{Strength: "UPDATE"}).
		Select(`status, captured_at, COALESCE(capture_reference, '') AS capture_reference,
			COALESCE(query_blocked_until > UTC_TIMESTAMP(3), FALSE) AS query_blocked,
			COALESCE(close_blocked_until > UTC_TIMESTAMP(3), FALSE) AS close_blocked`).Take(&result, "payment_id = ?", id).Error
	if err == nil && result.QueryBlocked {
		err = errChannelUnknown
	}
	return result, err
}

func (c simulatedChannel) ClosePayment(id string, result channelPayment) error {
	if result.Status == closed {
		return nil
	}
	if result.Status != pending || result.CloseBlocked {
		return errChannelUnknown
	}
	update := c.tx.Table("simulated_channel_payments").Where("payment_id = ? AND status = ?", id, pending).
		Update("status", closed)
	if update.Error == nil && update.RowsAffected != 1 {
		return errChannelUnknown
	}
	return update.Error
}

func (c simulatedChannel) capture(id, reference string, late bool) (channelPayment, error) {
	var result channelPayment
	if err := c.tx.Table("simulated_channel_payments").Select("status, captured_at, COALESCE(capture_reference, '') AS capture_reference").
		Take(&result, "payment_id = ?", id).Error; err != nil {
		return result, err
	}
	switch result.Status {
	case closed, failed:
		if !late {
			return result, ErrClosed
		}
	case captured:
		return result, nil
	}
	if err := c.tx.Table("simulated_channel_payments").Where("payment_id = ?", id).
		Updates(map[string]any{"status": captured, "capture_reference": reference, "captured_at": gorm.Expr("UTC_TIMESTAMP(3)")}).Error; err != nil {
		return result, err
	}
	// Read the database timestamp without applying the simulated query block.
	// A replay above always uses the stored value, even for a legacy NULL.
	result.Status, result.CaptureReference = captured, reference
	err := c.tx.Raw("SELECT captured_at FROM simulated_channel_payments WHERE payment_id=?", id).Row().Scan(&result.CapturedAt)
	return result, err
}

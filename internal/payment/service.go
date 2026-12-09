package payment

import (
	"context"
	"database/sql"
	"errors"
	"regexp"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/paymentsaga"
	"github.com/go-sql-driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	pending  = "pending"
	captured = "captured"
	refunded = "refunded"
	closed   = "closed"
)

var (
	ErrClosed           = errors.New("simulated payment is closed")
	ErrNotFound         = errors.New("simulated payment not found")
	ErrCallbackConflict = errors.New("callback event ID already belongs to another payment")
	callbackIDPattern   = regexp.MustCompile(`^[A-Za-z0-9_.:-]{1,96}$`)
)

type Payment struct {
	PaymentID       string
	OrderID         string
	Amount          uint64
	Status          string
	ProtocolVersion int
}

type Service struct{ db *gorm.DB }

func New(db *gorm.DB) *Service { return &Service{db: db} }

func ValidCallbackID(id string) bool { return callbackIDPattern.MatchString(id) }

func (s *Service) CheckSchema(ctx context.Context) error {
	for _, query := range []string{
		"SELECT payment_id, protocol_version FROM simulated_payments LIMIT 0",
		"SELECT event_id FROM payment_callbacks LIMIT 0",
		"SELECT reference_id FROM payment_ledger LIMIT 0",
		"SELECT payment_id FROM payment_deferred_refunds LIMIT 0",
		"SELECT payment_id, query_blocked_until, close_blocked_until FROM simulated_channel_payments LIMIT 0",
		"SELECT payment_id, next_check_at, close_requested FROM payment_channel_checks LIMIT 0",
	} {
		rows, err := s.db.WithContext(ctx).Raw(query).Rows()
		if err != nil {
			return err
		}
		if err := rows.Close(); err != nil {
			return err
		}
	}
	return paymentsaga.CheckOutbox(ctx, s.db)
}

func (s *Service) Find(ctx context.Context, id string) (Payment, error) {
	return get(s.db.WithContext(ctx), id)
}

// Capture simulates a channel debit and optionally omits callback delivery.
func (s *Service) Capture(ctx context.Context, id, eventID string, suppressCallback bool) (Payment, error) {
	var payment Payment
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var err error
		payment, err = get(tx.Clauses(clause.Locking{Strength: "UPDATE"}), id)
		if err != nil {
			return err
		}
		if payment.Status == closed {
			return ErrClosed
		}
		if err := registerCallbackID(tx, id, eventID); err != nil {
			return err
		}
		if payment.Status != pending {
			return nil
		}
		channel := simulatedChannel{tx: tx}
		if err := channel.ensure(id); err != nil {
			return err
		}
		result, err := channel.capture(id, eventID)
		if err != nil {
			return err
		}
		if suppressCallback {
			return scheduleChannelCheck(tx, id, false)
		}
		return applyCapture(tx, &payment, result.CaptureReference)
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	return payment, err
}

func registerCallbackID(tx *gorm.DB, id, eventID string) error {
	var prior struct{ PaymentID string }
	err := tx.Table("payment_callbacks").Take(&prior, "event_id = ?", eventID).Error
	if err == nil {
		if prior.PaymentID != id {
			return ErrCallbackConflict
		}
		return nil
	}
	if !errors.Is(err, gorm.ErrRecordNotFound) {
		return err
	}
	err = tx.Exec("INSERT INTO payment_callbacks (event_id, payment_id) VALUES (?, ?)", eventID, id).Error
	var duplicate *mysql.MySQLError
	if errors.As(err, &duplicate) && duplicate.Number == 1062 {
		return ErrCallbackConflict
	}
	return err
}

func (s *Service) ApplyCommand(ctx context.Context, event paymentsaga.Event) error {
	return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		switch event.Kind {
		case paymentsaga.Request, paymentsaga.Close:
			if err := tx.Exec(`INSERT INTO simulated_payments (payment_id, order_id, amount, protocol_version) VALUES (?, ?, ?, ?)
				ON DUPLICATE KEY UPDATE payment_id = simulated_payments.payment_id`,
				event.PaymentID, event.OrderID, event.Amount, event.PaymentVersion()).Error; err != nil {
				return err
			}
		case paymentsaga.Refund:
		default:
			return paymentsaga.ErrInvalid
		}
		payment, err := get(tx.Clauses(clause.Locking{Strength: "UPDATE"}), event.PaymentID)
		if errors.Is(err, ErrNotFound) {
			if event.Kind == paymentsaga.Refund {
				return deferRefund(tx, event)
			}
			return paymentsaga.ErrInvalid
		}
		if err != nil {
			return err
		}
		if payment.OrderID != event.OrderID || payment.Amount != event.Amount || payment.ProtocolVersion != event.PaymentVersion() {
			return paymentsaga.ErrInvalid
		}
		if event.Kind == paymentsaga.Refund {
			if payment.Status == refunded || payment.Status == closed {
				return nil
			}
			return deferRefund(tx, event)
		}
		if payment.Status != pending {
			return nil
		}
		if err := (simulatedChannel{tx: tx}).ensure(payment.PaymentID); err != nil {
			return err
		}
		return scheduleChannelCheck(tx, payment.PaymentID, event.Kind == paymentsaga.Close)
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
}

func get(db *gorm.DB, id string) (Payment, error) {
	var payment Payment
	err := db.Table("simulated_payments").Take(&payment, "payment_id = ?", id).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return payment, ErrNotFound
	}
	return payment, err
}

func recordMovement(tx *gorm.DB, payment Payment, kind, reference, next string) error {
	if err := tx.Exec(`INSERT INTO payment_ledger (payment_id, kind, reference_id, amount) VALUES (?, ?, ?, ?)`,
		payment.PaymentID, kind, reference, payment.Amount).Error; err != nil {
		return err
	}
	return tx.Table("simulated_payments").Where("payment_id = ?", payment.PaymentID).Update("status", next).Error
}

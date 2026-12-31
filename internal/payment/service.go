package payment

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/payment/channel"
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
	failed   = "failed"
)

var (
	ErrClosed           = errors.New("simulated payment is closed")
	ErrNotFound         = errors.New("simulated payment not found")
	ErrCallbackConflict = errors.New("callback event ID already belongs to another payment")
	callbackIDPattern   = regexp.MustCompile(`^[A-Za-z0-9_.:-]{1,96}$`)
)

type Payment struct {
	PaymentID        string
	OrderID          string
	Amount           uint64
	Status           string
	ProtocolVersion  int
	AttemptNo        uint32
	Channel          string
	Currency         string
	ChannelExpiresAt *time.Time
	CheckoutURL      string
	RedemptionPolicy string
}

type Service struct {
	db           *gorm.DB
	providerName string
	provider     channel.Provider
}

func New(db *gorm.DB) *Service { return &Service{db: db} }

func ValidCallbackID(id string) bool { return callbackIDPattern.MatchString(id) }

func (s *Service) CheckSchema(ctx context.Context) error {
	const simulatedSchema = "SELECT payment_id, query_blocked_until, close_blocked_until, captured_at FROM simulated_channel_payments LIMIT 0"
	for _, query := range []string{
		"SELECT payment_id, attempt_no, checkout_url, redemption_policy FROM payment_attempts LIMIT 0",
		"SELECT event_id FROM payment_callbacks LIMIT 0",
		"SELECT reference_id, channel_occurred_at FROM payment_ledger LIMIT 0",
		"SELECT id FROM payment_journals LIMIT 0",
		"SELECT refund_id, idempotency_key, channel_reference FROM refunds LIMIT 0",
		"SELECT callback_id FROM payment_callback_inbox LIMIT 0",
		"SELECT refund_id FROM payment_channel_refunds LIMIT 0",
		"SELECT payment_id, next_attempt_at, manual_at FROM payment_deferred_refunds LIMIT 0",
		simulatedSchema,
		"SELECT payment_id, next_check_at, close_requested, manual_at FROM payment_channel_checks LIMIT 0",
	} {
		rows, err := s.db.WithContext(ctx).Raw(query).Rows()
		if err != nil {
			if query == simulatedSchema {
				return fmt.Errorf("check simulated channel schema (requires Payment migration 013): %w", err)
			}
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
func (s *Service) Capture(ctx context.Context, id, eventID string, suppressCallback, late bool) (Payment, error) {
	var payment Payment
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var err error
		payment, err = get(tx.Clauses(clause.Locking{Strength: "UPDATE"}), id)
		if err != nil {
			return err
		}
		if payment.Channel != "simulated" {
			return ErrClosed
		}
		if (payment.Status == closed || payment.Status == failed) && !late {
			return ErrClosed
		}
		if err := registerCallbackID(tx, id, eventID); err != nil {
			return err
		}
		if payment.Status == captured || payment.Status == refunded {
			return nil
		}
		channel := simulatedChannel{tx: tx}
		if err := channel.ensure(id); err != nil {
			return err
		}
		result, err := channel.capture(id, eventID, late)
		if err != nil {
			return err
		}
		if suppressCallback && payment.Status == pending {
			return scheduleChannelCheck(tx, id, false)
		}
		return applyCapture(tx, &payment, result.CaptureReference, result.CapturedAt.Time)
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

func (s *Service) ApplyCommand(tx *gorm.DB, event paymentsaga.Event) error {
	if !event.ValidRedemptionPolicy() {
		return paymentsaga.ErrInvalid
	}
	name := event.Channel
	if name == "" {
		name = "simulated"
	}
	var expires *time.Time
	if event.ExpiresAt != 0 {
		value := time.Unix(event.ExpiresAt, 0).UTC()
		expires = &value
	}
	switch event.Kind {
	case paymentsaga.Request, paymentsaga.Close:
		if err := tx.Exec(`INSERT INTO payment_attempts (payment_id, order_id, amount, protocol_version, attempt_no, channel, channel_expires_at, redemption_policy)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?)
			ON DUPLICATE KEY UPDATE payment_id = payment_attempts.payment_id`,
			event.PaymentID, event.OrderID, event.Amount, event.PaymentVersion(), event.AttemptNumber(), name, expires, event.RedemptionPolicy).Error; err != nil {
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
	if payment.OrderID != event.OrderID || payment.Amount != event.Amount || payment.ProtocolVersion != event.PaymentVersion() || payment.AttemptNo != event.AttemptNumber() || payment.Channel != name {
		return paymentsaga.ErrInvalid
	}
	if event.Kind == paymentsaga.Refund {
		if payment.Status == refunded || payment.Status == closed || payment.Status == failed {
			return nil
		}
		return deferRefund(tx, event)
	}
	if payment.RedemptionPolicy != event.RedemptionPolicy {
		return paymentsaga.ErrInvalid
	}
	if payment.Status != pending {
		return nil
	}
	if payment.Channel != "simulated" {
		if event.Kind == paymentsaga.Close {
			return scheduleChannelCheck(tx, payment.PaymentID, true)
		}
		return tx.Exec(`INSERT INTO payment_channel_checks(payment_id,next_check_at) VALUES (?,UTC_TIMESTAMP(3)) ON DUPLICATE KEY UPDATE payment_id=payment_channel_checks.payment_id`, payment.PaymentID).Error
	}
	if err := (simulatedChannel{tx: tx}).ensure(payment.PaymentID); err != nil {
		return err
	}
	return scheduleChannelCheck(tx, payment.PaymentID, event.Kind == paymentsaga.Close)
}

func get(db *gorm.DB, id string) (Payment, error) {
	var payment Payment
	err := db.Table("payment_attempts").Take(&payment, "payment_id = ?", id).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return payment, ErrNotFound
	}
	return payment, err
}

func (payment Payment) event(kind string) paymentsaga.Event {
	event := paymentsaga.NewEvent(kind, payment.OrderID, payment.PaymentID, payment.Amount).
		UseVersion(payment.ProtocolVersion).WithAttempt(payment.AttemptNo)
	if payment.Channel != "simulated" {
		event.Channel = payment.Channel
	}
	return event
}

func setPaymentStatus(tx *gorm.DB, id, status string) error {
	return tx.Table("payment_attempts").Where("payment_id = ?", id).Update("status", status).Error
}

func recordMovement(tx *gorm.DB, id, kind, reference string, amount uint64, occurred ...time.Time) error {
	var moment *time.Time
	if len(occurred) == 1 && !occurred[0].IsZero() {
		utc := occurred[0].UTC()
		moment = &utc
	}
	return tx.Exec(`INSERT INTO payment_ledger (payment_id, kind, reference_id, amount, channel_occurred_at) VALUES (?, ?, ?, ?, ?)`,
		id, kind, reference, amount, moment).Error
}

// Fail records an explicit simulated channel failure. An observed capture takes priority.
func (s *Service) Fail(ctx context.Context, id string, channelClosed bool) (Payment, error) {
	var payment Payment
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var err error
		payment, err = get(tx.Clauses(clause.Locking{Strength: "UPDATE"}), id)
		if err != nil || payment.Status != pending {
			return err
		}
		if payment.Channel != "simulated" {
			return ErrClosed
		}
		channel := simulatedChannel{tx: tx}
		if err := channel.ensure(id); err != nil {
			return err
		}
		result, err := channel.QueryPayment(id)
		if err != nil {
			return err
		}
		if result.Status == captured {
			return applyCapture(tx, &payment, result.CaptureReference, result.CapturedAt.Time)
		}
		if channelClosed {
			if err := channel.ClosePayment(id, result); err != nil {
				return err
			}
			payment.Status = closed
			return applyClose(tx, payment)
		}
		if err := tx.Table("simulated_channel_payments").Where("payment_id = ?", id).Update("status", failed).Error; err != nil {
			return err
		}
		payment.Status = failed
		return applyFailure(tx, payment)
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	return payment, err
}

func applyFailure(tx *gorm.DB, payment Payment) error {
	if err := setPaymentStatus(tx, payment.PaymentID, failed); err != nil {
		return err
	}
	if err := paymentsaga.Enqueue(tx, payment.event(paymentsaga.Failed)); err != nil {
		return err
	}
	return removeChannelCheck(tx, payment.PaymentID)
}

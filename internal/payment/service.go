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
)

var (
	ErrNotFound         = errors.New("simulated payment not found")
	ErrCallbackConflict = errors.New("callback event ID already belongs to another payment")
	errCapturePending   = errors.New("payment has not been captured")
	callbackIDPattern   = regexp.MustCompile(`^[A-Za-z0-9_.:-]{1,96}$`)
)

type Payment struct {
	PaymentID string
	OrderID   string
	Amount    uint64
	Status    string
}

type Service struct{ db *gorm.DB }

func New(db *gorm.DB) *Service { return &Service{db: db} }

func ValidCallbackID(id string) bool { return callbackIDPattern.MatchString(id) }

func (s *Service) CheckSchema(ctx context.Context) error {
	for _, query := range []string{
		"SELECT payment_id FROM simulated_payments LIMIT 0",
		"SELECT event_id FROM payment_callbacks LIMIT 0",
		"SELECT reference_id FROM payment_ledger LIMIT 0",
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

func (s *Service) Capture(ctx context.Context, id, callbackID string) (Payment, error) {
	var payment Payment
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var err error
		payment, err = get(tx.Clauses(clause.Locking{Strength: "UPDATE"}), id)
		if err != nil {
			return err
		}
		var prior struct{ PaymentID string }
		err = tx.Table("payment_callbacks").Take(&prior, "event_id = ?", callbackID).Error
		switch {
		case err == nil:
			if prior.PaymentID != id {
				return ErrCallbackConflict
			}
			return nil
		case !errors.Is(err, gorm.ErrRecordNotFound):
			return err
		}
		if err := tx.Exec("INSERT INTO payment_callbacks (event_id, payment_id) VALUES (?, ?)", callbackID, id).Error; err != nil {
			var duplicate *mysql.MySQLError
			if errors.As(err, &duplicate) && duplicate.Number == 1062 {
				return ErrCallbackConflict
			}
			return err
		}
		if payment.Status != pending {
			return nil
		}
		if err := recordMovement(tx, payment, "capture", callbackID, captured); err != nil {
			return err
		}
		payment.Status = captured
		return paymentsaga.Enqueue(tx, paymentsaga.NewEvent(paymentsaga.Capture, payment.OrderID, id, payment.Amount))
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	return payment, err
}

func (s *Service) ApplyCommand(ctx context.Context, event paymentsaga.Event) error {
	return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if event.Kind == paymentsaga.Request {
			if err := tx.Exec(`INSERT INTO simulated_payments (payment_id, order_id, amount) VALUES (?, ?, ?)
				ON DUPLICATE KEY UPDATE payment_id = simulated_payments.payment_id`, event.PaymentID, event.OrderID, event.Amount).Error; err != nil {
				return err
			}
		} else if event.Kind != paymentsaga.Refund {
			return paymentsaga.ErrInvalid
		}
		payment, err := get(tx.Clauses(clause.Locking{Strength: "UPDATE"}), event.PaymentID)
		if err != nil {
			if event.Kind == paymentsaga.Request && errors.Is(err, ErrNotFound) {
				return paymentsaga.ErrInvalid
			}
			return err
		}
		if payment.OrderID != event.OrderID || payment.Amount != event.Amount {
			return paymentsaga.ErrInvalid
		}
		if event.Kind == paymentsaga.Request || payment.Status == refunded {
			return nil
		}
		if payment.Status != captured {
			return errCapturePending
		}
		if err := recordMovement(tx, payment, "refund", event.RefundID, refunded); err != nil {
			return err
		}
		return paymentsaga.Enqueue(tx, paymentsaga.NewEvent(paymentsaga.Refunded, payment.OrderID, payment.PaymentID, payment.Amount))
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

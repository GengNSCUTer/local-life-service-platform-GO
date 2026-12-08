package paymentsaga

import (
	"encoding/json"
	"errors"
	"regexp"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/common/observability"
	"github.com/segmentio/kafka-go"
	"gorm.io/gorm"
)

const (
	Request  = "payment_requested"
	Capture  = "payment_captured"
	Refund   = "refund_requested"
	Refunded = "payment_refunded"
	Commands = "hmdp.trade.payment-command.v1"
	Results  = "hmdp.payment.trade-result.v1"
)

var (
	ErrInvalid       = errors.New("invalid payment event")
	paymentIDPattern = regexp.MustCompile(`^[A-Z2-7]{26}$`)
	orderIDPattern   = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,32}$`)
)

type Event struct {
	ID         string            `json:"event_id"`
	Version    int               `json:"schema_version"`
	Kind       string            `json:"kind"`
	OrderID    string            `json:"order_id"`
	PaymentID  string            `json:"payment_id"`
	Amount     uint64            `json:"amount"`
	RefundID   string            `json:"refund_id,omitempty"`
	OccurredAt time.Time         `json:"occurred_at"`
	Trace      map[string]string `json:"trace,omitempty"`
}

func ValidPaymentID(id string) bool { return paymentIDPattern.MatchString(id) }

func NewEvent(kind, orderID, paymentID string, amount uint64) Event {
	e := Event{ID: kind + ":" + paymentID, Version: 1, Kind: kind, OrderID: orderID,
		PaymentID: paymentID, Amount: amount, OccurredAt: time.Now().UTC()}
	if kind == Refund || kind == Refunded {
		e.RefundID = "refund-" + paymentID
	}
	return e
}

func decode(message kafka.Message, topic string) (Event, error) {
	var e Event
	if err := json.Unmarshal(message.Value, &e); err != nil {
		return e, ErrInvalid
	}
	if e.Version != 1 || e.OccurredAt.IsZero() || !ValidPaymentID(e.PaymentID) ||
		!orderIDPattern.MatchString(e.OrderID) || string(message.Key) != e.OrderID {
		return e, ErrInvalid
	}
	expected := NewEvent(e.Kind, e.OrderID, e.PaymentID, e.Amount)
	if e.ID != expected.ID || e.RefundID != expected.RefundID {
		return e, ErrInvalid
	}
	switch topic {
	case Commands:
		if e.Kind == Request || e.Kind == Refund {
			return e, nil
		}
	case Results:
		if e.Kind == Capture || e.Kind == Refunded {
			return e, nil
		}
	}
	return e, ErrInvalid
}

func Enqueue(tx *gorm.DB, event Event) error {
	event.Trace = observability.TraceHeaders(tx.Statement.Context)
	payload, err := json.Marshal(event)
	if err != nil {
		return err
	}
	return tx.Exec(`INSERT INTO payment_event_outbox (event_id, order_id, payload)
		VALUES (?, ?, ?)`, event.ID, event.OrderID, string(payload)).Error
}

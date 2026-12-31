package paymentsaga

import (
	"encoding/json"
	"errors"
	"regexp"
	"strings"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/common/observability"
	"github.com/segmentio/kafka-go"
	"gorm.io/gorm"
)

const (
	Request      = "payment_requested"
	Capture      = "payment_captured"
	Refund       = "refund_requested"
	Refunded     = "payment_refunded"
	Close        = "payment_close_requested"
	Closed       = "payment_closed"
	Checkout     = "payment_checkout_ready"
	Failed       = "payment_failed"
	Commands     = "hmdp.trade.payment-command.v1"
	Results      = "hmdp.payment.trade-result.v1"
	CommandsV2   = "hmdp.trade.payment-command.v2"
	ResultsV2    = "hmdp.payment.trade-result.v2"
	Currency     = "CNY"
	SingleShopV1 = "single_shop_v1"
	CommandsDLQ  = "hmdp.trade.payment-command.dlq.v1"
	ResultsDLQ   = "hmdp.payment.trade-result.dlq.v1"
)

var (
	ErrInvalid       = errors.New("invalid payment event")
	paymentIDPattern = regexp.MustCompile(`^[A-Z2-7]{26}$`)
	orderIDPattern   = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,32}$`)
)

type Event struct {
	ID               string            `json:"event_id"`
	Version          int               `json:"schema_version"`
	Currency         string            `json:"currency,omitempty"`
	Channel          string            `json:"channel,omitempty"`
	ExpiresAt        int64             `json:"expires_at,omitempty"`
	CheckoutURL      string            `json:"checkout_url,omitempty"`
	Attempt          uint32            `json:"attempt,omitempty"`
	RedemptionPolicy string            `json:"redemption_policy,omitempty"`
	LegacyPayment    bool              `json:"legacy_payment,omitempty"`
	Kind             string            `json:"kind"`
	OrderID          string            `json:"order_id"`
	PaymentID        string            `json:"payment_id"`
	Amount           uint64            `json:"amount"`
	RefundID         string            `json:"refund_id,omitempty"`
	OccurredAt       time.Time         `json:"occurred_at"`
	Trace            map[string]string `json:"trace,omitempty"`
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

// UseVersion sets the wire version for a payment's normal event stream.
func (e Event) UseVersion(version int) Event {
	e.Version = version
	if version == 2 {
		e.Currency = Currency
	}
	return e
}

// NewCloseEvent carries close control on v2, including for payments already on v1.
func NewCloseEvent(kind, orderID, paymentID string, amount uint64, paymentVersion int) Event {
	e := NewEvent(kind, orderID, paymentID, amount).UseVersion(2)
	e.LegacyPayment = paymentVersion == 1
	return e
}

func (e Event) WithAttempt(attempt uint32) Event {
	if attempt > 1 {
		e.Attempt = attempt
	}
	return e
}

func (e Event) AttemptNumber() uint32 {
	if e.Attempt == 0 {
		return 1
	}
	return e.Attempt
}

func (e Event) PaymentVersion() int {
	if e.LegacyPayment {
		return 1
	}
	return e.Version
}

// ValidRedemptionPolicy permits the pilot only on simulated attempt creation.
// Both Request and Close can arrive first. Results and refunds carry no policy.
func (e Event) ValidRedemptionPolicy() bool {
	return e.RedemptionPolicy == "" || (e.RedemptionPolicy == SingleShopV1 &&
		e.Channel == "" && (e.Kind == Request || e.Kind == Close))
}

func topicVersion(topic string) int {
	if topic == CommandsDLQ || topic == ResultsDLQ {
		return dlqVersion
	}
	if topic == CommandsV2 || topic == ResultsV2 {
		return 2
	}
	return 1
}

func decode(message kafka.Message, topic string) (Event, error) {
	var e Event
	if err := json.Unmarshal(message.Value, &e); err != nil {
		return e, ErrInvalid
	}
	if !e.ValidRedemptionPolicy() || e.Version != topicVersion(topic) || e.OccurredAt.IsZero() || !ValidPaymentID(e.PaymentID) ||
		!orderIDPattern.MatchString(e.OrderID) || string(message.Key) != e.OrderID {
		return e, ErrInvalid
	}
	if (e.Version == 1 && e.Currency != "") || (e.Version == 2 && e.Currency != Currency) ||
		(e.LegacyPayment && e.Kind != Close && e.Kind != Closed) {
		return e, ErrInvalid
	}
	if e.Channel != "" && (e.Channel != "wechatpay" || e.PaymentVersion() != 2) ||
		(e.ExpiresAt != 0 && (e.Channel == "" || e.Kind != Request && e.Kind != Close)) ||
		(e.Channel != "" && (e.Kind == Request || e.Kind == Close) && e.ExpiresAt <= 0) ||
		(e.CheckoutURL != "" && e.Kind != Checkout) ||
		(e.Kind == Checkout && (e.Channel != "wechatpay" || !strings.HasPrefix(e.CheckoutURL, "weixin://wxpay/") || len(e.CheckoutURL) > 512)) {
		return e, ErrInvalid
	}
	expected := NewEvent(e.Kind, e.OrderID, e.PaymentID, e.Amount)
	if e.ID != expected.ID || e.RefundID != expected.RefundID {
		return e, ErrInvalid
	}
	switch topic {
	case Commands, CommandsV2:
		if e.Kind == Request || e.Kind == Refund || (e.Version == 2 && e.Kind == Close) {
			return e, nil
		}
	case Results, ResultsV2:
		if e.Kind == Capture || e.Kind == Refunded || e.Kind == Failed || e.Kind == Checkout || (e.Version == 2 && e.Kind == Closed) {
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
	return tx.Exec(`INSERT INTO payment_event_outbox (event_id, order_id, payload, protocol_version)
		VALUES (?, ?, ?, ?)`, event.ID, event.OrderID, string(payload), event.Version).Error
}

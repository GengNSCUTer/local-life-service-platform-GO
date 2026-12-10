package channel

import (
	"context"
	"errors"
	"net/http"
	"time"
)

var (
	ErrNotFound = errors.New("channel order does not exist")
	ErrUnknown  = errors.New("channel result unknown")
	ErrInvalid  = errors.New("channel data does not match the local transaction")
)

const (
	Unpaid     = "unpaid"
	Paid       = "paid"
	Closed     = "closed"
	Failed     = "failed"
	Processing = "processing"
	Refunded   = "refunded"
)

type Order struct {
	ID       string
	Amount   uint64
	Currency string
	Expires  time.Time
}

type Refund struct {
	ID     string
	Order  Order
	Amount uint64
}

type PaymentResult struct {
	OrderID    string
	Amount     uint64
	Currency   string
	Status     string
	Reference  string
	OccurredAt time.Time `json:",omitzero"`
}

type RefundResult struct {
	RefundID string
	PaymentResult
	Total                uint64
	TransactionReference string
}

type Provider interface {
	CreatePayment(context.Context, Order) (string, error)
	QueryPayment(context.Context, string) (PaymentResult, error)
	ClosePayment(context.Context, string) error
	CreateRefund(context.Context, Refund) (RefundResult, error)
	QueryRefund(context.Context, string) (RefundResult, error)
}

type Notification struct {
	ID      string
	Payment PaymentResult
	Refund  *RefundResult
}

type Verifier interface {
	Verify(http.Header, []byte) (Notification, error)
}

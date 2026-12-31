// Package journalrpc exposes the read-only Payment journal contract to Trade.
package journalrpc

import (
	"context"
	"errors"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/paymentsaga"
)

const MaxBatch = 100

type Reader interface {
	// An absent payment ID in a successful batch has no journals. Never use
	// the result position to associate a journal with a payment.
	BatchGetJournals(context.Context, []string) ([]Journal, error)
}

type Journal struct {
	ID         uint64
	PaymentID  string
	Channel    string
	MerchantID string
	Currency   string
	Source     string
	Action     string
	ActionID   string
	ReversalOf uint64
	OccurredAt time.Time
	RecordedAt time.Time
	// A legacy posting time must not stand in for the channel capture time.
	OccurredAtUnknown bool
	// DebitAmount is usable only if AmountValid is true.
	DebitAmount uint64
	AmountValid bool
}

var ErrInvalidBatch = errors.New("expected 1 to 100 unique payment IDs")

func ValidateBatch(ids []string) error {
	if len(ids) == 0 || len(ids) > MaxBatch {
		return ErrInvalidBatch
	}
	seen := make(map[string]bool, len(ids))
	for _, id := range ids {
		if !paymentsaga.ValidPaymentID(id) || seen[id] {
			return ErrInvalidBatch
		}
		seen[id] = true
	}
	return nil
}

package payment

import (
	"context"
	"fmt"
	"strconv"

	"github.com/GengNSCUTer/local-life-service-platform-GO/common/journalrpc"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

const journalLookupSQL = `SELECT j.id, j.payment_id, j.channel, j.merchant_id, j.currency,
		j.source, j.action, j.action_id, COALESCE(j.reversal_of, 0), j.occurred_at, j.recorded_at,
		j.source='operational' AND j.channel='simulated' AND j.action='capture' AND EXISTS (
			SELECT 1 FROM payment_ledger m WHERE m.payment_id=j.payment_id
			AND m.kind='capture' AND m.reference_id=j.action_id AND m.channel_occurred_at IS NULL
		),
		SUM(IF(l.side='debit', l.amount, 0)), SUM(IF(l.side='credit', l.amount, 0))
		FROM payment_journals j FORCE INDEX (idx_payment_journal_payment)
		LEFT JOIN payment_journal_lines l ON l.journal_id=j.id
		WHERE j.payment_id IN ? GROUP BY j.id`

// CheckJournalSchema verifies the exact query and forced index before the
// optional listener starts. The simulation endpoint alone does not need 012.
func (s *Service) CheckJournalSchema(ctx context.Context) error {
	rows, err := s.db.WithContext(ctx).Raw(journalLookupSQL+" LIMIT 0", []string{""}).Rows()
	if err != nil {
		return fmt.Errorf("check journal lookup schema (requires Payment migration 012): %w", err)
	}
	return rows.Close()
}

// A left join preserves a header with missing lines. Read both sides in one
// snapshot and preserve MySQL's exact DECIMAL sums until the range check.
func (s *Service) BatchGetJournals(ctx context.Context, ids []string) ([]journalrpc.Journal, error) {
	if err := journalrpc.ValidateBatch(ids); err != nil {
		return nil, err
	}
	// Suppress interpolated payment IDs in slow-query and error logs.
	db := s.db.Session(&gorm.Session{Context: ctx, Logger: logger.Discard})
	rows, err := db.Raw(journalLookupSQL, ids).Rows()
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var entries []journalrpc.Journal
	for rows.Next() {
		var j journalrpc.Journal
		var debit, credit string
		if err := rows.Scan(&j.ID, &j.PaymentID, &j.Channel, &j.MerchantID, &j.Currency,
			&j.Source, &j.Action, &j.ActionID, &j.ReversalOf, &j.OccurredAt, &j.RecordedAt,
			&j.OccurredAtUnknown, &debit, &credit); err != nil {
			return nil, err
		}
		j.DebitAmount, j.AmountValid = journalAmount(debit, credit)
		entries = append(entries, j)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return entries, nil
}

func journalAmount(debit, credit string) (uint64, bool) {
	if debit != credit {
		return 0, false
	}
	amount, err := strconv.ParseUint(debit, 10, 64)
	if err != nil || amount == 0 {
		return 0, false
	}
	return amount, true
}

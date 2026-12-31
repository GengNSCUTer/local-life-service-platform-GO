package growth

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"time"

	driver "github.com/go-sql-driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

type pendingCampaignAudit struct {
	AttemptID    []byte
	ActorID      uint64
	RequestHash  []byte
	ShopID       uint64
	ExperimentID uint64
	RuleVersion  uint64
	Action       string
	Result       string
}

func (a *campaignAttempt) recordPending(db *gorm.DB, attempt [16]byte) *gorm.DB {
	f := a.input.Form
	key := sha256.Sum256([]byte(a.input.RequestID))
	// A raw VALUES (?...) makes GORM expand a leading byte slice into
	// separate values. Create binds each binary field as one parameter.
	row := pendingCampaignAudit{
		AttemptID: attempt[:], ActorID: a.actor, RequestHash: key[:],
		ShopID: f.ShopID, ExperimentID: f.ExperimentID, RuleVersion: f.RuleVersion,
		Action: a.action, Result: "pending",
	}
	// Preserve the single autocommit insert before the business transaction.
	return db.Session(&gorm.Session{SkipDefaultTransaction: true}).Table("growth_campaign_audit").Create(&row)
}

// The attempt must outlive rollback, so this entry point requires the pool,
// not a caller-owned transaction. Record no raw form, proof, SQL or user list.
func (a *campaignAttempt) run(ctx context.Context, db *gorm.DB) error {
	if db == nil || db.Statement == nil {
		return ErrInvalidExperiment
	}
	if _, nested := db.Statement.ConnPool.(gorm.TxCommitter); nested {
		return ErrInvalidExperiment
	}
	db = db.Session(&gorm.Session{Context: ctx, Logger: logger.Discard})
	var attempt [16]byte
	rand.Read(attempt[:])
	if err := a.recordPending(db, attempt).Error; err != nil {
		return err
	}
	finish := func(tx *gorm.DB, result string) *gorm.DB {
		return tx.Exec(`UPDATE growth_campaign_audit SET owner_version=NULLIF(?,0),result=?,finished_at=UTC_TIMESTAMP(3)
			WHERE attempt_id=? AND result='pending'`, a.ownerVersion, result, attempt[:])
	}
	err := a.transact(ctx, db, attempt, finish)
	if err == nil {
		return nil
	}
	// A unique-key race can arise when one owner uses a request ID for
	// different shops concurrently. No rejected request may create a receipt.
	var sqlErr *driver.MySQLError
	if errors.As(err, &sqlErr) && sqlErr.Number == 1062 {
		err = ErrConflict
	}
	// Caller cancellation must not swallow the rejection. The pending guard
	// also protects a committed success after an ambiguous COMMIT response.
	auditCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	if auditErr := finish(db.WithContext(auditCtx), campaignFailure(err)).Error; auditErr != nil {
		return errors.Join(err, auditErr)
	}
	return err
}

// InnoDB aborts the entire deadlock victim transaction. Only a 1213 from
// inside the callback may trigger a retry. A COMMIT failure can leave the
// result unknown, so let the owner replay the same confirmation instead.
func (a *campaignAttempt) transact(ctx context.Context, db *gorm.DB, attempt [16]byte, finish func(*gorm.DB, string) *gorm.DB) error {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	db = db.WithContext(ctx)
	for round := 0; ; round++ {
		*a = campaignAttempt{actor: a.actor, action: a.action, input: a.input}
		var statementErr error
		err := db.Transaction(func(tx *gorm.DB) error {
			statementErr = a.applyAndFinish(ctx, tx, finish)
			return statementErr
		})
		var deadlock *driver.MySQLError
		if err == nil || round >= 2 || !errors.As(statementErr, &deadlock) || deadlock.Number != 1213 {
			return err
		}
		// Use the independent audit nonce for jitter without creating another
		// audit attempt or retaining state from the failed transaction.
		delay := time.Duration((5<<round)+int(attempt[round]%5)) * time.Millisecond
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
	}
}

func (a *campaignAttempt) applyAndFinish(ctx context.Context, tx *gorm.DB, finish func(*gorm.DB, string) *gorm.DB) error {
	result, err := a.apply(ctx, tx)
	if err != nil {
		return err
	}
	res := finish(tx, result)
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected != 1 {
		return ErrConflict
	}
	// The audit UPDATE can itself wait on a lock. Sample the DB clock after
	// it completes, immediately before COMMIT. Only already-published receipts
	// have no deadline. Preview retries still require a live approval.
	if !a.validUntil.IsZero() {
		now, err := tradeNow(tx)
		if err != nil {
			return err
		}
		if !now.Before(a.validUntil) {
			return ErrApprovalExpired
		}
	}
	return nil
}

func campaignFailure(err error) string {
	switch {
	case errors.Is(err, ErrInvalidExperiment), errors.Is(err, ErrReportLimit):
		return "invalid"
	case errors.Is(err, ErrIneligible):
		return "denied"
	case errors.Is(err, ErrConflict):
		return "conflict"
	case errors.Is(err, ErrApprovalExpired):
		return "expired"
	default:
		return "failed"
	}
}

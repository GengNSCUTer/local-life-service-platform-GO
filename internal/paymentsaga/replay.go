package paymentsaga

import (
	"context"
	"database/sql"
	"errors"
	"flag"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/platform/database"
	"gorm.io/gorm"
)

// RunReplayCommand is available only through the domain worker CLI, using its configured database identity.
func RunReplayCommand(ctx context.Context, cfg database.Config, args []string, paymentDomain bool) error {
	flags := flag.NewFlagSet("replay-payment", flag.ContinueOnError)
	task := flags.String("task", "", "inbox, failure, refund, channel or channel-refund")
	id := flags.String("id", "", "event ID, message failure ID or payment ID")
	operator := flags.String("operator", "", "operator identity")
	reason := flags.String("reason", "", "review decision and reason")
	if err := flags.Parse(args); err != nil {
		return err
	}
	return runReplay(ctx, cfg, flags.NArg(), *task, *id, strings.TrimSpace(*operator), strings.TrimSpace(*reason), paymentDomain)
}

func runReplay(ctx context.Context, cfg database.Config, extra int, task, id, operator, reason string, paymentDomain bool) error {
	if extra != 0 || id == "" || len(id) > 64 || operator == "" || reason == "" ||
		!utf8.ValidString(operator) || !utf8.ValidString(reason) || len(operator) > 128 || len(reason) > 512 {
		return errors.New("task ID, operator and review reason are required")
	}
	var statement string
	var key any = id
	switch task {
	case "inbox":
		statement = `UPDATE payment_event_inbox SET state='pending', attempts=0, next_attempt_at=UTC_TIMESTAMP(3),
		    first_attempt_at=UTC_TIMESTAMP(3), last_error=NULL WHERE event_id=? AND state='manual'`
	case "failure":
		failureID, err := strconv.ParseUint(id, 10, 64)
		if err != nil || failureID == 0 {
			return errors.New("invalid message failure ID")
		}
		key = failureID
		statement = `UPDATE payment_message_failures SET resolved_at=UTC_TIMESTAMP(3) WHERE id=? AND resolved_at IS NULL`
	case "channel-refund":
		if !paymentDomain || !regexp.MustCompile(`^(refund-)?[A-Z2-7]{26}$`).MatchString(id) {
			return errors.New("channel-refund requires a Payment database and valid refund ID")
		}
		statement = `UPDATE payment_channel_refunds SET manual_at=NULL, attempts=0, first_attempt_at=UTC_TIMESTAMP(3),
 next_check_at=UTC_TIMESTAMP(3), last_error=NULL WHERE refund_id=? AND manual_at IS NOT NULL`
	case "refund", "channel":
		if !paymentDomain || !ValidPaymentID(id) {
			return errors.New("payment task requires a Payment database and valid payment ID")
		}
		statement = `UPDATE payment_deferred_refunds SET manual_at=NULL, attempts=0, first_attempt_at=UTC_TIMESTAMP(3),
		    next_attempt_at=UTC_TIMESTAMP(3), last_error=NULL WHERE payment_id=? AND manual_at IS NOT NULL`
		if task == "channel" {
			statement = `UPDATE payment_channel_checks SET manual_at=NULL, attempts=0, first_attempt_at=UTC_TIMESTAMP(3),
			    next_check_at=UTC_TIMESTAMP(3), last_error=NULL WHERE payment_id=? AND manual_at IS NOT NULL`
		}
	default:
		return fmt.Errorf("unknown payment task %q", task)
	}
	db, pool, err := database.Open(cfg)
	if err != nil {
		return err
	}
	defer pool.Close()
	return db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		result := tx.Exec(statement, key)
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected != 1 {
			return errors.New("task is missing or is outside manual review")
		}
		return tx.Exec("INSERT INTO payment_retry_audit (task,task_id,operator,reason) VALUES (?,?,?,?)", task, id, operator, reason).Error
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
}

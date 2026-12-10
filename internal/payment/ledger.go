package payment

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
	"unicode/utf8"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// BackfillAccounting reconciles the legacy operational ledger before importing its missing postings.
// The INSERT trigger owns new movements, including writes from a previous application version.
func (s *Service) BackfillAccounting(ctx context.Context) error {
	return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var invalid int64
		if err := tx.Raw(`SELECT COUNT(*) FROM payment_attempts p LEFT JOIN (
   SELECT payment_id, COUNT(IF(kind='capture',1,NULL)) captures, COUNT(IF(kind='refund',1,NULL)) refunds,
      SUM(IF(kind='capture',amount,0)) captured, SUM(IF(kind='refund',amount,0)) refunded
   FROM payment_ledger GROUP BY payment_id
   ) m ON p.payment_id=m.payment_id WHERE
     (p.status IN ('captured','refunded') AND (COALESCE(m.captures,0)<>1 OR m.captured<>p.amount)) OR
     (p.status NOT IN ('captured','refunded') AND COALESCE(m.captures,0)<>0) OR
     (COALESCE(m.refunds,0)>0 AND (m.captures<>1 OR m.refunded>m.captured)) OR
     (p.status='refunded' AND COALESCE(m.refunded,0)<>p.amount)`).Row().Scan(&invalid); err != nil {
			return err
		}
		if invalid != 0 {
			return fmt.Errorf("%d payment attempts have inconsistent historical movements", invalid)
		}
		if err := tx.Raw(`SELECT COUNT(*) FROM payment_ledger l JOIN payment_attempts p USING(payment_id)
			WHERE p.channel='wechatpay' AND NOT EXISTS (SELECT 1 FROM payment_accounting_merchants WHERE channel='wechatpay')`).Row().Scan(&invalid); err != nil {
			return err
		}
		if invalid != 0 {
			return errors.New("initialize the WeChat Pay accounting merchant before importing its existing movements")
		}
		if err := tx.Exec(`INSERT INTO payment_journals (channel,merchant_id,currency,source,action,action_id,payment_id,occurred_at)
   SELECT p.channel,COALESCE(m.merchant_id,''),p.currency,'operational',l.kind,l.reference_id,l.payment_id,
       COALESCE(l.channel_occurred_at,TIMESTAMPADD(MICROSECOND,CAST(UNIX_TIMESTAMP(l.created_at)*1000000 AS SIGNED),TIMESTAMP('1970-01-01')),l.created_at)
   FROM payment_ledger l JOIN payment_attempts p USING(payment_id) LEFT JOIN payment_accounting_merchants m ON m.channel=p.channel
   WHERE l.amount>0 ON DUPLICATE KEY UPDATE id=payment_journals.id`).Error; err != nil {
			return err
		}
		if err := tx.Exec(`INSERT INTO payment_journal_lines(journal_id,line_no,account,side,amount)
   SELECT j.id,n.line_no,IF((j.action='capture')=(n.line_no=1),'channel_receivable','customer_funds'),IF(n.line_no=1,'debit','credit'),l.amount
   FROM payment_journals j JOIN payment_ledger l ON j.payment_id=l.payment_id AND j.action=l.kind AND j.action_id=l.reference_id
   CROSS JOIN (SELECT 1 line_no UNION ALL SELECT 2) n WHERE j.source='operational' AND l.amount>0
   ON DUPLICATE KEY UPDATE journal_id=payment_journal_lines.journal_id`).Error; err != nil {
			return err
		}
		return tx.Exec(`INSERT INTO payment_accounting_imports(source,source_rows)
   SELECT 'legacy',COUNT(*) FROM payment_ledger ON DUPLICATE KEY UPDATE source=payment_accounting_imports.source`).Error
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
}

type journalKey struct {
	Channel    string
	MerchantID string
	Currency   string
	Source     string
	Action     string
	ActionID   string
}

type journalLine struct {
	LineNo  uint8
	Account string
	Side    string
	Amount  uint64
}

func postFundMovement(tx *gorm.DB, key journalKey, occurred time.Time, debit, credit string, amount uint64) error {
	if amount == 0 || debit == credit {
		return errors.New("invalid fund movement")
	}
	result := tx.Exec(`INSERT INTO payment_journals(channel,merchant_id,currency,source,action,action_id,occurred_at)
  VALUES (?,?,?,?,?,?,?) ON DUPLICATE KEY UPDATE id=LAST_INSERT_ID(id)`, key.Channel, key.MerchantID, key.Currency, key.Source, key.Action, key.ActionID, occurred)
	if result.Error != nil {
		return result.Error
	}
	var id uint64
	if err := tx.Raw("SELECT LAST_INSERT_ID()").Row().Scan(&id); err != nil {
		return err
	}
	expected := []journalLine{{1, debit, "debit", amount}, {2, credit, "credit", amount}}
	for _, line := range expected {
		if err := tx.Exec(`INSERT INTO payment_journal_lines (journal_id,line_no,account,side,amount) VALUES (?,?,?,?,?)
   ON DUPLICATE KEY UPDATE journal_id=payment_journal_lines.journal_id`, id, line.LineNo, line.Account, line.Side, line.Amount).Error; err != nil {
			return err
		}
	}
	var lines []journalLine
	if err := tx.Table("payment_journal_lines").Where("journal_id=?", id).Order("line_no").Find(&lines).Error; err != nil {
		return err
	}
	if len(lines) != 2 || lines[0] != expected[0] || lines[1] != expected[1] {
		return errors.New("fund action conflicts with a prior posting")
	}
	return nil
}

func (s *Service) ReverseJournal(ctx context.Context, id uint64, operator, reason string) error {
	if !validAudit(operator, reason) {
		return errors.New("operator and reason are required")
	}
	return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var entry struct{ ID uint64 }
		if err := tx.Table("payment_journals").Clauses(clause.Locking{Strength: "UPDATE"}).Take(&entry, "id=? AND source<>'reversal'", id).Error; err != nil {
			return err
		}
		identifier := fmt.Sprint(id)
		if err := tx.Exec(`INSERT INTO payment_journals (channel,merchant_id,currency,source,action,action_id,payment_id,reversal_of,occurred_at)
   SELECT channel,merchant_id,currency,'reversal','reverse',?,payment_id,id,UTC_TIMESTAMP(3) FROM payment_journals WHERE id=?`, identifier, id).Error; err != nil {
			return err
		}
		if err := tx.Exec(`INSERT INTO payment_journal_lines(journal_id,line_no,account,side,amount)
   SELECT LAST_INSERT_ID(),line_no,account,IF(side='debit','credit','debit'),amount FROM payment_journal_lines WHERE journal_id=?`, id).Error; err != nil {
			return err
		}
		return auditAccounting(tx, identifier, "reverse", operator, reason)
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
}

func validAudit(operator, reason string) bool {
	return operator != "" && reason != "" && len(operator) <= 96 && len(reason) <= 512 && utf8.ValidString(operator) && utf8.ValidString(reason)
}

func auditAccounting(tx *gorm.DB, subject, action, operator, reason string) error {
	return tx.Exec("INSERT INTO payment_accounting_audit(subject,action,operator,reason) VALUES (?,?,?,?)", subject, action, operator, reason).Error
}

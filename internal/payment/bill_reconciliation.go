package payment

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"gorm.io/gorm"
)

type BillScope struct {
	Merchant string
	Date     string
	Account  string
}

type BillSummary struct {
	TradeRows       int    `json:"tradeRows"`
	FundRows        int    `json:"fundRows"`
	OpenDifferences int64  `json:"openDifferences"`
	OpeningBalance  *int64 `json:"openingBalanceMinor"`
	ClosingBalance  *int64 `json:"closingBalanceMinor"`
}

// ReconcileBills retains the normalized signed-file evidence and compares it with local records.
func (s *Service) ReconcileBills(ctx context.Context, scope BillScope, trade, fund []byte, downloaded time.Time) (BillSummary, error) {
	var summary BillSummary
	date, err := time.ParseInLocation(time.DateOnly, scope.Date, billTimezone)
	if err != nil || !merchantID.MatchString(scope.Merchant) || !validFundAccount(scope.Account) || downloaded.IsZero() {
		return summary, errors.New("invalid WeChat Pay bill scope")
	}
	tradeBill, err := parseWeChatBill(trade, "trade", scope.Merchant, date)
	if err != nil {
		return summary, fmt.Errorf("trade bill: %w", err)
	}
	fundBill, err := parseWeChatBill(fund, "fund", scope.Merchant, date)
	if err != nil {
		return summary, fmt.Errorf("fund bill: %w", err)
	}
	err = s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := requireMerchant(tx, scope.Merchant); err != nil {
			return err
		}
		tradeID, err := saveBill(tx, scope, "trade", "", tradeBill, trade, downloaded)
		if err != nil {
			return err
		}
		fundID, err := saveBill(tx, scope, "fund", scope.Account, fundBill, fund, downloaded)
		if err != nil {
			return err
		}
		checker := billReconciliation{tx: tx, scope: scope, fundID: fundID, seen: map[uint64]map[string]bool{tradeID: {}, fundID: {}}}
		if err := checker.compareTrade(tradeID, date, tradeBill.rows); err != nil {
			return err
		}
		if err := checker.compareFund(fundID, fundBill); err != nil {
			return err
		}
		if err := checker.resolveMissing(); err != nil {
			return err
		}
		return tx.Table("payment_reconciliation_differences").Where("file_id IN ? AND state IN ('open','assigned')", []uint64{tradeID, fundID}).Count(&summary.OpenDifferences).Error
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	summary.TradeRows, summary.FundRows = len(tradeBill.rows), len(fundBill.rows)
	summary.OpeningBalance, summary.ClosingBalance = fundBill.opening, fundBill.closing
	return summary, err
}

func validFundAccount(account string) bool {
	return account == "BASIC" || account == "OPERATION" || account == "FEES"
}

// ConfigureAccountingMerchant binds this Payment database to one WeChat merchant.
func (s *Service) ConfigureAccountingMerchant(ctx context.Context, merchant string) error {
	if !merchantID.MatchString(merchant) {
		return errors.New("invalid WeChat Pay merchant ID")
	}
	return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Exec(`INSERT INTO payment_accounting_merchants(channel,merchant_id) VALUES ('wechatpay',?)
   ON DUPLICATE KEY UPDATE channel=payment_accounting_merchants.channel`, merchant).Error; err != nil {
			return err
		}
		return requireMerchant(tx, merchant)
	})
}

func requireMerchant(tx *gorm.DB, merchant string) error {
	var configured string
	if err := tx.Raw("SELECT merchant_id FROM payment_accounting_merchants WHERE channel='wechatpay'").Row().Scan(&configured); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return errors.New("initialize the WeChat Pay accounting merchant first")
		}
		return err
	}
	if configured != merchant {
		return errors.New("bill merchant differs from this Payment database")
	}
	return nil
}

func saveBill(tx *gorm.DB, scope BillScope, kind, account string, bill parsedBill, data []byte, downloaded time.Time) (uint64, error) {
	digest := sha256.Sum256(data)
	result := tx.Exec(`INSERT INTO payment_bill_files(channel,merchant_id,currency,bill_date,kind,account,sha256,downloaded_at,opening_balance,closing_balance,total_rows)
  VALUES ('wechatpay',?,'CNY',?,?,?,?,?,?,?,?) ON DUPLICATE KEY UPDATE id=LAST_INSERT_ID(id)`, scope.Merchant, scope.Date, kind, account, digest[:], downloaded.UTC(), bill.opening, bill.closing, len(bill.rows))
	if result.Error != nil {
		return 0, result.Error
	}
	var id uint64
	if err := tx.Raw("SELECT LAST_INSERT_ID()").Row().Scan(&id); err != nil {
		return 0, err
	}
	var original []byte
	if err := tx.Raw("SELECT sha256 FROM payment_bill_files WHERE id=?", id).Row().Scan(&original); err != nil {
		return 0, err
	}
	if !bytes.Equal(original, digest[:]) {
		return 0, errors.New("channel returned a different file for an existing bill scope")
	}
	if result.RowsAffected == 1 && len(bill.rows) > 0 {
		records := make([]map[string]any, 0, len(bill.rows))
		for _, row := range bill.rows {
			record := map[string]any{
				"file_id": id, "row_key": row.RowKey, "kind": row.Kind, "channel_reference": row.ChannelReference, "local_reference": row.LocalReference,
				"payment_reference": row.PaymentReference, "status": row.Status, "currency": row.Currency, "amount": row.Amount, "occurred_at": row.OccurredAt,
			}
			if kind == "fund" {
				direction := "expense"
				if row.direction == "收入" {
					direction = "income"
				}
				record["fund_direction"], record["fund_balance"], record["fund_type"] = direction, row.balance, row.fundType
			}
			records = append(records, record)
		}
		if err := tx.Table("payment_bill_rows").CreateInBatches(records, 256).Error; err != nil {
			return 0, err
		}
	}
	return id, nil
}

type billReconciliation struct {
	tx     *gorm.DB
	scope  BillScope
	fundID uint64
	seen   map[uint64]map[string]bool
}

type localMovement struct {
	Reference string
	PaymentID string
	Currency  string
	Status    string
	Amount    uint64
}

func (c *billReconciliation) compareTrade(id uint64, date time.Time, rows []billRow) error {
	seen := map[string]bool{}
	for _, row := range rows {
		var local localMovement
		var err error
		if row.Kind == "capture" {
			err = c.tx.Table("payment_attempts p").Select(`l.reference_id AS reference, p.payment_id,p.currency,p.amount,
    CASE WHEN l.reference_id IS NOT NULL THEN 'succeeded' ELSE p.status END status`).
				Joins("LEFT JOIN payment_ledger l ON p.payment_id=l.payment_id AND l.kind='capture'").
				Take(&local, "p.channel='wechatpay' AND p.payment_id=?", row.LocalReference).Error
		} else {
			err = c.tx.Table("refunds r").Select("COALESCE(r.channel_reference,'') reference,p.payment_id,p.currency,r.amount,r.status").
				Joins("JOIN payment_attempts p ON r.payment_id=p.payment_id").Take(&local, "p.channel='wechatpay' AND r.refund_id=?", row.LocalReference).Error
		}
		if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		seen[row.Kind+":"+row.LocalReference] = true
		detail := map[string]any{"channel_reference": row.ChannelReference, "local_reference": row.LocalReference, "payment_reference": row.PaymentReference, "bill_amount": row.Amount, "bill_status": row.Status, "bill_currency": row.Currency}
		if errors.Is(err, gorm.ErrRecordNotFound) {
			if err := c.difference(id, row.RowKey, "channel_only", detail); err != nil {
				return err
			}
			continue
		}
		detail["local_amount"], detail["local_status"], detail["local_currency"] = local.Amount, local.Status, local.Currency
		if row.Amount != local.Amount {
			if err := c.difference(id, row.RowKey, "amount", detail); err != nil {
				return err
			}
		}
		if row.Currency != local.Currency {
			if err := c.difference(id, row.RowKey, "currency", detail); err != nil {
				return err
			}
		}
		if row.PaymentReference != local.PaymentID || (local.Reference != "" && row.ChannelReference != local.Reference) {
			if err := c.difference(id, row.RowKey, "reference", detail); err != nil {
				return err
			}
		}
		// A refund snapshot taken while processing is compatible with a later terminal result.
		if row.Status != "pending" && row.Status != local.Status {
			if err := c.difference(id, row.RowKey, "status", detail); err != nil {
				return err
			}
		}
	}
	var movements []struct {
		Kind, Reference, PaymentID string
		Amount                     uint64
	}
	if err := c.tx.Raw(`SELECT j.action kind,j.action_id reference,j.payment_id,l.amount FROM payment_journals j
		JOIN payment_journal_lines l ON j.id=l.journal_id AND l.line_no=1
		WHERE j.channel='wechatpay' AND j.merchant_id=? AND j.currency='CNY' AND j.source='operational' AND j.action IN ('capture','refund')
		AND j.occurred_at>=? AND j.occurred_at<? AND NOT EXISTS (
			SELECT 1 FROM payment_bill_rows r JOIN payment_bill_files f ON r.file_id=f.id
			WHERE f.id<>? AND f.channel=j.channel AND f.merchant_id=j.merchant_id AND f.kind='trade' AND r.kind=j.action
			AND ((j.action='refund' AND r.local_reference=j.action_id) OR (j.action='capture' AND r.channel_reference=j.action_id)))`,
		c.scope.Merchant, date.UTC(), date.AddDate(0, 0, 1).UTC(), id).Scan(&movements).Error; err != nil {
		return err
	}
	for _, movement := range movements {
		localID := movement.Reference
		if movement.Kind == "capture" {
			localID = movement.PaymentID
		}
		key := movement.Kind + ":" + localID
		if seen[key] {
			continue
		}
		if err := c.difference(id, key, "local_only", map[string]any{"local_reference": localID, "payment_reference": movement.PaymentID, "local_amount": movement.Amount, "local_status": "succeeded"}); err != nil {
			return err
		}
	}
	return nil
}

func (c *billReconciliation) compareFund(id uint64, bill parsedBill) error {
	for _, row := range bill.rows {
		debit, credit := "", ""
		cash := "wechat_" + c.scope.Account
		switch row.Kind {
		case "fee":
			debit, credit = "channel_fee_expense", cash
		case "fee_return":
			debit, credit = cash, "channel_fee_expense"
		case "settlement":
			debit, credit = "bank_clearing", cash
		case "settlement_return":
			debit, credit = cash, "bank_clearing"
		case "channel_capture":
			debit, credit = cash, "channel_receivable"
		case "channel_refund":
			debit, credit = "channel_receivable", cash
		default:
			if err := c.difference(id, row.RowKey, "unmapped_fund", map[string]any{"channel_reference": row.ChannelReference, "bill_amount": row.Amount, "fund_type": row.fundType, "direction": row.direction}); err != nil {
				return err
			}
		}
		if row.Kind == "channel_capture" || row.Kind == "channel_refund" {
			origin := "capture"
			match := "l.reference_id"
			join := ""
			if row.Kind == "channel_refund" {
				origin = "refund"
				match = "r.channel_reference"
				join = " JOIN refunds r ON r.refund_id=l.reference_id"
			}
			var count int64
			if err := c.tx.Raw(`SELECT COUNT(*) FROM payment_ledger l JOIN payment_attempts p USING(payment_id)`+join+
				` WHERE p.channel='wechatpay' AND p.currency='CNY' AND l.kind=? AND `+match+`=?`, origin, row.LocalReference).Row().Scan(&count); err != nil {
				return err
			}
			if count == 0 {
				if err := c.difference(id, row.RowKey, "fund_unmatched", map[string]any{"channel_reference": row.ChannelReference, "provider_reference": row.LocalReference, "bill_amount": row.Amount}); err != nil {
					return err
				}
			}
		}
		if debit != "" && row.Amount > 0 {
			key := journalKey{"wechatpay", c.scope.Merchant, "CNY", "fund_bill", row.Kind, fundActionID(c.scope.Account, row.ChannelReference)}
			if err := postFundMovement(c.tx, key, row.OccurredAt, debit, credit, row.Amount); err != nil {
				return err
			}
		}
	}
	if bill.opening == nil {
		return nil
	}
	var previous sql.NullInt64
	err := c.tx.Raw(`SELECT closing_balance FROM payment_bill_files WHERE channel='wechatpay' AND merchant_id=? AND currency='CNY' AND kind='fund' AND account=? AND bill_date=DATE_SUB(?,INTERVAL 1 DAY)`, c.scope.Merchant, c.scope.Account, c.scope.Date).Row().Scan(&previous)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if previous.Valid && previous.Int64 != *bill.opening {
		if err := c.difference(id, "opening_balance", "balance", map[string]any{"previous_closing": previous.Int64, "bill_opening": *bill.opening}); err != nil {
			return err
		}
	}
	var delta int64
	if err := c.tx.Raw(`SELECT COALESCE(SUM(IF(l.side='debit',CAST(l.amount AS SIGNED),-CAST(l.amount AS SIGNED))),0)
		FROM payment_journals j JOIN payment_journal_lines l ON l.journal_id=j.id
		WHERE j.channel='wechatpay' AND j.merchant_id=? AND j.currency='CNY' AND j.source='fund_bill'
		AND j.occurred_at>=? AND j.occurred_at<? AND l.account=?`, c.scope.Merchant, bill.rows[0].OccurredAt, bill.rows[len(bill.rows)-1].OccurredAt.Add(time.Second), "wechat_"+c.scope.Account).Row().Scan(&delta); err != nil {
		return err
	}
	if *bill.opening+delta != *bill.closing {
		return c.difference(id, "closing_balance", "balance", map[string]any{"bill_closing": *bill.closing, "ledger_closing": *bill.opening + delta})
	}
	return nil
}

func fundActionID(account, reference string) string {
	hash := sha256.Sum256([]byte(account + ":" + reference))
	return hex.EncodeToString(hash[:])
}

func (c *billReconciliation) difference(id uint64, row, reason string, detail map[string]any) error {
	account := "trade"
	if id == c.fundID {
		account = c.scope.Account
	}
	scope := fmt.Sprintf("wechatpay/%s/CNY/%s/%s/%s/%s", c.scope.Merchant, c.scope.Date, account, row, reason)
	hash := sha256.Sum256([]byte(scope))
	key := hex.EncodeToString(hash[:])
	c.seen[id][key] = true
	payload, err := json.Marshal(detail)
	if err != nil {
		return err
	}
	return c.tx.Exec(`INSERT INTO payment_reconciliation_differences(difference_key,file_id,row_key,reason,detail) VALUES (?,?,?,?,?)
  ON DUPLICATE KEY UPDATE detail=VALUES(detail), last_seen_at=UTC_TIMESTAMP(3), state=IF(state='resolved','open',state)`, key, id, row, reason, string(payload)).Error
}

func (c *billReconciliation) resolveMissing() error {
	for id, seen := range c.seen {
		var old []string
		if err := c.tx.Table("payment_reconciliation_differences").Where("file_id=? AND state IN ('open','assigned')", id).Pluck("difference_key", &old).Error; err != nil {
			return err
		}
		var resolved []string
		for _, key := range old {
			if !seen[key] {
				resolved = append(resolved, key)
			}
		}
		for start := 0; start < len(resolved); start += 256 {
			if err := c.tx.Table("payment_reconciliation_differences").Where("state IN ('open','assigned') AND difference_key IN ?", resolved[start:min(start+256, len(resolved))]).Update("state", "resolved").Error; err != nil {
				return err
			}
		}
	}
	return nil
}

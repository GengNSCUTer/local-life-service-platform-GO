package payment

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"regexp"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/payment/channel"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

var differenceKeyPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)

type AccountingDifference struct {
	Key    string          `gorm:"column:difference_key" json:"key"`
	RowKey string          `json:"rowKey"`
	Reason string          `json:"reason"`
	State  string          `json:"state"`
	Owner  *string         `json:"owner"`
	Detail json.RawMessage `json:"detail"`
}

func (s *Service) AccountingDifferences(ctx context.Context, scope BillScope) ([]AccountingDifference, error) {
	if _, err := time.Parse(time.DateOnly, scope.Date); err != nil || !merchantID.MatchString(scope.Merchant) || !validFundAccount(scope.Account) {
		return nil, errors.New("invalid WeChat Pay bill scope")
	}
	values := []AccountingDifference{}
	query := s.db.WithContext(ctx).Table("payment_reconciliation_differences d").Select("d.*").Joins("JOIN payment_bill_files f ON d.file_id=f.id").
		Where("f.channel='wechatpay' AND f.merchant_id=? AND f.bill_date=? AND (f.kind='trade' OR f.account=?)", scope.Merchant, scope.Date, scope.Account).
		Order("d.difference_key")
	err := query.Find(&values).Error
	return values, err
}

func (s *Service) UpdateDifference(ctx context.Context, key, action, owner, operator, reason string) error {
	if !differenceKeyPattern.MatchString(key) || !validAudit(operator, reason) {
		return errors.New("valid difference key, operator and reason are required")
	}
	return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var item AccountingDifference
		query := tx.Table("payment_reconciliation_differences").Where("difference_key=?", key)
		if err := query.Session(&gorm.Session{}).Clauses(clause.Locking{Strength: "UPDATE"}).Take(&item).Error; err != nil {
			return err
		}
		switch action {
		case "assign":
			if item.State != "open" && item.State != "assigned" || !validAudit(owner, reason) {
				return errors.New("assignment requires an open difference and an owner")
			}
			if err := query.Updates(map[string]any{"state": "assigned", "owner": owner}).Error; err != nil {
				return err
			}
		case "close":
			if item.State == "closed" {
				return errors.New("difference already closed")
			}
			if err := query.Update("state", "closed").Error; err != nil {
				return err
			}
		default:
			return errors.New("action must be assign or close")
		}
		return auditAccounting(tx, key, action, operator, reason)
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
}

// RecheckDifference queries the channel before applying an authenticated result.
func (s *Service) RecheckDifference(ctx context.Context, provider channel.Provider, key, operator, reason string) error {
	if !differenceKeyPattern.MatchString(key) || !validAudit(operator, reason) {
		return errors.New("valid difference key, operator and reason are required")
	}
	var item struct {
		AccountingDifference
		Kind       string
		MerchantID string
	}
	if err := s.db.WithContext(ctx).Table("payment_reconciliation_differences d").Select("d.*,f.merchant_id,COALESCE(r.kind,'') kind").
		Joins("JOIN payment_bill_files f ON f.id=d.file_id").
		Joins("LEFT JOIN payment_bill_rows r ON r.file_id=d.file_id AND r.row_key=d.row_key").Take(&item, "d.difference_key=?", key).Error; err != nil {
		return err
	}
	if err := requireMerchant(s.db.WithContext(ctx), item.MerchantID); err != nil {
		return err
	}
	var evidence struct {
		Local   string `json:"local_reference"`
		Payment string `json:"payment_reference"`
	}
	if err := json.Unmarshal(item.Detail, &evidence); err != nil {
		return err
	}
	if item.Kind == "" && item.Reason == "local_only" {
		item.Kind = "capture"
		if evidence.Local != evidence.Payment {
			item.Kind = "refund"
		}
	}
	var pay channel.PaymentResult
	var refund channel.RefundResult
	var err error
	switch item.Kind {
	case "capture":
		pay, err = provider.QueryPayment(ctx, evidence.Local)
	case "refund":
		refund, err = provider.QueryRefund(ctx, evidence.Local)
	default:
		return errors.New("recheck by importing the bill again for this difference")
	}
	if err != nil {
		return err
	}
	return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		payment, err := get(tx.Clauses(clause.Locking{Strength: "UPDATE"}), evidence.Payment)
		if err != nil {
			return err
		}
		if payment.Channel != "wechatpay" {
			return channel.ErrInvalid
		}
		switch item.Kind {
		case "capture":
			// A recheck only posts confirmed money. The task owns close/retry transitions.
			if pay.Status == channel.Paid {
				if err := applyProviderPayment(tx, payment, pay); err != nil {
					return err
				}
			}
		case "refund":
			if refund.RefundID != evidence.Local {
				return channel.ErrInvalid
			}
			if err := applyProviderRefund(tx, payment, refund); err != nil {
				return err
			}
		}
		return auditAccounting(tx, key, "recheck", operator, reason)
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
}

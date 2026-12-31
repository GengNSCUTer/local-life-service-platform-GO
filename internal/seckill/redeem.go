package seckill

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"log/slog"
	"regexp"
	"strings"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

var (
	ErrRedemptionInvalid   = errors.New("invalid redemption request")
	ErrRedemptionForbidden = errors.New("redemption forbidden")
	ErrRedemptionNotFound  = errors.New("redemption not found")
	ErrRedemptionConflict  = errors.New("redemption conflict")
	ErrRedemptionExpired   = errors.New("redemption expired")
	ErrRedemptionDisabled  = errors.New("redemption is disabled")
)

type VoucherCode struct {
	Code      string    `json:"code"`
	ExpiresAt time.Time `json:"expiresAt"`
}

type VoucherVerification struct {
	ShopID     uint64    `json:"shopId"`
	VoucherID  uint64    `json:"voucherId"`
	ValidFrom  time.Time `json:"validFrom"`
	ValidUntil time.Time `json:"validUntil"`
}

type RedemptionReceipt struct {
	ID         uint64    `json:"id"`
	ShopID     uint64    `json:"shopId"`
	VoucherID  uint64    `json:"voucherId"`
	RequestID  string    `json:"requestId"`
	RedeemedAt time.Time `json:"redeemedAt"`
}

func (s *Service) EnableRedemptionSales() { s.redemptionSalesEnabled = true }

var redemptionRequestID = regexp.MustCompile(`^[a-zA-Z0-9_.:-]{1,128}$`)

func validRedemptionRequestID(id string) bool {
	return id != "." && id != ".." && redemptionRequestID.MatchString(id)
}

func newVoucherCode() string {
	var random [32]byte
	rand.Read(random[:])
	return base64.RawURLEncoding.EncodeToString(random[:])
}

func voucherCodeDigest(code string) ([]byte, error) {
	if len(code) != base64.RawURLEncoding.EncodedLen(32) {
		return nil, ErrRedemptionInvalid
	}
	raw, err := base64.RawURLEncoding.Strict().DecodeString(code)
	if err != nil || len(raw) != 32 {
		return nil, ErrRedemptionInvalid
	}
	digest := sha256.Sum256([]byte(code))
	return digest[:], nil
}

func (s *Service) redemptionTransaction(ctx context.Context, run func(*gorm.DB) error) error {
	var err error
	for range 3 {
		err = s.db.WithContext(ctx).Transaction(run, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		// In particular, another order may have won the same actor/request
		// unique key. Restart from authorization and read its committed receipt.
		if !retryableTransaction(err) {
			break
		}
	}
	return err
}

func (s *Service) IssueVoucherCode(ctx context.Context, orderID string, buyerID uint64) (VoucherCode, error) {
	if !s.redemptionEnabled {
		return VoucherCode{}, ErrRedemptionDisabled
	}
	if buyerID == 0 {
		return VoucherCode{}, ErrRedemptionForbidden
	}
	if !ValidOrderID(orderID) {
		return VoucherCode{}, ErrRedemptionInvalid
	}
	var issued VoucherCode
	err := s.redemptionTransaction(ctx, func(tx *gorm.DB) error {
		order, err := lockPaymentOrder(tx, orderID)
		if errors.Is(err, ErrOrderNotFound) || (err == nil && order.UserID != buyerID) {
			return ErrRedemptionNotFound
		}
		if err != nil {
			return err
		}
		e, err := lockEntitlement(tx, orderID)
		if err != nil {
			return err
		}
		now, err := e.usableAt(tx, order)
		if err != nil {
			return err
		}
		expiresAt := now.Add(time.Minute)
		if e.ValidUntil.Before(expiresAt) {
			expiresAt = e.ValidUntil
		}
		issued = VoucherCode{Code: newVoucherCode(), ExpiresAt: expiresAt}
		return insertVoucherCode(tx, e, issued, now).Error
	})
	if err != nil {
		return VoucherCode{}, err
	}
	return issued, nil
}

func insertVoucherCode(tx *gorm.DB, e entitlement, issued VoucherCode, now time.Time) *gorm.DB {
	// Create binds the binary digest as one column. GORM expands a slice
	// immediately after the opening parenthesis of a raw VALUES list.
	hash := sha256.Sum256([]byte(issued.Code))
	row := struct {
		CodeHash              []byte
		EntitlementID, ShopID uint64
		CreatedAt, ExpiresAt  time.Time
	}{hash[:], e.ID, e.ShopID, now, issued.ExpiresAt}
	return tx.Table("redemption_codes").Create(&row)
}

// Check the actual captured attempt, not just the denormalized order state.
// Sample the time after any lock waits, with the same precision as MySQL.
func (e entitlement) usableAt(tx *gorm.DB, order Order) (time.Time, error) {
	if !e.matchesPaidOrder(order) || e.Status != "available" {
		return time.Time{}, ErrRedemptionConflict
	}
	var count int64
	if err := tx.Table("trade_payment_attempts").
		Where("order_id = ? AND payment_id = ? AND status = 'captured' AND amount > 0 AND channel = 'simulated'", order.ID, e.PaymentID).
		Count(&count).Error; err != nil {
		return time.Time{}, err
	}
	if count != 1 {
		return time.Time{}, ErrRedemptionConflict
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	switch e.statusAt(now) {
	case "available":
		return now, nil
	case "expired":
		return time.Time{}, ErrRedemptionExpired
	default:
		return time.Time{}, ErrRedemptionConflict
	}
}

type merchantGrant struct {
	Role                 string
	Version, ShopVersion uint64
}

// FOR SHARE keeps the exact owner/staff grant valid through receipt commit.
func authorizeMerchant(tx *gorm.DB, actorID, shopID uint64, lock bool) (merchantGrant, error) {
	query := `SELECT IF(m.owner_id = ?, 'owner', 'staff') AS role,
		IF(m.owner_id = ?, m.version, s.version) AS version, m.version AS shop_version
		FROM merchant_shops m LEFT JOIN merchant_staff s ON s.shop_id=m.shop_id AND s.user_id=?
		WHERE m.shop_id=? AND m.active AND (m.owner_id=? OR s.active)`
	if lock {
		query += " FOR SHARE"
	}
	var grant merchantGrant
	result := tx.Raw(query, actorID, actorID, actorID, shopID, actorID).Scan(&grant)
	if result.Error != nil {
		return merchantGrant{}, result.Error
	}
	if result.RowsAffected != 1 || grant.Version == 0 || grant.ShopVersion == 0 {
		return merchantGrant{}, ErrRedemptionForbidden
	}
	return grant, nil
}

type codeBinding struct {
	EntitlementID, ShopID, VoucherID uint64
	OrderID                          string
	ExpiresAt                        time.Time
}

// Code bindings are immutable. Do not filter expired codes here: they still
// identify the entitlement for an authorized retry after a lost response.
func loadCodeBinding(tx *gorm.DB, digest []byte, shopID uint64) (codeBinding, error) {
	var code codeBinding
	result := tx.Table("redemption_codes AS c").
		Select("c.entitlement_id, c.shop_id, c.expires_at, e.order_id, e.voucher_id").
		Joins("JOIN voucher_entitlements e ON e.id=c.entitlement_id AND e.shop_id=c.shop_id").
		Find(&code, "c.code_hash = ?", digest)
	if result.Error != nil {
		return codeBinding{}, result.Error
	}
	if result.RowsAffected == 0 {
		return codeBinding{}, ErrRedemptionNotFound
	}
	if code.ShopID != shopID {
		return codeBinding{}, ErrRedemptionForbidden
	}
	return code, nil
}

func (c codeBinding) validate(tx *gorm.DB, e entitlement, order Order) (time.Time, error) {
	if c.EntitlementID != e.ID || c.ShopID != e.ShopID || c.VoucherID != e.VoucherID || c.OrderID != e.OrderID {
		return time.Time{}, ErrRedemptionConflict
	}
	now, err := e.usableAt(tx, order)
	if err == nil && !now.Before(c.ExpiresAt) {
		err = ErrRedemptionExpired
	}
	return now, err
}

func (s *Service) VerifyVoucher(ctx context.Context, actorID, shopID uint64, code string) (VoucherVerification, error) {
	if !s.redemptionEnabled {
		return VoucherVerification{}, ErrRedemptionDisabled
	}
	if actorID == 0 {
		return VoucherVerification{}, ErrRedemptionForbidden
	}
	digest, err := voucherCodeDigest(code)
	if err != nil || shopID == 0 {
		return VoucherVerification{}, ErrRedemptionInvalid
	}
	var verified VoucherVerification
	err = s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if _, err := authorizeMerchant(tx, actorID, shopID, false); err != nil {
			return err
		}
		binding, err := loadCodeBinding(tx, digest, shopID)
		if err != nil {
			return err
		}
		order, err := loadOrder(ctx, tx, binding.OrderID)
		if err != nil {
			return err
		}
		var e entitlement
		if err := tx.Table("voucher_entitlements").Take(&e, "id = ?", binding.EntitlementID).Error; err != nil {
			return err
		}
		if _, err := binding.validate(tx, e, order); err != nil {
			return err
		}
		verified = VoucherVerification{ShopID: shopID, VoucherID: e.VoucherID, ValidFrom: e.ValidFrom, ValidUntil: e.ValidUntil}
		return nil
	}, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return VoucherVerification{}, err
	}
	return verified, nil
}

type storedReceipt struct {
	RedemptionReceipt
	EntitlementID uint64
}

func findReceipt(tx *gorm.DB, actorID uint64, requestID string) (storedReceipt, error) {
	var receipt storedReceipt
	err := tx.Session(&gorm.Session{Logger: logger.Discard}).Table("redemption_receipts AS r").
		Select("r.id, r.shop_id, r.request_id, r.redeemed_at, r.entitlement_id, e.voucher_id").
		Joins("JOIN voucher_entitlements e ON e.id=r.entitlement_id AND e.shop_id=r.shop_id").
		Find(&receipt, "r.actor_id=? AND r.request_id=?", actorID, requestID).Error
	return receipt, err
}

func (s *Service) GetRedemptionReceipt(ctx context.Context, actorID uint64, requestID string) (RedemptionReceipt, error) {
	if !s.redemptionEnabled {
		return RedemptionReceipt{}, ErrRedemptionDisabled
	}
	if actorID == 0 {
		return RedemptionReceipt{}, ErrRedemptionForbidden
	}
	if !validRedemptionRequestID(requestID) {
		return RedemptionReceipt{}, ErrRedemptionInvalid
	}
	db := s.db.WithContext(ctx)
	receipt, err := findReceipt(db, actorID, requestID)
	if err != nil {
		return RedemptionReceipt{}, err
	}
	if receipt.ID == 0 {
		return RedemptionReceipt{}, ErrRedemptionNotFound
	}
	if _, err := authorizeMerchant(db, actorID, receipt.ShopID, false); err != nil {
		return RedemptionReceipt{}, err
	}
	return receipt.RedemptionReceipt, nil
}

func redemptionFailureCode(err error) string {
	switch {
	case errors.Is(err, ErrRedemptionDisabled):
		return "disabled"
	case errors.Is(err, ErrRedemptionInvalid):
		return "invalid"
	case errors.Is(err, ErrRedemptionForbidden):
		return "forbidden"
	case errors.Is(err, ErrRedemptionNotFound):
		return "not_found"
	case errors.Is(err, ErrRedemptionConflict):
		return "conflict"
	case errors.Is(err, ErrRedemptionExpired):
		return "expired"
	default:
		return "transaction_error"
	}
}

// Record failures outside the transaction. Only a successful receipt consumes
// an idempotency key. Never include SQL errors or untrusted text in the audit.
func (s *Service) auditRedemptionFailure(actorID, shopID uint64, requestID string, version uint64, err error) {
	log := s.logger
	if log == nil {
		log = slog.Default()
	}
	digest := sha256.Sum256([]byte(requestID))
	var authorizationVersion any = "unknown"
	if version != 0 {
		authorizationVersion = version
	}
	log.Warn("voucher redemption failed", "actor_id", actorID, "shop_id", shopID,
		"request_id_sha256", hex.EncodeToString(digest[:]), "authorization_version", authorizationVersion,
		"occurred_at", time.Now().UTC(), "result", redemptionFailureCode(err))
}

func (s *Service) RedeemVoucher(ctx context.Context, actorID, shopID uint64, code, requestID string) (receipt RedemptionReceipt, err error) {
	var grant merchantGrant
	defer func() {
		if err != nil {
			s.auditRedemptionFailure(actorID, shopID, requestID, grant.Version, err)
		}
	}()
	if !s.redemptionEnabled {
		return RedemptionReceipt{}, ErrRedemptionDisabled
	}
	if actorID == 0 {
		return RedemptionReceipt{}, ErrRedemptionForbidden
	}
	digest, err := voucherCodeDigest(code)
	if err != nil || shopID == 0 || !validRedemptionRequestID(requestID) || strings.Contains(requestID, code) {
		return RedemptionReceipt{}, ErrRedemptionInvalid
	}
	err = s.redemptionTransaction(ctx, func(tx *gorm.DB) error {
		// Even a failed INSERT can contain the request ID in the driver's
		// duplicate-key error. The audit above is the only failure log.
		tx = tx.Session(&gorm.Session{Logger: logger.Discard})
		grant, err = authorizeMerchant(tx, actorID, shopID, false)
		if err != nil {
			return err
		}
		prior, err := findReceipt(tx, actorID, requestID)
		if err != nil {
			return err
		}
		binding, err := loadCodeBinding(tx, digest, shopID)
		if err != nil {
			return err
		}
		if prior.ID != 0 {
			if prior.EntitlementID != binding.EntitlementID || prior.ShopID != shopID {
				return ErrRedemptionConflict
			}
			receipt = prior.RedemptionReceipt
			return nil
		}
		receipt, err = binding.redeem(tx, actorID, requestID, grant)
		return err
	})
	if err != nil {
		return RedemptionReceipt{}, err
	}
	return receipt, nil
}

func (c codeBinding) redeem(tx *gorm.DB, actorID uint64, requestID string, grant merchantGrant) (RedemptionReceipt, error) {
	activity, err := findInventoryLayout(tx.Statement.Context, tx, c.VoucherID)
	if err != nil {
		return RedemptionReceipt{}, err
	}
	if err := lockCancellationActivity(tx, activity); err != nil {
		return RedemptionReceipt{}, err
	}
	order, err := lockPaymentOrder(tx, c.OrderID)
	if err != nil {
		return RedemptionReceipt{}, err
	}
	if order.VoucherID != activity.ID || !activity.accepts(order.event()) || (order.StockBucket != nil) != (activity.StockBuckets > 0) {
		return RedemptionReceipt{}, ErrRedemptionConflict
	}
	e, err := lockEntitlement(tx, order.ID)
	if err != nil {
		return RedemptionReceipt{}, err
	}
	current, err := authorizeMerchant(tx, actorID, c.ShopID, true)
	if err != nil {
		return RedemptionReceipt{}, err
	}
	if current != grant {
		return RedemptionReceipt{}, ErrRedemptionForbidden
	}
	// Another scan may have committed while this transaction waited for the
	// order. Read committed makes that receipt visible before testing status.
	prior, err := findReceipt(tx, actorID, requestID)
	if err != nil {
		return RedemptionReceipt{}, err
	}
	if prior.ID != 0 {
		if prior.EntitlementID != c.EntitlementID || prior.ShopID != c.ShopID {
			return RedemptionReceipt{}, ErrRedemptionConflict
		}
		return prior.RedemptionReceipt, nil
	}
	now, err := c.validate(tx, e, order)
	if err != nil {
		return RedemptionReceipt{}, err
	}
	if err := tx.Exec(`INSERT INTO redemption_receipts
		(entitlement_id, shop_id, actor_id, request_id, authorization_role, authorization_version, redeemed_at)
		VALUES (?, ?, ?, ?, ?, ?, ?)`, e.ID, e.ShopID, actorID, requestID, current.Role, current.Version, now).Error; err != nil {
		return RedemptionReceipt{}, err
	}
	if err := tx.Exec(`UPDATE voucher_entitlements SET status='redeemed', version=version+1, redeemed_at=?
		WHERE id=?`, now, e.ID).Error; err != nil {
		return RedemptionReceipt{}, err
	}
	var id uint64
	if err := tx.Raw("SELECT LAST_INSERT_ID()").Row().Scan(&id); err != nil {
		return RedemptionReceipt{}, err
	}
	return RedemptionReceipt{ID: id, ShopID: e.ShopID, VoucherID: e.VoucherID, RequestID: requestID, RedeemedAt: now}, nil
}

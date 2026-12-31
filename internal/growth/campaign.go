package growth

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

var ErrApprovalExpired = errors.New("campaign approval expired")

const approvalTTL = 5 * time.Minute

type CampaignPreview struct {
	RequestID     string       `json:"requestId"`
	Form          CampaignForm `json:"form"`
	ApprovalID    string       `json:"approvalId"`
	Digest        string       `json:"digest"`
	OriginalCents uint64       `json:"originalCents"`
	ExpiresAt     time.Time    `json:"expiresAt"`
}

type CampaignConfirmation struct {
	RequestID  string       `json:"requestId"`
	ApprovalID string       `json:"approvalId"`
	Digest     string       `json:"digest"`
	Form       CampaignForm `json:"form"`
	Confirmed  bool         `json:"confirmed"`
}

type CampaignReceipt struct {
	RequestID    string    `json:"requestId"`
	ShopID       uint64    `json:"shopId"`
	ExperimentID uint64    `json:"experimentId"`
	RuleVersion  uint64    `json:"ruleVersion"`
	PublishedAt  time.Time `json:"publishedAt"`
}

// Preview has no path to Assign. Approval is valid for this owner, this
// request and the exact displayed form. A changed form needs a new request.
func Preview(ctx context.Context, db *gorm.DB, actorID uint64, requestID string, form CampaignForm) (CampaignPreview, error) {
	a := campaignAttempt{actor: actorID, action: "preview", input: CampaignConfirmation{RequestID: requestID, Form: form}}
	if err := a.run(ctx, db); err != nil {
		return CampaignPreview{}, err
	}
	return a.preview, nil
}

// Publish is the only confirmation path. Its transaction owns the owner,
// policy, approval, population and P9 enrollment locks until the audit and
// receipt have both been written.
func Publish(ctx context.Context, db *gorm.DB, actorID uint64, confirmation CampaignConfirmation) (CampaignReceipt, error) {
	a := campaignAttempt{actor: actorID, action: "publish", input: confirmation}
	if err := a.run(ctx, db); err != nil {
		return CampaignReceipt{}, err
	}
	return a.receipt, nil
}

// ReplayCampaign is for a stopped sale. It cannot create an approval or
// publish. A prior receipt remains accessible only under the same live grant.
func ReplayCampaign(ctx context.Context, db *gorm.DB, actorID uint64, confirmation CampaignConfirmation) (CampaignReceipt, error) {
	a := campaignAttempt{actor: actorID, action: "publish", input: confirmation}
	if db == nil {
		return CampaignReceipt{}, ErrInvalidExperiment
	}
	err := db.Session(&gorm.Session{Context: ctx, Logger: logger.Discard}).Transaction(func(tx *gorm.DB) error {
		if err := a.authorize(tx, false); err != nil {
			return err
		}
		row, err := a.approval(tx, false)
		if err != nil {
			return err
		}
		if row == nil || !row.published.Valid {
			return ErrIneligible
		}
		a.setReceipt(row.published.Time)
		return nil
	})
	if err != nil {
		return CampaignReceipt{}, err
	}
	return a.receipt, nil
}

type campaignAttempt struct {
	actor, ownerVersion   uint64
	action                string
	input                 CampaignConfirmation
	requestHash, formHash [32]byte
	preview               CampaignPreview
	receipt               CampaignReceipt
	validUntil            time.Time
}

func (a *campaignAttempt) authorize(tx *gorm.DB, write bool) error {
	c := a.input
	f := c.Form
	if !experimentRequestID.MatchString(c.RequestID) || c.RequestID == "." || c.RequestID == ".." ||
		f.ShopID == 0 || f.ExperimentID == 0 || !campaignTime(f.StartsAt) || !campaignTime(f.ClaimUntil) || !campaignTime(f.ObserveUntil) ||
		(a.action == "publish" && (!c.Confirmed || len(c.ApprovalID) != 32 || len(c.Digest) != 64)) {
		return ErrInvalidExperiment
	}
	version, err := campaignOwner(tx, a.actor, f.ShopID, write)
	if err != nil {
		return err
	}
	a.ownerVersion = version
	a.requestHash = sha256.Sum256([]byte(c.RequestID))
	data, err := json.Marshal(f)
	if err != nil {
		return ErrInvalidExperiment
	}
	a.formHash = sha256.Sum256(data)
	return nil
}

type campaignApproval struct {
	nonce, contentHash []byte
	expires            time.Time
	published          sql.NullTime
}

// A private nonce permits deterministic retries without storing either
// response field verbatim. The digest also binds the trusted policy inputs.
func (r campaignApproval) proof() (string, string) {
	id := sha256.Sum256(r.nonce)
	h := sha256.New()
	h.Write(r.nonce)
	h.Write(r.contentHash)
	return hex.EncodeToString(id[:16]), hex.EncodeToString(h.Sum(nil))
}

func (a *campaignAttempt) approval(tx *gorm.DB, write bool) (*campaignApproval, error) {
	var r campaignApproval
	var version uint64
	var formHash []byte
	err := tx.Raw(`SELECT owner_version,form_hash,nonce,content_hash,expires_at,published_at
		FROM growth_campaign_approvals WHERE actor_id=? AND request_hash=?`+campaignLock(write),
		a.actor, a.requestHash[:]).Row().Scan(&version, &formHash, &r.nonce, &r.contentHash, &r.expires, &r.published)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(formHash, a.formHash[:]) {
		return nil, ErrConflict
	}
	if version != a.ownerVersion {
		return nil, ErrIneligible
	}
	if a.action == "publish" {
		id, digest := r.proof()
		if id != a.input.ApprovalID || digest != a.input.Digest {
			return nil, ErrConflict
		}
	}
	return &r, nil
}

func (a *campaignAttempt) setReceipt(at time.Time) {
	f := a.input.Form
	a.receipt = CampaignReceipt{RequestID: a.input.RequestID, ShopID: f.ShopID, ExperimentID: f.ExperimentID,
		RuleVersion: f.RuleVersion, PublishedAt: at}
}

// Hash the sorted candidate set with the policy. A change to a non-public
// field (including price or statistical design) invalidates the preview too.
func (a *campaignAttempt) content(p campaignPolicy, ids []uint64) ([32]byte, error) {
	data, err := json.Marshal(struct {
		Role                  string
		Actor, Version        uint64
		RequestHash, FormHash [32]byte
		Policy                campaignPolicy
		Candidates            []uint64
	}{"owner", a.actor, a.ownerVersion, a.requestHash, a.formHash, p, ids})
	if err != nil {
		return [32]byte{}, ErrInvalidExperiment
	}
	return sha256.Sum256(data), nil
}

func (a *campaignAttempt) apply(ctx context.Context, tx *gorm.DB) (string, error) {
	if err := a.authorize(tx, true); err != nil {
		return "", err
	}
	f := a.input.Form
	p, err := lockPolicy(tx, f.ShopID, f.ExperimentID, true)
	if err != nil {
		return "", err
	}
	row, err := a.approval(tx, true)
	if err != nil {
		return "", err
	}
	if row != nil && row.published.Valid {
		if a.action != "publish" {
			return "", ErrConflict
		}
		a.setReceipt(row.published.Time)
		return "replayed", nil
	}
	if a.action == "publish" && row == nil {
		return "", ErrIneligible
	}
	if err := p.available(tx, f.StartsAt); err != nil {
		return "", err
	}
	// P9 also accepts idempotent Assign calls from trusted Trade code. An
	// earlier independent assignment must never be adopted by a new approval.
	var existing uint64
	err = tx.Raw(`SELECT id FROM growth_experiments WHERE id=? OR
		(actor_id=? AND request_hash=?) LIMIT 1 FOR SHARE`, f.ExperimentID, a.actor, a.requestHash[:]).Row().Scan(&existing)
	if err == nil {
		return "", ErrConflict
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return "", err
	}
	ids, err := campaignCandidates(tx, f.ExperimentID)
	if err != nil {
		return "", err
	}
	hash, err := a.content(p, ids)
	if err != nil {
		return "", err
	}
	if row != nil && !bytes.Equal(row.contentHash, hash[:]) {
		return "", ErrConflict
	}
	if err := p.Rules.ValidateForm(f); err != nil {
		return "", err
	}
	spec := p.spec(f, a.input.RequestID, a.ownerVersion)
	if a.action == "preview" {
		// Check the real voucher and stock before showing the owner a price.
		// Assign repeats both checks under the publication transaction.
		sale, err := lockSale(tx, spec)
		if err != nil {
			return "", err
		}
		if err := sale.requireStock(tx, f.VoucherID); err != nil {
			return "", err
		}
	}
	now, err := tradeNow(tx)
	if err != nil {
		return "", err
	}
	if !now.Before(p.Rules.ExpiresAt) || !now.Before(f.StartsAt) || (row != nil && !now.Before(row.expires)) {
		return "", ErrApprovalExpired
	}
	if a.action == "preview" {
		return a.prepare(tx, p, row, hash, now)
	}
	a.validUntil = row.expires
	if err := Assign(ctx, tx, a.actor, spec, ids); err != nil {
		return "", err
	}
	// The P9 publication time is the receipt time. Even if assignment was
	// slow, never commit a new enrollment past the approval deadline.
	var published time.Time
	err = tx.Raw(`SELECT published_at FROM growth_experiments WHERE id=? AND actor_id=? AND request_hash=? FOR SHARE`,
		f.ExperimentID, a.actor, a.requestHash[:]).Row().Scan(&published)
	if err != nil {
		return "", err
	}
	res := tx.Exec(`UPDATE growth_campaign_approvals SET published_at=?
		WHERE actor_id=? AND request_hash=? AND published_at IS NULL AND expires_at>UTC_TIMESTAMP(3)`,
		published, a.actor, a.requestHash[:])
	if res.Error != nil {
		return "", res.Error
	}
	if res.RowsAffected != 1 {
		return "", ErrApprovalExpired
	}
	a.setReceipt(published)
	return "published", nil
}

func (a *campaignAttempt) prepare(tx *gorm.DB, p campaignPolicy, row *campaignApproval, hash [32]byte, now time.Time) (string, error) {
	f := a.input.Form
	result := "replayed"
	if row == nil {
		result = "previewed"
		row = &campaignApproval{nonce: make([]byte, 16), contentHash: hash[:], expires: now.Add(approvalTTL)}
		rand.Read(row.nonce)
		for _, end := range []time.Time{f.StartsAt, p.Rules.ExpiresAt} {
			if end.Before(row.expires) {
				row.expires = end
			}
		}
		err := tx.Exec(`INSERT INTO growth_campaign_approvals
			(actor_id,request_hash,shop_id,experiment_id,rule_version,owner_version,nonce,form_hash,content_hash,created_at,expires_at)
			VALUES (?,?,?,?,?,?,?,?,?,?,?)`, a.actor, a.requestHash[:], f.ShopID, f.ExperimentID, f.RuleVersion, a.ownerVersion,
			row.nonce, a.formHash[:], hash[:], now, row.expires).Error
		if err != nil {
			return "", err
		}
	}
	id, digest := row.proof()
	a.validUntil = row.expires
	a.preview = CampaignPreview{RequestID: a.input.RequestID, Form: f, ApprovalID: id, Digest: digest,
		OriginalCents: p.OriginalCents, ExpiresAt: row.expires}
	return result, nil
}

package growth

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"errors"
	"math"
	"regexp"
	"slices"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

type Segment string

const (
	NewCustomer Segment = "new"
	Recall      Segment = "recall"
	OffPeak     Segment = "off_peak"

	Control       = "control"
	Treatment     = "treatment"
	DiscountCents = 500
	QuotaCount    = 60
	BudgetCents   = QuotaCount * DiscountCents
)

var (
	ErrInvalidExperiment = errors.New("invalid growth experiment")
	ErrIneligible        = errors.New("growth offer unavailable")
	experimentRequestID  = regexp.MustCompile(`^[a-zA-Z0-9_.:-]{1,128}$`)
)

// ExperimentSpec is approved server-side. The owner and the candidate set
// come from trusted Trade code, never a campaign form or model output.
type ExperimentSpec struct {
	ExperimentID, ShopID, VoucherID       uint64
	OwnerVersion, RuleVersion             uint64
	RequestID                             string
	OriginalCents                         uint64
	Segment                               Segment
	StartsAt, ClaimUntil, ObserveUntil    time.Time
	HistoricalVariance, MinimumDifference float64
}

// MinPerArm uses the two-sided 5% normal approximation with 80% power.
// Variance is across people, including zero outcomes, for a comparable window.
func MinPerArm(variance, difference float64) (uint64, error) {
	if !(variance > 0 && difference > 0) || math.IsInf(variance, 0) || math.IsInf(difference, 0) {
		return 0, ErrInvalidExperiment
	}
	const factor = 2 * (1.96 + 0.842) * (1.96 + 0.842)
	n := math.Ceil(factor * variance / (difference * difference))
	if !(n >= 1 && n < 1<<63) {
		return 0, ErrInvalidExperiment
	}
	return uint64(n), nil
}

// Keep this encoding stable across deployments. The high bit divides the
// hash space exactly in half, independently for each shop and experiment.
func assignedArm(shopID, experimentID, userID uint64) string {
	var key [24]byte
	binary.BigEndian.PutUint64(key[:8], shopID)
	binary.BigEndian.PutUint64(key[8:16], experimentID)
	binary.BigEndian.PutUint64(key[16:], userID)
	sum := sha256.Sum256(key[:])
	if sum[0] < 128 {
		return Control
	}
	return Treatment
}

func (s Segment) eligible(cutoff time.Time, last *time.Time) bool {
	if last != nil && !last.Before(cutoff) {
		return false
	}
	switch s {
	case OffPeak:
		return true
	case NewCustomer:
		return last == nil
	case Recall:
		return last != nil && last.Before(cutoff.AddDate(0, 0, -30))
	}
	return false
}

func (s ExperimentSpec) validate() (uint64, error) {
	for _, t := range []time.Time{s.StartsAt, s.ClaimUntil, s.ObserveUntil} {
		if t.Location() != time.UTC || t.Year() < 1000 || t.Year() > 9999 || t.Nanosecond()%1e6 != 0 {
			return 0, ErrInvalidExperiment
		}
	}
	if s.ExperimentID == 0 || s.ShopID == 0 || s.VoucherID == 0 || s.OwnerVersion == 0 || s.RuleVersion == 0 ||
		!experimentRequestID.MatchString(s.RequestID) || s.RequestID == "." || s.RequestID == ".." ||
		s.OriginalCents <= DiscountCents || s.OriginalCents > math.MaxInt64 ||
		(s.Segment != NewCustomer && s.Segment != Recall && s.Segment != OffPeak) ||
		!s.StartsAt.Before(s.ClaimUntil) || s.ObserveUntil.Before(s.ClaimUntil) {
		return 0, ErrInvalidExperiment
	}
	return MinPerArm(s.HistoricalVariance, s.MinimumDifference)
}

// Assign publishes and enrolls the whole population once. Call from the
// approval transaction in split Trade with simulated payment and pilot sales
// enabled. The caller must roll back that transaction on any error.
func Assign(ctx context.Context, tx *gorm.DB, actorID uint64, s ExperimentSpec, candidates []uint64) error {
	minimum, err := s.validate()
	if err != nil {
		return err
	}
	if actorID == 0 || len(candidates) == 0 || tx == nil {
		return ErrIneligible
	}
	if _, ok := tx.Statement.ConnPool.(gorm.TxCommitter); !ok {
		return ErrInvalidExperiment
	}
	ids := slices.Clone(candidates)
	slices.Sort(ids)
	ids = slices.Compact(ids)
	if ids[0] == 0 {
		return ErrInvalidExperiment
	}
	key := sha256.Sum256([]byte(s.RequestID))
	payload, err := json.Marshal(struct {
		Spec       ExperimentSpec
		Candidates []uint64
	}{s, ids})
	if err != nil {
		return err
	}
	hash := sha256.Sum256(payload)
	tx = tx.Session(&gorm.Session{Context: ctx, Logger: logger.Discard})
	// Serializing on the shop also covers the first publication when there
	// are no experiment rows to lock yet. Recheck revocation even on a retry.
	var version uint64
	err = tx.Raw(`SELECT version FROM merchant_shops WHERE shop_id=? AND owner_id=? AND active FOR UPDATE`,
		s.ShopID, actorID).Row().Scan(&version)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && version != s.OwnerVersion) {
		return ErrIneligible
	}
	if err != nil {
		return err
	}
	var same bool
	err = tx.Raw(`SELECT content_hash=? FROM growth_experiments
		WHERE actor_id=? AND request_hash=? FOR UPDATE`, hash[:], actorID, key[:]).Row().Scan(&same)
	if err == nil {
		if !same {
			return ErrConflict
		}
		return nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	var existing uint64
	err = tx.Raw(`SELECT id FROM growth_experiments WHERE id=? OR
		(shop_id=? AND starts_at<? AND observe_until>?) LIMIT 1 FOR UPDATE`,
		s.ExperimentID, s.ShopID, s.ObserveUntil, s.StartsAt).Row().Scan(&existing)
	if err == nil {
		return ErrConflict
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}

	sale, err := lockSale(tx, s)
	if err != nil {
		return err
	}
	if err := sale.requireStock(tx, s.VoucherID); err != nil {
		return err
	}
	now, err := tradeNow(tx)
	if err != nil {
		return err
	}
	if s.StartsAt.Before(now) {
		return ErrInvalidExperiment
	}
	group, err := enroll(tx, s, ids, now)
	if err != nil {
		return err
	}
	if len(group) == 0 {
		return ErrIneligible
	}
	if err := tx.Exec(`INSERT INTO growth_experiments
		(id,shop_id,voucher_id,rule_version,actor_id,owner_version,request_hash,content_hash,published_at,starts_at,claim_until,observe_until)
		VALUES (?,?,?,?,?,?,?,?,?,?,?,?)`, s.ExperimentID, s.ShopID, s.VoucherID, s.RuleVersion, actorID,
		s.OwnerVersion, key[:], hash[:], now, s.StartsAt, s.ClaimUntil, s.ObserveUntil).Error; err != nil {
		return err
	}
	if err := tx.Exec(`INSERT INTO growth_rules
		(experiment_id,rule_version,segment,historical_variance,minimum_difference,min_per_arm,original_cents)
		VALUES (?,?,?,?,?,?,?)`, s.ExperimentID, s.RuleVersion, s.Segment, s.HistoricalVariance, s.MinimumDifference, minimum, s.OriginalCents).Error; err != nil {
		return err
	}
	if err := tx.Table("growth_assignments").CreateInBatches(group, 500).Error; err != nil {
		return err
	}
	// Reject slow publication that would enroll people during observation.
	finished, err := tradeNow(tx)
	if err == nil && s.StartsAt.Before(finished) {
		return ErrInvalidExperiment
	}
	return err
}

func tradeNow(tx *gorm.DB) (time.Time, error) {
	var t time.Time
	err := tx.Raw("SELECT UTC_TIMESTAMP(3)").Row().Scan(&t)
	if err == nil && t.Location() != time.UTC {
		return time.Time{}, ErrInvalidExperiment
	}
	return t, err
}

type pilotSale struct {
	StockBuckets               uint8
	TotalStock, RemainingStock uint32
}

// The pilot rule is created together with a new, payable single-shop sale.
// Sale and use periods are distinct. Use may start after the offer closes.
func lockSale(tx *gorm.DB, s ExperimentSpec) (pilotSale, error) {
	var sale pilotSale
	err := tx.Raw(`SELECT a.stock_buckets,a.total_stock,a.remaining_stock
		FROM voucher_redemption_rules r
		JOIN tb_voucher v ON v.id=r.voucher_id AND v.shop_id=r.shop_id AND v.type=1 AND v.status=1
		JOIN voucher_stock_init_tasks t ON t.voucher_id=v.id AND t.status='ready'
		JOIN seckill_activities a ON a.id=v.id AND (a.redis_sub_shards=0 OR a.redis_ready=TRUE)
		WHERE r.shop_id=? AND r.voucher_id=? AND v.pay_value=? AND v.pay_value>500
		AND a.starts_at<=? AND a.ends_at>=? AND r.valid_from<? AND r.valid_until>=a.ends_at
		FOR SHARE`, s.ShopID, s.VoucherID, s.OriginalCents, s.StartsAt, s.ClaimUntil, s.ObserveUntil).
		Row().Scan(&sale.StockBuckets, &sale.TotalStock, &sale.RemainingStock)
	if errors.Is(err, sql.ErrNoRows) {
		return sale, ErrIneligible
	}
	return sale, err
}

// Validate the authoritative Trade layout. An offer debits only the budget,
// never inventory. The reservation path still checks live Redis stock.
func (s pilotSale) requireStock(tx *gorm.DB, voucherID uint64) error {
	if s.StockBuckets == 0 {
		if s.RemainingStock == 0 || s.RemainingStock > s.TotalStock {
			return ErrIneligible
		}
		return nil
	}
	var buckets []struct {
		Bucket                     uint8
		TotalStock, RemainingStock uint32
	}
	if err := tx.Raw(`SELECT bucket,total_stock,remaining_stock FROM seckill_stock_buckets
		WHERE voucher_id=? ORDER BY bucket FOR SHARE`, voucherID).Scan(&buckets).Error; err != nil {
		return err
	}
	var total, remaining uint64
	for i, b := range buckets {
		if int(b.Bucket) != i || b.RemainingStock > b.TotalStock {
			return ErrIneligible
		}
		total += uint64(b.TotalStock)
		remaining += uint64(b.RemainingStock)
	}
	if len(buckets) != int(s.StockBuckets) || total != uint64(s.TotalStock) || remaining == 0 {
		return ErrIneligible
	}
	return nil
}

type assignment struct {
	ExperimentID, UserID, RuleVersion uint64
	Arm                               string
	LastRedeemedAt                    *time.Time
}

// The outer approval transaction may already have a REPEATABLE READ
// snapshot. Use a locking current read on every source, then take the
// maximum net use per person without a derived table or snapshot subquery.
func enroll(tx *gorm.DB, s ExperimentSpec, ids []uint64, cutoff time.Time) ([]assignment, error) {
	data, err := json.Marshal(ids)
	if err != nil {
		return nil, err
	}
	rows, err := tx.Raw(`SELECT c.user_id,CASE WHEN x.entitlement_id IS NULL THEN r.redeemed_at END
		FROM JSON_TABLE(?, '$[*]' COLUMNS(user_id BIGINT UNSIGNED PATH '$' ERROR ON ERROR)) c
		LEFT JOIN seckill_order_claims p ON p.voucher_id=? AND p.user_id=c.user_id
		LEFT JOIN voucher_entitlements e ON e.user_id=c.user_id AND e.shop_id=? AND e.status='redeemed'
		LEFT JOIN redemption_receipts r ON r.entitlement_id=e.id AND r.shop_id=e.shop_id
			AND r.redeemed_at=e.redeemed_at AND r.redeemed_at<?
		LEFT JOIN redemption_after_sales x ON x.entitlement_id=e.id AND x.shop_id=e.shop_id
			AND x.kind='reversed' AND x.created_at<?
		WHERE p.order_id IS NULL FOR SHARE OF p,e,r,x`, string(data), s.VoucherID, s.ShopID, cutoff, cutoff).Rows()
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	latest := make(map[uint64]*time.Time, len(ids))
	for rows.Next() {
		var user uint64
		var at *time.Time
		if err := rows.Scan(&user, &at); err != nil {
			return nil, err
		}
		if prior := latest[user]; prior == nil || (at != nil && at.After(*prior)) {
			latest[user] = at
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	group := make([]assignment, 0, len(latest))
	for _, user := range ids {
		last, ok := latest[user]
		if !ok || !s.Segment.eligible(cutoff, last) {
			continue
		}
		a := assignment{ExperimentID: s.ExperimentID, RuleVersion: s.RuleVersion, UserID: user, LastRedeemedAt: last}
		a.Arm = assignedArm(s.ShopID, s.ExperimentID, a.UserID)
		group = append(group, a)
	}
	return group, nil
}

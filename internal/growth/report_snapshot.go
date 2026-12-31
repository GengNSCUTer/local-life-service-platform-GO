package growth

import (
	"errors"
	"time"

	"gorm.io/gorm"
)

const (
	maxReportUsers    = 20000
	maxReportReceipts = 50000
)

var ErrReportLimit = errors.New("experiment report exceeds pilot limits")

// ReadExperimentSnapshot requires a read-only repeatable-read transaction
// scoped to an authorized shop. The first consistent read sets the cutoff.
func ReadExperimentSnapshot(tx *gorm.DB, shopID, experimentID uint64) (ReportSnapshot, error) {
	var s ReportSnapshot
	r := &s.header
	r.ShopID, r.ExperimentID = shopID, experimentID
	var reserved uint64
	err := tx.Raw(`SELECT e.voucher_id,e.rule_version,e.starts_at,e.observe_until,UTC_TIMESTAMP(3),
		COALESCE(g.min_per_arm,0),e.reserved_count,
		CASE WHEN c.experiment_id IS NULL THEN 'unknown' WHEN c.affected THEN 'affected' ELSE 'clear' END
		FROM growth_experiments e
		LEFT JOIN growth_rules g ON g.experiment_id=e.id AND g.rule_version=e.rule_version
		LEFT JOIN growth_inventory_coverage c ON c.experiment_id=e.id AND c.rule_version=e.rule_version
			AND c.shop_id=e.shop_id AND c.voucher_id=e.voucher_id AND c.covered_from<=e.starts_at
			AND c.covered_until>=e.observe_until AND c.sealed_at<=UTC_TIMESTAMP(3)
		WHERE e.id=? AND e.shop_id=?`, experimentID, shopID).Row().
		Scan(&r.VoucherID, &r.RuleVersion, &r.StartsAt, &r.ObserveUntil, &r.DataCutoff, &r.MinPerArm, &reserved, &r.Inventory)
	if err != nil {
		return s, err
	}
	if r.DataCutoff.Location() != time.UTC {
		return s, ErrInvalidExperiment
	}
	zone, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		return s, err
	}
	s.exposureKnown, err = r.exposureCoverage(tx, zone)
	if err != nil {
		return s, err
	}

	var assignments []struct {
		UserID                  uint64
		Arm                     string
		Offer, Exposed, Claimed bool
	}
	// Aggregate the promotion's signals first so repeated views and multiple
	// claim attempts cannot multiply an assignment or its redemption count.
	err = tx.Raw(`SELECT a.user_id,a.arm,o.offer_id IS NOT NULL AS offer,
		COALESCE(v.exposed,0) AS exposed,COALESCE(v.claimed,0) AS claimed
		FROM growth_assignments a
		LEFT JOIN growth_offers o ON o.experiment_id=a.experiment_id AND o.rule_version=a.rule_version
			AND o.user_id=a.user_id AND o.claimed_at<=?
		LEFT JOIN (
			SELECT user_id,MAX(source='exposure') AS exposed,MAX(source='claimed') AS claimed
			FROM growth_events WHERE shop_id=? AND voucher_id=? AND occurred_at>=? AND occurred_at<? AND occurred_at<=?
			GROUP BY user_id
		) v ON v.user_id=a.user_id
		WHERE a.experiment_id=? AND a.rule_version=? ORDER BY a.user_id LIMIT ?`,
		r.DataCutoff, shopID, r.VoucherID, r.StartsAt, r.ObserveUntil, r.DataCutoff,
		experimentID, r.RuleVersion, maxReportUsers+1).Scan(&assignments).Error
	if err != nil {
		return s, err
	}
	if len(assignments) > maxReportUsers {
		return s, ErrReportLimit
	}
	s.people = make([]participant, len(assignments))
	byUser := make(map[uint64]*participant, len(assignments))
	var offers uint64
	for i, a := range assignments {
		if a.Arm != assignedArm(shopID, experimentID, a.UserID) || (a.Offer && a.Arm != Treatment) {
			s.incomplete = true
		}
		if a.Offer {
			offers++
		}
		s.people[i] = participant{arm: a.Arm, exposed: a.Exposed, offer: a.Offer, claimed: a.Claimed}
		byUser[a.UserID] = &s.people[i]
	}
	// A missing confirmation event can indicate a worker without P8
	// recording enabled. Keep observed counts, but suppress inference.
	var missingClaim bool
	err = tx.Raw(`SELECT EXISTS (
		SELECT 1 FROM seckill_orders o
		JOIN growth_assignments a ON a.user_id=o.user_id AND a.experiment_id=? AND a.rule_version=?
		LEFT JOIN growth_events g ON g.order_id=o.id AND g.user_id=o.user_id AND g.voucher_id=o.voucher_id
			AND g.shop_id=? AND g.source='claimed'
		WHERE o.voucher_id=? AND o.created_at>=? AND o.created_at<? AND o.created_at<=?
			AND (o.status='confirmed' OR o.payable_cents IS NOT NULL) AND g.order_id IS NULL)`,
		experimentID, r.RuleVersion, shopID, r.VoucherID, r.StartsAt, r.ObserveUntil, r.DataCutoff).Row().Scan(&missingClaim)
	if err != nil {
		return s, err
	}
	if offers != reserved || missingClaim {
		s.incomplete = true
	}
	err = s.readReceipts(tx, zone, byUser)
	return s, err
}

// P8 seals count all shop exposures on a Shanghai business day, including
// other vouchers and people outside this cohort. Compare whole days even
// when the experiment only covers part of the first or last day.
func (r Report) exposureCoverage(tx *gorm.DB, zone *time.Location) (bool, error) {
	if r.DataCutoff.Before(r.ObserveUntil) {
		return false, nil
	}
	first := r.StartsAt.In(zone)
	last := r.ObserveUntil.Add(-time.Nanosecond).In(zone)
	start := time.Date(first.Year(), first.Month(), first.Day(), 0, 0, 0, 0, zone)
	end := time.Date(last.Year(), last.Month(), last.Day()+1, 0, 0, 0, 0, zone)
	if r.DataCutoff.Before(end) {
		return false, nil
	}
	// All pilot dates use UTC+08:00. Avoid depending on MySQL's session
	// time zone or its optional named time-zone tables.
	var sealed int
	err := tx.Raw(`SELECT COUNT(*) FROM growth_exposure_coverage c
		LEFT JOIN (
			SELECT DATE(occurred_at + INTERVAL 8 HOUR) AS business_date,COUNT(*) AS observed
			FROM growth_events WHERE shop_id=? AND source='exposure' AND occurred_at>=? AND occurred_at<?
			GROUP BY DATE(occurred_at + INTERVAL 8 HOUR)
		) v ON v.business_date=c.business_date
		WHERE c.shop_id=? AND c.business_date>=? AND c.business_date<?
			AND c.sealed_at>=c.business_date + INTERVAL 16 HOUR AND c.sealed_at<=?
			AND c.expected_count=COALESCE(v.observed,0)`,
		r.ShopID, start.UTC(), end.UTC(), r.ShopID, start.Format(time.DateOnly), end.Format(time.DateOnly), r.DataCutoff).Row().Scan(&sealed)
	return sealed == int(end.Sub(start)/(24*time.Hour)), err
}

// Use the current Trade attempt for the receipt, not every payment on the
// order. Recompute after-sale and refund exclusions even after the window
// closes. Other vouchers count toward outcomes, never this experiment's cost.
func (s *ReportSnapshot) readReceipts(tx *gorm.DB, zone *time.Location, people map[uint64]*participant) error {
	r := s.header
	rows, err := tx.Raw(`SELECT e.user_id,e.redeemed_at,p.amount,
		CASE
			WHEN x.entitlement_id IS NOT NULL OR p.status='refunded' OR o.payment_status='refunded' THEN 'excluded'
			WHEN e.status<>'redeemed' OR rr.id IS NULL OR o.id IS NULL OR p.payment_id IS NULL
				OR e.redeemed_at<e.valid_from OR e.redeemed_at>=e.valid_until OR o.status<>'confirmed'
				OR o.payment_status<>'paid' OR p.status<>'captured' OR p.channel<>'simulated' OR p.amount=0
				OR (o.payable_cents IS NOT NULL AND o.payable_cents<>p.amount) THEN 'unknown'
			WHEN b.order_id IS NULL AND (o.payable_cents IS NULL OR o.payable_cents=o.original_cents) THEN 'plain'
			WHEN g.offer_id IS NULL OR v.id IS NULL OR d.experiment_id IS NULL OR o.original_cents IS NULL
				OR o.original_cents<>d.original_cents OR o.payable_cents+g.discount_cents<>o.original_cents
				OR g.claimed_at<v.starts_at OR b.bound_at<g.claimed_at OR b.bound_at>=v.claim_until
				OR b.bound_at>e.redeemed_at THEN 'unknown'
			WHEN v.id=? THEN 'subsidized' ELSE 'other' END
		FROM voucher_entitlements e
		JOIN growth_assignments a ON a.user_id=e.user_id AND a.experiment_id=? AND a.rule_version=?
		LEFT JOIN redemption_receipts rr ON rr.entitlement_id=e.id AND rr.shop_id=e.shop_id AND rr.redeemed_at=e.redeemed_at
		LEFT JOIN redemption_after_sales x ON x.entitlement_id=e.id AND x.shop_id=e.shop_id
			AND x.kind='reversed' AND x.created_at<=?
		LEFT JOIN seckill_orders o ON o.id=e.order_id AND o.user_id=e.user_id AND o.voucher_id=e.voucher_id
			AND o.current_payment_id=e.payment_id
		LEFT JOIN trade_payment_attempts p ON p.payment_id=e.payment_id AND p.order_id=e.order_id
		LEFT JOIN growth_order_bindings b ON b.order_id=o.id
		LEFT JOIN growth_offers g ON g.offer_id=b.offer_id AND g.user_id=e.user_id
		LEFT JOIN growth_experiments v ON v.id=g.experiment_id AND v.rule_version=g.rule_version
			AND v.shop_id=e.shop_id AND v.voucher_id=e.voucher_id
		LEFT JOIN growth_rules d ON d.experiment_id=v.id AND d.rule_version=v.rule_version
		WHERE e.shop_id=? AND e.redeemed_at>=? AND e.redeemed_at<? AND e.redeemed_at<=? LIMIT ?`,
		r.ExperimentID, r.ExperimentID, r.RuleVersion, r.DataCutoff, r.ShopID, r.StartsAt, r.ObserveUntil, r.DataCutoff, maxReportReceipts+1).Rows()
	if err != nil {
		return err
	}
	defer rows.Close()
	for n := 0; rows.Next(); n++ {
		if n >= maxReportReceipts {
			return ErrReportLimit
		}
		var user uint64
		var when time.Time
		var paid *uint64
		var kind string
		if err := rows.Scan(&user, &when, &paid, &kind); err != nil {
			return err
		}
		p := people[user]
		if p == nil {
			return ErrInvalidExperiment
		}
		var subsidy uint64
		switch kind {
		case "excluded":
			continue
		case "subsidized":
			if !p.offer || p.arm != Treatment {
				s.incomplete = true
				continue
			}
			subsidy = DiscountCents
		case "plain", "other":
		default:
			s.incomplete = true
			continue
		}
		if err := p.redeem(when.In(zone), *paid, subsidy); err != nil {
			return err
		}
	}
	return rows.Err()
}

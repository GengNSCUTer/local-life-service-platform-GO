package seckill

import (
	"context"
	"database/sql"
	"errors"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/growth"
	"gorm.io/gorm"
)

// GetExperimentReport releases the Trade snapshot before bootstrapping.
// Check the current owner grant again before disclosing any results.
func (s *Service) GetExperimentReport(ctx context.Context, actorID, shopID, experimentID uint64) (growth.Report, error) {
	if !s.experimentEnabled {
		return growth.Report{}, ErrExperimentDisabled
	}
	if actorID == 0 {
		return growth.Report{}, ErrRedemptionForbidden
	}
	if shopID == 0 || experimentID == 0 {
		return growth.Report{}, ErrRedemptionInvalid
	}
	db := s.db.WithContext(ctx)
	version, err := dailyOwner(db, actorID, shopID)
	if err != nil {
		return growth.Report{}, err
	}
	var snapshot growth.ReportSnapshot
	err = db.Transaction(func(tx *gorm.DB) error {
		var err error
		snapshot, err = growth.ReadExperimentSnapshot(tx, shopID, experimentID)
		return err
	}, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if errors.Is(err, sql.ErrNoRows) {
		return growth.Report{}, ErrRedemptionNotFound
	}
	if errors.Is(err, growth.ErrReportLimit) || errors.Is(err, growth.ErrOverflow) {
		return growth.Report{}, ErrDailyReportLimit
	}
	if err != nil {
		return growth.Report{}, err
	}
	report, err := growth.Estimate(ctx, snapshot)
	if errors.Is(err, growth.ErrOverflow) {
		return growth.Report{}, ErrDailyReportLimit
	}
	if err != nil {
		return growth.Report{}, err
	}
	current, err := dailyOwner(db, actorID, shopID)
	if err != nil {
		return growth.Report{}, err
	}
	if current != version {
		return growth.Report{}, ErrRedemptionForbidden
	}
	return report, nil
}

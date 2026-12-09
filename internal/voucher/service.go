package voucher

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/seckill"
	"gorm.io/gorm"
)

const (
	normalVoucher  uint8 = 0
	seckillVoucher uint8 = 1
	activeStatus   uint8 = 1
)

var ErrInvalidActivity = errors.New("positive stock and a valid activity window are required")

var ErrInvalidWindow = errors.New("activity start must be in the future and before its end")

type Service struct {
	repo    repository
	logger  *slog.Logger
	adminID uint64
	seckill *seckill.Service
}

func New(db *gorm.DB, logger *slog.Logger, adminID uint64, activities *seckill.Service) *Service {
	return &Service{repo: repository{db: db}, logger: logger, adminID: adminID, seckill: activities}
}

type ShopLookup func(context.Context, uint64) (bool, error)

func (s *Service) create(ctx context.Context, item Voucher, activity *seckill.Activity, key string, findShop ShopLookup) (uint64, error) {
	var fingerprint [32]byte
	if key != "" {
		var subShards uint8
		if activity != nil {
			subShards = activity.RedisSubShards
		}
		// Omitting the optional layout preserves fingerprints from earlier versions.
		payload, err := json.Marshal(struct {
			Voucher        Voucher
			Activity       *seckill.Activity
			RedisSubShards uint8 `json:",omitempty"`
		}{item, activity, subShards})
		if err != nil {
			return 0, err
		}
		fingerprint = sha256.Sum256(payload)
	}
	if findShop != nil {
		if key != "" {
			var previous savedRequest
			err := s.repo.db.WithContext(ctx).Table(requestsTable).Take(&previous, "request_key = ?", key).Error
			switch {
			case errors.Is(err, gorm.ErrRecordNotFound):
			case err != nil:
				return 0, err
			case !bytes.Equal(previous.RequestHash, fingerprint[:]):
				return 0, ErrKeyConflict
			case previous.VoucherID != nil:
				return *previous.VoucherID, nil
			}
		}
		if err := validateNewActivity(activity, s.seckill.ValidateRedisSubShards); err != nil {
			return 0, err
		}
		exists, err := findShop(ctx, item.ShopID)
		if err != nil {
			return 0, err
		}
		if !exists {
			return 0, ErrUnknownShop
		}
	}
	return s.repo.create(ctx, item, activity, key, fingerprint, s.seckill.ConfigureActivity, s.seckill.ValidateRedisSubShards, findShop == nil)
}

// Create persists a voucher and attempts to finish its durable stock initialization task.
func (s *Service) Create(ctx context.Context, request WriteRequest, flash bool, key string, findShop ShopLookup) (uint64, error) {
	kind := normalVoucher
	var activity *seckill.Activity
	if flash {
		kind = seckillVoucher
		config, err := activityFor(request.Stock, request.BeginTime, request.EndTime)
		if err != nil {
			return 0, err
		}
		config.RedisSubShards = request.RedisSubShards
		activity = &config
	}
	item := Voucher{ShopID: request.ShopID, Title: strings.TrimSpace(request.Title), SubTitle: request.SubTitle,
		Rules: request.Rules, PayValue: request.PayValue, ActualValue: request.ActualValue, Type: kind, Status: activeStatus}
	id, err := s.create(ctx, item, activity, key, findShop)
	if err == nil && flash {
		if key == "" {
			err = s.Initialize(ctx, id)
		} else {
			err = s.initializeIfPending(ctx, id)
		}
	}
	return id, err
}

func (s *Service) initializeIfPending(ctx context.Context, id uint64) error {
	var current string
	err := s.repo.db.WithContext(ctx).Table(stockTasksTable).Select("status").Where("voucher_id = ?", id).Scan(&current).Error
	if err != nil || current == stockReady {
		return err
	}
	return s.Initialize(ctx, id)
}

func (s *Service) ListByShop(ctx context.Context, id uint64) ([]Listing, error) {
	return s.repo.listByShop(ctx, id)
}

func (s *Service) Initialize(ctx context.Context, id uint64) error {
	if err := s.initializeStock(ctx, id); err != nil {
		return err
	}
	if err := s.repo.db.WithContext(ctx).Exec(`UPDATE voucher_stock_init_tasks
		SET status = ?, due_at = NULL, lease_token = NULL WHERE voucher_id = ? AND status <> ?`,
		stockReady, id, stockReady).Error; err != nil {
		s.logger.Warn("acknowledge voucher stock initialization", "voucher_id", id, "error", err)
		return err
	}
	return nil
}

func (s *Service) initializeStock(ctx context.Context, id uint64) error {
	activity, err := s.repo.findActivity(ctx, id)
	if err != nil {
		return err
	}
	return s.seckill.InitializeStock(ctx, activity)
}

func validateNewActivity(activity *seckill.Activity, validate func(seckill.Activity) error) error {
	if activity == nil {
		return nil
	}
	if !activity.StartsAt.After(time.Now()) {
		return ErrInvalidWindow
	}
	return validate(*activity)
}

func activityFor(stock uint32, begin, end time.Time) (seckill.Activity, error) {
	begin = begin.UTC().Truncate(time.Millisecond)
	end = end.UTC().Truncate(time.Millisecond)
	if stock == 0 || !end.After(begin) || begin.Year() < 1000 || end.Year() > 9999 {
		return seckill.Activity{}, ErrInvalidActivity
	}
	return seckill.Activity{TotalStock: stock, RemainingStock: stock, StartsAt: begin, EndsAt: end}, nil
}

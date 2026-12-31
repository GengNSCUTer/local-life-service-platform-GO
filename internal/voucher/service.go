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

var ErrInvalidRedemption = errors.New("redemption requires an enabled single-shop paid flash sale and a valid use window")

// RedemptionWindow is the use interval [From, Until), independent of the sale.
type RedemptionWindow struct {
	From  time.Time `json:"from"`
	Until time.Time `json:"until"`
}

type Service struct {
	repo              repository
	logger            *slog.Logger
	adminID           uint64
	seckill           *seckill.Service
	redemptionEnabled bool
}

func New(db *gorm.DB, logger *slog.Logger, adminID uint64, activities *seckill.Service) *Service {
	return &Service{repo: repository{db: db}, logger: logger, adminID: adminID, seckill: activities}
}

type ShopLookup func(context.Context, uint64) (bool, error)

// EnableRedemption is called once at startup in split Trade after simulated
// payment has been enabled. Shared deployments leave it off.
func (s *Service) EnableRedemption() {
	s.redemptionEnabled = true
}

type creation struct {
	item       Voucher
	activity   *seckill.Activity
	redemption *RedemptionWindow
}

func (c creation) fingerprint() ([32]byte, error) {
	var subShards uint8
	if c.activity != nil {
		subShards = c.activity.RedisSubShards
	}
	// Keep field order and omit absent extensions for pre-upgrade retries.
	payload, err := json.Marshal(struct {
		Voucher        Voucher
		Activity       *seckill.Activity
		RedisSubShards uint8             `json:",omitempty"`
		Redemption     *RedemptionWindow `json:",omitempty"`
	}{c.item, c.activity, subShards, c.redemption})
	if err != nil {
		return [32]byte{}, err
	}
	return sha256.Sum256(payload), nil
}

func (s *Service) create(ctx context.Context, draft creation, key string, findShop ShopLookup) (uint64, error) {
	var fingerprint [32]byte
	if key != "" {
		var err error
		fingerprint, err = draft.fingerprint()
		if err != nil {
			return 0, err
		}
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
		if err := validateNewActivity(draft.activity, s.seckill.ValidateRedisSubShards); err != nil {
			return 0, err
		}
		exists, err := findShop(ctx, draft.item.ShopID)
		if err != nil {
			return 0, err
		}
		if !exists {
			return 0, ErrUnknownShop
		}
	}
	return s.repo.create(ctx, draft, key, fingerprint, s.seckill.ConfigureActivity, s.seckill.ValidateRedisSubShards, findShop == nil)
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
	draft := creation{item: item, activity: activity}
	if request.Redemption != nil {
		if !s.redemptionEnabled || findShop == nil || !flash || item.ShopID == 0 || item.PayValue == 0 {
			return 0, ErrInvalidRedemption
		}
		window, err := request.Redemption.normalized(activity.EndsAt)
		if err != nil {
			return 0, err
		}
		draft.redemption = &window
	}
	id, err := s.create(ctx, draft, key, findShop)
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

// Normalize before hashing so the fingerprint matches the stored millisecond values.
func (w RedemptionWindow) normalized(saleEnd time.Time) (RedemptionWindow, error) {
	w.From = w.From.UTC().Truncate(time.Millisecond)
	w.Until = w.Until.UTC().Truncate(time.Millisecond)
	if w.From.Year() < 1000 || w.Until.Year() > 9999 || !w.From.Before(w.Until) || saleEnd.After(w.Until) {
		return RedemptionWindow{}, ErrInvalidRedemption
	}
	return w, nil
}

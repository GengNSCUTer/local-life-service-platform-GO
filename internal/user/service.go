package user

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"regexp"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"

	"github.com/redis/go-redis/v9"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

const (
	codeTTL      = 2 * time.Minute
	CodeCooldown = 30 * time.Second
	codeAttempts = 5
)

var (
	phonePattern            = regexp.MustCompile(`^1[3-9][0-9]{9}$`)
	codePattern             = regexp.MustCompile(`^[0-9]{6}$`)
	ErrInvalidPhone         = errors.New("invalid phone number")
	ErrInvalidLogin         = errors.New("phone and six-digit code are required")
	ErrCodeDeliveryDisabled = errors.New("verification code delivery is disabled")
	ErrCodeCooldown         = errors.New("wait before requesting another verification code")
	ErrInvalidCode          = errors.New("invalid or expired verification code")
)

type Service struct {
	profileMutations bool
	accounts         repository
	cache            *redis.Client
	logger           *slog.Logger
	devLogCodes      bool
}

func New(db *gorm.DB, cache *redis.Client, logger *slog.Logger, devLogCodes bool) *Service {
	// The application logs operation failures without recording SQL containing phone numbers.
	db = db.Session(&gorm.Session{Logger: gormlogger.Default.LogMode(gormlogger.Silent)})
	return &Service{accounts: repository{db: db}, cache: cache, logger: logger, devLogCodes: devLogCodes}
}

func (s *Service) EnableProfileOutbox() { s.accounts.profileOutbox = true }

func validPhone(phone string) bool { return phonePattern.MatchString(phone) }

func validLogin(phone, code string) bool { return validPhone(phone) && codePattern.MatchString(code) }

func (s *Service) SendCode(ctx context.Context, phone string) error {
	if !validPhone(phone) {
		return ErrInvalidPhone
	}
	if !s.devLogCodes {
		return ErrCodeDeliveryDisabled
	}
	number, err := rand.Int(rand.Reader, big.NewInt(1_000_000))
	if err != nil {
		return fmt.Errorf("generate code: %w", err)
	}
	code := fmt.Sprintf("%06d", number.Int64())
	key := codeKey(phone)
	issued, err := issueCode.Run(ctx, s.cache, []string{key, key + ":cooldown"},
		code, codeTTL.Milliseconds(), CodeCooldown.Milliseconds()).Int()
	if err != nil {
		return fmt.Errorf("store code: %w", err)
	}
	if issued == 0 {
		return ErrCodeCooldown
	}
	s.logger.Info("development login code", "phone_suffix", phone[len(phone)-4:], "code", code)
	return nil
}

func (s *Service) Login(ctx context.Context, phone, code string) (string, error) {
	if !validLogin(phone, code) {
		return "", ErrInvalidLogin
	}
	matched, err := consumeCode.Run(ctx, s.cache, []string{codeKey(phone)}, code, codeAttempts).Int()
	if err != nil {
		return "", fmt.Errorf("verify code: %w", err)
	}
	if matched == 0 {
		return "", ErrInvalidCode
	}
	profile, err := s.accounts.findOrCreate(ctx, phone)
	if err != nil {
		return "", fmt.Errorf("find or create user: %w", err)
	}
	token := rand.Text()
	if err := auth.Save(ctx, s.cache, token, profile); err != nil {
		return "", fmt.Errorf("save session: %w", err)
	}
	return token, nil
}

func (s *Service) Profile(ctx context.Context, id uint64) (auth.Profile, error) {
	if !s.accounts.profileOutbox {
		return s.accounts.lookup(ctx, "id = ?", id)
	}
	current, err := s.ProfileSnapshot(ctx, id)
	if err == nil && current.Deleted {
		return auth.Profile{}, gorm.ErrRecordNotFound
	}
	return current.Profile, err
}

func (s *Service) Logout(ctx context.Context, token string) error {
	return auth.Delete(ctx, s.cache, token)
}

func (s *Service) Exists(ctx context.Context, id uint64) (bool, error) {
	var found uint64
	err := s.accounts.db.WithContext(ctx).Table(userTable).Select("id").Where("id = ?", id).Scan(&found).Error
	return found != 0, err
}

func (s *Service) BatchPublicProfiles(ctx context.Context, ids []uint64) ([]auth.Profile, error) {
	profiles := make([]auth.Profile, 0, len(ids))
	if len(ids) == 0 {
		return profiles, nil
	}
	query := s.accounts.db.WithContext(ctx).Table(userTable).Select("id, COALESCE(nick_name, '') AS nick_name, COALESCE(icon, '') AS icon").Where("id IN ?", ids)
	if s.accounts.profileOutbox {
		query = query.Where("profile_deleted=FALSE")
	}
	err := query.Find(&profiles).Error
	return profiles, err
}

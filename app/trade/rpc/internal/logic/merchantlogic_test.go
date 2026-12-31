package logic

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/seckill"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestMerchantDailyReportError(t *testing.T) {
	for cause, want := range map[error]codes.Code{
		seckill.ErrDailyReportLimit:    codes.OutOfRange,
		seckill.ErrRedemptionInvalid:   codes.InvalidArgument,
		seckill.ErrRedemptionForbidden: codes.PermissionDenied,
		errors.New("backend failure"):  codes.Unavailable,
	} {
		err := dailyReportError(fmt.Errorf("private details: %w", cause))
		if status.Code(err) != want || strings.Contains(err.Error(), "private") {
			t.Errorf("got %v for %v, want %v without backend details", err, cause, want)
		}
	}
}

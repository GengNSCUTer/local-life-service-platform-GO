package user

import (
	"context"
	"fmt"
	"math/bits"
	"net/http"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/platform/httpx"
	"github.com/gin-gonic/gin"
)

var signZone = time.FixedZone("Asia/Shanghai", 8*60*60)

func signKey(id uint64, day time.Time) string {
	return fmt.Sprintf("sign:%d:%s", id, day.Format("200601"))
}

func (s *Service) Sign(ctx context.Context, id uint64) error {
	day := time.Now().In(signZone)
	return s.cache.SetBit(ctx, signKey(id, day), int64(day.Day()-1), 1).Err()
}

func (s *Service) SignCount(ctx context.Context, id uint64) (int, error) {
	day := time.Now().In(signZone)
	values, err := s.cache.BitFieldRO(ctx, signKey(id, day), fmt.Sprintf("u%d", day.Day()), 0).Result()
	if err != nil {
		return 0, err
	}
	return min(day.Day(), bits.TrailingZeros64(^uint64(values[0]))), nil
}

func (s *Service) sign(c *gin.Context) {
	ctx, cancel := context.WithTimeout(c.Request.Context(), 3*time.Second)
	defer cancel()
	id, _ := CurrentID(ctx)
	if err := s.Sign(ctx, id); err != nil {
		s.unavailable(c, "sign in", err)
		return
	}
	httpx.Respond(c, http.StatusOK, "", nil)
}

func (s *Service) signCount(c *gin.Context) {
	ctx, cancel := context.WithTimeout(c.Request.Context(), 3*time.Second)
	defer cancel()
	id, _ := CurrentID(ctx)
	count, err := s.SignCount(ctx, id)
	if err != nil {
		s.unavailable(c, "count consecutive sign-ins", err)
		return
	}
	httpx.Respond(c, http.StatusOK, "", count)
}

package shop

import (
	"context"
	"crypto/rand"
	"net/http"
	"regexp"
	"strconv"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/platform/httpx"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/user"
	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
)

const VisitorCookie = "hmdp_visitor"

var (
	uvZone         = time.FixedZone("UTC+08", 8*60*60)
	visitorPattern = regexp.MustCompile(`^[A-Z2-7]{26}$`)
	addVisitor     = redis.NewScript(`
for _, key in ipairs(KEYS) do
    redis.call('PFADD', key, ARGV[1])
    redis.call('EXPIREAT', key, ARGV[2])
end
return 1`)
)

func (s *Service) recordVisit(c *gin.Context, shopID uint64) {
	if !user.VisitorIdentityAvailable(c.Request.Context()) {
		return
	}
	visitor, _ := c.Cookie(VisitorCookie)
	identity := ""
	if id, ok := user.CurrentID(c.Request.Context()); ok {
		identity = "u:" + strconv.FormatUint(id, 10)
	} else {
		if !ValidVisitor(visitor) {
			visitor = rand.Text()
			http.SetCookie(c.Writer, &http.Cookie{Name: VisitorCookie, Value: visitor, Path: "/shop", MaxAge: 30 * 86400, HttpOnly: true, Secure: c.Request.TLS != nil, SameSite: http.SameSiteLaxMode})
		}
		identity = "a:" + visitor
	}
	s.RecordVisit(c.Request.Context(), shopID, identity)
}

func uvKey(day time.Time) string { return "analytics:shop:uv:" + day.Format(time.DateOnly) }

func shopUVKey(shopID uint64, day time.Time) string {
	return uvKey(day) + ":" + strconv.FormatUint(shopID, 10)
}

func (s *Service) dailyUV(c *gin.Context) {
	day, err := ParseUVDate(c.Query("date"))
	if err != nil {
		httpx.Respond(c, http.StatusBadRequest, "date must use YYYY-MM-DD", nil)
		return
	}
	var shopID uint64
	result := gin.H{"date": day.Format(time.DateOnly), "approximate": true}
	if rawID, exists := c.GetQuery("shopId"); exists {
		id, err := strconv.ParseUint(rawID, 10, 64)
		if err != nil || id == 0 {
			httpx.Respond(c, http.StatusBadRequest, "invalid shop ID", nil)
			return
		}
		shopID = id
		result["shopId"] = id
	}
	count, err := s.DailyUV(c.Request.Context(), day, shopID)
	if err != nil {
		httpx.Respond(c, http.StatusServiceUnavailable, "UV temporarily unavailable", nil)
		return
	}
	result["uv"] = count
	httpx.Respond(c, http.StatusOK, "", result)
}

func ValidVisitor(value string) bool { return visitorPattern.MatchString(value) }

func ParseUVDate(value string) (time.Time, error) {
	return time.ParseInLocation(time.DateOnly, value, uvZone)
}

func (s *Service) RecordVisit(ctx context.Context, shopID uint64, identity string) {
	ctx, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
	defer cancel()
	now := time.Now().In(uvZone)
	day := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, uvZone)
	_ = addVisitor.Run(ctx, s.cache, []string{uvKey(day), shopUVKey(shopID, day)}, identity, day.AddDate(0, 0, 30).Unix()).Err()
}

func (s *Service) DailyUV(ctx context.Context, day time.Time, shopID uint64) (int64, error) {
	key := uvKey(day)
	if shopID != 0 {
		key = shopUVKey(shopID, day)
	}
	ctx, cancel := context.WithTimeout(ctx, cacheTimeout)
	defer cancel()
	return s.cache.PFCount(ctx, key).Result()
}

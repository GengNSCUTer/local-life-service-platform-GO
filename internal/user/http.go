package user

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/platform/httpx"
	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

type loginRequest struct {
	Phone string `json:"phone"`
	Code  string `json:"code"`
}

type identityKey struct{}
type visitorUnavailableKey struct{}

// CurrentID reads the authenticated identity attached by RequireLogin.
func CurrentID(ctx context.Context) (uint64, bool) {
	current, ok := ctx.Value(identityKey{}).(auth.Session)
	return current.ID, ok
}

func VisitorIdentityAvailable(ctx context.Context) bool {
	return ctx.Value(visitorUnavailableKey{}) == nil
}

func (s *Service) Register(router *gin.Engine, codeLimit gin.HandlerFunc) {
	users := router.Group("/user")
	users.POST("/code", codeLimit, s.requestCode)
	users.POST("/login", s.createSession)

	protected := users.Group("", s.RequireLogin())
	protected.GET("/me", s.me)
	protected.GET("/:id", s.getProfile)
	protected.POST("/logout", s.logout)
	protected.POST("/sign", s.sign)
	protected.GET("/sign/count", s.signCount)
}

func (s *Service) requestCode(c *gin.Context) {
	phone := c.Query("phone")
	if !validPhone(phone) {
		httpx.Respond(c, http.StatusBadRequest, "invalid phone number", nil)
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), 3*time.Second)
	defer cancel()
	err := s.SendCode(ctx, phone)
	switch {
	case err == nil:
		httpx.Respond(c, http.StatusOK, "", nil)
	case errors.Is(err, ErrCodeCooldown):
		c.Header("Retry-After", strconv.FormatInt(int64(CodeCooldown/time.Second), 10))
		httpx.Respond(c, http.StatusTooManyRequests, err.Error(), nil)
	case errors.Is(err, ErrCodeDeliveryDisabled):
		httpx.Respond(c, http.StatusServiceUnavailable, err.Error(), nil)
	default:
		s.unavailable(c, "issue verification code", err)
	}
}

func (s *Service) createSession(c *gin.Context) {
	var request loginRequest
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 4096)
	if err := c.ShouldBindJSON(&request); err != nil ||
		!validLogin(request.Phone, request.Code) {
		httpx.Respond(c, http.StatusBadRequest, "phone and six-digit code are required", nil)
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), 3*time.Second)
	defer cancel()
	token, err := s.Login(ctx, request.Phone, request.Code)
	switch {
	case err == nil:
		c.Header("Cache-Control", "no-store")
		httpx.Respond(c, http.StatusOK, "", token)
	case errors.Is(err, ErrInvalidCode):
		httpx.Respond(c, http.StatusUnauthorized, err.Error(), nil)
	default:
		s.unavailable(c, "create session", err)
	}
}

func (s *Service) RequireLogin() gin.HandlerFunc {
	return s.authenticate(true)
}

func (s *Service) OptionalLogin() gin.HandlerFunc {
	return s.authenticate(false)
}

// VisitorLogin attaches an identity when possible and keeps the public page accessible.
func (s *Service) VisitorLogin(c *gin.Context) {
	id, err := auth.Visitor(c.Request.Context(), s.cache, c.GetHeader("Authorization"))
	if err != nil {
		c.Request = c.Request.WithContext(context.WithValue(c.Request.Context(), visitorUnavailableKey{}, true))
	} else if id != 0 {
		c.Request = c.Request.WithContext(context.WithValue(c.Request.Context(), identityKey{}, auth.Session{Profile: auth.Profile{ID: id}}))
	}
	c.Next()
}

func (s *Service) authenticate(required bool) gin.HandlerFunc {
	return func(c *gin.Context) {
		if !required && c.GetHeader("Authorization") == "" {
			c.Next()
			return
		}
		current, err := auth.Resolve(c.Request.Context(), s.cache, c.GetHeader("Authorization"))
		if errors.Is(err, auth.ErrInvalidSession) {
			rejectSession(c)
			return
		}
		if err != nil {
			c.Abort()
			s.unavailable(c, "read session", err)
			return
		}
		c.Request = c.Request.WithContext(context.WithValue(c.Request.Context(), identityKey{}, current))
		c.Next()
	}
}

func rejectSession(c *gin.Context) {
	c.Abort()
	httpx.Respond(c, http.StatusUnauthorized, "valid session required", nil)
}

func (s *Service) me(c *gin.Context) {
	current := c.Request.Context().Value(identityKey{}).(auth.Session)
	c.Header("Cache-Control", "no-store")
	httpx.Respond(c, http.StatusOK, "", current.Profile)
}

func (s *Service) getProfile(c *gin.Context) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || id == 0 {
		httpx.Respond(c, http.StatusBadRequest, "invalid user ID", nil)
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), 3*time.Second)
	defer cancel()
	result, err := s.Profile(ctx, id)
	switch {
	case err == nil:
		httpx.Respond(c, http.StatusOK, "", result)
	case errors.Is(err, gorm.ErrRecordNotFound):
		httpx.Respond(c, http.StatusOK, "", nil)
	default:
		s.unavailable(c, "look up profile", err)
	}
}

func (s *Service) logout(c *gin.Context) {
	current := c.Request.Context().Value(identityKey{}).(auth.Session)
	ctx, cancel := context.WithTimeout(c.Request.Context(), 3*time.Second)
	defer cancel()
	if err := s.Logout(ctx, current.Token); err != nil {
		s.unavailable(c, "delete session", err)
		return
	}
	httpx.Respond(c, http.StatusOK, "", nil)
}

func (s *Service) unavailable(c *gin.Context, operation string, err error) {
	s.logger.Warn("user request failed", "operation", operation, "error", err)
	httpx.Respond(c, http.StatusServiceUnavailable, "user service temporarily unavailable", nil)
}

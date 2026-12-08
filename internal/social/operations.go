package social

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin/binding"
	"gorm.io/gorm"
)

type RequestError struct {
	Status  int
	Message string
}

func (e RequestError) Error() string { return e.Message }

// Classify returns the public response without exposing storage errors.
func Classify(err error, comments bool) (RequestError, int) {
	var issue RequestError
	switch {
	case errors.As(err, &issue):
		return issue, 0
	case errors.Is(err, errCommentContent), errors.Is(err, errCommentKey), errors.Is(err, errCommonFollowsPageRequired), errors.Is(err, errInvalidFollow):
		return RequestError{http.StatusBadRequest, err.Error()}, 0
	case errors.Is(err, errCommentRequestConflict):
		return RequestError{http.StatusConflict, err.Error()}, 0
	case errors.Is(err, errCommentOwner):
		return RequestError{http.StatusForbidden, err.Error()}, 0
	case errors.Is(err, errNotificationRebuildBusy):
		return RequestError{http.StatusServiceUnavailable, err.Error()}, 1
	case errors.Is(err, gorm.ErrRecordNotFound), errors.Is(err, errInvalidShop):
		if comments {
			return RequestError{http.StatusNotFound, "blog or comment not found"}, 0
		}
		return RequestError{http.StatusNotFound, "blog or shop not found"}, 0
	default:
		return RequestError{http.StatusServiceUnavailable, "social service temporarily unavailable"}, 0
	}
}

func (s *Service) AcquireWrite() (release func(), accepted bool) {
	if s.writeSlots == nil {
		return func() {}, true
	}
	select {
	case s.writeSlots <- struct{}{}:
		return func() { <-s.writeSlots }, true
	default:
		if s.metrics != nil {
			s.metrics.writeRejected.Inc()
		}
		return nil, false
	}
}

func (s *Service) Publish(ctx context.Context, author uint64, input BlogInput) (uint64, error) {
	if err := binding.Validator.ValidateStruct(input); err != nil || strings.TrimSpace(input.Title) == "" || strings.TrimSpace(input.Content) == "" {
		return 0, RequestError{http.StatusBadRequest, "shopId, title and content are required"}
	}
	input.Title = strings.TrimSpace(input.Title)
	return s.publish(ctx, author, input)
}

func (s *Service) Detail(ctx context.Context, viewer, id uint64) (blogView, error) {
	return s.loadDetail(ctx, id, viewer)
}

func (s *Service) Like(ctx context.Context, viewer, id uint64, desired bool) error {
	return s.changeLike(ctx, id, viewer, desired)
}

func (s *Service) Follow(ctx context.Context, viewer, id uint64, desired bool) error {
	return s.changeFollow(ctx, viewer, id, desired)
}

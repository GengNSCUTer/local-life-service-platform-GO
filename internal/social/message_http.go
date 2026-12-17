package social

import (
	"net/http"
	"net/url"
	"unicode/utf8"

	"github.com/gin-gonic/gin"
)

// MessageCursor keeps both HTTP transports from treating a malformed query as the first page.
func MessageCursor(rawQuery string) (string, error) {
	q, err := url.ParseQuery(rawQuery)
	cursor := q.Get("cursor")
	if err != nil || len(q["cursor"]) > 1 || !utf8.ValidString(cursor) {
		return "", RequestError{http.StatusBadRequest, "invalid message cursor"}
	}
	return cursor, nil
}

func (s *Service) messages(c *gin.Context) {
	cursor, err := MessageCursor(c.Request.URL.RawQuery)
	if err != nil {
		s.respond(c, nil, err)
		return
	}
	ctx, cancel, viewer := requestContext(c)
	defer cancel()
	page, err := s.Messages(ctx, viewer, cursor)
	s.respond(c, page, err)
}

func (s *Service) unreadMessages(c *gin.Context) {
	ctx, cancel, viewer := requestContext(c)
	defer cancel()
	count, err := s.UnreadMessages(ctx, viewer)
	s.respond(c, count, err)
}

func (s *Service) markMessageRead(c *gin.Context) {
	id, ok := positiveID(c, c.Param("id"))
	if !ok {
		return
	}
	ctx, cancel, viewer := requestContext(c)
	defer cancel()
	s.respond(c, true, s.MarkMessageRead(ctx, viewer, id))
}

func (s *Service) setSpecialFollow(c *gin.Context) {
	id, ok := positiveID(c, c.Param("id"))
	if !ok {
		return
	}
	enabled := c.Param("enabled")
	if enabled != "true" && enabled != "false" {
		s.respond(c, nil, RequestError{http.StatusBadRequest, "enabled must be true or false"})
		return
	}
	ctx, cancel, viewer := requestContext(c)
	defer cancel()
	s.respond(c, true, s.SetSpecialFollow(ctx, viewer, id, enabled == "true"))
}

func (s *Service) feedUpdates(c *gin.Context) {
	ctx, cancel, viewer := requestContext(c)
	defer cancel()
	updates, err := s.FeedUpdates(ctx, viewer)
	s.respond(c, updates, err)
}

func (s *Service) markFeedSeen(c *gin.Context) {
	id, ok := positiveID(c, c.Param("id"))
	if !ok {
		return
	}
	ctx, cancel, viewer := requestContext(c)
	defer cancel()
	s.respond(c, true, s.MarkFeedSeen(ctx, viewer, id))
}

func (s *Service) notifications(c *gin.Context) {
	ctx, cancel, viewer := requestContext(c)
	defer cancel()
	items, err := s.Notifications(ctx, viewer)
	s.respond(c, items, err)
}

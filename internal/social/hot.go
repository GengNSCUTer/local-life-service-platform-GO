package social

import (
	"context"
	"net/http"
	"strconv"
	"strings"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/platform/httpx"
	"github.com/gin-gonic/gin"
)

type hotPage struct {
	List       []blogView `json:"list"`
	NextCursor string     `json:"nextCursor,omitempty"`
}

func (s *Service) hot(c *gin.Context) {
	current, hasCurrent := c.GetQuery("current")
	cursor, hasCursor := c.GetQuery("cursor")
	options := HotOptions{Snapshot: c.Query("snapshot") == "true"}
	if hasCurrent {
		options.Current = &current
	}
	if hasCursor {
		options.Cursor = &cursor
	}
	ctx, cancel, viewer := requestContext(c)
	defer cancel()
	data, err := s.Hot(ctx, viewer, options)
	if issue, ok := err.(RequestError); ok {
		httpx.Respond(c, issue.Status, issue.Error(), nil)
		return
	}
	s.respond(c, data, err)
}

type HotOptions struct {
	Current, Cursor *string
	Snapshot        bool
}

func (s *Service) Hot(ctx context.Context, viewer uint64, options HotOptions) (any, error) {
	if options.Snapshot {
		if options.Current != nil {
			return nil, RequestError{http.StatusBadRequest, "use snapshot cursor or current"}
		}
		value := "0"
		if options.Cursor != nil {
			value = *options.Cursor
		}
		return s.snapshotHot(ctx, viewer, value)
	}
	cursorMode := options.Cursor != nil
	// Scan just the ordered covering index and fetch full records for the selected page.
	page := s.db.WithContext(ctx).Table("tb_blog FORCE INDEX (idx_blog_hot)").
		Select("id, liked").Order("liked DESC, id DESC")
	if cursorMode {
		if options.Current != nil {
			return nil, RequestError{http.StatusBadRequest, "use cursor or current"}
		}
		cursor := *options.Cursor
		if cursor != "0" {
			score, row, found := strings.Cut(cursor, ":")
			liked, scoreErr := strconv.ParseUint(score, 10, 32)
			id, idErr := strconv.ParseUint(row, 10, 64)
			if !found || (scoreErr != nil && score != "null") || idErr != nil || id == 0 {
				return nil, RequestError{http.StatusBadRequest, "invalid hot blog cursor"}
			}
			// The Java schema allowed NULL likes and ordered them after zero.
			if score == "null" {
				page = page.Where("liked IS NULL AND id < ?", id)
			} else {
				page = page.Where("liked < ? OR (liked = ? AND id < ?) OR liked IS NULL", liked, liked, id)
			}
		}
		page = page.Limit(pageSize + 1)
	} else {
		current := 1
		if options.Current != nil {
			var valid bool
			current, valid = validPage(*options.Current)
			if !valid {
				return nil, RequestError{http.StatusBadRequest, "page must be between 1 and 10000"}
			}
		}
		page = page.Offset((current - 1) * pageSize).Limit(pageSize)
	}
	items := make([]blogView, 0)
	err := s.blogs(ctx, viewer).Select(s.blogColumns()+", ranked.liked AS rank_liked").
		Joins("JOIN (?) ranked ON ranked.id = b.id", page).
		Order("ranked.liked DESC, ranked.id DESC").Find(&items).Error
	if err != nil {
		return nil, err
	}
	if !cursorMode {
		return items, s.hydrate(ctx, items)
	}
	result := hotPage{List: items}
	if len(items) > pageSize {
		result.List = items[:pageSize]
		last := result.List[pageSize-1]
		score := "null"
		if last.RankLiked != nil {
			score = strconv.FormatUint(uint64(*last.RankLiked), 10)
		}
		result.NextCursor = score + ":" + strconv.FormatUint(last.ID, 10)
	}
	return result, s.hydrate(ctx, result.List)
}

package social

import (
	"context"
	"crypto/sha256"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/platform/httpx"
	"github.com/gin-gonic/gin"
	"github.com/go-sql-driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type comment struct {
	ID               uint64     `json:"id"`
	BlogID           uint64     `json:"blogId"`
	AuthorID         uint64     `json:"authorId"`
	ParentID         *uint64    `json:"parentId,omitempty"`
	ReplyToCommentID *uint64    `json:"replyToCommentId,omitempty"`
	RequestKey       []byte     `json:"-"`
	RequestDigest    []byte     `json:"-"`
	Content          string     `json:"content"`
	CreatedAt        time.Time  `json:"createdAt" gorm:"->"`
	DeletedAt        *time.Time `json:"deletedAt,omitempty"`
}

const commentTable = "social_blog_comments"

var errCommentContent = errors.New("comment must contain 1 to 1000 characters")
var errCommentKey = errors.New("invalid idempotency key")
var errCommentOwner = errors.New("comment author required")
var errCommentRequestConflict = errors.New("idempotency key was already used for a different comment")

func (s *Service) createComment(c *gin.Context) {
	blogID, ok := positiveID(c, c.Param("id"))
	if !ok {
		return
	}
	var body struct {
		ParentID *uint64 `json:"parentId"`
		Content  string  `json:"content"`
	}
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 16<<10)
	if err := c.ShouldBindJSON(&body); err != nil {
		httpx.Respond(c, http.StatusBadRequest, "invalid comment", nil)
		return
	}
	ctx, cancel, viewer := requestContext(c)
	defer cancel()
	id, err := s.CreateComment(ctx, viewer, blogID, body.ParentID, body.Content, c.GetHeader("Idempotency-Key"))
	if err != nil {
		s.commentError(c, err)
		return
	}
	httpx.Respond(c, http.StatusCreated, "", gin.H{"id": id})
}

func (s *Service) CreateComment(ctx context.Context, viewer, blogID uint64, parent *uint64, content, key string) (uint64, error) {
	content = strings.TrimSpace(content)
	if content == "" || utf8.RuneCountInString(content) > 1000 {
		return 0, errCommentContent
	}
	if len(key) > 128 {
		return 0, errCommentKey
	}
	item := comment{BlogID: blogID, AuthorID: viewer, Content: content}
	if key != "" {
		keyDigest := sha256.Sum256([]byte(key))
		var target string
		if parent != nil {
			target = strconv.FormatUint(*parent, 10)
		}
		bodyDigest := sha256.Sum256([]byte(target + "\x00" + item.Content))
		item.RequestKey, item.RequestDigest = keyDigest[:], bodyDigest[:]
	}
	mentions, err := mentionIDs(content)
	if err != nil {
		return 0, err
	}
	// A committed retry remains valid even if a mentioned account disappeared.
	if len(mentions) > 0 && len(item.RequestKey) > 0 {
		if err := item.findRetry(s.db.WithContext(ctx)); !errors.Is(err, gorm.ErrRecordNotFound) {
			return item.ID, err
		}
	}
	if err := s.validateMentions(ctx, mentions); err != nil {
		return 0, err
	}
	err = s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// Top-level inserts acquire a shared blog lock through their foreign key.
		// Replies take that lock first to maintain the blog-before-parent order.
		if !s.bucketCounters || parent != nil {
			if err := s.lockBlog(tx, blogID); err != nil {
				return err
			}
		}
		if len(item.RequestKey) != 0 {
			if err := item.findRetry(tx); !errors.Is(err, gorm.ErrRecordNotFound) {
				return err
			}
		}
		var parentRow comment
		if parent != nil {
			if err := tx.Table(commentTable).Clauses(clause.Locking{Strength: "SHARE"}).Select("id, parent_id, author_id").Take(&parentRow, "id = ? AND blog_id = ? AND deleted_at IS NULL", *parent, blogID).Error; err != nil {
				// A concurrent create may have committed before the parent was deleted.
				if errors.Is(err, gorm.ErrRecordNotFound) && len(item.RequestKey) != 0 {
					return item.findRetry(tx.Clauses(clause.Locking{Strength: "SHARE"}))
				}
				return err
			}
			item.ParentID = &parentRow.ID
			if parentRow.ParentID != nil {
				item.ParentID = parentRow.ParentID
			}
			item.ReplyToCommentID = parent
		}
		if err := tx.Table(commentTable).Create(&item).Error; err != nil {
			var mysqlErr *mysql.MySQLError
			if errors.As(err, &mysqlErr) {
				switch mysqlErr.Number {
				case 1216, 1452:
					return gorm.ErrRecordNotFound
				case 1062:
					if len(item.RequestKey) != 0 {
						return item.findRetry(tx.Clauses(clause.Locking{Strength: "SHARE"}))
					}
				}
			}
			return err
		}
		if parent != nil {
			if err := queueMessage(tx, viewer, parentRow.AuthorID, item.ID, "reply"); err != nil {
				return err
			}
		} else if err := queueBlogMessage(tx, viewer, blogID, item.ID, "comment"); err != nil {
			return err
		}
		if err := queueMentions(tx, viewer, item.ID, "mention_comment", mentions); err != nil {
			return err
		}
		return s.changeCounters(tx, blogID, viewer, 0, 1)
	})
	return item.ID, err
}

func (item *comment) findRetry(tx *gorm.DB) error {
	var existing comment
	if err := tx.Table(commentTable).Select("id, request_digest").Take(&existing,
		"blog_id = ? AND author_id = ? AND request_key = ?", item.BlogID, item.AuthorID, item.RequestKey).Error; err != nil {
		return err
	}
	if string(existing.RequestDigest) != string(item.RequestDigest) {
		return errCommentRequestConflict
	}
	item.ID = existing.ID
	return nil
}

func (s *Service) listComments(c *gin.Context) {
	blogID, ok := positiveID(c, c.Param("id"))
	if !ok {
		return
	}
	after, err := strconv.ParseUint(c.DefaultQuery("afterId", "0"), 10, 64)
	if err != nil {
		httpx.Respond(c, http.StatusBadRequest, "invalid afterId", nil)
		return
	}
	ctx, cancel, _ := requestContext(c)
	defer cancel()
	var parent uint64
	if raw := c.Query("parentId"); raw != "" {
		var valid bool
		parent, valid = positiveID(c, raw)
		if !valid {
			return
		}
	}
	result, err := s.Comments(ctx, blogID, after, parent)
	if err != nil {
		s.commentError(c, err)
		return
	}
	httpx.Respond(c, http.StatusOK, "", result)
}

type commentPage struct {
	List        []comment `json:"list"`
	NextAfterID string    `json:"nextAfterId,omitempty"`
}

func (s *Service) Comments(ctx context.Context, blogID, after, parent uint64) (commentPage, error) {
	var blog Blog
	if err := s.db.WithContext(ctx).Table("tb_blog").Select("id").Take(&blog, "id = ?", blogID).Error; err != nil {
		return commentPage{}, err
	}
	query := s.db.WithContext(ctx).Table(commentTable+" FORCE INDEX (idx_comment_page)").
		Select("id, blog_id, author_id, parent_id, reply_to_comment_id, content, created_at, deleted_at").Where("blog_id = ? AND id > ?", blogID, after)
	if parent != 0 {
		query = query.Where("parent_id = ? AND deleted_at IS NULL", parent)
	} else {
		query = query.Where("parent_id IS NULL AND (deleted_at IS NULL OR (SELECT r.id FROM social_blog_comments r FORCE INDEX (idx_comment_visible_reply) WHERE r.parent_id = social_blog_comments.id AND r.blog_id = social_blog_comments.blog_id AND r.deleted_at IS NULL LIMIT 1) IS NOT NULL)")
	}
	items := make([]comment, 0, 21)
	if err := query.Order("id").Limit(21).Find(&items).Error; err != nil {
		return commentPage{}, err
	}
	for i := range items {
		if items[i].ReplyToCommentID == nil {
			items[i].ReplyToCommentID = items[i].ParentID
		}
	}
	result := commentPage{}
	if len(items) > 20 {
		items = items[:20]
		result.NextAfterID = strconv.FormatUint(items[19].ID, 10)
	}
	result.List = items
	return result, nil
}

func (s *Service) deleteComment(c *gin.Context) {
	blogID, ok := positiveID(c, c.Param("id"))
	if !ok {
		return
	}
	commentID, ok := positiveID(c, c.Param("commentId"))
	if !ok {
		return
	}
	ctx, cancel, viewer := requestContext(c)
	defer cancel()
	if err := s.DeleteComment(ctx, viewer, blogID, commentID); err != nil {
		s.commentError(c, err)
		return
	}
	httpx.Respond(c, http.StatusOK, "", nil)
}

func (s *Service) DeleteComment(ctx context.Context, viewer, blogID, commentID uint64) error {
	return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := s.lockBlog(tx, blogID); err != nil {
			return err
		}
		deleted := tx.Table(commentTable).Where("id = ? AND blog_id = ? AND author_id = ? AND deleted_at IS NULL", commentID, blogID, viewer).
			Updates(map[string]any{"deleted_at": time.Now().UTC(), "content": ""})
		if deleted.Error != nil {
			return deleted.Error
		}
		if deleted.RowsAffected != 0 {
			return s.changeCounters(tx, blogID, viewer, 0, -1)
		}
		var item comment
		if err := tx.Table(commentTable).Select("author_id").Take(&item, "id = ? AND blog_id = ?", commentID, blogID).Error; err != nil {
			return err
		}
		if item.AuthorID != viewer {
			return errCommentOwner
		}
		return nil
	})
}

func (s *Service) commentError(c *gin.Context, err error) {
	var issue RequestError
	if errors.As(err, &issue) {
		httpx.Respond(c, issue.Status, issue.Message, nil)
		return
	}
	if errors.Is(err, errCommentContent) || errors.Is(err, errCommentKey) {
		httpx.Respond(c, http.StatusBadRequest, err.Error(), nil)
		return
	}
	if errors.Is(err, errCommentRequestConflict) {
		httpx.Respond(c, http.StatusConflict, err.Error(), nil)
		return
	}
	if errors.Is(err, errCommentOwner) {
		httpx.Respond(c, http.StatusForbidden, err.Error(), nil)
		return
	}
	if errors.Is(err, gorm.ErrRecordNotFound) {
		httpx.Respond(c, http.StatusNotFound, "blog or comment not found", nil)
		return
	}
	s.respond(c, nil, err)
}

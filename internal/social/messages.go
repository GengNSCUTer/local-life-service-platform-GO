package social

import (
	"context"
	"encoding/base64"
	"net/http"
	"strconv"
	"strings"
	"time"

	"gorm.io/gorm"
)

const messagePageSize = 20
const messageTimeFormat = "2006-01-02 15:04:05.000"

type Message struct {
	ID         uint64    `json:"id"`
	ReceiverID uint64    `json:"receiverId"`
	SenderID   uint64    `json:"senderId"`
	TargetID   uint64    `json:"targetId"`
	Type       string    `json:"type"`
	IsRead     bool      `json:"isRead"`
	CreatedAt  time.Time `json:"createdAt"`
}

type MessagePage struct {
	List       []Message `json:"list"`
	NextCursor string    `json:"nextCursor"`
}

func messageCursor(m Message) string {
	// Preserve MySQL DATETIME(3) wall time regardless of the driver's location.
	raw := m.CreatedAt.Format(messageTimeFormat) + "/" + strconv.FormatUint(m.ID, 10)
	return base64.RawURLEncoding.EncodeToString([]byte(raw))
}

func parseMessageCursor(cursor string) (string, uint64, error) {
	invalid := RequestError{http.StatusBadRequest, "invalid message cursor"}
	if len(cursor) > 60 {
		return "", 0, invalid
	}
	raw, err := base64.RawURLEncoding.Strict().DecodeString(cursor)
	if err != nil {
		return "", 0, invalid
	}
	stamp, number, _ := strings.Cut(string(raw), "/")
	t, err := time.Parse(messageTimeFormat, stamp)
	if err != nil || t.Year() < 1000 {
		return "", 0, invalid
	}
	id, err := strconv.ParseUint(number, 10, 64)
	if err != nil || id == 0 || messageCursor(Message{ID: id, CreatedAt: t}) != cursor {
		return "", 0, invalid
	}
	return stamp, id, nil
}

var errMessageLogin = RequestError{http.StatusUnauthorized, "login required"}
var errMessageStore = RequestError{http.StatusServiceUnavailable, "social service temporarily unavailable"}

func (s *Service) Messages(ctx context.Context, viewer uint64, cursor string) (MessagePage, error) {
	if viewer == 0 {
		return MessagePage{}, errMessageLogin
	}
	var stamp string
	var id uint64
	if cursor != "" {
		var err error
		stamp, id, err = parseMessageCursor(cursor)
		if err != nil {
			return MessagePage{}, err
		}
	}
	var page MessagePage
	var fill messageFill
	if cursor == "" {
		var hit bool
		hit, fill = s.readMessageCache(ctx, viewer, "first", &page)
		if hit && page.validFor(viewer) {
			return page, nil
		}
	}
	query := s.db.WithContext(ctx).Table("social_notifications").Where("receiver_id = ?", viewer)
	if cursor != "" {
		query = query.Where("(created_at < ? OR (created_at = ? AND id < ?))", stamp, stamp, id)
	}
	page = MessagePage{List: make([]Message, 0, messagePageSize+1)}
	if err := query.Select("id, receiver_id, sender_id, target_id, type, is_read, created_at").Order("created_at DESC, id DESC").Limit(messagePageSize + 1).Find(&page.List).Error; err != nil {
		return MessagePage{}, errMessageStore
	}
	if len(page.List) > messagePageSize {
		page.List = page.List[:messagePageSize]
		page.NextCursor = messageCursor(page.List[messagePageSize-1])
	}
	s.fillMessageCache(ctx, fill, page)
	return page, nil
}

func (p MessagePage) validFor(viewer uint64) bool {
	if p.List == nil || len(p.List) > messagePageSize {
		return false
	}
	for _, m := range p.List {
		if m.ReceiverID != viewer || m.ID == 0 {
			return false
		}
	}
	return p.NextCursor == "" || len(p.List) == messagePageSize && p.NextCursor == messageCursor(p.List[messagePageSize-1])
}

func (s *Service) UnreadMessages(ctx context.Context, viewer uint64) (uint64, error) {
	if viewer == 0 {
		return 0, errMessageLogin
	}
	var n uint64
	hit, fill := s.readMessageCache(ctx, viewer, "unread", &n)
	if hit {
		return n, nil
	}
	if err := s.db.WithContext(ctx).Raw("SELECT COUNT(*) FROM social_notifications WHERE receiver_id = ? AND is_read = 0", viewer).Row().Scan(&n); err != nil {
		return 0, errMessageStore
	}
	s.fillMessageCache(ctx, fill, n)
	return n, nil
}

func (s *Service) MarkMessageRead(ctx context.Context, viewer, id uint64) error {
	if viewer == 0 {
		return errMessageLogin
	}
	if id == 0 {
		return RequestError{http.StatusBadRequest, "invalid message ID"}
	}
	db := s.db.WithContext(ctx)
	result := db.Exec("UPDATE social_notifications SET is_read = 1 WHERE id = ? AND receiver_id = ? AND is_read = 0", id, viewer)
	if result.Error != nil {
		return errMessageStore
	}
	if result.RowsAffected == 0 {
		var exists bool
		if err := db.Raw("SELECT EXISTS(SELECT 1 FROM social_notifications WHERE id = ? AND receiver_id = ?)", id, viewer).Row().Scan(&exists); err != nil {
			return errMessageStore
		}
		if !exists {
			return RequestError{http.StatusNotFound, "message not found"}
		}
	}
	s.invalidateMessages(ctx, viewer)
	return nil
}

type FeedUpdate struct {
	LatestID   uint64 `json:"latestId"`
	HasUpdates bool   `json:"hasUpdates"`
}

func (s *Service) FeedUpdates(ctx context.Context, viewer uint64) (FeedUpdate, error) {
	if viewer == 0 {
		return FeedUpdate{}, errMessageLogin
	}
	rows, err := s.windowFeed(ctx, viewer, 0)
	if err != nil {
		return FeedUpdate{}, errMessageStore
	}
	if len(rows) == 0 {
		return FeedUpdate{}, nil
	}
	var seen uint64
	if err := s.db.WithContext(ctx).Raw("SELECT COALESCE((SELECT last_seen_id FROM social_feed_seen WHERE user_id = ?), 0)", viewer).Row().Scan(&seen); err != nil {
		return FeedUpdate{}, errMessageStore
	}
	return FeedUpdate{LatestID: rows[0].ID, HasUpdates: rows[0].ID > seen}, nil
}

func (s *Service) MarkFeedSeen(ctx context.Context, viewer, id uint64) error {
	if viewer == 0 {
		return errMessageLogin
	}
	if id == 0 {
		return RequestError{http.StatusBadRequest, "invalid blog ID"}
	}
	// Hold the follow and post through the monotone update, including on retries.
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var visible uint64
		result := tx.Raw(`SELECT b.id FROM tb_blog b JOIN social_follows f ON f.follow_user_id=b.user_id
   WHERE b.id=? AND f.user_id=? FOR SHARE`, id, viewer).Scan(&visible)
		if result.Error != nil {
			return result.Error
		}
		if visible == 0 {
			return RequestError{http.StatusNotFound, "feed post not found"}
		}
		return tx.Exec(`INSERT INTO social_feed_seen (user_id,last_seen_id) VALUES (?,?)
   ON DUPLICATE KEY UPDATE last_seen_id=GREATEST(last_seen_id,?)`, viewer, id, id).Error
	})
	if err != nil {
		if issue, ok := err.(RequestError); ok {
			return issue
		}
		return errMessageStore
	}
	return nil
}

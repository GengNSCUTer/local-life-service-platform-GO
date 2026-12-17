package social

import (
	"context"
	"crypto/rand"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"gorm.io/gorm"
)

func queueMessage(tx *gorm.DB, sender, receiver, target uint64, kind string) error {
	if sender == receiver {
		return nil
	}
	return tx.Exec(`INSERT INTO social_message_outbox (event_id, sender_id, receiver_id, target_id, type)
		VALUES (?, ?, ?, ?, ?)`, rand.Text(), sender, receiver, target, kind).Error
}

func queueBlogMessage(tx *gorm.DB, sender, blogID, target uint64, kind string) error {
	var receiver uint64
	if err := tx.Raw("SELECT user_id FROM tb_blog WHERE id = ? FOR SHARE", blogID).Row().Scan(&receiver); err != nil {
		return err
	}
	return queueMessage(tx, sender, receiver, target, kind)
}

func mentionWord(r rune) bool {
	return r == '_' || r == '@' || unicode.IsLetter(r) || unicode.IsNumber(r) || unicode.IsMark(r)
}

func mentionIDs(content string) ([]uint64, error) {
	var ids []uint64
	if !strings.Contains(content, "@") {
		return nil, nil
	}
	for start, r := range content {
		if r != '@' {
			continue
		}
		before, _ := utf8.DecodeLastRuneInString(content[:start])
		rest := content[start+1:]
		if mentionWord(before) {
			continue
		}
		n := 0
		for n < len(rest) && rest[n] >= '0' && rest[n] <= '9' {
			n++
		}
		after, _ := utf8.DecodeRuneInString(rest[n:])
		if n == 0 || mentionWord(after) {
			continue
		}
		id, err := strconv.ParseUint(rest[:n], 10, 64)
		if err != nil || id == 0 {
			return nil, RequestError{http.StatusBadRequest, "mention requires a positive user ID"}
		}
		if !slices.Contains(ids, id) {
			if len(ids) == 10 {
				return nil, RequestError{http.StatusBadRequest, "at most 10 distinct mentions allowed"}
			}
			ids = append(ids, id)
		}
	}
	return ids, nil
}

// Validate against the account authority before taking any business locks.
func (s *Service) validateMentions(ctx context.Context, ids []uint64) error {
	if len(ids) == 0 {
		return nil
	}
	missing := RequestError{http.StatusBadRequest, "mentioned user does not exist"}
	unavailable := RequestError{http.StatusServiceUnavailable, "cannot verify mentioned users"}
	if s.profiles == nil {
		var count int64
		if err := s.db.WithContext(ctx).Table("tb_user").Where("id IN ?", ids).Count(&count).Error; err != nil {
			return unavailable
		}
		if count != int64(len(ids)) {
			return missing
		}
		return nil
	}
	operation, cancel := context.WithTimeout(ctx, 600*time.Millisecond)
	defer cancel()
	profiles, err := s.batchRemoteProfiles(operation, ids)
	if err != nil {
		return unavailable
	}
	for _, id := range ids {
		if _, ok := profiles[id]; !ok {
			return missing
		}
	}
	return nil
}

func queueMentions(tx *gorm.DB, sender, target uint64, kind string, ids []uint64) error {
	for _, id := range ids {
		if err := queueMessage(tx, sender, id, target, kind); err != nil {
			return err
		}
	}
	return nil
}

// The publication shard is locked by advancePublication. Use a current read
// because shop and follower lookups may have established an earlier snapshot.
func queueSpecialPost(tx *gorm.DB, author, blogID uint64) error {
	var subscribed bool
	if err := tx.Raw(`SELECT EXISTS (SELECT 1 FROM social_special_follows
		WHERE follow_user_id = ? AND since_blog_id < ? FOR SHARE)`, author, blogID).Row().Scan(&subscribed); err != nil {
		return err
	}
	if !subscribed {
		return nil
	}
	return queueMessage(tx, author, 0, blogID, "special_post")
}

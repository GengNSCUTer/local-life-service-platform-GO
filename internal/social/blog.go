package social

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	"github.com/redis/go-redis/v9"
	"gorm.io/gorm"
)

const pageSize = 10

var errInvalidShop = errors.New("shop not found")
var errInvalidFollow = errors.New("follow target must be another existing user")

type Service struct {
	db                 *gorm.DB
	cache              *redis.Client
	notificationCache  *redis.Client
	logger             *slog.Logger
	pullMinFollowers   int
	bucketCounters     bool
	counterBucketCount uint64
	counterBucketHash  bool
	detailCache        bool
	boundedFeed        bool
	adaptiveFeedReads  bool
	inboxReads         bool
	inboxClocks        bool
	writeSlots         chan struct{}
	detailReads        chan struct{}
	notificationReads  chan struct{}
	notificationQueue  chan struct{}
	notificationBuilds sync.Map
	detailL1           *detailLocalCache
	fanoutWorkers      int
	balanceFanout      bool
	outboxBatch        int
	metrics            *metrics
	profiles           ProfileSource
	profileProjection  bool
	skipAuthorProfiles bool
	shopExists         func(context.Context, uint64) (bool, error)
}

func New(db *gorm.DB, cache *redis.Client, logger *slog.Logger) *Service {
	return &Service{db: db, cache: cache, notificationCache: cache, logger: logger, outboxBatch: 32, detailReads: make(chan struct{}, 4)}
}

func (s *Service) ConfigureCapacity(buckets, detailCache, boundedFeed bool, writeLimit, fanoutWorkers int) {
	s.bucketCounters, s.detailCache, s.boundedFeed = buckets, detailCache, boundedFeed
	if writeLimit > 0 {
		s.writeSlots = make(chan struct{}, writeLimit)
	}
	s.fanoutWorkers = max(1, fanoutWorkers)
}

// ConfigureNotificationCache optionally separates notifications from the session Redis.
func (s *Service) ConfigureNotificationCache(cache *redis.Client) {
	if cache != nil {
		s.notificationCache = cache
	}
}

func (s *Service) ConfigureFanoutBalance(enabled bool) { s.balanceFanout = enabled }

func (s *Service) ConfigureOutboxBatch(batch int) { s.outboxBatch = min(64, max(1, batch)) }

func (s *Service) ConfigureCounterLayout(count int, hash bool) {
	switch count {
	case 16, 32, 64:
		s.counterBucketCount = uint64(count)
	}
	s.counterBucketHash = hash
}

func (s *Service) ConfigureInboxReads(enabled bool) { s.inboxReads = enabled }

func (s *Service) ConfigureInboxClocks(enabled bool, maxConnections int) {
	s.inboxClocks = enabled
	if enabled {
		s.notificationReads = make(chan struct{}, min(8, max(1, maxConnections/4)))
		s.notificationQueue = make(chan struct{}, 4*cap(s.notificationReads))
	}
}

func (s *Service) ConfigureAdaptiveFeed(enabled bool) { s.adaptiveFeedReads = enabled }

func (s *Service) ConfigureLocalDetailCache(local bool) {
	if s.detailCache && local {
		s.detailL1 = &detailLocalCache{}
	}
}

// ConfigureNotificationPull sets the inclusive follower threshold before routes are registered.
// Zero keeps all new posts in push mode.
func (s *Service) ConfigureNotificationPull(minFollowers int) {
	s.pullMinFollowers = minFollowers
}

type BlogInput struct {
	ShopID  uint64 `json:"shopId" binding:"required"`
	Title   string `json:"title" binding:"required,max=255"`
	Images  string `json:"images" binding:"max=2048"`
	Content string `json:"content" binding:"required,max=2048"`
}

type Blog struct {
	ID               uint64    `json:"id" gorm:"primaryKey"`
	ShopID           uint64    `json:"shopId"`
	UserID           uint64    `json:"userId"`
	Title            string    `json:"title"`
	Images           string    `json:"images"`
	Content          string    `json:"content"`
	Liked            uint32    `json:"liked"`
	Comments         uint32    `json:"comments"`
	CreatedAt        time.Time `json:"createTime" gorm:"column:create_time;->"`
	NotificationMode uint8     `json:"-"`
}

type blogView struct {
	windowRow, missingProfile, fillBody bool
	Blog
	Name      string  `json:"name"`
	Icon      string  `json:"icon"`
	IsLike    bool    `json:"isLike"`
	RankLiked *uint32 `json:"-" gorm:"column:rank_liked"`
}

type profile = auth.Profile

func (s *Service) publish(ctx context.Context, author uint64, input BlogInput) (uint64, error) {
	if s.shopExists != nil {
		ok, err := s.shopExists(ctx, input.ShopID)
		if err != nil {
			return 0, err
		}
		if !ok {
			return 0, errInvalidShop
		}
	}
	item := Blog{ShopID: input.ShopID, UserID: author, Title: input.Title, Images: input.Images, Content: input.Content}
	var event *feedEvent
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if s.shopExists == nil {
			var shop struct{ ID uint64 }
			if err := tx.Table("tb_shop").Select("id").Take(&shop, "id = ?", input.ShopID).Error; err != nil {
				if errors.Is(err, gorm.ErrRecordNotFound) {
					return errInvalidShop
				}
				return err
			}
		}
		if s.pullMinFollowers > 0 {
			var reachedThreshold bool
			// idx_followers covers this lookup. Stop after the threshold's last entry.
			if err := tx.Raw(`SELECT EXISTS (SELECT 1 FROM social_follows FORCE INDEX (idx_followers)
				WHERE follow_user_id = ? ORDER BY user_id LIMIT 1 OFFSET ?)`,
				author, s.pullMinFollowers-1).Row().Scan(&reachedThreshold); err != nil {
				return err
			}
			if reachedThreshold {
				item.NotificationMode = notificationPull
			}
		}
		if err := tx.Table("tb_blog").Create(&item).Error; err != nil {
			return err
		}
		if item.NotificationMode != notificationPull {
			if err := tx.Exec("INSERT INTO social_blog_outbox (blog_id, author_id) VALUES (?, ?)", item.ID, author).Error; err != nil {
				return err
			}
		}
		if s.inboxReads && s.inboxClocks {
			event = &feedEvent{ID: item.ID, Author: author}
		}
		return advancePublication(tx, author, event)
	})
	if err == nil && event != nil {
		s.cachePublication(ctx, *event, item.NotificationMode == notificationPull)
	}
	if err == nil && s.detailCache {
		s.clearDetailCache(ctx, item.ID)
	}
	return item.ID, err
}

const blogViewColumns = "b.id, b.shop_id, b.user_id, b.title, b.images, b.content, COALESCE(b.liked, 0) AS liked, COALESCE(b.comments, 0) AS comments, b.create_time, (l.user_id IS NOT NULL) AS is_like"

func (s *Service) blogs(ctx context.Context, viewer uint64) *gorm.DB {
	return s.blogsQuery(s.db.WithContext(ctx), viewer)
}

func (s *Service) blogColumns() string {
	if !s.joinsAuthorProfiles() {
		return blogViewColumns
	}
	return blogViewColumns + ", COALESCE(u.nick_name, '') AS name, COALESCE(u.icon, '') AS icon"
}

func (s *Service) blogsQuery(db *gorm.DB, viewer uint64) *gorm.DB {
	query := db.Table("tb_blog AS b").Select(s.blogColumns()).
		Joins("LEFT JOIN social_blog_likes l ON l.blog_id = b.id AND l.user_id = ?", viewer)
	if s.joinsAuthorProfiles() {
		query = query.Joins("LEFT JOIN tb_user u ON u.id = b.user_id")
	}
	return query
}

func (s *Service) joinsAuthorProfiles() bool {
	return s.profiles == nil && !s.skipAuthorProfiles
}

func (s *Service) changeLike(ctx context.Context, blogID, viewer uint64, desired bool) error {
	return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := s.lockBlog(tx, blogID); err != nil {
			return err
		}
		if s.bucketCounters {
			if err := s.lockCounter(tx, blogID, viewer); err != nil {
				return err
			}
		}
		var count int64
		if err := tx.Table("social_blog_likes").Where("blog_id = ? AND user_id = ?", blogID, viewer).Count(&count).Error; err != nil {
			return err
		}
		if desired == (count != 0) {
			return nil
		}
		delta := 1
		if desired {
			if err := tx.Exec("INSERT INTO social_blog_likes (blog_id, user_id) VALUES (?, ?)", blogID, viewer).Error; err != nil {
				return err
			}
		} else {
			delta = -1
			if err := tx.Exec("DELETE FROM social_blog_likes WHERE blog_id = ? AND user_id = ?", blogID, viewer).Error; err != nil {
				return err
			}
		}
		return s.changeCounters(tx, blogID, viewer, delta, 0)
	})
}

package social

import (
	"context"
	"errors"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
)

type metrics struct {
	profileCalls      *prometheus.CounterVec
	profileMisses     prometheus.Counter
	cache             *prometheus.CounterVec
	fanout            *prometheus.CounterVec
	notificationCache *prometheus.CounterVec
	inboxSQL          *prometheus.HistogramVec
	inboxRedis        *prometheus.HistogramVec
	counterLag        prometheus.Histogram
	writeRejected     prometheus.Counter
	outboxBatch       prometheus.Histogram
	outboxClaim       prometheus.Histogram
	fanoutAge         prometheus.Histogram
}

func (s *Service) RegisterMetrics(reg prometheus.Registerer, worker bool) {
	s.metrics = &metrics{
		profileMisses:     prometheus.NewCounter(prometheus.CounterOpts{Name: "hmdp_social_profile_fallback_ids_total", Help: "Missing profile IDs passed to User RPC."}),
		profileCalls:      prometheus.NewCounterVec(prometheus.CounterOpts{Name: "hmdp_social_profile_rpc_total", Help: "Downstream User calls during social requests."}, []string{"operation"}),
		cache:             prometheus.NewCounterVec(prometheus.CounterOpts{Name: "hmdp_social_detail_cache_total", Help: "Blog detail cache outcomes."}, []string{"outcome"}),
		fanout:            prometheus.NewCounterVec(prometheus.CounterOpts{Name: "hmdp_social_fanout_batches_total", Help: "Social fanout batch outcomes."}, []string{"outcome"}),
		notificationCache: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "hmdp_social_notification_cache_total", Help: "Feed window and event chain outcomes."}, []string{"outcome"}),
		inboxRedis:        prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "hmdp_social_inbox_redis_seconds", Help: "Feed and message cache calls including Redis pool waits.", Buckets: []float64{.00025, .0005, .001, .0025, .005, .01, .025, .05, .075, .1, .25, .5, 1, 2}}, []string{"phase", "result"}),
		inboxSQL:          prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "hmdp_social_inbox_sql_seconds", Help: "Time spent querying MySQL within an Inbox snapshot.", Buckets: []float64{.00025, .0005, .001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2}}, []string{"phase"}),
		counterLag:        prometheus.NewHistogram(prometheus.HistogramOpts{Name: "hmdp_social_counter_projection_delay_seconds", Help: "Age of the oldest pending delta when the blog projection commits.", Buckets: []float64{.1, .25, .5, 1, 2, 3, 5, 10, 30, 60}}),
		outboxBatch:       prometheus.NewHistogram(prometheus.HistogramOpts{Name: "hmdp_social_outbox_batch_size", Help: "Number of records in each social Kafka publish call.", Buckets: []float64{1, 2, 4, 8, 16, 32, 64}}),
		outboxClaim:       prometheus.NewHistogram(prometheus.HistogramOpts{Name: "hmdp_social_outbox_claim_seconds", Help: "Duration of successful outbox lease transactions.", Buckets: []float64{.001, .002, .005, .01, .025, .05, .1, .25, .5, 1}}),
		fanoutAge:         prometheus.NewHistogram(prometheus.HistogramOpts{Name: "hmdp_social_fanout_visibility_seconds", Help: "Time from blog creation until a follower batch is stored in Redis.", Buckets: []float64{.025, .05, .1, .25, .5, 1, 2, 5, 10, 30, 60, 120}}),
		writeRejected:     prometheus.NewCounter(prometheus.CounterOpts{Name: "hmdp_social_write_overload_total", Help: "Social writes refused by the API concurrency limit."}),
	}
	reg.MustRegister(s.metrics.profileMisses, s.metrics.profileCalls, s.metrics.cache, s.metrics.fanout, s.metrics.notificationCache, s.metrics.inboxSQL, s.metrics.inboxRedis, s.metrics.counterLag, s.metrics.writeRejected)
	if worker {
		reg.MustRegister(
			s.metrics.outboxBatch,
			s.metrics.outboxClaim,
			s.outboxOldest(),
			s.metrics.fanoutAge,
			s.fanoutGauge("hmdp_social_fanout_pending_tasks", "Pending fanout shards, or -1 when sampling fails.", "due_at IS NOT NULL"),
			s.fanoutGauge("hmdp_social_fanout_failed_shards", "Failed fanout shards awaiting review, or -1 when sampling fails.", "failed_at IS NOT NULL"),
		)
	}
}

func (s *Service) inboxMetric(result string) {
	if s.metrics != nil {
		s.metrics.notificationCache.WithLabelValues("feed_" + result).Inc()
	}
}

func (s *Service) observeInboxRedis(phase string, started time.Time, err error) {
	if s.metrics == nil {
		return
	}
	result := "ok"
	switch {
	case errors.Is(err, redis.Nil):
		result = "nil"
	case err != nil:
		result = "error"
	}
	s.metrics.inboxRedis.WithLabelValues(phase, result).Observe(time.Since(started).Seconds())
}

func (s *Service) observeInboxSQL(phase string, started time.Time) {
	if s.metrics != nil {
		s.metrics.inboxSQL.WithLabelValues(phase).Observe(time.Since(started).Seconds())
	}
}

func (s *Service) cacheMetric(outcome string) {
	if s.metrics != nil {
		s.metrics.cache.WithLabelValues(outcome).Inc()
	}
}

func (s *Service) fanoutGauge(name, help, condition string) prometheus.GaugeFunc {
	return prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: name, Help: help}, func() float64 {
		ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
		defer cancel()
		var count int64
		if err := s.db.WithContext(ctx).Table("social_fanout_shards").Where(condition).Count(&count).Error; err != nil {
			return -1
		}
		return float64(count)
	})
}

func (s *Service) outboxOldest() prometheus.GaugeFunc {
	return prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "hmdp_social_outbox_oldest_seconds", Help: "Age of the oldest unpublished Social event, or -1 when sampling fails.",
	}, func() float64 {
		ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
		defer cancel()
		var age float64
		if err := s.db.WithContext(ctx).Raw(`SELECT COALESCE(GREATEST(0, TIMESTAMPDIFF(MICROSECOND, MIN(created_at), CURRENT_TIMESTAMP(3))) / 1000000, 0)
            FROM social_blog_outbox`).Scan(&age).Error; err != nil {
			return -1
		}
		return age
	})
}

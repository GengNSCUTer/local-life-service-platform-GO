package social

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

func TestSocialOutboxLeaseRecovery(t *testing.T) {
	dsn := os.Getenv("HMDP_SOCIAL_OUTBOX_TEST_DSN")
	if dsn == "" {
		t.Skip("set HMDP_SOCIAL_OUTBOX_TEST_DSN to a worker-free database with migration 021")
	}
	db, err := gorm.Open(mysql.Open(dsn))
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	s := New(db, nil, slog.Default())
	const first, last uint64 = 12800000201, 12800000240
	exec := func(query string, args ...any) {
		t.Helper()
		if err := db.WithContext(ctx).Exec(query, args...).Error; err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		result := db.Exec("DELETE FROM social_blog_outbox WHERE blog_id BETWEEN ? AND ?", first, last)
		if result.Error != nil {
			t.Error(result.Error)
		}
	})
	for id := first; id <= last; id++ {
		exec("INSERT INTO social_blog_outbox (blog_id, author_id) VALUES (?, 48)", id)
	}
	token, batch, err := s.claimOutbox(ctx, 16)
	if err != nil || len(batch) != 16 || batch[0].BlogID != first {
		t.Fatalf("claim: %v %v", batch, err)
	}
	_, concurrent, err := s.claimOutbox(ctx, 16)
	if err != nil || len(concurrent) != 16 || concurrent[0].BlogID != first+16 {
		t.Fatalf("second worker reclaimed a live lease: %v %v", concurrent, err)
	}
	// Simulate a worker crash after Kafka acknowledged its send.
	exec("UPDATE social_blog_outbox SET due_at = CURRENT_TIMESTAMP(3) WHERE lease_token = ?", token)
	reassigned, replay, err := s.claimOutbox(ctx, 24)
	if err != nil || len(replay) != 24 || reassigned == token {
		t.Fatalf("lease expiry: %v %v", replay, err)
	}
	if err := s.ackOutbox(ctx, token, []uint64{first}); err != nil {
		t.Fatal(err)
	}
	var remaining int64
	if err := db.Table(socialOutboxTable).Where("blog_id = ? AND lease_token = ?", first, reassigned).Count(&remaining).Error; err != nil || remaining != 1 {
		t.Fatalf("stale acknowledgement removed the new lease: %d %v", remaining, err)
	}
	exec("UPDATE social_blog_outbox SET due_at = CURRENT_TIMESTAMP(3) WHERE blog_id BETWEEN ? AND ?", first, last)
	s.ConfigureOutboxBatch(64)
	failed := errors.New("fixture broker rejection")
	err = s.publishNext(ctx, outboxPublisherFunc(func(_ context.Context, messages ...kafka.Message) error {
		if len(messages) != 40 {
			t.Fatalf("publish delivered %d messages", len(messages))
		}
		result := make(kafka.WriteErrors, len(messages))
		result[1] = failed
		return result
	}))
	if err == nil {
		t.Fatal("partial failure must be reported")
	}
	if err := db.Table(socialOutboxTable).Where("blog_id BETWEEN ? AND ?", first, last).Count(&remaining).Error; err != nil || remaining != 1 {
		t.Fatalf("partial acknowledgement: %d %v", remaining, err)
	}
	// Refill the fixture and have eight workers compete for the same due rows.
	for id := first; id <= last; id++ {
		exec(`INSERT INTO social_blog_outbox (blog_id, author_id) VALUES (?, 48)
			ON DUPLICATE KEY UPDATE due_at=CURRENT_TIMESTAMP(3), lease_token=NULL`, id)
	}
	type claimResult struct {
		events []publishedBlog
		err    error
	}
	const workers, limit = 8, 5
	start := make(chan struct{})
	results := make(chan claimResult, workers)
	for range workers {
		go func() {
			<-start
			deadline := time.Now().Add(2 * time.Second)
			var claimed []publishedBlog
			for len(claimed) < limit && time.Now().Before(deadline) {
				_, events, err := s.claimOutbox(ctx, limit-len(claimed))
				if errors.Is(err, gorm.ErrRecordNotFound) {
					time.Sleep(10 * time.Millisecond)
					continue
				}
				if err != nil {
					results <- claimResult{claimed, err}
					return
				}
				claimed = append(claimed, events...)
			}
			results <- claimResult{events: claimed}
		}()
	}
	close(start)
	seen := make(map[uint64]bool, workers*limit)
	for range workers {
		result := <-results
		if result.err != nil || len(result.events) != limit {
			t.Errorf("concurrent claim: %d events, %v", len(result.events), result.err)
		}
		for _, event := range result.events {
			if seen[event.BlogID] {
				t.Errorf("two live leases claimed blog %d", event.BlogID)
			}
			seen[event.BlogID] = true
		}
	}
	if len(seen) != workers*limit {
		t.Errorf("unique leased rows = %d, want %d", len(seen), workers*limit)
	}
}

type outboxPublisherFunc func(context.Context, ...kafka.Message) error

func (f outboxPublisherFunc) WriteMessages(ctx context.Context, messages ...kafka.Message) error {
	return f(ctx, messages...)
}

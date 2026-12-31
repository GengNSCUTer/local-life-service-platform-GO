package seckill

import (
	"context"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
)

func TestOrderWindowReplaysAfterCancellationWithUnfinishedOffset(t *testing.T) {
	service := &Service{}
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	commits := make(chan int64, 2)
	run := func(ctx context.Context, process func(context.Context, kafka.Message) bool) <-chan struct{} {
		done := make(chan struct{})
		next := int64(100)
		fetch := func(ctx context.Context) (kafka.Message, error) {
			if next > 101 {
				<-ctx.Done()
				return kafka.Message{}, ctx.Err()
			}
			message := kafka.Message{Offset: next}
			next++
			return message, nil
		}
		commit := func(next int64) error {
			commits <- next
			return nil
		}
		go func() {
			defer close(done)
			service.processOrderWindows(ctx, make(chan struct{}, 2), 2, fetch, process, commit, nil)
		}()
		return done
	}

	assignment, revoke := context.WithCancel(ctx)
	defer revoke()
	firstStarted := make(chan struct{})
	laterDone := make(chan struct{})
	done := run(assignment, func(ctx context.Context, message kafka.Message) bool {
		if message.Offset == 100 {
			close(firstStarted)
			<-ctx.Done()
			return false
		}
		close(laterDone)
		return true
	})
	select {
	case <-firstStarted:
	case <-ctx.Done():
		t.Fatal("first message did not start")
	}
	select {
	case <-laterDone:
	case <-ctx.Done():
		t.Fatal("later message did not finish while the first was blocked")
	}
	select {
	case offset := <-commits:
		t.Fatalf("committed %d while offset 100 was blocked", offset)
	case <-time.After(20 * time.Millisecond):
	}
	revoke()
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("revoked assignment did not finish")
	}
	select {
	case offset := <-commits:
		t.Fatalf("committed %d with unfinished offset 100", offset)
	default:
	}

	replay, finish := context.WithCancel(ctx)
	defer finish()
	replayed := make(chan int64, 2)
	done = run(replay, func(_ context.Context, message kafka.Message) bool {
		replayed <- message.Offset
		return true
	})
	select {
	case offset := <-commits:
		if offset != 102 {
			t.Fatalf("after replay committed %d, want 102", offset)
		}
	case <-ctx.Done():
		t.Fatal("replay did not commit")
	}
	if len(replayed) != 2 {
		t.Fatalf("replayed %d messages, want 2", len(replayed))
	}
	finish()
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("replayed assignment did not finish")
	}
}

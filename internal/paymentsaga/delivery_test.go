package paymentsaga

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/config"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/platform/database"
	"github.com/segmentio/kafka-go"
	"gorm.io/gorm"
)

func deliveryDB(t *testing.T) *gorm.DB {
	t.Helper()
	if os.Getenv("HMDP_PAYMENT_DELIVERY_TEST_DB") == "" {
		t.Skip("run stage7-local.sh payment with HMDP_PAYMENT_DELIVERY_TEST=1")
	}
	cfg := config.Load().MySQLConfig()
	cfg.Database = os.Getenv("HMDP_PAYMENT_DELIVERY_TEST_DB")
	db, pool, err := database.Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pool.Close() })
	return db.WithContext(t.Context())
}

func mustExec(t *testing.T, db *gorm.DB, query string, args ...any) {
	t.Helper()
	if err := db.Exec(query, args...).Error; err != nil {
		t.Fatal(err)
	}
}

func tally(t *testing.T, db *gorm.DB, query string, args ...any) int {
	t.Helper()
	var count int
	if err := db.Raw(query, args...).Row().Scan(&count); err != nil {
		t.Fatal(err)
	}
	return count
}

func awaitDelivery(t *testing.T, check func() bool) {
	t.Helper()
	deadline := time.After(20 * time.Second)
	for !check() {
		select {
		case <-deadline:
			t.Fatal("payment delivery condition timed out")
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func TestPaymentOutboxLeaseRecovery(t *testing.T) {
	db := deliveryDB(t)
	ctx := t.Context()
	brokers := config.Load().KafkaBrokers
	const topic = "hmdp.payment.outbox-test.v2"
	if phase := os.Getenv("HMDP_TEST_OUTBOX_CRASH"); phase != "" {
		broker := &kafka.Transport{}
		writer := streamWriter(brokers, topic, broker)
		_, err := publishBatch(ctx, db, CommandsV2, func(ctx context.Context, batch ...kafka.Message) error {
			if phase == "after-ack" {
				if err := writer.WriteMessages(ctx, batch...); err != nil {
					return err
				}
			}
			os.Exit(42)
			return nil
		})
		t.Fatalf("expected process exit, got %v", err)
	}
	transport := &kafka.Transport{}
	defer transport.CloseIdleConnections()
	writer := streamWriter(brokers, topic, transport)
	defer writer.Close()
	for _, phase := range []string{"after-claim", "after-ack"} {
		t.Run(phase, func(t *testing.T) {
			order := rand.Text()
			first := NewEvent(Request, order, rand.Text(), 1234).UseVersion(2)
			second := NewCloseEvent(Close, order, first.PaymentID, first.Amount, 2)
			for _, event := range []Event{first, second} {
				if err := Enqueue(db, event); err != nil {
					t.Fatal(err)
				}
			}
			child := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestPaymentOutboxLeaseRecovery$")
			child.Env = append(os.Environ(), "HMDP_TEST_OUTBOX_CRASH="+phase)
			output, err := child.CombinedOutput()
			var exited *exec.ExitError
			if !errors.As(err, &exited) || exited.ExitCode() != 42 {
				t.Fatalf("crash helper: %v %s", err, output)
			}
			var token string
			if err := db.Raw("SELECT lease_token FROM payment_event_outbox WHERE event_id=? AND published_at IS NULL", first.ID).Row().Scan(&token); err != nil {
				t.Fatal(err)
			}
			if n, err := publishBatch(ctx, db, CommandsV2, writer.WriteMessages); n != 0 || err != nil {
				t.Fatalf("live lease did not block a sibling: %d, %v", n, err)
			}
			mustExec(t, db, "UPDATE payment_event_outbox SET lease_until=TIMESTAMPADD(SECOND,-1,UTC_TIMESTAMP(3)) WHERE event_id=?", first.ID)
			for _, want := range []Event{first, second} {
				n, err := publishBatch(ctx, db, CommandsV2, func(ctx context.Context, messages ...kafka.Message) error {
					if err := finishOutbox(ctx, db, nil, token, true); err != nil {
						return err
					}
					if tally(t, db, "SELECT COUNT(*) FROM payment_event_outbox WHERE event_id=? AND published_at IS NULL", want.ID) != 1 {
						t.Fatal("stale token marked a newer lease")
					}
					if len(messages) != 1 {
						t.Fatalf("expected one message, got %d", len(messages))
					}
					event, err := decode(messages[0], CommandsV2)
					if err != nil || event.ID != want.ID {
						t.Fatalf("publish order: %+v, %v", event, err)
					}
					return writer.WriteMessages(ctx, messages...)
				})
				if n != 1 || err != nil {
					t.Fatalf("publish %s: %d, %v", want.Kind, n, err)
				}
			}
			if tally(t, db, "SELECT COUNT(*) FROM payment_event_outbox WHERE order_id=? AND published_at IS NOT NULL", order) != 2 {
				t.Fatal("outbox incomplete after takeover")
			}
		})
	}
}

func TestPaymentInboxIsolationAndReview(t *testing.T) {
	db := deliveryDB(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cfg := config.Load()
	broker := kafka.TCP(cfg.KafkaBrokers...)
	// Use a single-partition input topic dedicated to this fixture.
	const topic = "hmdp.payment.delivery-test.v2"
	writer := &kafka.Writer{Addr: broker, Topic: topic, RequiredAcks: kafka.RequireAll}
	defer writer.Close()
	bad, healthy, conflict, transient := rand.Text(), rand.Text(), rand.Text(), rand.Text()
	request := func(order string) Event { return NewEvent(Request, order, rand.Text(), 100).UseVersion(2) }
	business, unaffected, duplicate, retry := request(bad), request(healthy), request(conflict), request(transient)
	next := NewCloseEvent(Close, bad, business.PaymentID, business.Amount, 2)
	conflicting := duplicate
	conflicting.Amount++
	retryNext := NewCloseEvent(Close, transient, retry.PaymentID, retry.Amount, 2)
	input := []kafka.Message{{Key: []byte(rand.Text()), Value: []byte{255, 0, 10}}}
	for _, event := range []Event{duplicate, conflicting, business, next, unaffected, retry, retryNext} {
		payload, err := json.Marshal(event)
		if err != nil {
			t.Fatal(err)
		}
		input = append(input, kafka.Message{Key: []byte(event.OrderID), Value: payload})
	}
	if err := writer.WriteMessages(ctx, input...); err != nil {
		t.Fatal(err)
	}
	group := "payment-isolation-" + rand.Text()
	reader := kafka.NewReader(kafka.ReaderConfig{Brokers: cfg.KafkaBrokers, Topic: topic, GroupID: group, MaxWait: 100 * time.Millisecond})
	defer reader.Close()
	logger := slog.New(slog.DiscardHandler)
	consumeDone := make(chan error, 1)
	go func() { consumeDone <- consume(ctx, db, reader, CommandsV2, logger) }()
	defer func() {
		cancel()
		if err := <-consumeDone; err != nil {
			t.Error(err)
		}
	}()
	awaitDelivery(t, func() bool {
		client := kafka.Client{Addr: broker, Timeout: time.Second}
		offsets, err := client.OffsetFetch(ctx, &kafka.OffsetFetchRequest{GroupID: group, Topics: map[string][]int{topic: {0}}})
		if err != nil {
			return false
		}
		rows := offsets.Topics[topic]
		return len(rows) == 1 && rows[0].CommittedOffset == int64(len(input))
	})
	if tally(t, db, "SELECT COUNT(*) FROM payment_message_failures") != 2 {
		t.Fatal("expected two persisted failures before commit")
	}
	mustExec(t, db, "UPDATE payment_event_inbox SET attempts=7 WHERE event_id=?", retry.ID)
	apply := func(tx *gorm.DB, event Event) error {
		if event.ID == business.ID {
			return ErrInvalid
		}
		if event.ID == retry.ID {
			return errors.New("transient payment test failure")
		}
		if event.ID == next.ID || event.ID == retryNext.ID {
			t.Errorf("processed order after unresolved earlier event: %s", event.ID)
		}
		return nil
	}
	for range 12 {
		worked, err := applyInbox(ctx, db, apply)
		if err != nil {
			t.Fatal(err)
		}
		if !worked && tally(t, db, "SELECT COUNT(*) FROM payment_event_inbox WHERE event_id IN (?,?) AND state='manual'", business.ID, retry.ID) == 2 {
			break
		}
	}
	if tally(t, db, "SELECT COUNT(*) FROM payment_event_inbox WHERE event_id=? AND state='applied'", unaffected.ID) != 1 ||
		tally(t, db, "SELECT COUNT(*) FROM payment_event_inbox WHERE event_id IN (?,?,?) AND state='pending'", next.ID, duplicate.ID, retryNext.ID) != 3 ||
		tally(t, db, "SELECT COUNT(*) FROM payment_event_inbox WHERE event_id=? AND state='manual' AND attempts=8", retry.ID) != 1 {
		t.Fatal("order isolation or retry budget violated")
	}
	if tally(t, db, "SELECT COUNT(*) FROM payment_message_failures WHERE kafka_partition=0 AND reason IN ('conflicting_event','invalid_payload')") != 2 {
		t.Fatal("expected both failure classes in the same input partition")
	}
	transport := &kafka.Transport{}
	defer transport.CloseIdleConnections()
	dlq := streamWriter(cfg.KafkaBrokers, "hmdp.payment.dlq-test.v1", transport)
	defer dlq.Close()
	if n, err := publishBatch(ctx, db, CommandsDLQ, dlq.WriteMessages); n != 2 || err != nil {
		t.Fatalf("DLQ publish: %d, %v", n, err)
	}
	cfg.MySQLDatabase = os.Getenv("HMDP_PAYMENT_DELIVERY_TEST_DB")
	if err := RunReplayCommand(ctx, cfg.MySQLConfig(), []string{"-task", "inbox", "-id", retry.ID, "-operator", "test-operator", "-reason", "resolved upstream"}, false); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if applied, err := applyInbox(ctx, db, func(*gorm.DB, Event) error { return nil }); !applied || err != nil {
			t.Fatalf("resume inbox: %t, %v", applied, err)
		}
	}
	if tally(t, db, "SELECT COUNT(*) FROM payment_event_inbox WHERE order_id=? AND state='applied'", transient) != 2 ||
		tally(t, db, "SELECT COUNT(*) FROM payment_retry_audit WHERE task_id=? AND operator='test-operator'", retry.ID) != 1 {
		t.Fatal("audited replay did not resume the order")
	}
}

func TestPaymentRetryDelay(t *testing.T) {
	for attempt, base := range []time.Duration{5, 10, 20, 40, 80, 160, 320, 640, 900, 900} {
		base *= time.Second
		delay := RetryDelay(attempt + 1)
		if delay < base || delay > min(base+base/5, 15*time.Minute) {
			t.Fatalf("attempt %d: %v", attempt+1, delay)
		}
	}
	if got := ErrorDetail(errors.New(strings.Repeat("测试", 256))); len(got) > 512 {
		t.Fatalf("error detail length %d", len(got))
	}
}

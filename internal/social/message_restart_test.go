package social

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// SOCIAL_HOT_WORKLOAD=smoke SOCIAL_HOT_INTEGRATION=1 HMDP_MESSAGE_RESTART_TEST=1 bash scripts/stage7-local.sh social-hot
func TestMessageConsumerRestart(t *testing.T) {
	if os.Getenv("HMDP_MESSAGE_RESTART_TEST") != "1" {
		t.Skip("requires the isolated stage7 message restart fixture")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Second)
	defer cancel()
	s, broker := messageRestartService(t, ctx)
	if args := flag.Args(); len(args) == 3 && args[0] == "message-worker" {
		runMessageConsumerChild(t, ctx, s, broker, args[1], args[2])
		return
	}
	// The entire broker goes away with stage7. Never reuse or reset a live group.
	run := rand.Text()
	topic := "stage7-message-" + run
	client := &kafka.Client{Addr: kafka.TCP(broker), Timeout: 5 * time.Second}
	result, err := client.CreateTopics(ctx, &kafka.CreateTopicsRequest{
		Topics: []kafka.TopicConfig{{Topic: topic, NumPartitions: 1, ReplicationFactor: 1}},
	})
	requireRestartOK(t, err)
	if err, ok := result.Errors[topic]; !ok || err != nil {
		t.Fatalf("create isolated topic %s: %v", topic, err)
	}
	writer := &kafka.Writer{Addr: client.Addr, Topic: topic, RequiredAcks: kafka.RequireAll, BatchTimeout: time.Millisecond}
	defer writer.Close()
	send := func(e messageEvent) {
		t.Helper()
		raw, err := json.Marshal(e)
		requireRestartOK(t, err)
		requireRestartOK(t, writer.WriteMessages(ctx, kafka.Message{Key: []byte(e.EventID), Value: raw}))
	}
	position := func(phase string, committed, end int64) {
		t.Helper()
		checkMessagePosition(t, ctx, client, topic, phase, committed, end)
	}

	db := s.db.WithContext(ctx)
	checkOutbox := func() {
		t.Helper()
		var pending int64
		requireRestartOK(t, db.Table("social_message_outbox").Count(&pending).Error)
		if pending != 0 {
			t.Fatalf("expected empty worker-free message outbox, pending=%d", pending)
		}
	}
	checkOutbox()
	author := uint64(time.Now().UnixMicro())
	// Page two contains a continuous subscription, a cancellation and a
	// resubscription. One ordinary follower enables reminders only after the crash.
	viewers := make([]uint64, messageBatchSize+4)
	for i := range viewers {
		viewers[i] = author + uint64(i+1)
	}
	tail, removed := viewers[messageBatchSize], viewers[messageBatchSize+1]
	renewed, added := viewers[messageBatchSize+2], viewers[messageBatchSize+3]
	requireRestartOK(t, db.Exec(`INSERT INTO social_follows(user_id,follow_user_id)
		WITH RECURSIVE n AS (SELECT 1 AS i UNION ALL SELECT i+1 FROM n WHERE i < ?)
		SELECT ? + i, ? FROM n`, len(viewers), author, author).Error)
	requireRestartOK(t, db.Exec(`INSERT INTO social_special_follows(user_id,follow_user_id,since_blog_id)
		SELECT user_id,follow_user_id,0 FROM social_follows WHERE follow_user_id=? AND user_id<>?`, author, added).Error)
	// Use the real publication and message outbox, with the shop lookup stubbed.
	// Pull mode avoids queuing unrelated Feed work in the worker-free database.
	publisher := New(s.db, nil, nil)
	publisher.ConfigureNotificationPull(1)
	publisher.ConfigureAccounts(nil, messageAccounts{1: true}.Exists)
	post := func() messageEvent {
		t.Helper()
		id, err := publisher.Publish(ctx, author, BlogInput{ShopID: 1, Title: run, Content: "restart"})
		requireRestartOK(t, err)
		var e messageEvent
		requireRestartOK(t, db.Table("social_message_outbox").Where("sender_id=? AND target_id=? AND type='special_post'", author, id).Take(&e).Error)
		// A failed baseline may leave this post pending in the worker-free
		// database shared with the delivery test. Keep the drain assertion below.
		t.Cleanup(func() {
			if !t.Failed() {
				return
			}
			cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
			defer stop()
			if err := s.db.WithContext(cleanup).Exec(
				"DELETE FROM social_message_outbox WHERE event_id=? AND sender_id=? AND target_id=? AND type='special_post'",
				e.EventID, author, id).Error; err != nil {
				t.Errorf("clean up pending restart post: %T", err)
			}
		})
		return e
	}
	rows := func(e messageEvent, receivers []uint64, read uint64) []Message {
		t.Helper()
		var got []Message
		requireRestartOK(t, db.Table("social_notifications").Where("event_id=?", e.EventID).Order("receiver_id").Find(&got).Error)
		if len(got) != len(receivers) {
			t.Fatalf("%s target=%d rows=%d want=%d", e.Type, e.TargetID, len(got), len(receivers))
		}
		for i, m := range got {
			if m.ID == 0 || m.CreatedAt.IsZero() || m.ReceiverID != receivers[i] || m.SenderID != e.SenderID ||
				m.TargetID != e.TargetID || m.Type != e.Type || m.IsRead != (receivers[i] == read) {
				t.Fatalf("wrong delivery at row %d: %+v want receiver=%d read=%t", i, m, receivers[i], receivers[i] == read)
			}
		}
		return got
	}

	old := post()
	before := messageEvent{EventID: run + "-before", SenderID: tail, ReceiverID: author, TargetID: old.TargetID, Type: "like"}
	after := messageEvent{EventID: run + "-after", SenderID: tail, ReceiverID: author, TargetID: old.TargetID, Type: "comment"}
	first, _, output := startMessageConsumer(t, ctx, run, "crash")
	t.Log("sending baseline event")
	send(before)
	t.Log("checking baseline consumer offset")
	position("baseline", 1, 1)
	baseline := rows(before, []uint64{author}, 0)
	requireRestartOK(t, s.publishNextMessages(ctx, writer))
	send(after)
	// The marker is emitted after ExecContext returned successfully. Confirm
	// durable visibility from a different process before killing the worker.
	scanner := bufio.NewScanner(output)
	for scanner.Scan() && scanner.Text() != "first-page-inserted" {
		t.Log(scanner.Text())
	}
	if scanner.Text() != "first-page-inserted" {
		t.Fatalf("child did not reach first SQL page: %v", scanner.Err())
	}
	initial := rows(old, viewers[:messageBatchSize], 0)
	rows(after, nil, 0)
	position("before-kill", 1, 3)
	killed := time.Now()
	requireRestartOK(t, first.Process.Kill())
	var exit *exec.ExitError
	if err := first.Wait(); !errors.As(err, &exit) || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
		t.Fatalf("expected SIGKILL, got %v", err)
	}
	t.Logf("fault=SIGKILL at=%s pid=%d inserted=%d", killed.UTC().Format(time.RFC3339Nano), first.Process.Pid, len(initial))
	position("after-kill", 1, 3)
	requireRestartOK(t, s.MarkMessageRead(ctx, viewers[0], initial[0].ID))
	initial[0].IsRead = true
	requireRestartOK(t, s.SetSpecialFollow(ctx, removed, author, false))
	requireRestartOK(t, s.SetSpecialFollow(ctx, renewed, author, false))
	requireRestartOK(t, s.SetSpecialFollow(ctx, renewed, author, true))
	requireRestartOK(t, s.SetSpecialFollow(ctx, added, author, true))
	for _, viewer := range []uint64{renewed, added} {
		var since uint64
		requireRestartOK(t, db.Raw("SELECT since_blog_id FROM social_special_follows WHERE user_id=? AND follow_user_id=?", viewer, author).Row().Scan(&since))
		if since != old.TargetID {
			t.Fatalf("subscription cutoff=%d want=%d", since, old.TargetID)
		}
	}

	// No second copy of the post exists in Kafka yet. The still-eligible
	// second-page viewer can only receive it through recovery of offset 1.
	restarted := time.Now()
	second, stop, _ := startMessageConsumer(t, ctx, run, old.EventID)
	position("replayed", 3, 3)
	t.Logf("restarted=%s pid=%d recovery=%s", restarted.UTC().Format(time.RFC3339Nano), second.Process.Pid, time.Since(killed))
	oldViewers := viewers[:messageBatchSize+1]
	replayed := rows(old, oldViewers, viewers[0])
	if !slices.Equal(initial, replayed[:messageBatchSize]) {
		t.Fatal("replay changed the first page")
	}
	rows(after, []uint64{author}, 0)
	send(old)
	position("duplicate", 4, 4)
	next := post()
	if next.TargetID <= old.TargetID {
		t.Fatal("new post did not advance the subscription cutoff")
	}
	requireRestartOK(t, s.publishNextMessages(ctx, writer))
	position("drained", 5, 5)
	checkOutbox()
	requireRestartOK(t, stop.Close())
	requireRestartOK(t, second.Wait())
	newViewers := append(slices.Clone(oldViewers), renewed, added)
	fresh := rows(next, newViewers, 0)
	rows(after, []uint64{author}, 0)
	if !slices.Equal(replayed, rows(old, oldViewers, viewers[0])) || !slices.Equal(baseline, rows(before, []uint64{author}, 0)) {
		t.Fatal("duplicate changed notification identity, timestamp or read state")
	}
	t.Logf("PASS topic=%s ordinary=2/2 old=%d/%d new=%d/%d preserved=%d read=1 duplicates=0 ineligible=0 outbox=0 lag=0",
		topic, len(replayed), len(oldViewers), len(fresh), len(newViewers), len(initial))
}

func requireRestartOK(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("message restart error=%T: %v", err, err)
	}
}

func messageRestartService(t *testing.T, ctx context.Context) (*Service, string) {
	t.Helper()
	broker := os.Getenv("HMDP_MESSAGE_RESTART_BROKER")
	host, port, err := net.SplitHostPort(broker)
	n, numberErr := strconv.Atoi(port)
	dsn := os.Getenv("HMDP_SOCIAL_OUTBOX_TEST_DSN")
	addr := os.Getenv("HMDP_SOCIAL_TEST_REDIS_ADDR")
	if err != nil || numberErr != nil || host != "127.0.0.1" || n < 1027 || n > 65535 ||
		os.Getenv("SOCIAL_HOT_INTEGRATION") != "1" || os.Getenv("KAFKA_BROKERS") != broker ||
		addr != fmt.Sprintf("127.0.0.1:%d", n-1) || os.Getenv("HMDP_SOCIAL_TEST_REDIS_DB") != "1" ||
		dsn != fmt.Sprintf("hmdp_stage7:%s@tcp(127.0.0.1:%d)/hmdp_stage7_outbox_tests?parseTime=true", os.Getenv("MYSQL_PASSWORD"), n-2) {
		t.Fatal("requires stage7 loopback Kafka, Redis DB 1 and worker-free outbox MySQL")
	}
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{Logger: logger.Discard})
	if err != nil {
		t.Fatalf("open outbox database: %T", err)
	}
	pool, err := db.DB()
	requireRestartOK(t, err)
	t.Cleanup(func() { pool.Close() })
	cache := redis.NewClient(&redis.Options{Addr: addr, Password: os.Getenv("HMDP_SOCIAL_TEST_REDIS_PASSWORD"), DB: 1, ContextTimeoutEnabled: true})
	t.Cleanup(func() { cache.Close() })
	requireRestartOK(t, cache.Ping(ctx).Err())
	return New(db, cache, slog.Default()), broker
}

func startMessageConsumer(t *testing.T, ctx context.Context, run, firstEvent string) (*exec.Cmd, io.WriteCloser, io.ReadCloser) {
	t.Helper()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestMessageConsumerRestart$", "-test.timeout=90s", "--", "message-worker", run, firstEvent)
	cmd.Env = append(os.Environ(), "GORACE=halt_on_error=1")
	cmd.Stderr = os.Stderr
	input, err := cmd.StdinPipe()
	requireRestartOK(t, err)
	var output io.ReadCloser
	if firstEvent == "crash" {
		output, err = cmd.StdoutPipe()
		requireRestartOK(t, err)
	} else {
		cmd.Stdout = os.Stdout
	}
	requireRestartOK(t, cmd.Start())
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})
	return cmd, input, output
}

func runMessageConsumerChild(t *testing.T, ctx context.Context, s *Service, broker, run, firstEvent string) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		_, _ = io.Copy(io.Discard, os.Stdin)
		cancel()
	}()
	if firstEvent == "crash" {
		requireRestartOK(t, s.db.Callback().Raw().After("gorm:raw").Register("test:stop_after_insert", func(db *gorm.DB) {
			if db.Error == nil && db.RowsAffected == messageBatchSize && strings.HasPrefix(db.Statement.SQL.String(), "INSERT INTO social_notifications ") {
				fmt.Println("first-page-inserted")
				<-ctx.Done()
			}
		}))
		firstEvent = run + "-before"
	}
	topic := "stage7-message-" + run
	reader := kafka.NewReader(kafka.ReaderConfig{Brokers: []string{broker}, Topic: topic, GroupID: topic + "-group",
		StartOffset: kafka.FirstOffset, MaxWait: 500 * time.Millisecond})
	defer reader.Close()
	s.consume(ctx, reader, socialStream{topic: topic, handle: func(ctx context.Context, raw []byte) error {
		if firstEvent != "" {
			var e messageEvent
			requireRestartOK(t, json.Unmarshal(raw, &e))
			if e.EventID != firstEvent {
				t.Fatalf("first fetched event=%s want=%s", e.EventID, firstEvent)
			}
			firstEvent = ""
		}
		return s.handleMessage(ctx, raw)
	}})
}

func checkMessagePosition(t *testing.T, ctx context.Context, client *kafka.Client, topic, phase string, committed, end int64) {
	t.Helper()
	for {
		offsets, err := client.OffsetFetch(ctx, &kafka.OffsetFetchRequest{GroupID: topic + "-group", Topics: map[string][]int{topic: {0}}})
		if err == nil {
			err = offsets.Error
		}
		// A newly started child may not have joined the group on the first poll.
		if phase == "baseline" && (errors.Is(err, kafka.GroupIdNotFound) || errors.Is(err, kafka.GroupLoadInProgress) ||
			errors.Is(err, kafka.GroupCoordinatorNotAvailable)) && wait(ctx, 100*time.Millisecond) {
			continue
		}
		requireRestartOK(t, err)
		part := offsets.Topics[topic]
		if len(part) != 1 || part[0].Partition != 0 {
			t.Fatalf("%s missing offset for %s/0", phase, topic)
		}
		requireRestartOK(t, part[0].Error)
		got := part[0].CommittedOffset
		if committed == end && got < committed && wait(ctx, 100*time.Millisecond) {
			continue
		}
		ends, err := client.ListOffsets(ctx, &kafka.ListOffsetsRequest{Topics: map[string][]kafka.OffsetRequest{topic: {kafka.LastOffsetOf(0)}}})
		requireRestartOK(t, err)
		last := ends.Topics[topic]
		if len(last) != 1 || last[0].Partition != 0 {
			t.Fatalf("%s missing end for %s/0", phase, topic)
		}
		requireRestartOK(t, last[0].Error)
		t.Logf("phase=%s at=%s topic=%s partition=0 committed=%d end=%d lag=%d", phase, time.Now().UTC().Format(time.RFC3339Nano), topic, got, last[0].LastOffset, last[0].LastOffset-got)
		if got != committed || last[0].LastOffset != end {
			t.Fatalf("%s expected committed=%d end=%d", phase, committed, end)
		}
		return
	}
}

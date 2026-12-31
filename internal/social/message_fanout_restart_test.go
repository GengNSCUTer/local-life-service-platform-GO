package social

import (
	"bufio"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"os"
	"os/exec"
	"strconv"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// Run only in the worker-free Social schema created by message_split_integration.
// The children share the race-enabled test executable, Kafka group and SQL state.
func TestMessageFanoutRestart(t *testing.T) {
	if os.Getenv("HMDP_MESSAGE_FANOUT_RESTART_TEST") != "1" {
		t.Skip("requires the stage7 split Social restart fixture")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 110*time.Second)
	defer cancel()
	s, broker := fanoutRestartService(t, ctx)
	if args := flag.Args(); len(args) == 4 && args[0] == "fanout-worker" {
		runFanoutChild(t, ctx, s, broker, args[1], args[2], args[3])
		return
	}

	db := s.db.WithContext(ctx)
	checkEmpty := func() {
		t.Helper()
		var pending int
		requireRestartOK(t, db.Raw(`SELECT (SELECT COUNT(*) FROM social_message_outbox) +
			(SELECT COUNT(*) FROM social_message_fanout_jobs WHERE remaining_shards<>0 OR completed_at IS NULL) +
			(SELECT COUNT(*) FROM social_message_fanout_shards WHERE due_at IS NOT NULL)`).Row().Scan(&pending))
		if pending != 0 {
			t.Fatalf("unexpected pending outbox or fanout work: %d", pending)
		}
	}
	checkEmpty()
	run := rand.Text()
	topic := "stage7-fanout-" + run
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
	send := func(ctx context.Context, e messageEvent) {
		t.Helper()
		raw, err := json.Marshal(e)
		requireRestartOK(t, err)
		requireRestartOK(t, writer.WriteMessages(ctx, kafka.Message{Key: []byte(e.EventID), Value: raw}))
	}
	position := func(phase string, committed, end int64) {
		t.Helper()
		checkMessagePosition(t, ctx, client, topic, phase, committed, end)
	}

	// Each of the eight shards has a full page and three more subscribers.
	// Keep an ordinary follower above the job's original receiver watermark.
	const perShard = messageBatchSize + 3
	base := uint64(time.Now().UnixMicro()) / messageFanoutShards * messageFanoutShards
	author, added := base-2, base+perShard*messageFanoutShards
	requireRestartOK(t, db.Exec(`INSERT INTO social_follows(user_id,follow_user_id)
		WITH RECURSIVE n AS (SELECT 0 AS i UNION ALL SELECT i+1 FROM n WHERE i+1 < ?)
		SELECT ? + a.i * ? + b.i, ? FROM n a CROSS JOIN n b WHERE b.i < ?
		UNION ALL SELECT ?, ?`, perShard, base, messageFanoutShards, author, messageFanoutShards, added, author).Error)
	requireRestartOK(t, db.Exec(`INSERT INTO social_special_follows(user_id,follow_user_id,since_blog_id)
		SELECT user_id,follow_user_id,0 FROM social_follows WHERE follow_user_id=? AND user_id<?`, author, added).Error)

	// Only the external shop existence lookup is stubbed. Publish uses the
	// Social clock, post transaction and outbox; pull mode omits Feed work.
	publisher := New(s.db, nil, nil)
	publisher.ConfigureAccounts(nil, messageAccounts{1: true}.Exists)
	publisher.ConfigureNotificationPull(1)
	post := func() messageEvent {
		t.Helper()
		id, err := publisher.Publish(ctx, author, BlogInput{ShopID: 1, Title: run, Content: "fanout restart"})
		requireRestartOK(t, err)
		var e messageEvent
		requireRestartOK(t, db.Table("social_message_outbox").Where("sender_id=? AND target_id=? AND type='special_post'", author, id).Take(&e).Error)
		return e
	}
	rows := func(e messageEvent, want []uint64, read uint64) map[uint64]Message {
		t.Helper()
		var got []Message
		requireRestartOK(t, db.Table("social_notifications").Where("event_id=?", e.EventID).Find(&got).Error)
		if len(got) != len(want) {
			t.Fatalf("%s target=%d rows=%d want=%d", e.Type, e.TargetID, len(got), len(want))
		}
		byID := make(map[uint64]Message, len(got))
		for _, m := range got {
			byID[m.ReceiverID] = m
		}
		for _, id := range want {
			m := byID[id]
			if m.ID == 0 || m.CreatedAt.IsZero() || m.SenderID != e.SenderID || m.TargetID != e.TargetID ||
				m.Type != e.Type || m.IsRead != (id == read) {
				t.Fatalf("missing or incorrect %s for receiver=%d target=%d", e.Type, id, e.TargetID)
			}
		}
		return byID
	}
	ordinary := func(e messageEvent) Message {
		t.Helper()
		m := rows(e, []uint64{e.ReceiverID}, 0)[e.ReceiverID]
		inbox, err := s.Messages(ctx, e.ReceiverID, "")
		requireRestartOK(t, err)
		if len(inbox.List) != 1 || inbox.List[0] != m {
			t.Fatal("ordinary message not visible while fanout pending")
		}
		return m
	}

	old := post()
	before := messageEvent{EventID: run + "-before", SenderID: base, ReceiverID: author, Type: "like", TargetID: old.TargetID}
	after := messageEvent{EventID: run + "-after", SenderID: base, ReceiverID: base - 1, Type: "comment", TargetID: old.TargetID}
	first := startFanoutChild(t, ctx, run, before.EventID, old.EventID)
	send(ctx, before)
	position("baseline", 1, 1)
	like := ordinary(before)
	requireRestartOK(t, s.publishNextMessages(ctx, writer))
	// The child pauses after handleMessage returns, before consume commits.
	first.await(t, "enqueued")
	position("before-ack", 1, 2)
	job := checkRestartJob(t, db, old, added-1, 0, false)
	rows(old, nil, 0)
	t.Log("durable jobs=1 pending_shards=8 deliveries=0 committed=1 end=2")
	first.command(t, "ack")
	position("enqueued", 2, 2)

	// Offset 2 reuses the ID but changes the target. Bound both commits so a
	// retry loop on a permanent conflict cannot stall the recovery exercise.
	conflict := old
	conflict.TargetID += 100
	progress, stopProgress := context.WithTimeout(ctx, 10*time.Second)
	defer stopProgress()
	send(progress, conflict)
	checkMessagePosition(t, progress, client, topic, "conflict", 3, 3)
	if checkRestartJob(t, db.WithContext(progress), old, added-1, 0, false) != job {
		t.Fatal("conflicting payload changed the original job")
	}
	rows(old, nil, 0)
	send(progress, after)
	checkMessagePosition(t, progress, client, topic, "ordinary-visible", 4, 4)
	stopProgress()
	comment := ordinary(after)
	rows(old, nil, 0)
	if checkRestartJob(t, db, old, added-1, 0, false) != job {
		t.Fatal("job changed before the first page")
	}

	t.Log("ordinary_visible=2 pending_shards=8 special_deliveries=0")
	first.pages(t, old, 1, 0)
	t.Log("conflict_invalid=1 partition=0 offset=2 retries=0 job_unchanged=1")
	var cursor uint64
	requireRestartOK(t, db.Raw("SELECT MAX(last_receiver) FROM social_message_fanout_shards WHERE event_id=?", old.EventID).Row().Scan(&cursor))
	shard := cursor % messageFanoutShards
	if cursor != base+shard+(messageBatchSize-1)*messageFanoutShards {
		t.Fatalf("unexpected first page cursor=%d shard=%d", cursor, shard)
	}
	if checkRestartJob(t, db, old, added-1, cursor, false) != job {
		t.Fatal("non-final page changed job state")
	}
	page := make([]uint64, messageBatchSize)
	for i := range page {
		page[i] = base + shard + uint64(i)*messageFanoutShards
	}
	initial := rows(old, page, 0)
	read := initial[page[0]]
	requireRestartOK(t, s.MarkMessageRead(ctx, read.ReceiverID, read.ID))
	read.IsRead = true
	initial[read.ReceiverID] = read
	removed, renewed := cursor+messageFanoutShards, cursor+2*messageFanoutShards
	requireRestartOK(t, s.SetSpecialFollow(ctx, removed, author, false))
	requireRestartOK(t, s.SetSpecialFollow(ctx, renewed, author, false))
	requireRestartOK(t, s.SetSpecialFollow(ctx, renewed, author, true))
	requireRestartOK(t, s.SetSpecialFollow(ctx, added, author, true))
	var cutoffs int
	requireRestartOK(t, db.Raw(`SELECT COUNT(*) FROM social_special_follows WHERE follow_user_id=?
		AND user_id IN (?,?) AND since_blog_id=?`, author, renewed, added, old.TargetID).Row().Scan(&cutoffs))
	if cutoffs != 2 || !maps.Equal(initial, rows(old, page, read.ReceiverID)) {
		t.Fatal("unexpected subscription cutoffs or read state before crash")
	}
	killed := time.Now()
	requireRestartOK(t, first.cmd.Process.Kill())
	var exit *exec.ExitError
	if err := first.cmd.Wait(); !errors.As(err, &exit) || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
		t.Fatalf("expected SIGKILL, got %v", err)
	}
	t.Logf("fault=SIGKILL at=%s pid=%d shard=%d cursor=%d inserted=%d", killed.UTC().Format(time.RFC3339Nano), first.cmd.Process.Pid, shard, cursor, len(initial))
	position("after-kill", 4, 4)

	// Re-deliver the identical event with a larger current subscriber watermark.
	// It must leave even the unfinished cursor and the original upper bound intact.
	second := startFanoutChild(t, ctx, run, old.EventID, "-")
	send(ctx, old)
	position("pending-replay", 5, 5)
	if checkRestartJob(t, db, old, added-1, cursor, false) != job || !maps.Equal(initial, rows(old, page, read.ReceiverID)) {
		t.Fatal("pending replay reset progress or changed the first page")
	}
	second.pages(t, old, 2*messageFanoutShards-1, cursor)
	completed := checkRestartJob(t, db, old, added-1, 0, true)
	if completed.CreatedAt != job.CreatedAt {
		t.Fatal("restart replaced the original job")
	}
	t.Logf("recovered=%s pid=%d elapsed=%s resumed_after=%d", time.Now().UTC().Format(time.RFC3339Nano), second.cmd.Process.Pid, time.Since(killed), cursor)
	var oldIDs, newIDs []uint64
	for id := base; id <= added; id++ {
		if id != removed {
			newIDs = append(newIDs, id)
			if id != renewed && id != added {
				oldIDs = append(oldIDs, id)
			}
		}
	}
	delivered := rows(old, oldIDs, read.ReceiverID)
	for id, m := range initial {
		if delivered[id] != m {
			t.Fatalf("recovery changed notification for receiver=%d", id)
		}
	}
	send(ctx, old)
	position("completed-replay", 6, 6)
	second.pages(t, old, 0, 0)
	if checkRestartJob(t, db, old, added-1, 0, true) != completed {
		t.Fatal("completed replay changed the job")
	}
	next := post()
	if next.TargetID <= old.TargetID {
		t.Fatal("publication did not advance past the new subscription cutoffs")
	}
	requireRestartOK(t, s.publishNextMessages(ctx, writer))
	position("new-post", 7, 7)
	checkRestartJob(t, db, next, added, 0, false)
	rows(next, nil, 0)
	second.pages(t, next, 2*messageFanoutShards, 0)
	requireRestartOK(t, second.input.Close())
	for second.output.Scan() {
		t.Log(second.output.Text())
	}
	requireRestartOK(t, second.output.Err())
	requireRestartOK(t, second.cmd.Wait())
	position("drained", 7, 7)
	checkEmpty()
	checkRestartJob(t, db, next, added, 0, true)
	if checkRestartJob(t, db, old, added-1, 0, true) != completed {
		t.Fatal("new publication changed the completed job")
	}
	var jobs, shards int
	events := []string{before.EventID, old.EventID, after.EventID, next.EventID}
	requireRestartOK(t, db.Raw(`SELECT (SELECT COUNT(*) FROM social_message_fanout_jobs WHERE event_id IN ?),
		(SELECT COUNT(*) FROM social_message_fanout_shards WHERE event_id IN ?)`, events, events).Row().Scan(&jobs, &shards))
	if jobs != 2 || shards != jobs*messageFanoutShards {
		t.Fatalf("unexpected totals jobs=%d shards=%d", jobs, shards)
	}
	fresh := rows(next, newIDs, 0)
	if !maps.Equal(delivered, rows(old, oldIDs, read.ReceiverID)) || ordinary(before) != like || ordinary(after) != comment {
		t.Fatal("duplicate or later publication changed a previous notification")
	}
	t.Logf("fanout restart pacing=%t", s.messageFanoutPacing)
	t.Logf("PASS fanout_restart ordinary=2/2 old=%d/%d new=%d/%d preserved=%d read=1 jobs=%d shards=%d pending=0 outbox=0 duplicates=0 ineligible=0 conflicts=1 committed=7 end=7 lag=0",
		len(delivered), len(oldIDs), len(fresh), len(newIDs), len(initial), jobs, shards)
}

type restartJob struct {
	CreatedAt       time.Time
	CompletedAt     sql.NullTime
	ShardCount      int
	RemainingShards int
}

func checkRestartJob(t *testing.T, db *gorm.DB, event messageEvent, end, cursor uint64, done bool) restartJob {
	t.Helper()
	var job restartJob
	requireRestartOK(t, db.Table("social_message_fanout_jobs").Where("event_id=? AND sender_id=? AND target_id=? AND end_receiver=?",
		event.EventID, event.SenderID, event.TargetID, end).Take(&job).Error)
	var shards []struct {
		Shard        int
		LastReceiver uint64
		DueAt        sql.NullTime
		Attempts     int
	}
	requireRestartOK(t, db.Table("social_message_fanout_shards").Where("event_id=?", event.EventID).Order("shard").Find(&shards).Error)
	remaining := messageFanoutShards
	if done {
		remaining = 0
	}
	if job.CreatedAt.IsZero() || job.ShardCount != messageFanoutShards || job.RemainingShards != remaining || job.CompletedAt.Valid != done || len(shards) != messageFanoutShards {
		t.Fatalf("invalid job: remaining=%d completed=%t shards=%d", job.RemainingShards, job.CompletedAt.Valid, len(shards))
	}
	for i, sh := range shards {
		var last uint64
		if done {
			// The last original subscriber on every shard stays subscribed.
			last = end - (end-uint64(i))%messageFanoutShards
		} else if uint64(i) == cursor%messageFanoutShards {
			last = cursor
		}
		if sh.Shard != i || sh.LastReceiver != last || sh.DueAt.Valid == done || sh.Attempts != 0 {
			t.Fatalf("shard=%d cursor=%d want=%d pending=%t attempts=%d", sh.Shard, sh.LastReceiver, last, sh.DueAt.Valid, sh.Attempts)
		}
	}
	return job
}

func fanoutRestartService(t *testing.T, ctx context.Context) (*Service, string) {
	t.Helper()
	broker := os.Getenv("HMDP_MESSAGE_RESTART_BROKER")
	host, port, err := net.SplitHostPort(broker)
	n, numberErr := strconv.Atoi(port)
	dsn := os.Getenv("HMDP_MESSAGE_FANOUT_TEST_DSN")
	addr := os.Getenv("HMDP_SOCIAL_TEST_REDIS_ADDR")
	password := os.Getenv("MYSQL_PASSWORD")
	if err != nil || numberErr != nil || host != "127.0.0.1" || n < 1027 || n > 65535 ||
		os.Getenv("SOCIAL_HOT_INTEGRATION") != "1" || os.Getenv("KAFKA_BROKERS") != broker ||
		os.Getenv("MYSQL_DATABASE") != "hmdp_social" || os.Getenv("MYSQL_USER") != "hmdp_social" || password == "" ||
		dsn != fmt.Sprintf("hmdp_social:%s@tcp(127.0.0.1:%d)/hmdp_social?parseTime=true", password, n-2) ||
		addr != fmt.Sprintf("127.0.0.1:%d", n-1) || os.Getenv("HMDP_SOCIAL_TEST_REDIS_DB") != "1" {
		t.Fatal("requires the isolated stage7 broker, worker-free Social 030 schema and Redis DB 1")
	}
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{Logger: logger.Discard})
	if err != nil {
		t.Fatalf("open Social database: %T", err)
	}
	pool, err := db.DB()
	requireRestartOK(t, err)
	t.Cleanup(func() { pool.Close() })
	cache := redis.NewClient(&redis.Options{Addr: addr, Password: os.Getenv("HMDP_SOCIAL_TEST_REDIS_PASSWORD"), DB: 1, ContextTimeoutEnabled: true})
	t.Cleanup(func() { cache.Close() })
	requireRestartOK(t, cache.Ping(ctx).Err())
	s := New(db, cache, slog.Default())
	s.EnableProfileProjection()
	requireRestartOK(t, s.EnableMessageFanoutWithPacing(ctx, fanoutTestPacing(t)))
	return s, broker
}

type fanoutChild struct {
	cmd    *exec.Cmd
	input  io.WriteCloser
	output *bufio.Scanner
}

func startFanoutChild(t *testing.T, ctx context.Context, run, first, pause string) *fanoutChild {
	t.Helper()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestMessageFanoutRestart$", "-test.timeout=100s", "--", "fanout-worker", run, first, pause)
	cmd.Env = append(os.Environ(), "GORACE=halt_on_error=1")
	cmd.Stderr = os.Stderr
	input, err := cmd.StdinPipe()
	requireRestartOK(t, err)
	output, err := cmd.StdoutPipe()
	requireRestartOK(t, err)
	requireRestartOK(t, cmd.Start())
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})
	return &fanoutChild{cmd, input, bufio.NewScanner(output)}
}

func (c *fanoutChild) await(t *testing.T, marker string) {
	t.Helper()
	for c.output.Scan() {
		if c.output.Text() == marker {
			return
		}
		t.Log(c.output.Text())
	}
	t.Fatalf("worker exited before %q: %v", marker, c.output.Err())
}

func (c *fanoutChild) command(t *testing.T, command string) {
	t.Helper()
	_, err := fmt.Fprintln(c.input, command)
	requireRestartOK(t, err)
}

func (c *fanoutChild) pages(t *testing.T, e messageEvent, count int, resume uint64) {
	t.Helper()
	c.command(t, fmt.Sprintf("%s %d %d", e.EventID, count, resume))
	c.await(t, "pages-ok")
}

// Inspect the actual consume warning without forwarding payloads to the
// integration log. Only the topic, partition and offset may be attached.
type fanoutConflictLog struct {
	slog.Handler
	topic            string
	invalid, retries atomic.Int32
}

func (h *fanoutConflictLog) Handle(ctx context.Context, r slog.Record) error {
	switch r.Message {
	case "retry social Kafka event":
		h.retries.Add(1)
	case "invalid social Kafka event":
		attrs := make(map[string]any)
		r.Attrs(func(a slog.Attr) bool {
			attrs[a.Key] = a.Value.Any()
			return true
		})
		if r.Level != slog.LevelWarn || r.NumAttrs() != 3 || attrs["topic"] != h.topic ||
			attrs["partition"] != int64(0) || attrs["offset"] != int64(2) {
			h.invalid.Store(-1)
		} else {
			h.invalid.Add(1)
		}
	default:
		return h.Handler.Handle(ctx, r)
	}
	return nil
}

// Only the test controls when the SQL poller can run. The Kafka reader and
// page transactions use the same service and group across both generations.
func runFanoutChild(t *testing.T, parent context.Context, s *Service, broker, run, first, pause string) {
	ctx, cancel := context.WithCancel(parent)
	topic := "stage7-fanout-" + run
	audit := &fanoutConflictLog{Handler: s.logger.Handler(), topic: topic}
	s.logger = slog.New(audit)
	reader := kafka.NewReader(kafka.ReaderConfig{Brokers: []string{broker}, Topic: topic, GroupID: topic + "-group",
		StartOffset: kafka.FirstOffset, MaxWait: 500 * time.Millisecond})
	release := make(chan struct{})
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		s.consume(ctx, reader, socialStream{topic: topic, handle: func(ctx context.Context, raw []byte) error {
			var e messageEvent
			if err := json.Unmarshal(raw, &e); err != nil || (first != "" && e.EventID != first) {
				t.Error("unexpected first Kafka event or malformed payload")
				cancel()
				return errInvalidSocialEvent
			}
			first = ""
			err := s.handleMessage(ctx, raw)
			if err == nil && e.EventID == pause {
				fmt.Println("enqueued")
				select {
				case <-release:
				case <-ctx.Done():
				}
			}
			return err
		}})
	}()
	defer func() {
		cancel()
		<-stopped
		requireRestartOK(t, reader.Close())
	}()
	scanner := bufio.NewScanner(os.Stdin)
	for scanner.Scan() {
		if scanner.Text() == "ack" {
			close(release)
			continue
		}
		var event string
		var count int
		var resume uint64
		_, err := fmt.Sscan(scanner.Text(), &event, &count, &resume)
		requireRestartOK(t, err)
		// The first process is killed, so verify the warning before releasing
		// its first page. Replayed valid events must never emit this warning.
		var wantInvalid int32
		if pause != "-" {
			wantInvalid = 1
		}
		if audit.invalid.Load() != wantInvalid || audit.retries.Load() != 0 {
			t.Fatalf("unexpected Kafka warning or retry: invalid=%d retries=%d", audit.invalid.Load(), audit.retries.Load())
		}
		for i := range count {
			p, err := s.messageFanoutStep(ctx)
			for errors.Is(err, gorm.ErrRecordNotFound) && ctx.Err() == nil {
				wait(ctx, 10*time.Millisecond)
				p, err = s.messageFanoutStep(ctx)
			}
			requireRestartOK(t, err)
			requireRestartOK(t, p.CacheErr)
			if p.EventID != event || !p.Inserted || p.Last <= p.After || p.JobDone != (count > 1 && i == count-1) ||
				(count == 1 && (p.After != 0 || p.Viewers != messageBatchSize || p.ShardDone)) {
				t.Fatalf("unexpected page=%d shard=%d after=%d last=%d done=%t", i, p.Shard, p.After, p.Last, p.JobDone)
			}
			if resume != 0 && p.After == resume {
				resume = 0
			}
		}
		if resume != 0 {
			t.Fatalf("no page resumed from cursor=%d", resume)
		}
		if count != 1 {
			if _, err := s.messageFanoutStep(ctx); !errors.Is(err, gorm.ErrRecordNotFound) {
				t.Fatalf("expected empty fanout queue, got %v", err)
			}
		}
		fmt.Println("pages-ok")
	}
	requireRestartOK(t, scanner.Err())
}

package social

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func TestMessageFanoutSpacing(t *testing.T) {
	plain, paced := &Service{}, &Service{messageFanoutPacing: true}
	if paced.messagePageDelay(1, 0, false) != 0 || paced.messagePageDelay(1, 0, true) != 0 {
		t.Fatal("single shard should have no delay")
	}
	for i, ms := range []int{180, 185, 191, 197, 202, 208, 214, 220} {
		if plain.messagePageDelay(8, uint8(i), false) != 0 || plain.messagePageDelay(8, uint8(i), true) != 0 ||
			paced.messagePageDelay(8, uint8(i), false) != time.Duration(ms)*time.Millisecond || paced.messagePageDelay(8, uint8(i), true) != 0 {
			t.Fatalf("unexpected page spacing on shard %d", i)
		}
	}
}

func TestMessageFanoutSchema(t *testing.T) {
	for _, expression := range []string{
		"MOD(user_id, 8)", "mod(`user_id`,8)", " (((`user_id` % 8))) ", "user_id%8", "mod((user_id), (8))",
	} {
		for _, extra := range []string{"VIRTUAL GENERATED", "STORED GENERATED"} {
			if !validMessageShard(extra, expression) {
				t.Errorf("rejected %s %q", extra, expression)
			}
		}
	}
	for _, expression := range []string{
		"", "MOD(user_id, 16)", "(`user_id` % 16)", "mod(follow_user_id,8)", "mod(user_id,8)+1",
		"user_id%80", "user_id%8%4", "mod(user_id,8.5)", "mod(`user_id `,8)", "((user_id%8)",
	} {
		if validMessageShard("VIRTUAL GENERATED", expression) {
			t.Errorf("accepted incompatible message_shard %q", expression)
		}
	}
	for _, extra := range []string{"", "DEFAULT_GENERATED", "auto_increment"} {
		if validMessageShard(extra, "MOD(user_id,8)") {
			t.Errorf("accepted non-generated column %q", extra)
		}
	}
	indexes := requiredMessageFanoutIndexes
	if err := validateMessageFanoutIndexes(indexes[:]); err != nil {
		t.Fatal(err)
	}
	for i, index := range indexes {
		bad := indexes
		bad[i].NonUnique = 1 - index.NonUnique
		if validateMessageFanoutIndexes(bad[:]) == nil {
			t.Errorf("accepted incorrect uniqueness on %s", index.Name)
		}
		columns := strings.Split(index.ColumnList, ",")
		if len(columns) > 1 {
			columns[0], columns[1] = columns[1], columns[0]
			bad = indexes
			bad[i].ColumnList = strings.Join(columns, ",")
			if validateMessageFanoutIndexes(bad[:]) == nil {
				t.Errorf("accepted reordered columns on %s", index.Name)
			}
		}
	}
}

type messagePageHook struct {
	t     *testing.T
	calls int
}

func (h *messagePageHook) DialHook(next redis.DialHook) redis.DialHook          { return next }
func (h *messagePageHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook { return next }
func (h *messagePageHook) ProcessPipelineHook(redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		h.calls++
		deadline, ok := ctx.Deadline()
		if !ok || time.Until(deadline) > messageCacheTimeout || ctx.Err() != nil || len(cmds) != messageBatchSize {
			h.t.Fatalf("unexpected cache timeout or batch size: %v %d", ctx.Err(), len(cmds))
		}
		for i, cmd := range cmds {
			id := uint64(i + 1)
			args := cmd.Args()
			if len(args) != 3 || args[0] != "del" || args[1] != messageCacheKey(id, "first") || args[2] != messageCacheKey(id, "unread") {
				h.t.Fatalf("unexpected invalidation: %v", args)
			}
		}
		if h.calls == 1 {
			return context.DeadlineExceeded
		}
		return nil
	}
}

func TestMessageFanoutCachePipeline(t *testing.T) {
	client := redis.NewClient(&redis.Options{})
	defer client.Close()
	hook := &messagePageHook{t: t}
	client.AddHook(hook)
	s := New(nil, client, nil)
	ids := make([]uint64, messageBatchSize)
	for i := range ids {
		ids[i] = uint64(i + 1)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := s.invalidateMessagePage(ctx, ids); err != nil || hook.calls != 2 {
		t.Fatalf("page invalidations=%d error=%v", hook.calls, err)
	}
}

// Shared deployments can exercise the page boundaries without 030 or a DB.
func TestMessageFanoutSimulation(t *testing.T) {
	s := New(nil, nil, nil)
	if s.messageFanoutWorkers != 0 || s.EnableMessageFanout(t.Context()) == nil ||
		s.EnqueueMessageFanout(t.Context(), messageEvent{}) == nil {
		t.Fatal("disabled fanout reached the database")
	}
	for _, stride := range []uint64{1, messageFanoutShards} {
		for _, n := range []int{0, 1, 256, 257, 2048, 10000, 100000} {
			var shards [messageFanoutShards][]uint64
			end := uint64(n) * stride
			for id := stride; id <= end; id += stride {
				i := id % messageFanoutShards
				shards[i] = append(shards[i], id)
			}
			seen := make(map[uint64]bool, n)
			for _, rest := range shards {
				var cursor uint64
				for {
					page := rest[:min(len(rest), messageBatchSize)]
					last, done := messagePageCursor(cursor, end, page)
					for _, id := range page {
						if id <= cursor || id > last || seen[id] {
							t.Fatalf("cursor=%d last=%d invalid receiver=%d", cursor, last, id)
						}
						seen[id] = true
					}
					if done {
						break
					}
					if last <= cursor || len(page) != messageBatchSize {
						t.Fatal("cursor failed to advance")
					}
					cursor, rest = last, rest[len(page):]
				}
			}
			if len(seen) != n {
				t.Fatalf("stride=%d delivered=%d want=%d", stride, len(seen), n)
			}
		}
	}
}

func fanoutTestPacing(t *testing.T) bool {
	t.Helper()
	switch os.Getenv("SOCIAL_HOT_MESSAGE_FANOUT_PACING") {
	case "", "off":
		return false
	case "on":
		return true
	default:
		t.Fatal("invalid test pacing mode")
		return false
	}
}

func TestMessageFanoutMySQL(t *testing.T) {
	dsn := os.Getenv("HMDP_MESSAGE_FANOUT_TEST_DSN")
	if dsn == "" {
		t.Skip("requires a worker-free Social-only database with migration 030")
	}
	ctx, stop := context.WithTimeout(t.Context(), 30*time.Second)
	defer stop()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{Logger: logger.Discard})
	if err != nil {
		t.Fatalf("open isolated Social database: %T", err)
	}
	pool, err := db.DB()
	must(err)
	defer pool.Close()
	pool.SetMaxOpenConns(4)
	pacing := fanoutTestPacing(t)
	db = db.WithContext(ctx)
	service := func() *Service {
		t.Helper()
		s := New(db, nil, slog.Default())
		s.EnableProfileProjection()
		must(s.EnableMessageFanoutWithPacing(ctx, pacing))
		if s.messageFanoutWorkers != 1 || s.messageFanoutPacing != pacing {
			t.Fatal("unexpected fanout concurrency or pacing mode")
		}
		return s
	}
	s := service()
	exec := func(query string, args ...any) {
		t.Helper()
		must(db.Exec(query, args...).Error)
	}
	check := func(want int, query string, args ...any) {
		t.Helper()
		var n int
		must(db.Raw(query, args...).Row().Scan(&n))
		if n != want {
			t.Fatalf("got %d want %d for %s", n, want, query)
		}
	}
	check(0, "SELECT COUNT(*) FROM social_message_fanout_shards WHERE due_at IS NOT NULL")
	author := uint64(time.Now().UnixNano())
	run := rand.Text()
	old := messageEvent{EventID: run + "-old", SenderID: author, TargetID: 9, Type: "special_post"}
	next := messageEvent{EventID: run + "-next", SenderID: author, TargetID: 10, Type: "special_post"}
	empty := messageEvent{EventID: run + "-empty", SenderID: author + 1, TargetID: 11, Type: "special_post"}
	direct := messageEvent{EventID: run + "-direct", SenderID: author, ReceiverID: 8, TargetID: 9, Type: "like"}
	events := []string{old.EventID, next.EventID, empty.EventID, direct.EventID}
	defer db.Exec("DELETE FROM social_special_follows WHERE follow_user_id = ?", author)
	defer db.Exec("DELETE FROM social_notifications WHERE event_id IN ?", events)
	defer db.Exec("DELETE FROM social_message_fanout_jobs WHERE event_id IN ?", events)
	defer db.Exec("DELETE FROM social_message_fanout_shards WHERE event_id IN ?", events)
	// One skewed shard, seven short shards. Keep the last three on page two.
	exec(`INSERT INTO social_special_follows (user_id,follow_user_id,since_blog_id)
		WITH RECURSIVE n AS (SELECT 1 AS i UNION ALL SELECT i+1 FROM n WHERE i < 259)
		SELECT i*8,?,8 FROM n UNION ALL SELECT i,?,8 FROM n WHERE i < 8`, author, author)
	check(259, "SELECT COUNT(*) FROM social_special_follows WHERE follow_user_id = ? AND message_shard = 0", author)
	raw, err := json.Marshal(old)
	must(err)
	injected := errors.New("injected fanout transaction rollback")
	var failCreate, failPage atomic.Bool
	must(db.Callback().Create().Before("gorm:create").Register("test:fanout_create", func(tx *gorm.DB) {
		if tx.Statement.Table == "social_message_fanout_shards" && failCreate.Swap(false) {
			tx.AddError(injected)
		}
	}))
	must(db.Callback().Raw().After("gorm:raw").Register("test:fanout_page", func(tx *gorm.DB) {
		if strings.HasPrefix(tx.Statement.SQL.String(), "UPDATE social_message_fanout_shards SET last_receiver") && failPage.Swap(false) {
			tx.AddError(injected)
		}
	}))
	failCreate.Store(true)
	if err := s.handleMessage(ctx, raw); !errors.Is(err, injected) {
		t.Fatalf("enqueue rollback: %v", err)
	}
	check(0, "SELECT COUNT(*) FROM social_message_fanout_jobs WHERE event_id = ?", old.EventID)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err := s.handleMessage(canceled, raw); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled enqueue: %v", err)
	}
	errs := make(chan error, 3)
	for range cap(errs) {
		go func() { errs <- s.handleMessage(ctx, raw) }()
	}
	for range cap(errs) {
		must(<-errs)
	}
	check(8, "SELECT COUNT(*) FROM social_message_fanout_shards WHERE event_id = ?", old.EventID)
	check(0, "SELECT COUNT(*) FROM social_notifications WHERE event_id = ?", old.EventID)
	badTarget, badSender := old, old
	badTarget.TargetID++
	badSender.SenderID++
	handle := func(e messageEvent) error {
		t.Helper()
		body, err := json.Marshal(e)
		must(err)
		return s.handleMessage(ctx, body)
	}
	for _, conflict := range []messageEvent{badTarget, badSender} {
		if err := s.EnqueueMessageFanout(ctx, conflict); !errors.Is(err, errMessageFanoutConflict) {
			t.Fatalf("conflicting replay: %v", err)
		}
		if err := handle(conflict); !errors.Is(err, errInvalidSocialEvent) {
			t.Fatalf("payload conflict would stall the partition: %v", err)
		}
	}
	must(handle(direct))
	check(1, "SELECT COUNT(*) FROM social_notifications WHERE event_id = ?", direct.EventID)
	check(0, "SELECT COUNT(*) FROM social_message_fanout_jobs WHERE event_id = ?", direct.EventID)
	check(1, "SELECT COUNT(*) FROM social_message_fanout_jobs WHERE event_id=? AND sender_id=? AND target_id=? AND remaining_shards=8", old.EventID, author, old.TargetID)
	exec("UPDATE social_message_fanout_jobs SET remaining_shards = 0 WHERE event_id = ?", old.EventID)
	for _, e := range []messageEvent{old, badSender} {
		if err := handle(e); err == nil || errors.Is(err, errInvalidSocialEvent) {
			t.Fatalf("job-state failure would be acknowledged: %v", err)
		}
	}
	exec("UPDATE social_message_fanout_jobs SET remaining_shards = 8 WHERE event_id = ?", old.EventID)

	// Hold the oldest row from another connection. A poller must still commit.
	lock := db.Begin()
	must(lock.Error)
	var shard int
	must(lock.Raw("SELECT shard FROM social_message_fanout_shards WHERE event_id = ? AND shard = 0 FOR UPDATE", old.EventID).Row().Scan(&shard))
	page, err := s.messageFanoutStep(ctx)
	must(lock.Rollback().Error)
	must(err)
	if page.Shard == 0 || page.Viewers != 1 || !page.ShardDone || page.JobDone {
		t.Fatalf("SKIP LOCKED did not advance a short shard: %+v", page)
	}
	if _, err := s.messageFanoutStep(canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled page: %v", err)
	}
	failPage.Store(true)
	page, err = s.messageFanoutStep(ctx)
	if !errors.Is(err, injected) || page.Shard != 0 || page.Inserted || page.Last != 0 || !page.Committed.IsZero() {
		t.Fatalf("rolled back page reported progress: %+v %v", page, err)
	}
	check(1, "SELECT COUNT(*) FROM social_notifications WHERE event_id = ?", old.EventID)
	check(1, "SELECT COUNT(*) FROM social_message_fanout_shards WHERE event_id = ? AND shard=0 AND last_receiver=0 AND attempts=1", old.EventID)
	exec("UPDATE social_message_fanout_shards SET due_at = '2001-01-01' WHERE event_id = ? AND shard=0", old.EventID)
	// A partially delivered event from an older Worker must keep its original ID,
	// creation timestamp and read state when a shard encounters it again.
	exec(`INSERT INTO social_notifications(receiver_id,sender_id,target_id,type,event_id,is_read)
		VALUES(8,?,9,'special_post',?,1)`, author, old.EventID)
	read := func() Message {
		t.Helper()
		var m Message
		must(db.Table("social_notifications").Where("event_id=? AND receiver_id=8", old.EventID).Take(&m).Error)
		return m
	}
	before := read()
	// Use the database clock on both sides of the cursor change, so a
	// slow COMMIT or time zone difference cannot invalidate the bounds.
	var earliest int64
	must(db.Raw("SELECT TIMESTAMPDIFF(MICROSECOND,'1970-01-01',CURRENT_TIMESTAMP(6))").Row().Scan(&earliest))
	page, err = s.messageFanoutStep(ctx)
	must(err)
	if page.Shard != 0 || page.After != 0 || page.Last != 2048 || page.Viewers != 256 || !page.Inserted || page.ShardDone ||
		page.Committed.Before(page.Started) || page.Finished.Before(page.Committed) || read() != before {
		t.Fatalf("incorrect committed page: %+v", page)
	}
	var delay int64
	if pacing {
		delay = 180000
	}
	if page.DelayUS != delay {
		t.Fatalf("incorrect first-page delay %d, want %d", page.DelayUS, delay)
	}
	t.Logf("fanout pacing=%t first_page_delay_us=%d", pacing, delay)
	check(1, `SELECT COUNT(*) FROM social_message_fanout_shards WHERE event_id=? AND shard=0
		AND TIMESTAMPDIFF(MICROSECOND,'1970-01-01',due_at) >= ?
		AND TIMESTAMPDIFF(MICROSECOND,CURRENT_TIMESTAMP(6),due_at) <= ?`, old.EventID, earliest+delay, delay)
	must(s.deferMessageShard(ctx, messageShard{EventID: old.EventID}))
	check(1, "SELECT COUNT(*) FROM social_message_fanout_shards WHERE event_id = ? AND shard=0 AND last_receiver=2048 AND attempts=0", old.EventID)
	exec("DELETE FROM social_special_follows WHERE follow_user_id = ? AND user_id IN (2056,2064)", author)
	exec("INSERT INTO social_special_follows (user_id,follow_user_id,since_blog_id) VALUES (2064,?,9),(2080,?,9)", author, author)
	restarted := service()
	must(restarted.handleMessage(ctx, raw))
	must(restarted.EnqueueMessageFanout(ctx, next))
	must(restarted.EnqueueMessageFanout(ctx, empty))
	var workers sync.WaitGroup
	var completed atomic.Int32
	for range cap(errs) {
		workers.Go(func() {
			for {
				p, err := restarted.messageFanoutStep(ctx)
				if errors.Is(err, gorm.ErrRecordNotFound) {
					if completed.Load() < 3 && ctx.Err() == nil {
						wait(ctx, 10*time.Millisecond)
						continue
					}
					errs <- nil
					return
				}
				if err != nil {
					errs <- err
					return
				}
				if p.JobDone {
					completed.Add(1)
				}
			}
		})
	}
	workers.Wait()
	for range cap(errs) {
		must(<-errs)
	}
	if completed.Load() != 3 {
		t.Fatalf("completed=%d want=3", completed.Load())
	}
	must(restarted.handleMessage(ctx, raw))
	if _, err := restarted.messageFanoutStep(ctx); !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("completed replay requeued work: %v", err)
	}
	check(3, "SELECT COUNT(*) FROM social_message_fanout_jobs WHERE event_id IN ? AND remaining_shards=0 AND completed_at IS NOT NULL", events)
	check(17, "SELECT COUNT(*) FROM social_message_fanout_shards WHERE event_id IN ? AND due_at IS NULL AND attempts=0", events)
	check(1, "SELECT COUNT(*) FROM social_message_fanout_jobs WHERE event_id=? AND end_receiver=0 AND shard_count=1", empty.EventID)
	check(0, "SELECT COUNT(*) FROM social_notifications WHERE event_id = ?", empty.EventID)
	check(264, "SELECT COUNT(*) FROM social_notifications WHERE event_id = ?", old.EventID)
	check(0, "SELECT COUNT(*) FROM social_notifications WHERE event_id = ? AND receiver_id IN (2056,2064,2080)", old.EventID)
	check(1, "SELECT COUNT(*) FROM social_notifications WHERE event_id = ? AND receiver_id=2072", old.EventID)
	check(266, "SELECT COUNT(*) FROM social_notifications WHERE event_id = ?", next.EventID)
	check(2, "SELECT COUNT(*) FROM social_notifications WHERE event_id = ? AND receiver_id IN (2064,2080)", next.EventID)
	if !before.IsRead || read() != before {
		t.Fatal("replay changed read notification")
	}

	// The same author's audience crosses the threshold in both directions.
	// Even a single subscriber outside bucket zero must get an asynchronous page.
	smallAuthor := empty.SenderID
	one := messageEvent{EventID: run + "-one", SenderID: smallAuthor, TargetID: 12, Type: "special_post"}
	full := messageEvent{EventID: run + "-256", SenderID: smallAuthor, TargetID: 13, Type: "special_post"}
	large := messageEvent{EventID: run + "-257", SenderID: smallAuthor, TargetID: 14, Type: "special_post"}
	layouts := []string{one.EventID, full.EventID, large.EventID}
	defer db.Exec("DELETE FROM social_special_follows WHERE follow_user_id = ?", smallAuthor)
	defer db.Exec("DELETE FROM social_notifications WHERE event_id IN ?", layouts)
	defer db.Exec("DELETE FROM social_message_fanout_jobs WHERE event_id IN ?", layouts)
	defer db.Exec("DELETE FROM social_message_fanout_shards WHERE event_id IN ?", layouts)
	exec("INSERT INTO social_special_follows (user_id,follow_user_id,since_blog_id) VALUES (7,?,11)", smallAuthor)
	must(handle(one))
	check(0, "SELECT COUNT(*) FROM social_notifications WHERE event_id=?", one.EventID)
	page, err = restarted.messageFanoutStep(ctx)
	must(err)
	if page.EventID != one.EventID || page.Shard != 0 || page.Viewers != 1 || page.Last != 7 || !page.Inserted || !page.JobDone {
		t.Fatalf("single subscriber page: %+v", page)
	}
	exec("UPDATE social_notifications SET is_read=1 WHERE receiver_id=7 AND event_id=?", one.EventID)
	var original Message
	must(db.Table("social_notifications").Where("event_id=?", one.EventID).Take(&original).Error)
	exec(`INSERT INTO social_special_follows (user_id,follow_user_id,since_blog_id)
		WITH RECURSIVE n AS (SELECT 1 AS i UNION ALL SELECT i+1 FROM n WHERE i < 256)
		SELECT i,?,12 FROM n WHERE i<>7`, smallAuthor)
	must(handle(full))
	exec("INSERT INTO social_special_follows (user_id,follow_user_id,since_blog_id) VALUES (257,?,13)", smallAuthor)
	must(handle(one))
	must(handle(full))
	check(1, "SELECT COUNT(*) FROM social_message_fanout_jobs WHERE event_id=? AND shard_count=1 AND end_receiver=256 AND remaining_shards=1", full.EventID)
	page, err = restarted.messageFanoutStep(ctx)
	must(err)
	if page.EventID != full.EventID || page.Viewers != 256 || page.Last != 256 || !page.JobDone {
		t.Fatalf("exact page with new subscriber: %+v", page)
	}
	check(256, "SELECT COUNT(*) FROM social_notifications WHERE event_id=? AND receiver_id<=256", full.EventID)
	must(handle(large))
	exec("DELETE FROM social_special_follows WHERE follow_user_id=? AND user_id=257", smallAuthor)
	must(handle(large))
	check(1, "SELECT COUNT(*) FROM social_message_fanout_jobs WHERE event_id=? AND shard_count=8 AND end_receiver=257 AND remaining_shards=8", large.EventID)
	for i := range messageFanoutShards {
		page, err = restarted.messageFanoutStep(ctx)
		must(err)
		if page.EventID != large.EventID || page.Viewers != 32 || !page.ShardDone || page.JobDone != (i == messageFanoutShards-1) {
			t.Fatalf("incorrect page after audience shrank: %+v", page)
		}
	}
	check(256, "SELECT COUNT(*) FROM social_notifications WHERE event_id=? AND receiver_id<=256", large.EventID)
	check(10, "SELECT COUNT(*) FROM social_message_fanout_shards WHERE event_id IN ? AND due_at IS NULL", layouts)
	var preserved Message
	must(db.Table("social_notifications").Where("event_id=?", one.EventID).Take(&preserved).Error)
	if !original.IsRead || preserved != original {
		t.Fatal("single-shard replay changed the original notification")
	}
	if _, err := restarted.messageFanoutStep(ctx); !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("queue not drained: %v", err)
	}
}

package social

import (
	"context"
	"crypto/rand"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

type groupReader struct {
	queue     []kafka.Message
	acks      []int64
	beforeAck func(int64) error
	deadlines []time.Time
}

func (r *groupReader) FetchMessage(ctx context.Context) (kafka.Message, error) {
	if at, ok := ctx.Deadline(); ok {
		r.deadlines = append(r.deadlines, at)
	}
	if len(r.queue) == 0 {
		<-ctx.Done()
		return kafka.Message{}, ctx.Err()
	}
	m := r.queue[0]
	r.queue = r.queue[1:]
	return m, nil
}

func (r *groupReader) CommitMessages(_ context.Context, messages ...kafka.Message) error {
	if len(messages) != 1 {
		panic("Kafka offsets must be committed individually")
	}
	at := messages[0].Offset
	r.acks = append(r.acks, at)
	if r.beforeAck != nil {
		return r.beforeAck(at)
	}
	return nil
}

func groupRecord(offset int64, e messageEvent) kafka.Message {
	raw, err := json.Marshal(e)
	if err != nil {
		panic(err)
	}
	return kafka.Message{Topic: messageTopic, Offset: offset, Time: time.Now(), Key: []byte(e.EventID), Value: raw}
}

func groupLike(id string) messageEvent {
	return messageEvent{EventID: id, Type: "like", SenderID: 9, ReceiverID: 12, TargetID: 33}
}

func TestMessageGroupBoundaries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		from := groupRecord(1, groupLike("1"))
		second := groupRecord(2, groupLike("2"))
		third := groupRecord(3, groupLike("3"))
		special := groupLike("special")
		special.Type, special.ReceiverID = "special_post", 0
		other := third
		other.Partition++
		for _, boundary := range []kafka.Message{
			groupRecord(3, special), other, groupRecord(4, groupLike("gap")), groupRecord(1, groupLike("older")),
			{Topic: messageTopic, Offset: 3, Value: []byte(`{"eventId":"x","type":"special_post","targetId":2,"senderId":1}`)},
			{Topic: messageTopic, Offset: 3, Value: []byte(`{"eventId":"x","type":"like","receiverId":1,"targetId":2,"senderId":1}`)},
			{Topic: messageTopic, Offset: 3, Value: []byte(strings.Repeat(" ", 2049))},
		} {
			r := &groupReader{queue: []kafka.Message{from, second, boundary, third}}
			head, err := fetchSocialMessage(ctx, r, nil)
			if err != nil {
				t.Fatal(err)
			}
			group, next, err := collectMessageGroup(ctx, r, nil, head)
			if err != nil || len(group) != 2 || len(r.queue) != 1 || next == nil ||
				next.message.Offset != boundary.Offset || next.message.Partition != boundary.Partition ||
				!slices.Equal(next.message.Value, boundary.Value) {
				t.Fatalf("lost boundary: len=%d pending=%v err=%v", len(group), next != nil, err)
			}
		}
		r := &groupReader{}
		for i := range 9 {
			r.queue = append(r.queue, groupRecord(int64(i), groupLike("same")))
		}
		head, _ := fetchSocialMessage(ctx, r, nil)
		group, next, err := collectMessageGroup(ctx, r, nil, head)
		if err != nil || next != nil || len(group) != 8 || len(r.queue) != 1 || len(r.deadlines) != 7 {
			t.Fatal("incorrect window cap")
		}
		for _, at := range r.deadlines {
			if !at.Equal(head.at.Add(time.Millisecond)) {
				t.Fatal("a fetch extended the deadline")
			}
		}
		head, _ = fetchSocialMessage(ctx, r, nil)
		group, next, err = collectMessageGroup(ctx, r, nil, head)
		if err != nil || next != nil || len(group) != 1 || time.Since(head.at) != time.Millisecond {
			t.Fatal("lone ordinary message not flushed on deadline")
		}
		r.queue = []kafka.Message{from, groupRecord(2, special), third}
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		r.beforeAck = func(offset int64) error {
			if offset == 3 {
				cancel()
			}
			return nil
		}
		var seen []string
		stream := socialStream{topic: messageTopic, handle: func(_ context.Context, raw []byte) error {
			e, _ := decodeMessageEvent(raw)
			seen = append(seen, e.EventID)
			return nil
		}}
		(&Service{}).consumeMessageGroups(ctx, r, stream, nil)
		if !slices.Equal(r.acks, []int64{1, 2, 3}) || !slices.Equal(seen, []string{"1", "special", "3"}) {
			t.Fatal("special post lost or skipped", seen, r.acks)
		}
	})
}

type groupPool struct {
	gorm.ConnPool
	tx *groupTransaction
}

func (p groupPool) BeginTx(ctx context.Context, _ *sql.TxOptions) (gorm.ConnPool, error) {
	return p.tx, ctx.Err()
}

type groupTransaction struct {
	gorm.ConnPool
	fail                  string
	calls                 int
	committed, rolledBack bool
}

func (tx *groupTransaction) Commit() error {
	if tx.fail == "commit" {
		return errors.New("lost transaction reply")
	}
	tx.committed = true
	return nil
}
func (tx *groupTransaction) Rollback() error { tx.rolledBack = true; return nil }
func (tx *groupTransaction) ExecContext(_ context.Context, query string, args ...any) (sql.Result, error) {
	tx.calls++
	if !strings.HasPrefix(query, insertMessageSQL) || !strings.HasSuffix(query, keepMessageSQL) || len(args) != 5 {
		panic("unexpected notification write")
	}
	if tx.calls == 2 {
		if tx.fail == "second" {
			return nil, errors.New("statement failure")
		}
		return driver.RowsAffected(0), nil
	}
	return driver.RowsAffected(1), nil
}

func newGroupDB(t *testing.T, tx *groupTransaction) *gorm.DB {
	t.Helper()
	db, err := gorm.Open(mysql.New(mysql.Config{Conn: groupPool{tx: tx}, SkipInitializeWithVersion: true}),
		&gorm.Config{DisableAutomaticPing: true, Logger: logger.Discard})
	if err != nil {
		t.Fatal(err)
	}
	return db
}

func TestMessageGroupOffsets(t *testing.T) {
	for _, mode := range []string{"ok", "second", "commit", "commit retry", "cancel ack", "cancel fallback"} {
		t.Run(mode, func(t *testing.T) {
			tx := &groupTransaction{fail: mode}
			if mode == "cancel fallback" {
				tx.fail = "second"
			}
			db := newGroupDB(t, tx)
			synctest.Test(t, func(t *testing.T) {
				s := &Service{db: db, logger: slog.Default(), messageFanoutWorkers: 1}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				var group []fetchedMessage
				for i, id := range []string{"a", "a", "b"} {
					event := groupLike(id)
					group = append(group, fetchedMessage{event: event, message: groupRecord(int64(i), event), ordinary: true})
				}
				var handlers []string
				stream := socialStream{topic: messageTopic, handle: func(ctx context.Context, raw []byte) error {
					e, _ := decodeMessageEvent(raw)
					handlers = append(handlers, e.EventID)
					if !tx.rolledBack {
						t.Fatal("replaying a live transaction")
					}
					if mode == "cancel fallback" && len(handlers) == 2 {
						cancel()
						return ctx.Err()
					}
					return nil
				}}
				r := &groupReader{}
				r.beforeAck = func(offset int64) error {
					if !tx.committed && len(handlers) != int(offset)+1 {
						t.Fatal("ack before fallback")
					}
					if offset == 1 && mode == "cancel ack" {
						cancel()
						return ctx.Err()
					}
					if mode == "commit retry" && len(r.acks) == 2 {
						return errors.New("retry")
					}
					return nil
				}
				s.processMessageGroup(ctx, r, stream, group)
				want := []int64{0, 1, 2}
				switch mode {
				case "cancel ack":
					want = []int64{0, 1}
				case "cancel fallback":
					want = []int64{0}
				case "commit retry":
					want = []int64{0, 1, 1, 2}
				}
				if !slices.Equal(r.acks, want) || (tx.committed && len(handlers) != 0) ||
					(!tx.committed && mode != "cancel fallback" && !slices.Equal(handlers, []string{"a", "a", "b"})) ||
					(tx.fail == "second" && tx.calls != 2) || (tx.fail != "second" && tx.calls != 3) {
					t.Fatalf("offsets=%v fallback=%v statements=%d", r.acks, handlers, tx.calls)
				}
			})
		})
	}
}

type groupCacheHook struct {
	t               *testing.T
	tx              *groupTransaction
	failures, calls int
}

func (h *groupCacheHook) DialHook(next redis.DialHook) redis.DialHook { return next }
func (h *groupCacheHook) ProcessHook(redis.ProcessHook) redis.ProcessHook {
	return func(context.Context, redis.Cmder) error {
		h.t.Fatal("unexpected single Redis call")
		return nil
	}
}
func (h *groupCacheHook) ProcessPipelineHook(redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		h.calls++
		want := []uint64{25, 12, 40}
		if !h.tx.committed || ctx.Err() != nil || len(cmds) != len(want) {
			h.t.Fatalf("cache pipeline before commit or wrong size: %d", len(cmds))
		}
		for i, id := range want {
			args := cmds[i].Args()
			if len(args) != 3 || args[0] != "del" || args[1] != messageCacheKey(id, "first") || args[2] != messageCacheKey(id, "unread") {
				h.t.Fatalf("unexpected receiver or keys: %v", args)
			}
		}
		if h.calls <= h.failures {
			return context.DeadlineExceeded
		}
		return nil
	}
}

func TestMessageGroupCache(t *testing.T) {
	for _, tc := range []struct {
		name            string
		failures, calls int
	}{
		{"ok", 0, 1}, {"retry", 1, 2}, {"unavailable", 2, 2}, {"second", 0, 0}, {"commit", 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tx := &groupTransaction{fail: tc.name}
			client := redis.NewClient(&redis.Options{})
			defer client.Close()
			h := &groupCacheHook{t: t, tx: tx, failures: tc.failures}
			client.AddHook(h)
			s := New(newGroupDB(t, tx), client, slog.Default())
			s.messageFanoutWorkers = 1
			var group []fetchedMessage
			// The second write is a replay (RowsAffected=0) and the only one for viewer 12.
			for i, id := range []uint64{25, 12, 25, 40, 40, 25, 40, 25} {
				e := groupLike(string(rune('a' + i)))
				e.ReceiverID = id
				group = append(group, fetchedMessage{event: e, message: groupRecord(int64(i), e), ordinary: true})
			}
			var fallback int
			stream := socialStream{topic: messageTopic, handle: func(context.Context, []byte) error { fallback++; return nil }}
			r := &groupReader{beforeAck: func(offset int64) error {
				if h.calls != tc.calls || (!tx.committed && fallback != int(offset)+1) {
					t.Fatalf("ack %d before invalidation or retry", offset)
				}
				return nil
			}}
			s.processMessageGroup(t.Context(), r, stream, group)
			if !slices.Equal(r.acks, []int64{0, 1, 2, 3, 4, 5, 6, 7}) || h.calls != tc.calls ||
				(tc.calls == 0 && fallback != len(group)) || (tc.calls > 0 && fallback != 0) {
				t.Fatalf("acks=%v cache calls=%d fallback=%d", r.acks, h.calls, fallback)
			}
		})
	}
}

func TestMessageFanoutGroupMySQL(t *testing.T) {
	dsn, addr := os.Getenv("HMDP_MESSAGE_FANOUT_TEST_DSN"), os.Getenv("HMDP_SOCIAL_TEST_REDIS_ADDR")
	if dsn == "" || addr == "" || os.Getenv("HMDP_SOCIAL_TEST_REDIS_DB") != "1" {
		t.Skip("requires isolated stage7 message fanout fixture and Redis DB 1")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("isolated fixture operation failed: %T", err)
		}
	}
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{Logger: logger.Discard})
	must(err)
	pool, err := db.DB()
	must(err)
	defer pool.Close()
	db = db.WithContext(ctx)
	var name string
	must(db.Raw("SELECT DATABASE()").Row().Scan(&name))
	if name != "hmdp_social" {
		t.Fatal("requires worker-free stage7 social schema")
	}
	cache := redis.NewClient(&redis.Options{Addr: addr, Password: os.Getenv("HMDP_SOCIAL_TEST_REDIS_PASSWORD"), DB: 1, ContextTimeoutEnabled: true})
	defer cache.Close()
	viewer := uint64(time.Now().UnixNano())
	keys := []string{messageCacheKey(viewer, "first"), messageCacheKey(viewer, "unread")}
	n, err := cache.Exists(ctx, keys...).Result()
	must(err)
	if n != 0 {
		t.Fatal("existing cache fixture")
	}
	defer func() { must(cache.Del(context.Background(), keys...).Err()) }()
	a, b := groupLike(rand.Text()), groupLike(rand.Text())
	a.ReceiverID, b.ReceiverID = viewer, viewer
	defer func() {
		must(db.Exec("DELETE FROM social_notifications WHERE receiver_id=? AND event_id IN ?", viewer, []string{a.EventID, b.EventID}).Error)
	}()
	group := []fetchedMessage{{event: a}, {event: a}, {event: b}}
	service := func() *Service {
		s := New(db, cache, slog.Default())
		s.EnableProfileProjection()
		must(s.EnableMessageFanout(ctx))
		return s
	}
	s := service()
	writes := 0
	injected := errors.New("rollback after second statement")
	var affected []int64
	must(db.Callback().Raw().After("gorm:raw").Register("test:message-group", func(tx *gorm.DB) {
		if strings.HasPrefix(tx.Statement.SQL.String(), insertMessageSQL) {
			writes++
			affected = append(affected, tx.RowsAffected)
			if writes == 2 {
				tx.AddError(injected)
			}
		}
	}))
	must(s.WarmMessageInbox(ctx, viewer))
	check := func(rows, read int, cacheCount int64) {
		t.Helper()
		var count, seen int
		must(db.Raw("SELECT COUNT(*), COALESCE(SUM(is_read),0) FROM social_notifications WHERE receiver_id=?", viewer).Row().Scan(&count, &seen))
		n, err := cache.Exists(ctx, keys...).Result()
		must(err)
		if count != rows || seen != read || n != cacheCount {
			t.Fatalf("rows=%d read=%d cached=%d", count, seen, n)
		}
	}
	if err := s.persistMessageGroup(ctx, group); !errors.Is(err, injected) {
		t.Fatal("missing rollback")
	}
	check(0, 0, 2)
	must(s.persistMessageGroup(ctx, group))
	check(2, 0, 0)
	if !slices.Equal(affected, []int64{1, 0, 1, 0, 1}) {
		t.Fatal("per-statement insert results", affected)
	}
	var id uint64
	must(db.Raw("SELECT id FROM social_notifications WHERE receiver_id=? AND event_id=?", viewer, a.EventID).Row().Scan(&id))
	must(s.MarkMessageRead(ctx, viewer, id))
	must(s.WarmMessageInbox(ctx, viewer))
	check(2, 1, 2)
	// A new consumer has no memory of the committed group. Replay must
	// preserve the read state and remove both stale keys on duplicate rows.
	restarted := service()
	must(restarted.persistMessageGroup(ctx, group))
	check(2, 1, 0)
	must(restarted.WarmMessageInbox(ctx, viewer))
	must(restarted.handleMessage(ctx, groupRecord(0, a).Value))
	check(2, 1, 0)
	var read bool
	must(db.Raw("SELECT is_read FROM social_notifications WHERE id=? AND event_id=?", id, a.EventID).Row().Scan(&read))
	if !read {
		t.Fatal("replay changed the original read row")
	}
}

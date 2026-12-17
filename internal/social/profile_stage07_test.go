package social

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/profileevent"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/config"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/platform/database"
	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
	"gorm.io/gorm"
)

func TestStage07WarmInbox(t *testing.T) {
	if os.Getenv("HMDP_PROFILE_STAGE07_SOCIAL") != "1" {
		t.Skip("run scripts/stage7-local.sh microservices-db")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cfg := config.Load()
	addr, password := cfg.RedisAddr, cfg.RedisPassword
	if cfg.SocialNotificationRedisAddr != "" {
		addr, password = cfg.SocialNotificationRedisAddr, cfg.SocialNotificationRedisPassword
	}
	cache := redis.NewClient(&redis.Options{Addr: addr, Password: password})
	defer cache.Close()
	const viewer = 11
	if err := cache.Del(ctx, messageCacheKey(viewer, "first"), messageCacheKey(viewer, "unread")).Err(); err != nil {
		t.Fatal(err)
	}
	command := exec.CommandContext(ctx, "go", "run", "./app/social/worker", "warm-social-inbox", "11")
	command.Dir = "../.."
	if output, err := command.CombinedOutput(); err != nil {
		t.Fatalf("warm inbox with Social credentials: %v\n%s", err, output)
	}
	s := New(nil, cache, nil)
	var page MessagePage
	if hit, _ := s.readMessageCache(ctx, viewer, "first", &page); !hit || !page.validFor(viewer) {
		t.Fatal("message first page was not warmed")
	}
	var unread uint64
	if hit, _ := s.readMessageCache(ctx, viewer, "unread", &unread); !hit {
		t.Fatal("unread count was not warmed")
	}
}

func TestStage07MissingBlogComment(t *testing.T) {
	if os.Getenv("HMDP_PROFILE_STAGE07_SOCIAL") != "1" {
		t.Skip("run scripts/stage7-local.sh microservices-db")
	}
	db, pool, err := database.Open(config.Load().MySQLConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	service := New(db, nil, slog.New(slog.DiscardHandler))
	service.bucketCounters = true
	if _, err := service.CreateComment(t.Context(), 11, 1<<62, nil, "missing blog", ""); !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("comment on a missing blog = %v, want record not found", err)
	}
}

func TestStage07Projection(t *testing.T) {
	if os.Getenv("HMDP_PROFILE_STAGE07_SOCIAL") != "1" {
		t.Skip("run scripts/stage7-local.sh microservices-db")
	}
	cfg := config.Load()
	db, pool, err := database.Open(cfg.MySQLConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	const replayGroup = "stage07-profile-replay"
	newReader := func() *kafka.Reader {
		return kafka.NewReader(kafka.ReaderConfig{Brokers: cfg.KafkaBrokers, Topic: profileevent.Topic,
			GroupID: replayGroup, StartOffset: kafka.FirstOffset, MaxWait: 250 * time.Millisecond,
			SessionTimeout: 6 * time.Second, HeartbeatInterval: 2 * time.Second})
	}
	if os.Getenv("HMDP_PROFILE_STAGE07_EXIT") == "1" {
		reader := newReader()
		defer reader.Close()
		for {
			message, err := reader.FetchMessage(ctx)
			if err != nil {
				t.Fatal(err)
			}
			err = consumeProfile(ctx, db, message, func(ctx context.Context, messages ...kafka.Message) error {
				if string(message.Key) == "10" {
					os.Exit(37) // MySQL committed, Kafka has yet to receive its offset.
				}
				return reader.CommitMessages(ctx, messages...)
			})
			if err != nil {
				t.Fatal(err)
			}
		}
	}

	writer := &kafka.Writer{Addr: kafka.TCP(cfg.KafkaBrokers...), Topic: profileevent.Topic,
		Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll, BatchTimeout: 20 * time.Millisecond}
	defer writer.Close()
	publish := func(eventID, name, icon string, version uint64) {
		t.Helper()
		event := profileevent.Event{ID: eventID, SchemaVersion: 1, Version: version, OccurredAt: time.Now().UTC(),
			Profile: auth.Profile{ID: 10, NickName: name, Icon: icon}}
		value, err := json.Marshal(event)
		if err != nil {
			t.Fatal(err)
		}
		if err := writer.WriteMessages(ctx, kafka.Message{Key: profileevent.Key(10), Value: value}); err != nil {
			t.Fatal(err)
		}
	}
	publish("new-profile", "实时昵称", "new.png", 2)
	child := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestStage07Projection$")
	child.Env = append(os.Environ(), "HMDP_PROFILE_STAGE07_EXIT=1")
	output, err := child.CombinedOutput()
	var exited *exec.ExitError
	if !errors.As(err, &exited) || exited.ExitCode() != 37 {
		t.Fatalf("expected exit between apply and commit: %v\n%s", err, output)
	}
	assertProfileV2(t, ctx, db)

	publish("new-profile", "实时昵称", "new.png", 2)
	publish("same-version-conflict", "unexpected", "wrong.png", 2)
	if err := writer.WriteMessages(ctx, kafka.Message{Key: profileevent.Key(10), Value: []byte(`{`)}); err != nil {
		t.Fatal(err)
	}
	publish("late-profile", "过期昵称", "old.png", 1)
	reader := newReader()
	defer reader.Close()
	seen := 0
	for seen < 5 {
		message, err := reader.FetchMessage(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := consumeProfile(ctx, db, message, reader.CommitMessages); err != nil {
			t.Fatal(err)
		}
		if string(message.Key) == "10" {
			seen++
			assertProfileV2(t, ctx, db)
		}
	}
	var count int64
	if err := db.Table("social_profile_failures").Where("user_id=10 AND reason IN ('invalid_payload','version_conflict')").Count(&count).Error; err != nil || count != 2 {
		t.Fatalf("failures %d: %v", count, err)
	}
	cache := redis.NewClient(&redis.Options{Addr: cfg.RedisAddr, Password: cfg.RedisPassword})
	defer cache.Close()
	service := New(db, cache, slog.New(slog.DiscardHandler))
	service.ConfigureAccounts(unavailableStage07User{}, nil)
	service.EnableProfileProjection()
	page, err := service.Feed(ctx, 11, 0)
	if err != nil || len(page.List) != 1 || page.List[0].Name != "实时昵称" || page.List[0].Icon != "new.png" {
		t.Fatalf("local Feed page=%+v err=%v", page, err)
	}
}

type unavailableStage07User struct{}

func (unavailableStage07User) Exists(context.Context, uint64) (bool, error) {
	return false, errors.New("unexpected User RPC Exists")
}

func (unavailableStage07User) Batch(_ context.Context, ids []uint64) (map[uint64]auth.Profile, error) {
	return nil, fmt.Errorf("unexpected User RPC Batch for %v", ids)
}

func assertProfileV2(t *testing.T, ctx context.Context, db *gorm.DB) {
	t.Helper()
	const expected = `{"id":10,"nickName":"实时昵称","icon":"new.png","profile_version":2}`
	if count, err := CheckProfiles(ctx, db, strings.NewReader(expected)); err != nil || count != 1 {
		t.Fatalf("check latest profile count=%d err=%v", count, err)
	}
	var version uint64
	if err := db.WithContext(ctx).Table(projectionTable).Select("profile_version").Where("id = 10").Scan(&version).Error; err != nil || version != 2 {
		t.Fatalf("profile version=%d err=%v", version, err)
	}
}

func TestStage07DeletedProfile(t *testing.T) {
	if os.Getenv("HMDP_PROFILE_STAGE07_SOCIAL") != "1" {
		t.Skip("run scripts/stage7-local.sh microservices-db")
	}
	cfg := config.Load()
	db, pool, err := database.Open(cfg.MySQLConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	ctx := t.Context()
	for _, event := range []profileevent.Event{
		{ID: "duplicate-deletion", SchemaVersion: 2, Kind: profileevent.Delete, Version: 4, Profile: auth.Profile{ID: 10}},
		{ID: "delayed-update", SchemaVersion: 2, Kind: profileevent.Upsert, Version: 3, Profile: auth.Profile{ID: 10, NickName: "旧资料", Icon: "old.png"}},
	} {
		event.OccurredAt = time.Now().UTC()
		payload, err := json.Marshal(event)
		if err != nil {
			t.Fatal(err)
		}
		if err := consumeProfile(ctx, db, kafka.Message{Topic: profileevent.Topic, Key: profileevent.Key(10), Value: payload}, nil); err != nil {
			t.Fatal(err)
		}
	}
	cache := redis.NewClient(&redis.Options{Addr: cfg.RedisAddr, Password: cfg.RedisPassword})
	defer cache.Close()
	service := New(db, cache, slog.New(slog.DiscardHandler))
	service.ConfigureAccounts(unavailableStage07User{}, nil)
	service.EnableProfileProjection()
	page, err := service.Feed(ctx, 11, 0)
	if err != nil || len(page.List) != 1 || page.List[0].Name != profileevent.DeletedName || page.List[0].Icon != "" {
		t.Fatalf("deleted author Feed page=%+v err=%v", page, err)
	}
}

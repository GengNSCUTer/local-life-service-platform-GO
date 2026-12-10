package user

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/user/rpc/userpb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/profileevent"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/config"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/platform/database"
	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

func TestStage07LoginAndOutbox(t *testing.T) {
	addr := os.Getenv("HMDP_PROFILE_STAGE07_USER_RPC")
	if addr == "" {
		t.Skip("run scripts/stage7-local.sh microservices-db")
	}
	cfg := config.Load()
	db, pool, err := database.Open(cfg.MySQLConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	cache := redis.NewClient(&redis.Options{Addr: cfg.RedisAddr, Password: cfg.RedisPassword})
	defer cache.Close()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := userpb.NewUserClient(conn)
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	ctx = metadata.AppendToOutgoingContext(ctx, auth.CallerTokenMetadata, os.Getenv("HMDP_USER_RPC_CALLER_TOKEN"))
	login := func(phone string) error {
		key := codeKey(phone)
		if err := cache.Del(ctx, key+":cooldown").Err(); err != nil {
			t.Fatal(err)
		}
		issued, err := issueCode.Run(ctx, cache, []string{key, key + ":cooldown"}, "123456", codeTTL.Milliseconds(), CodeCooldown.Milliseconds()).Int()
		if err != nil || issued != 1 {
			t.Fatalf("issue fixture login code: result=%d err=%v", issued, err)
		}
		_, err = client.Login(ctx, &userpb.LoginRequest{Phone: phone, Code: "123456"})
		return err
	}
	// Occupy the next account version in the outbox to reject the event insert.
	err = db.WithContext(ctx).Exec(`INSERT INTO user_profile_outbox (event_id, user_id, profile_version, payload)
		VALUES ('blocked', 500, 1, '{"fixture":true}')`).Error
	if err != nil {
		t.Fatal(err)
	}
	if err := login("13900000500"); err == nil {
		t.Fatal("login succeeded with a rejected outbox insert")
	}
	var accountCount int64
	if err := db.WithContext(ctx).Table(userTable).Where("phone = ?", "13900000500").Count(&accountCount).Error; err != nil || accountCount != 0 {
		t.Fatalf("rolled-back account count=%d err=%v", accountCount, err)
	}
	if err := db.WithContext(ctx).Exec("DELETE FROM user_profile_outbox WHERE event_id = 'blocked'").Error; err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := login("13900000501"); err != nil {
			t.Fatal(err)
		}
	}
	brokerErr := errors.New("broker did not acknowledge")
	count, err := publishProfileBatch(ctx, db, func(_ context.Context, messages ...kafka.Message) error {
		if len(messages) != 1 {
			t.Fatalf("messages=%d", len(messages))
		}
		profile, err := profileevent.Decode(messages[0])
		if err != nil || profile.Version != 1 || profile.ID <= 500 || profile.NickName == "" {
			t.Fatalf("profile=%+v err=%v", profile, err)
		}
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(messages[0].Value, &fields); err != nil || len(fields) != 5 {
			t.Fatalf("profile envelope=%s err=%v", messages[0].Value, err)
		}
		return brokerErr
	})
	if count != 1 || !errors.Is(err, brokerErr) {
		t.Fatalf("publish count=%d err=%v", count, err)
	}
	var pending int64
	if err := db.WithContext(ctx).Table("user_profile_outbox").Where("published_at IS NULL").Count(&pending).Error; err != nil || pending != 1 {
		t.Fatalf("pending=%d err=%v", pending, err)
	}
}

func TestStage07RelayLease(t *testing.T) {
	if os.Getenv("HMDP_PROFILE_STAGE07_LEASE") != "1" {
		t.Skip("run scripts/stage7-local.sh microservices-db")
	}
	db, pool, err := database.Open(config.Load().MySQLConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	ctx := t.Context()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	const userID = 800001
	defer db.Exec("DELETE FROM user_profile_outbox WHERE user_id=?", userID)
	check(db.Exec(`INSERT INTO user_profile_outbox(event_id,user_id,profile_version,payload) VALUES
		('lease-first',?,1,'{}'),('lease-second',?,2,'{}')`, userID, userID).Error)
	writer := &kafka.Writer{Addr: kafka.TCP(config.Load().KafkaBrokers...), Topic: "hmdp.user.profile.lease-test.v1", RequiredAcks: kafka.RequireAll}
	defer writer.Close()
	count, err := publishProfileBatch(ctx, db, func(send context.Context, messages ...kafka.Message) error {
		if len(messages) != 1 || string(messages[0].Key) != "800001" {
			t.Fatalf("unexpected claimed batch %v", messages)
		}
		// An UPDATE from a separate transaction succeeds while this sender is still active.
		check(db.WithContext(send).Exec("UPDATE user_profile_outbox SET lease_until=UTC_TIMESTAMP(3) WHERE event_id='lease-first'").Error)
		check(writer.WriteMessages(send, messages...))
		taken, err := claimProfileBatch(send, db, "replacement")
		check(err)
		if len(taken) != 1 || taken[0].Attempts != 1 {
			t.Fatalf("lease takeover %+v", taken)
		}
		return nil
	})
	check(err)
	if count != 1 {
		t.Fatalf("published %d", count)
	}
	var leased int64
	check(db.Raw("SELECT COUNT(*) FROM user_profile_outbox WHERE event_id='lease-first' AND published_at IS NULL AND lease_token='replacement'").Row().Scan(&leased))
	if leased != 1 {
		t.Fatal("expired sender confirmed the replacement lease")
	}
	check(db.Exec("UPDATE user_profile_outbox SET lease_until=UTC_TIMESTAMP(3) WHERE event_id='lease-first'").Error)
	for range 2 {
		count, err := publishProfileBatch(ctx, db, writer.WriteMessages)
		check(err)
		if count != 1 {
			t.Fatalf("expected one version, got %d", count)
		}
	}
}

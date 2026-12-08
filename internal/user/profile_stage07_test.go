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

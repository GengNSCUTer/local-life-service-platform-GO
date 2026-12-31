package voucher

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/seckill"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func pilotRequest() WriteRequest {
	start := time.Now().UTC().Truncate(time.Millisecond).Add(time.Hour)
	return WriteRequest{
		ShopID: uint64(start.UnixNano()), Title: "pilot", PayValue: 100, Stock: 4,
		BeginTime: start, EndTime: start.Add(time.Hour),
		Redemption: &RedemptionWindow{From: start.Add(2 * time.Hour), Until: start.Add(3 * time.Hour)},
	}
}

func TestRedemptionCreateEligibility(t *testing.T) {
	req := pilotRequest()
	enabled := new(Service)
	enabled.EnableRedemption()
	lookup := func(context.Context, uint64) (bool, error) { return false, nil }
	free, noShop, noStock, lateSale, oldSale := req, req, req, req, req
	free.PayValue, noShop.ShopID, noStock.Stock = 0, 0, 0
	lateSale.EndTime = req.Redemption.Until.Add(time.Millisecond)
	oldSale.BeginTime = time.Now().Add(-time.Hour)
	for _, tc := range []struct {
		name    string
		service *Service
		request WriteRequest
		flash   bool
		shop    ShopLookup
		want    error
	}{
		{"disabled", new(Service), req, true, lookup, ErrInvalidRedemption},
		{"shared", enabled, req, true, nil, ErrInvalidRedemption},
		{"ordinary", enabled, req, false, lookup, ErrInvalidRedemption},
		{"free", enabled, free, true, lookup, ErrInvalidRedemption},
		{"missing shop", enabled, noShop, true, lookup, ErrInvalidRedemption},
		{"no stock", enabled, noStock, true, lookup, ErrInvalidActivity},
		{"late sale", enabled, lateSale, true, lookup, ErrInvalidRedemption},
		{"started sale", enabled, oldSale, true, lookup, ErrInvalidWindow},
		{"presale checks shop", enabled, req, true, lookup, ErrUnknownShop},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id, err := tc.service.Create(t.Context(), tc.request, tc.flash, "", tc.shop)
			if id != 0 || !errors.Is(err, tc.want) {
				t.Fatalf("create = (%d, %v), want (0, %v)", id, err, tc.want)
			}
		})
	}
}

func TestRedemptionWindow(t *testing.T) {
	end := time.Date(2030, 1, 1, 12, 0, 0, 0, time.UTC)
	from := end.Add(-time.Hour)
	local := time.FixedZone("UTC+8", 8*3600)
	input := RedemptionWindow{From: from.In(local).Add(time.Microsecond), Until: end.In(local)}
	window, err := input.normalized(end)
	if err != nil || window.From != from || window.Until != end {
		t.Fatalf("normalized = %+v, %v", window, err)
	}
	for _, invalid := range []RedemptionWindow{
		{}, {Until: end}, {From: end}, {From: end, Until: from},
		{From: end, Until: end.Add(time.Microsecond)},
		{From: from, Until: end.AddDate(8000, 0, 0)},
	} {
		if _, err := invalid.normalized(end); !errors.Is(err, ErrInvalidRedemption) {
			t.Errorf("accepted invalid use window %+v", invalid)
		}
	}
}

func TestRedemptionRequestFingerprint(t *testing.T) {
	draft := creation{item: Voucher{ShopID: 2, Title: "pilot", PayValue: 100, Type: seckillVoucher, Status: activeStatus},
		activity: &seckill.Activity{TotalStock: 4, RemainingStock: 4, StartsAt: time.Unix(0, 0).UTC(), EndsAt: time.Unix(1, 0).UTC()}}
	hash := func() [32]byte {
		t.Helper()
		h, err := draft.fingerprint()
		if err != nil {
			t.Fatal(err)
		}
		return h
	}
	// Original JSON bytes before the optional redemption field existed.
	const legacy = `{"Voucher":{"id":0,"shopId":2,"title":"pilot","subTitle":null,"rules":null,"payValue":100,"actualValue":0,"type":1,"status":1,"createTime":null,"updateTime":null},"Activity":{"ID":0,"TotalStock":4,"RemainingStock":4,"StartsAt":"1970-01-01T00:00:00Z","EndsAt":"1970-01-01T00:00:01Z"}`
	if hash() != sha256.Sum256([]byte(legacy+"}")) {
		t.Fatal("legacy fingerprint changed")
	}
	draft.activity.RedisSubShards = 4
	before := hash()
	if before != sha256.Sum256([]byte(legacy+`,"RedisSubShards":4}`)) {
		t.Fatal("legacy sub-shard fingerprint changed")
	}
	draft.redemption = &RedemptionWindow{From: draft.activity.StartsAt, Until: draft.activity.EndsAt}
	after := hash()
	draft.redemption.Until = draft.redemption.Until.Add(time.Millisecond)
	if before == after || after == hash() {
		t.Fatal("redemption or a change in use window did not affect the fingerprint")
	}
}

func TestRedemptionRuleTransaction(t *testing.T) {
	dsn := os.Getenv("HMDP_REDEMPTION_TEST_DSN")
	if dsn == "" {
		t.Skip("set HMDP_REDEMPTION_TEST_DSN to an isolated Trade database migrated through 032")
	}
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	tx := db.WithContext(ctx).Begin()
	if tx.Error != nil {
		t.Fatal(tx.Error)
	}
	defer tx.Rollback()
	service := New(tx, slog.Default(), 1, seckill.New(tx, nil, slog.Default(), time.Minute, seckill.Admission{}, seckill.Layout{}))
	service.EnableRedemption()
	req := pilotRequest()
	key := rand.Text()
	shop := func(_ context.Context, id uint64) (bool, error) { return id == req.ShopID, nil }
	if _, err := service.Create(ctx, req, true, key, shop); !errors.Is(err, ErrUnknownShop) {
		t.Fatalf("unbound shop = %v", err)
	}
	if err := tx.Exec("INSERT INTO merchant_shops (shop_id, owner_id, active) VALUES (?, 1, FALSE)", req.ShopID).Error; err != nil {
		t.Fatal(err)
	}
	if _, err := service.Create(ctx, req, true, key, shop); !errors.Is(err, ErrUnknownShop) {
		t.Fatalf("inactive shop = %v", err)
	}
	if err := tx.Exec("UPDATE merchant_shops SET active = TRUE WHERE shop_id = ?", req.ShopID).Error; err != nil {
		t.Fatal(err)
	}

	activity, err := activityFor(req.Stock, req.BeginTime, req.EndTime)
	if err != nil {
		t.Fatal(err)
	}
	draft := creation{item: Voucher{ShopID: req.ShopID, Title: req.Title, PayValue: req.PayValue, Type: seckillVoucher, Status: activeStatus}, activity: &activity}
	// Force the final rule INSERT to fail after the voucher, link and stock task.
	draft.redemption = &RedemptionWindow{From: req.Redemption.From, Until: req.Redemption.From}
	if _, err := service.create(ctx, draft, key, shop); err == nil {
		t.Fatal("rule with empty interval persisted")
	}
	var count int64
	if err := tx.Table(voucherTable).Where("shop_id = ?", req.ShopID).Count(&count).Error; err != nil || count != 0 {
		t.Fatalf("partial voucher count = %d, %v", count, err)
	}
	if err := tx.Table(requestsTable).Where("request_key = ?", key).Count(&count).Error; err != nil || count != 0 {
		t.Fatalf("failed request reserved the key: count = %d, %v", count, err)
	}

	draft.redemption = req.Redemption
	id, err := service.create(ctx, draft, key, shop)
	if err != nil || id == 0 {
		t.Fatalf("create = %d, %v", id, err)
	}
	// Model a completed stock task, so the public replay never needs Redis.
	if err := tx.Exec("UPDATE voucher_stock_init_tasks SET status = 'ready' WHERE voucher_id = ?", id).Error; err != nil {
		t.Fatal(err)
	}
	unavailable := func(context.Context, uint64) (bool, error) { return false, errors.New("shop unavailable") }
	if got, err := service.Create(ctx, req, true, key, unavailable); err != nil || got != id {
		t.Fatalf("replay = %d, %v, want %d", got, err, id)
	}
	if err := tx.Table("voucher_redemption_rules").Where("voucher_id = ? AND shop_id = ? AND valid_from = ? AND valid_until = ?",
		id, req.ShopID, req.Redemption.From, req.Redemption.Until).Count(&count).Error; err != nil || count != 1 {
		t.Fatalf("matching rules = %d, %v", count, err)
	}
	req.Redemption.Until = req.Redemption.Until.Add(time.Millisecond)
	if _, err := service.Create(ctx, req, true, key, shop); !errors.Is(err, ErrKeyConflict) {
		t.Fatalf("changed rule = %v", err)
	}
	req.Redemption = nil
	if _, err := service.Create(ctx, req, true, key, shop); !errors.Is(err, ErrKeyConflict) {
		t.Fatalf("omitted rule = %v", err)
	}
	draft.redemption = nil
	legacyKey := rand.Text()
	legacyID, err := service.create(ctx, draft, legacyKey, shop)
	if err != nil {
		t.Fatal(err)
	}
	req.Redemption = pilotRequest().Redemption
	if _, err := service.Create(ctx, req, true, legacyKey, shop); !errors.Is(err, ErrKeyConflict) {
		t.Fatalf("retroactive rule = %v", err)
	}
	if err := tx.Table("voucher_redemption_rules").Where("voucher_id = ?", legacyID).Count(&count).Error; err != nil || count != 0 {
		t.Fatalf("legacy voucher has %d rules, %v", count, err)
	}
}

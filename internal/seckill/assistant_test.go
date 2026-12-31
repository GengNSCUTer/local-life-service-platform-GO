package seckill

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/common/journalrpc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/growth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/paymentsaga"
)

// A provisional count remains visible on the dashboard. Evidence for a
// recommendation must also be sealed between Shanghai close and the cutoff.
func TestCampaignExposureSeal(t *testing.T) {
	const date = "2025-01-06"
	day, err := shanghaiDay(date)
	if err != nil {
		t.Fatal(err)
	}
	cutoff := day.end.Add(time.Hour)
	for _, tc := range []struct {
		name      string
		expected  *uint64
		sealed    time.Time
		qualified bool
	}{
		{"missing", nil, time.Time{}, false},
		{"early", new(uint64(1)), day.end.Add(-time.Millisecond), false},
		{"close", new(uint64(1)), day.end, true},
		{"cutoff", new(uint64(1)), cutoff, true},
		{"later", new(uint64(1)), cutoff.Add(time.Millisecond), false},
		{"mismatch", new(uint64(2)), day.end, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := growthSnapshot{cutoff: cutoff, exposures: growth.Metric{Users: 1, Count: 1}, expected: tc.expected, exposureSealedAt: tc.sealed}
			d, err := s.dashboard(1, date, day, nil, true)
			if err != nil || d.exposureSealedAfterClose != tc.qualified {
				t.Fatalf("seal qualified=%v, err=%v", d.exposureSealedAfterClose, err)
			}
			if tc.name == "early" && d.Occurred.Exposure == nil {
				t.Fatal("live dashboard lost the matching provisional count")
			}
		})
	}
}

// Replay the fixture's first campaign on a closed Shanghai weekday. Every
// treatment user redeems once, no control user redeems. These synthetic
// receipts exercise both report readers, not a claim about real lift.
func seedAssistantReference(t *testing.T, s *Service, owner uint64, rules growth.CampaignRules) {
	t.Helper()
	db := s.db
	shop, voucher, ref := rules.ShopID, rules.VoucherID, rules.ReferenceExperimentID
	day, err := shanghaiDay(rules.Date)
	if err != nil {
		t.Fatal(err)
	}
	used := day.start.Add(14 * time.Hour)
	claimed := used.Add(-time.Minute)
	t.Cleanup(func() {
		for _, q := range []string{
			"DELETE FROM growth_inventory_coverage WHERE shop_id=?",
			"DELETE FROM growth_exposure_coverage WHERE shop_id=?",
			"DELETE FROM redemption_receipts WHERE shop_id=?",
			"DELETE FROM voucher_entitlements WHERE shop_id=?",
			"DELETE FROM growth_events WHERE shop_id=?",
		} {
			if err := db.Exec(q, shop).Error; err != nil {
				t.Error(err)
			}
		}
		for _, q := range []string{
			"DELETE FROM payment_event_inbox WHERE order_id IN (SELECT id FROM seckill_orders WHERE voucher_id=?)",
			"DELETE FROM trade_payment_attempts WHERE order_id IN (SELECT id FROM seckill_orders WHERE voucher_id=?)",
			"DELETE FROM seckill_orders WHERE voucher_id=?",
			"DELETE FROM seckill_stock_buckets WHERE voucher_id=?",
		} {
			if err := db.Exec(q, voucher).Error; err != nil {
				t.Error(err)
			}
		}
	})
	statement := 0
	exec := func(q string, args ...any) {
		t.Helper()
		statement++
		if err := db.Exec(q, args...).Error; err != nil {
			t.Fatalf("assistant fixture statement %d: %v", statement, err)
		}
	}
	exec("UPDATE growth_experiments SET published_at=?,starts_at=?,claim_until=?,observe_until=? WHERE id=?",
		day.start.Add(-time.Hour), day.start, used, day.end, ref)
	exec(`INSERT INTO growth_inventory_coverage(experiment_id,rule_version,shop_id,voucher_id,covered_from,covered_until,affected,evidence_hash)
		SELECT id,rule_version,shop_id,voucher_id,starts_at,observe_until,FALSE,UNHEX(SHA2('test',256))
		FROM growth_experiments WHERE id=?`, ref)
	exec("INSERT INTO growth_exposure_coverage(shop_id,business_date,expected_count,sealed_at) VALUES (?,?,1,?)", shop, rules.Date, day.end)
	exec(`INSERT INTO seckill_orders (id,voucher_id,user_id,status,created_at,payment_status,current_payment_id)
		SELECT CONCAT('o',?,'.',seq),?,user_id,'confirmed',?,'paid',CONCAT('p',?,'.',seq)
		FROM (SELECT user_id,ROW_NUMBER() OVER (ORDER BY user_id) AS seq FROM growth_assignments
		WHERE experiment_id=? AND arm='treatment') numbered`, shop, voucher, claimed, shop, ref)
	exec(`INSERT INTO growth_events(source,event_hash,shop_id,voucher_id,user_id,order_id,occurred_at)
		SELECT 'claimed',UNHEX(SHA2(id,256)),?,voucher_id,user_id,id,created_at FROM seckill_orders WHERE voucher_id=?`, shop, voucher)
	exec(`INSERT INTO trade_payment_attempts(order_id,payment_id,amount,status)
		SELECT id,current_payment_id,1500,'captured' FROM seckill_orders WHERE voucher_id=?`, voucher)
	exec(`INSERT INTO payment_event_inbox(event_id,order_id,topic,payload,fingerprint,state)
		SELECT CONCAT(CONVERT(? USING ascii) COLLATE ascii_bin,current_payment_id),id,?,'{}',UNHEX(SHA2(id,256)),'applied'
		FROM seckill_orders WHERE voucher_id=?`, paymentsaga.Capture+":", paymentsaga.Results, voucher)
	exec(`INSERT INTO voucher_entitlements(order_id,payment_id,user_id,shop_id,voucher_id,valid_from,valid_until,status,issued_at,redeemed_at)
		SELECT id,current_payment_id,user_id,?,voucher_id,?,?,'redeemed',?,? FROM seckill_orders WHERE voucher_id=?`,
		shop, day.start, day.end, claimed, used, voucher)
	exec(`INSERT INTO redemption_receipts(entitlement_id,shop_id,actor_id,request_id,authorization_role,authorization_version,redeemed_at)
		SELECT id,shop_id,?,order_id,'owner',1,redeemed_at FROM voucher_entitlements WHERE shop_id=?`, owner, shop)
	s.SetJournalReader(dailyReaderFunc(func(_ context.Context, ids []string) ([]journalrpc.Journal, error) {
		rows := make([]journalrpc.Journal, len(ids))
		for i, id := range ids {
			rows[i] = dailyTestJournal(uint64(i+1), id, "capture", claimed)
			rows[i].DebitAmount = 1500
		}
		return rows, nil
	}))
}

func testCampaignEvidence(t *testing.T, s *Service, owner, shop, next uint64) {
	ctx, db := t.Context(), s.db
	rules, err := s.CampaignRules(ctx, owner, shop, next)
	if err != nil {
		t.Fatal(err)
	}
	seedAssistantReference(t, s, owner, rules)
	s.EnableRedemptionSales()
	draft := func(t *testing.T) growth.CampaignDraft {
		t.Helper()
		d, err := s.Draft(t.Context(), owner, shop, next, rules.Date)
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	positive := draft(t)
	if positive.Form == nil || *positive.Form != rules.Form() || positive.Fallback != "" ||
		!positive.Diagnosis.TargetSaleAvailable || !positive.Diagnosis.Dashboard.ExposureSealed ||
		!slices.Equal(positive.Tools, growth.AssistantTools()) {
		t.Fatalf("expected a prefill from the closed-day fixture: %+v", positive)
	}
	version, err := dailyOwner(db, owner, shop)
	if err != nil {
		t.Fatal(err)
	}
	source := campaignSource{orders: s, actorID: owner, ownerVersion: version, rules: rules}
	blocked := func(t *testing.T, d growth.CampaignDraft, toolCount int) {
		t.Helper()
		diag := d.Diagnosis
		if d.Form != nil || d.Fallback != "evidence_blocked" || len(d.Tools) != toolCount || diag.TargetSaleAvailable ||
			!slices.Equal(diag.Reasons, []string{"target_sale_unavailable"}) || diag.Reference == nil || diag.Reference.Inventory != "clear" {
			t.Fatalf("target unavailable despite clear historical inventory: %+v", d)
		}
	}
	voucher := rules.VoucherID
	exec := func(t *testing.T, q string, args ...any) {
		t.Helper()
		if err := db.Exec(q, args...).Error; err != nil {
			t.Fatal(err)
		}
	}
	t.Run("paused", func(t *testing.T) {
		s.redemptionSalesEnabled = false
		defer s.EnableRedemptionSales()
		blocked(t, draft(t), 2)
	})
	for _, tc := range []struct{ name, update, reset string }{
		{"sold_out", "UPDATE seckill_activities SET remaining_stock=0 WHERE id=?", "UPDATE seckill_activities SET remaining_stock=100 WHERE id=?"},
		{"off_shelf", "UPDATE tb_voucher SET status=2 WHERE id=?", "UPDATE tb_voucher SET status=1 WHERE id=?"},
		{"price_change", "UPDATE tb_voucher SET pay_value=2000 WHERE id=?", "UPDATE tb_voucher SET pay_value=1500 WHERE id=?"},
		{"not_ready", "UPDATE voucher_stock_init_tasks SET status='pending' WHERE voucher_id=?", "UPDATE voucher_stock_init_tasks SET status='ready' WHERE voucher_id=?"},
		{"redis_not_ready", "UPDATE seckill_activities SET redis_sub_shards=2 WHERE id=?", "UPDATE seckill_activities SET redis_sub_shards=0 WHERE id=?"},
		{"short_sale", "UPDATE seckill_activities SET ends_at=starts_at+INTERVAL 90 MINUTE WHERE id=?", "UPDATE seckill_activities SET ends_at=starts_at+INTERVAL 4 HOUR WHERE id=?"},
		{"late_use", "UPDATE voucher_redemption_rules SET valid_from=valid_until-INTERVAL 1 HOUR WHERE voucher_id=?", "UPDATE voucher_redemption_rules SET valid_from=valid_until-INTERVAL 6 HOUR WHERE voucher_id=?"},
		{"missing_buckets", "UPDATE seckill_activities SET stock_buckets=2 WHERE id=?", "UPDATE seckill_activities SET stock_buckets=0 WHERE id=?"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exec(t, tc.update, voucher)
			t.Cleanup(func() { exec(t, tc.reset, voucher) })
			blocked(t, draft(t), 2)
			if tc.name == "sold_out" {
				after, err := source.finishDraft(t.Context(), positive)
				if err != nil {
					t.Fatal(err)
				}
				blocked(t, after, 3)
			}
		})
	}
	t.Run("bucket_stock", func(t *testing.T) {
		exec(t, "UPDATE seckill_activities SET stock_buckets=2 WHERE id=?", voucher)
		t.Cleanup(func() { exec(t, "UPDATE seckill_activities SET stock_buckets=0 WHERE id=?", voucher) })
		// The parent row still shows stock. The authoritative buckets do not.
		exec(t, "INSERT INTO seckill_stock_buckets(voucher_id,bucket,total_stock,remaining_stock) VALUES (?,0,50,0),(?,1,50,0)", voucher, voucher)
		blocked(t, draft(t), 2)
		exec(t, "UPDATE seckill_stock_buckets SET remaining_stock=50 WHERE voucher_id=?", voucher)
		if got := draft(t); got.Form == nil || !got.Diagnosis.TargetSaleAvailable {
			t.Fatalf("restored buckets: %+v", got)
		}
	})
	day, err := shanghaiDay(rules.Date)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		count  int
		sealed time.Time
	}{
		{"early_seal", 1, day.end.Add(-time.Millisecond)},
		{"count_mismatch", 2, day.end},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const update = "UPDATE growth_exposure_coverage SET expected_count=?,sealed_at=? WHERE shop_id=?"
			exec(t, update, tc.count, tc.sealed, shop)
			t.Cleanup(func() { exec(t, update, 1, day.end, shop) })
			// A later correction during the journal RPC cannot bless an earlier
			// snapshot, even when the reference report sees the correction.
			reader := s.journalReader
			s.SetJournalReader(dailyReaderFunc(func(ctx context.Context, ids []string) ([]journalrpc.Journal, error) {
				exec(t, update, 1, day.end, shop)
				return reader.BatchGetJournals(ctx, ids)
			}))
			defer s.SetJournalReader(reader)
			got := draft(t)
			d := got.Diagnosis
			if got.Form != nil || got.Fallback != "evidence_blocked" || d.Dashboard.ExposureSealed || !d.TargetSaleAvailable ||
				!slices.Contains(d.Reasons, "incomplete_evidence") || d.Reference == nil || !d.Reference.LiftSupported {
				t.Fatalf("trusted a corrected seal from a later snapshot: %+v", got)
			}
		})
	}
	t.Run("revoked", func(t *testing.T) {
		exec(t, "UPDATE merchant_shops SET active=FALSE,version=version+1 WHERE shop_id=?", shop)
		if got, err := source.finishDraft(t.Context(), positive); !errors.Is(err, growth.ErrIneligible) || got.Form != nil || got.Diagnosis.ShopID != 0 {
			t.Fatalf("returned advice after revocation: %+v %v", got, err)
		}
		if got, err := s.Draft(t.Context(), owner, shop, next, rules.Date); !errors.Is(err, ErrRedemptionForbidden) || got.Diagnosis.ShopID != 0 {
			t.Fatalf("read after revocation: %+v %v", got, err)
		}
	})
	var writes int
	err = db.Raw(`SELECT (SELECT COUNT(*) FROM growth_experiments WHERE id=?) +
		(SELECT COUNT(*) FROM growth_campaign_audit WHERE experiment_id=?)`, next, next).Row().Scan(&writes)
	if err != nil || writes != 0 {
		t.Fatalf("assistant triggered an approval or publication: %d, %v", writes, err)
	}
}

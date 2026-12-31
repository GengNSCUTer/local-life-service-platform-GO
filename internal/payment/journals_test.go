package payment

import (
	"crypto/rand"
	"database/sql"
	"math"
	"os"
	"testing"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/paymentsaga"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

func TestJournalAmount(t *testing.T) {
	for _, tc := range []struct {
		debit, credit string
		want          uint64
		valid         bool
	}{
		{"500", "500", 500, true},
		{"18446744073709551615", "18446744073709551615", math.MaxUint64, true},
		{"18446744073709551616", "18446744073709551616", 0, false},
		{"0", "0", 0, false},
		{"0", "500", 0, false},
		{"500", "499", 0, false},
		{"", "", 0, false},
	} {
		if n, valid := journalAmount(tc.debit, tc.credit); n != tc.want || valid != tc.valid {
			t.Errorf("debit=%s credit=%s: got %d, %t", tc.debit, tc.credit, n, valid)
		}
	}
}

func journalTestDB(t *testing.T) *gorm.DB {
	t.Helper()
	dsn := os.Getenv("HMDP_REDEMPTION_PAYMENT_DSN")
	if dsn == "" {
		t.Skip("requires isolated Payment schema through 013")
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{})
	must(err)
	pool, err := db.DB()
	must(err)
	t.Cleanup(func() { pool.Close() })
	tx := db.WithContext(t.Context()).Begin()
	must(tx.Error)
	t.Cleanup(func() { tx.Rollback() })
	must(New(tx).CheckJournalSchema(t.Context()))
	return tx
}

func TestJournalLookupMySQL(t *testing.T) {
	tx := journalTestDB(t)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	occurred := time.Date(2026, 12, 29, 15, 59, 59, 123000000, time.UTC)
	recorded := occurred.Add(time.Hour)
	insert := func(id, action string) uint64 {
		t.Helper()
		must(tx.Exec(`INSERT INTO payment_journals(channel,merchant_id,currency,source,action,action_id,payment_id,occurred_at,recorded_at)
		   VALUES ('simulated','merchant','CNY','operational',?,?,?,?,?)`, action, id, id, occurred, recorded).Error)
		var header uint64
		must(tx.Raw("SELECT LAST_INSERT_ID()").Row().Scan(&header))
		return header
	}
	id, badID, missing := rand.Text(), rand.Text(), rand.Text()
	header := insert(id, "capture")
	insert(rand.Text(), "capture") // outside this request
	must(tx.Exec(`INSERT INTO payment_journal_lines(journal_id,line_no,account,side,amount) VALUES
		(?,1,'a','debit',300),(?,2,'b','debit',200),(?,3,'c','credit',500)`, header, header, header).Error)
	empty := insert(badID, "capture")
	overflow := insert(badID, "refund") // same action_id, different action
	must(tx.Exec(`INSERT INTO payment_journal_lines(journal_id,line_no,account,side,amount) VALUES
		(?,1,'a','debit',18446744073709551615),(?,2,'b','debit',1),
		(?,3,'c','credit',18446744073709551615),(?,4,'d','credit',1)`, overflow, overflow, overflow, overflow).Error)
	s := New(tx)
	must(s.ReverseJournal(t.Context(), header, "test", "check reverse lookup"))
	rows, err := s.BatchGetJournals(t.Context(), []string{badID, missing, id})
	must(err)
	if len(rows) != 4 {
		t.Fatalf("unexpected entries: %+v", rows)
	}
	seen := make(map[uint64]bool)
	for _, row := range rows {
		if seen[row.ID] || row.Channel != "simulated" || row.MerchantID != "merchant" || row.Currency != "CNY" {
			t.Fatalf("invalid journal identity: %+v", row)
		}
		seen[row.ID] = true
		switch row.ID {
		case header:
			if row.PaymentID != id || row.Source != "operational" || row.Action != "capture" || row.ActionID != id ||
				!row.AmountValid || row.DebitAmount != 500 || !row.OccurredAt.Equal(occurred) || !row.RecordedAt.Equal(recorded) {
				t.Fatalf("capture = %+v", row)
			}
		case empty, overflow:
			if row.PaymentID != badID || row.AmountValid {
				t.Fatalf("invalid amount reported as known: %+v", row)
			}
		default:
			if row.Source != "reversal" || row.PaymentID != id || row.ReversalOf != header || !row.AmountValid || row.DebitAmount != 500 {
				t.Fatalf("reversal = %+v", row)
			}
		}
	}
}

func TestJournalCaptureTimeMySQL(t *testing.T) {
	tx := journalTestDB(t)
	s := New(tx)
	for _, path := range []string{"immediate", "callback_replay", "reconcile", "fail", "legacy_null"} {
		t.Run(path, func(t *testing.T) {
			ctx := t.Context()
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			id, event := rand.Text(), rand.Text()
			cmd := paymentsaga.NewEvent(paymentsaga.Request, rand.Text(), id, 500)
			cmd.RedemptionPolicy = paymentsaga.SingleShopV1
			must(s.ApplyCommand(tx, cmd))
			capture := func(reference string, suppress bool) {
				t.Helper()
				_, err := s.Capture(ctx, id, reference, suppress, false)
				must(err)
			}
			readChannel := func() sql.NullTime {
				t.Helper()
				var at sql.NullTime
				must(tx.Raw("SELECT captured_at FROM simulated_channel_payments WHERE payment_id=?", id).Row().Scan(&at))
				return at
			}
			legacy := path == "legacy_null"
			if legacy {
				// An older program wrote the channel result before the upgrade.
				must(tx.Exec("UPDATE simulated_channel_payments SET status='captured',capture_reference=? WHERE payment_id=?", event, id).Error)
			} else {
				capture(event, path != "immediate")
				if first := readChannel(); !first.Valid || first.Time.IsZero() {
					t.Fatal("channel did not record first capture time")
				}
				if path != "immediate" {
					// Advance the fixture across midnight without sleeping or
					// modifying any ledger or journal timestamps.
					must(tx.Exec("UPDATE simulated_channel_payments SET captured_at=TIMESTAMPADD(DAY,-1,captured_at) WHERE payment_id=?", id).Error)
				}
			}
			want := readChannel()
			if path != "immediate" {
				capture(rand.Text(), true)
				if rows, err := s.BatchGetJournals(ctx, []string{id}); err != nil || len(rows) != 0 {
					t.Fatalf("suppressed callback posted prematurely: %+v, %v", rows, err)
				}
				switch path {
				case "callback_replay":
					capture(rand.Text(), false)
				case "fail":
					_, err := s.Fail(ctx, id, true)
					must(err)
				default:
					must(tx.Exec("UPDATE payment_channel_checks SET next_check_at=UTC_TIMESTAMP(3) WHERE payment_id=?", id).Error)
					must(s.reconcileChannel(ctx, id))
				}
			}
			posted, err := s.Find(ctx, id)
			must(err)
			if posted.Status != captured {
				t.Fatalf("%s did not post the suppressed capture: %s", path, posted.Status)
			}
			capture(event, false)
			if got := readChannel(); got != want {
				t.Fatalf("channel time changed from %v to %v", want, got)
			}
			var at sql.NullTime
			must(tx.Raw("SELECT channel_occurred_at FROM payment_ledger WHERE payment_id=? AND kind='capture'", id).Row().Scan(&at))
			if at != want {
				t.Fatalf("ledger time %v, want %v", at, want)
			}
			rows, err := s.BatchGetJournals(ctx, []string{id})
			must(err)
			if len(rows) != 1 || rows[0].ActionID != event || rows[0].OccurredAtUnknown != legacy {
				t.Fatalf("journal time provenance or idempotency lost: %+v", rows)
			}
			if !legacy && !rows[0].OccurredAt.Equal(want.Time) {
				t.Fatalf("journal time %v, want %v", rows[0].OccurredAt, want.Time)
			}
			if path != "immediate" && !legacy && rows[0].RecordedAt.Sub(rows[0].OccurredAt) < 24*time.Hour {
				t.Fatalf("late booking lost capture day: %+v", rows[0])
			}
		})
	}
}

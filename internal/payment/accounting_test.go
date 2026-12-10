package payment

import (
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/payment/channel"
	"os"
	"strings"
	"testing"
	"time"

	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

const tradeHeader = "交易时间,商户号,微信订单号,商户订单号,交易状态,货币种类,微信退款单号,商户退款单号,退款状态,订单金额,申请退款金额"
const fundHeader = "记账时间,微信支付业务单号,资金流水单号,业务名称,业务类型,收支类型,收支金额(元),账户结余(元),业务凭证号"

func TestBillAccounting(t *testing.T) {
	dsn := os.Getenv("HMDP_TEST_ACCOUNTING_DSN")
	if dsn == "" {
		t.Skip("run with HMDP_PAYMENT_ACCOUNTING_TEST=1")
	}
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { pool.Close() })
	s := New(db)
	ctx := t.Context()
	exec := func(query string, args ...any) {
		t.Helper()
		if err := db.Exec(query, args...).Error; err != nil {
			t.Fatal(err)
		}
	}
	check := func(query string, want int64) {
		t.Helper()
		var value int64
		if err := db.Raw(query).Row().Scan(&value); err != nil || value != want {
			t.Fatalf("%s = %d, want %d, err %v", query, value, want, err)
		}
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	// The shell fixture writes these records before applying the new migrations.
	check("SELECT COUNT(*) FROM payment_ledger WHERE payment_id IN ('oldpaid','oldrefunded','oldwaiting')", 4)
	check("SELECT COUNT(*) FROM payment_journals", 0)
	must(s.BackfillAccounting(ctx))
	must(s.BackfillAccounting(ctx))
	check("SELECT COUNT(*) FROM payment_journals WHERE channel='simulated'", 4)
	check("SELECT COUNT(*) FROM payment_deferred_refunds WHERE payment_id='oldwaiting' AND attempts=2", 1)
	check("SELECT COUNT(*) FROM payment_channel_checks WHERE payment_id='oldpending' AND close_requested=1", 1)
	must(s.ConfigureAccountingMerchant(ctx, "1234567890"))
	exec(`INSERT INTO payment_attempts(payment_id,order_id,channel,status,amount) VALUES
 ('PAID','101','wechatpay','captured',7500),('WRONG','102','wechatpay','captured',1700),
 ('LOCAL','103','wechatpay','captured',2700),('PENDING','104','wechatpay','pending',3500)`)
	exec(`INSERT INTO payment_ledger (payment_id,kind,reference_id,amount,channel_occurred_at) VALUES
 ('PAID','capture','WX1',7500,'2026-12-09 01:00:00'),('PAID','refund','RF1',2500,'2026-12-09 01:30:00'),
 ('WRONG','capture','WX2',1700,'2026-12-09 02:00:00'),('LOCAL','capture','WX3',2700,'2026-12-09 03:00:00')`)
	exec(`INSERT INTO refunds(refund_id,payment_id,idempotency_key,purpose,amount,status,channel_reference)
  VALUES ('RF1','PAID','refund-1','partial',2500,'succeeded','WXRF1')`)
	trade := tradeHeader + "\n" + strings.Join([]string{
		"`2026-12-09 09:00:00,`1234567890,`WX1,`PAID,`SUCCESS,`CNY,`0,`0,,`75.00,`0.00",
		"`2026-12-09 09:30:00,`1234567890,`WX1,`PAID,`REFUND,`CNY,`WXRF1,`RF1,`PROCESSING,`0.00,`25.00",
		"`2026-12-09 10:00:00,`1234567890,`WX2,`WRONG,`SUCCESS,`CNY,`0,`0,,`17.10,`0.00",
		"`2026-12-09 11:00:00,`1234567890,`WX4,`CHANNELONLY,`SUCCESS,`CNY,`0,`0,,`35.00,`0.00",
		"`2026-12-09 12:00:00,`1234567890,`WX5,`PENDING,`SUCCESS,`CNY,`0,`0,,`35.00,`0.00",
		"总交易单数,订单总金额", "`5,`162.10", "",
	}, "\n")
	fund := fundHeader + "\n" + strings.Join([]string{
		"`2026-12-09 09:00:00,`WX1,`F1,`交易,`交易,`收入,`75.00,`85.00,`PAID",
		"`2026-12-09 09:00:00,`WX1,`F2,`交易,`扣除交易手续费,`支出,`0.15,`84.85,`PAID",
		"`2026-12-09 13:00:00,`WXRF1,`F3,`退款,`退款,`支出,`25.00,`59.85,`RF1",
		"`2026-12-09 14:00:00,`BANK1,`F4,`充值/提现,`自动提现,`支出,`30.00,`29.85,`BANK1",
		"资金流水总笔数,收入笔数,收入金额,支出笔数,支出金额", "`4,`1,`75.00,`3,`55.15", "",
	}, "\n")
	scope := BillScope{Merchant: "1234567890", Date: "2026-12-09", Account: "BASIC"}
	for range 2 {
		report, err := s.ReconcileBills(ctx, scope, []byte(trade), []byte(fund), time.Now())
		if err != nil || report.OpenDifferences != 4 || report.TradeRows != 5 || report.FundRows != 4 || report.OpeningBalance == nil || *report.OpeningBalance != 1000 || *report.ClosingBalance != 2985 {
			t.Fatalf("report %+v, %v", report, err)
		}
	}
	check("SELECT COUNT(*) FROM payment_bill_files", 2)
	check("SELECT COUNT(*) FROM payment_bill_rows", 9)
	check("SELECT COUNT(*) FROM payment_journals WHERE source='fund_bill'", 4)
	check("SELECT COUNT(*) FROM payment_journals WHERE source='operational'", 8)
	check("SELECT COUNT(*) FROM payment_journal_lines", 24)
	check(`SELECT COUNT(*) FROM (SELECT journal_id FROM payment_journal_lines GROUP BY journal_id HAVING COUNT(*)<>2 OR SUM(IF(side='debit',CAST(amount AS SIGNED),-CAST(amount AS SIGNED)))<>0) invalid`, 0)
	check("SELECT COUNT(*) FROM payment_reconciliation_differences WHERE reason IN ('channel_only','local_only','amount','status')", 4)
	differences, err := s.AccountingDifferences(ctx, scope)
	must(err)
	if len(differences) != 4 {
		t.Fatalf("got %d differences", len(differences))
	}
	key := differences[0].Key
	must(s.UpdateDifference(ctx, key, "assign", "finance-reviewer", "oncall", "check fixture evidence"))
	must(s.UpdateDifference(ctx, key, "close", "", "finance-reviewer", "accepted for demonstration"))
	var journal uint64
	must(db.Raw("SELECT id FROM payment_journals WHERE action='fee'").Row().Scan(&journal))
	must(s.ReverseJournal(ctx, journal, "finance-reviewer", "fee correction drill"))
	if err := s.ReverseJournal(ctx, journal, "finance-reviewer", "duplicate reversal"); err == nil {
		t.Fatal("duplicate reversal accepted")
	}
	check("SELECT COUNT(*) FROM payment_accounting_audit", 3)
	check(`SELECT COUNT(*) FROM payment_journal_lines l JOIN payment_journals j ON l.journal_id=j.id WHERE j.source='reversal' AND l.account='channel_fee_expense' AND l.side='credit' AND l.amount=15`, 1)
	if _, err := s.ReconcileBills(ctx, scope, []byte(strings.Replace(trade, "17.10", "17.12", 1)), []byte(fund), time.Now()); err == nil {
		t.Fatal("same-period file modification accepted")
	}
	check("SELECT COUNT(*) FROM payment_reconciliation_differences", 4)
	var statusKey string
	must(db.Raw("SELECT difference_key FROM payment_reconciliation_differences WHERE reason='status'").Row().Scan(&statusKey))
	provider := &providerFixture{order: channel.Order{ID: "PENDING", Amount: 3500, Currency: "CNY"}, outcome: channel.Paid}
	must(s.RecheckDifference(ctx, provider, statusKey, "finance-reviewer", "query the missing callback"))
	check("SELECT COUNT(*) FROM payment_ledger WHERE payment_id='PENDING' AND kind='capture'", 1)
	check("SELECT COUNT(*) FROM payment_accounting_audit WHERE action='recheck'", 1)

}

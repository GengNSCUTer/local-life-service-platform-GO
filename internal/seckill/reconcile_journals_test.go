package seckill

import (
	"testing"

	"github.com/GengNSCUTer/local-life-service-platform-GO/common/journalrpc"
)

func TestDailyReportUnknownCaptureDay(t *testing.T) {
	const date = "2026-12-30"
	day, _ := shanghaiDay(date)
	a := []dailyAttempt{dailyTestAttempt("pilot", "captured")}
	j := dailyTestJournal(42, "pilot", "capture", day.start)
	j.OccurredAtUnknown = true
	for _, d := range []string{date, "2026-12-31"} {
		r := testDailyReport(t, d, a, []journalrpc.Journal{j}, true)
		if r.Complete || r.Captured.Count != 0 || *r.NetCents != 0 || r.PaidUnused.Count != 1 ||
			len(r.Entries) != 1 || r.Entries[0].Kind != "paid_unused" ||
			len(r.Differences) != 1 || r.Differences[0].Kind != "occurred_at_unknown" ||
			r.Differences[0].JournalID != j.ID || *r.Differences[0].ActualCents != 500 {
			t.Fatalf("unverified capture day counted or reported missing: %+v", r)
		}
	}
}

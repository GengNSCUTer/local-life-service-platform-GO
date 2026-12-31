//go:build !orderbench

package seckill

import (
	"os"
	"testing"
	"time"
)

func TestConfirmationDefaultBuildDoesNotRecord(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("HMDP_BENCH_CONFIRM_DIR", dir)
	s := &Service{}
	event := orderEvent{VoucherID: 9900, UserID: 1, ID: "ABCDEFGHIJKLMNOPQRSTUVWXYZ", AcceptedAtMS: 123}
	confirmed := time.UnixMilli(124)
	if n := testing.AllocsPerRun(100, func() { s.observeOrderConfirmation(event, confirmed) }); n != 0 {
		t.Fatalf("unexpected allocations per observation: %g", n)
	}
	if files, err := os.ReadDir(dir); err != nil || len(files) != 0 {
		t.Fatalf("default build created files: %v, %v", files, err)
	}
}

//go:build orderbench

package seckill

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func useConfirmationSource(t *testing.T, dir, generation string) string {
	t.Helper()
	t.Setenv("HMDP_BENCH_CONFIRM_DIR", dir)
	old := processConfirmations
	processConfirmations = confirmationSource(generation)
	t.Cleanup(func() {
		if l := processConfirmations(); l != nil {
			_ = l.file.Close()
		}
		processConfirmations = old
	})
	return filepath.Join(dir, "confirmations-"+generation)
}

func TestConfirmationRequiresDirectory(t *testing.T) {
	useConfirmationSource(t, "", "123-456")
	if processConfirmations() != nil {
		t.Fatal("enabled recording without a benchmark directory")
	}
}

func TestConfirmationSamplesPreserveClocks(t *testing.T) {
	dir := t.TempDir()
	path := useConfirmationSource(t, dir, "123-456") + ".tsv"
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("file before first confirmation: %v", err)
	}
	s := &Service{}
	confirmed := time.Unix(1, 123)
	for _, accepted := range []int64{900, 0, 1100} {
		s.observeOrderConfirmation(orderEvent{
			VoucherID: 9916, UserID: 2, ID: "V2-13-ABCDEFGHIJKLMNOPQRSTUVWXYZ", AcceptedAtMS: accepted,
		}, confirmed)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0600 {
		t.Fatalf("mode = %v", info.Mode())
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	prefix := filepath.Base(dir) + "\t123-456\t9916\t2\tV2-13-ABCDEFGHIJKLMNOPQRSTUVWXYZ\t"
	want := prefix + "900\t1000000123\n" + prefix + "0\t1000000123\n" + prefix + "1100\t1000000123\n"
	if string(data) != want {
		t.Fatalf("got %q, want %q", data, want)
	}
}

func TestConfirmationConcurrentWriters(t *testing.T) {
	dir := t.TempDir()
	path := useConfirmationSource(t, dir, "100-200") + ".tsv"
	var active sync.WaitGroup
	want := make(map[string]bool)
	for user := 1; user <= 64; user++ {
		want[fmt.Sprintf("%s\t100-200\t9900\t%d\tABCDEFGHIJKLMNOPQRSTUVWXYZ\t1\t2000000", filepath.Base(dir), user)] = true
		active.Go(func() {
			recordConfirmation(orderEvent{ID: "ABCDEFGHIJKLMNOPQRSTUVWXYZ", VoucherID: 9900, UserID: uint64(user), AcceptedAtMS: 1}, time.UnixMilli(2))
		})
	}
	active.Wait()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for line := range strings.SplitSeq(strings.TrimSuffix(string(data), "\n"), "\n") {
		if !want[line] {
			t.Fatalf("corrupt or duplicate line %q", line)
		}
		delete(want, line)
	}
	if len(want) != 0 {
		t.Fatalf("missing %d lines", len(want))
	}
}

func TestConfirmationIOFailuresInvalidateRun(t *testing.T) {
	t.Run("generation collision", func(t *testing.T) {
		path := useConfirmationSource(t, t.TempDir(), "123-456")
		if err := os.WriteFile(path+".tsv", []byte("previous generation\n"), 0600); err != nil {
			t.Fatal(err)
		}
		if processConfirmations() != nil {
			t.Fatal("reused an existing generation")
		}
		if data, err := os.ReadFile(path + ".tsv"); err != nil || string(data) != "previous generation\n" {
			t.Fatalf("previous file changed: %q, %v", data, err)
		}
		if _, err := os.Stat(path + ".error"); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("write failure", func(t *testing.T) {
		path := useConfirmationSource(t, t.TempDir(), "123-789")
		l := processConfirmations()
		if err := l.file.Close(); err != nil {
			t.Fatal(err)
		}
		recordConfirmation(orderEvent{ID: "ABCDEFGHIJKLMNOPQRSTUVWXYZ"}, time.Now())
		if !l.failed.Load() {
			t.Fatal("sampler continued after write failure")
		}
		if _, err := os.Stat(path + ".error"); err != nil {
			t.Fatal(err)
		}
	})
}

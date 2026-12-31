//go:build orderbench

package seckill

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Assign the process generation at startup, but open a file only on the first
// successful database commit. An idle worker never creates an empty sample.
var processConfirmations = confirmationSource(fmt.Sprintf("%d-%d", os.Getpid(), time.Now().UnixNano()))

func confirmationSource(generation string) func() *confirmationLog {
	return sync.OnceValue(func() *confirmationLog {
		dir := os.Getenv("HMDP_BENCH_CONFIRM_DIR")
		if dir == "" {
			return nil
		}
		l := &confirmationLog{
			run: filepath.Base(dir), generation: generation,
			path: filepath.Join(dir, "confirmations-"+generation),
		}
		if strings.ContainsAny(l.run, "\t\r\n") {
			l.fail(fmt.Errorf("invalid run name"))
			return nil
		}
		file, err := os.OpenFile(l.path+".tsv", os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil {
			l.fail(err)
			return nil
		}
		l.file = file
		return l
	})
}

type confirmationLog struct {
	run, generation, path string
	file                  *os.File
	failed                atomic.Bool
}

func recordConfirmation(event orderEvent, confirmedAt time.Time) {
	l := processConfirmations()
	if l == nil || l.failed.Load() {
		return
	}
	// Fprintf issues a single Write to the concurrency-safe file. The process
	// owns the descriptor for its lifetime, with no userspace buffer to flush.
	// Preserve missing or skewed clocks for the offline audit.
	if _, err := fmt.Fprintf(l.file, "%s\t%s\t%d\t%d\t%s\t%d\t%d\n", l.run, l.generation,
		event.VoucherID, event.UserID, event.ID, event.AcceptedAtMS, confirmedAt.UnixNano()); err != nil {
		l.fail(err)
	}
}

// A failed sample invalidates the run. The order is already committed, so
// never return a sampling error to the worker's business retry loop.
func (l *confirmationLog) fail(err error) {
	if l.failed.Swap(true) {
		return
	}
	fmt.Fprintf(os.Stderr, "HMDP_BENCH_CONFIRM_ERROR generation=%s: %v\n", l.generation, err)
	marker, markerErr := os.OpenFile(l.path+".error", os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if markerErr == nil {
		markerErr = marker.Close()
	}
	if markerErr != nil {
		fmt.Fprintf(os.Stderr, "HMDP_BENCH_CONFIRM_ERROR cannot mark invalid run: %v\n", markerErr)
	}
}

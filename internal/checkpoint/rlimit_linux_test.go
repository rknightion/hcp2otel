//go:build linux

package checkpoint_test

import (
	"bytes"
	"errors"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/rknightion/hcp2otel/internal/checkpoint"
)

func runRlimitFsizeHelper(t *testing.T, dir string) {
	t.Helper()
	dbPath := filepath.Join(dir, checkpoint.DefaultDBFileName)
	info, err := os.Stat(dbPath)
	if err != nil {
		t.Fatalf("stat db: %v", err)
	}
	t0 := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	s, err := checkpoint.Open(dir, &checkpoint.Options{Clock: func() time.Time { return t0 }})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = s.Close() }()

	// Ignore SIGXFSZ so exceeding RLIMIT_FSIZE returns EFBIG cleanly instead of terminating.
	signal.Ignore(syscall.SIGXFSZ)
	limit := uint64(info.Size())
	if err := unix.Setrlimit(unix.RLIMIT_FSIZE, &unix.Rlimit{Cur: limit, Max: limit}); err != nil {
		t.Fatalf("Setrlimit(RLIMIT_FSIZE): %v", err)
	}

	key := testStream("org-disk", "audit")
	_, commitErr := s.CommitPage(key, checkpoint.PageCommit{
		Cursor: &checkpoint.Cursor{HighWaterMark: t0.Add(time.Minute), Token: "should-fail-fsize"},
		Events: []checkpoint.EventRecord{
			{
				ID:            "ev-fsize",
				CounterDeltas: []checkpoint.CounterDelta{{Name: "events", Delta: 10}},
				Outbox:        &checkpoint.OutboxPayload{Kind: "audit.event", Body: bytes.Repeat([]byte("z"), 512*1024)},
			},
		},
	})
	if !errors.Is(commitErr, checkpoint.ErrDiskFull) {
		t.Fatalf("expected ErrDiskFull under RLIMIT_FSIZE, got %v", commitErr)
	}
}

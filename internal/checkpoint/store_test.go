package checkpoint_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sync"
	"syscall"
	"testing"
	"time"

	"go.etcd.io/bbolt"

	"github.com/rknightion/hcp2otel/internal/checkpoint"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock(t time.Time) *fakeClock {
	return &fakeClock{now: t.UTC()}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func testStream(org, stream string) checkpoint.StreamKey {
	return checkpoint.StreamKey{
		Product:      "terraform",
		Source:       "https://app.terraform.io",
		Organization: org,
		Stream:       stream,
	}
}

func TestAtomicCommitRestartAndOrgIsolation(t *testing.T) {
	dir := t.TempDir()
	clk := newFakeClock(time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC))

	orgA := testStream("org-alpha", "runs")
	orgB := testStream("org-beta", "runs")
	// Delimiter-tricky keys that would collide under naive "/" joining.
	tricky1 := checkpoint.StreamKey{Product: "p", Source: "s", Organization: "a/b", Stream: "c"}
	tricky2 := checkpoint.StreamKey{Product: "p", Source: "s", Organization: "a", Stream: "b/c"}

	s, err := checkpoint.Open(dir, &checkpoint.Options{Clock: clk.Now})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	t1 := clk.Now()
	// Commit page to orgA including an intra-page duplicate ID ("run-001:applied").
	resA, err := s.CommitPage(orgA, checkpoint.PageCommit{
		Cursor: &checkpoint.Cursor{HighWaterMark: t1, Token: "alpha-p1"},
		Events: []checkpoint.EventRecord{
			{
				ID:            "run-001:applied",
				SourceTime:    t1.Add(-2 * time.Minute),
				CounterDeltas: []checkpoint.CounterDelta{{Name: "run.completed|applied", Delta: 1}},
				Outbox: &checkpoint.OutboxPayload{
					Kind:       "run.transition",
					SourceTime: t1.Add(-2 * time.Minute),
					Attributes: map[string]string{"org": "org-alpha", "outcome": "applied"},
				},
			},
			{
				// Intra-page duplicate must not double-count or double-enqueue.
				ID:            "run-001:applied",
				SourceTime:    t1.Add(-2 * time.Minute),
				CounterDeltas: []checkpoint.CounterDelta{{Name: "run.completed|applied", Delta: 1}},
				Outbox: &checkpoint.OutboxPayload{
					Kind:       "run.transition",
					Attributes: map[string]string{"org": "org-alpha", "outcome": "applied"},
				},
			},
			{
				ID:            "run-002:errored",
				SourceTime:    t1.Add(-1 * time.Minute),
				CounterDeltas: []checkpoint.CounterDelta{{Name: "run.completed|errored", Delta: 1}},
				Outbox: &checkpoint.OutboxPayload{
					Kind:       "run.transition",
					Attributes: map[string]string{"org": "org-alpha", "outcome": "errored"},
				},
			},
		},
		ActiveUpserts: []checkpoint.ActiveEntity{
			{ID: "run-active-1", Metadata: []byte(`{"phase":"planning"}`)},
		},
	})
	if err != nil {
		t.Fatalf("CommitPage(orgA): %v", err)
	}
	if resA.AppliedEvents != 2 || resA.DuplicateEvents != 1 || len(resA.OutboxSeqs) != 2 {
		t.Fatalf("unexpected orgA commit result: %+v", resA)
	}

	// Commit to tricky1 and verify tricky2 stays isolated.
	if _, err := s.CommitPage(tricky1, checkpoint.PageCommit{
		Cursor: &checkpoint.Cursor{HighWaterMark: t1, Token: "tricky-1"},
		Events: []checkpoint.EventRecord{{ID: "shared-id", CounterDeltas: []checkpoint.CounterDelta{{Name: "c", Delta: 3}}}},
	}); err != nil {
		t.Fatalf("CommitPage(tricky1): %v", err)
	}

	if err := s.Verify(); err != nil {
		t.Fatalf("Verify before restart: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen store and replay overlapping IDs in orgA while committing the SAME IDs in orgB.
	clk.Advance(1 * time.Minute)
	s, err = checkpoint.Open(dir, &checkpoint.Options{Clock: clk.Now})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = s.Close() }()

	// Replay orgA with overlapping IDs: must be fully deduplicated.
	replayA, err := s.CommitPage(orgA, checkpoint.PageCommit{
		Events: []checkpoint.EventRecord{
			{
				ID:            "run-001:applied",
				CounterDeltas: []checkpoint.CounterDelta{{Name: "run.completed|applied", Delta: 1}},
				Outbox:        &checkpoint.OutboxPayload{Kind: "run.transition"},
			},
			{
				ID:            "run-002:errored",
				CounterDeltas: []checkpoint.CounterDelta{{Name: "run.completed|errored", Delta: 1}},
				Outbox:        &checkpoint.OutboxPayload{Kind: "run.transition"},
			},
		},
	})
	if err != nil {
		t.Fatalf("replay orgA: %v", err)
	}
	if replayA.AppliedEvents != 0 || replayA.DuplicateEvents != 2 || len(replayA.OutboxSeqs) != 0 {
		t.Fatalf("expected full dedup on orgA replay, got %+v", replayA)
	}

	// Commit exact same event IDs, counter names, and active entity ID in orgB: must NOT collide!
	t2 := clk.Now()
	resB, err := s.CommitPage(orgB, checkpoint.PageCommit{
		Cursor: &checkpoint.Cursor{HighWaterMark: t2, Token: "beta-p1"},
		Events: []checkpoint.EventRecord{
			{
				ID:            "run-001:applied",
				CounterDeltas: []checkpoint.CounterDelta{{Name: "run.completed|applied", Delta: 7}},
				Outbox: &checkpoint.OutboxPayload{
					Kind:       "run.transition",
					Attributes: map[string]string{"org": "org-beta", "outcome": "applied"},
				},
			},
			{
				ID:            "run-002:errored",
				CounterDeltas: []checkpoint.CounterDelta{{Name: "run.completed|errored", Delta: 2}},
				Outbox: &checkpoint.OutboxPayload{
					Kind:       "run.transition",
					Attributes: map[string]string{"org": "org-beta", "outcome": "errored"},
				},
			},
		},
		ActiveUpserts: []checkpoint.ActiveEntity{
			{ID: "run-active-1", Metadata: []byte(`{"phase":"applying"}`)},
		},
	})
	if err != nil {
		t.Fatalf("CommitPage(orgB): %v", err)
	}
	if resB.AppliedEvents != 2 || resB.DuplicateEvents != 0 || len(resB.OutboxSeqs) != 2 {
		t.Fatalf("orgB collided with orgA dedup state: %+v", resB)
	}

	// Assert exact values for orgA, orgB, and tricky2.
	snapA, err := s.StreamSnapshot(orgA)
	if err != nil {
		t.Fatalf("StreamSnapshot(orgA): %v", err)
	}
	if !snapA.HasCursor || snapA.Cursor.Token != "alpha-p1" || !snapA.Cursor.HighWaterMark.Equal(t1) {
		t.Fatalf("unexpected orgA cursor: %+v", snapA.Cursor)
	}
	if snapA.Counters["run.completed|applied"] != 1 || snapA.Counters["run.completed|errored"] != 1 {
		t.Fatalf("orgA counters corrupted: %+v", snapA.Counters)
	}
	if len(snapA.ActiveEntities) != 1 || string(snapA.ActiveEntities[0].Metadata) != `{"phase":"planning"}` {
		t.Fatalf("orgA active entities corrupted: %+v", snapA.ActiveEntities)
	}

	snapB, err := s.StreamSnapshot(orgB)
	if err != nil {
		t.Fatalf("StreamSnapshot(orgB): %v", err)
	}
	if !snapB.HasCursor || snapB.Cursor.Token != "beta-p1" || !snapB.Cursor.HighWaterMark.Equal(t2) {
		t.Fatalf("unexpected orgB cursor: %+v", snapB.Cursor)
	}
	if snapB.Counters["run.completed|applied"] != 7 || snapB.Counters["run.completed|errored"] != 2 {
		t.Fatalf("orgB counters wrong: %+v", snapB.Counters)
	}
	if len(snapB.ActiveEntities) != 1 || string(snapB.ActiveEntities[0].Metadata) != `{"phase":"applying"}` {
		t.Fatalf("orgB active entities wrong: %+v", snapB.ActiveEntities)
	}

	outA, err := s.PeekOutbox(orgA, 10)
	if err != nil || len(outA) != 2 || outA[0].Payload.Attributes["org"] != "org-alpha" {
		t.Fatalf("orgA outbox isolation failed: err=%v records=%+v", err, outA)
	}
	outB, err := s.PeekOutbox(orgB, 10)
	if err != nil || len(outB) != 2 || outB[0].Payload.Attributes["org"] != "org-beta" {
		t.Fatalf("orgB outbox isolation failed: err=%v records=%+v", err, outB)
	}

	hasTricky2, err := s.HasDedup(tricky2, "shared-id")
	if err != nil || hasTricky2 {
		t.Fatalf("delimiter collision between tricky1 and tricky2: has=%v err=%v", hasTricky2, err)
	}

	if err := s.Verify(); err != nil {
		t.Fatalf("Verify after restart: %v", err)
	}
}

func TestCrashBeforeAndAfterCommitSubprocess(t *testing.T) {
	key := testStream("org-crash", "runs")
	t1 := time.Date(2026, 12, 12, 11, 0, 0, 0, time.UTC)
	t2 := t1.Add(5 * time.Minute)

	seedBaseline := func(dir string) {
		t.Helper()
		s, err := checkpoint.Open(dir, &checkpoint.Options{Clock: func() time.Time { return t1 }})
		if err != nil {
			t.Fatalf("seed Open: %v", err)
		}
		defer func() { _ = s.Close() }()
		if _, err := s.CommitPage(key, checkpoint.PageCommit{
			Cursor: &checkpoint.Cursor{HighWaterMark: t1, Token: "page-1"},
			Events: []checkpoint.EventRecord{
				{
					ID:            "ev-1",
					CounterDeltas: []checkpoint.CounterDelta{{Name: "completed", Delta: 1}},
					Outbox:        &checkpoint.OutboxPayload{Kind: "run.transition", Attributes: map[string]string{"id": "ev-1"}},
				},
			},
			ActiveUpserts: []checkpoint.ActiveEntity{{ID: "run-active-1"}},
		}); err != nil {
			t.Fatalf("seed CommitPage: %v", err)
		}
	}

	t.Run("crash before commit leaves prior state intact", func(t *testing.T) {
		dir := t.TempDir()
		seedBaseline(dir)

		cmd := exec.Command(os.Args[0], "-test.run=^TestHelperSubprocess$")
		cmd.Env = append(os.Environ(),
			"CHECKPOINT_HELPER_MODE=crash_before_commit",
			"CHECKPOINT_HELPER_DIR="+dir,
		)
		out, err := cmd.CombinedOutput()
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) || exitErr.ExitCode() != 99 {
			t.Fatalf("expected child exit 99, got err=%v output=%s", err, string(out))
		}

		// Reopen after ungraceful process termination: flock was released by kernel,
		// and all pre-crash state must remain completely untouched.
		s, err := checkpoint.Open(dir, &checkpoint.Options{Clock: func() time.Time { return t2 }})
		if err != nil {
			t.Fatalf("reopen after crash before commit: %v", err)
		}
		defer func() { _ = s.Close() }()

		snap, err := s.StreamSnapshot(key)
		if err != nil {
			t.Fatalf("StreamSnapshot: %v", err)
		}
		if !snap.HasCursor || snap.Cursor.Token != "page-1" || !snap.Cursor.HighWaterMark.Equal(t1) {
			t.Fatalf("cursor mutated across pre-commit crash: %+v", snap.Cursor)
		}
		if snap.Counters["completed"] != 1 {
			t.Fatalf("counter mutated across pre-commit crash: %+v", snap.Counters)
		}
		if has, err := s.HasDedup(key, "ev-2"); err != nil || has {
			t.Fatalf("ev-2 leaked into dedup across pre-commit crash: has=%v err=%v", has, err)
		}
		if len(snap.ActiveEntities) != 1 || snap.ActiveEntities[0].ID != "run-active-1" {
			t.Fatalf("active entities mutated across pre-commit crash: %+v", snap.ActiveEntities)
		}
		outbox, err := s.PeekOutbox(key, 10)
		if err != nil || len(outbox) != 1 || outbox[0].Payload.EventID != "ev-1" {
			t.Fatalf("outbox mutated across pre-commit crash: err=%v records=%+v", err, outbox)
		}
		if err := s.Verify(); err != nil {
			t.Fatalf("Verify after crash before commit: %v", err)
		}
	})

	t.Run("crash after commit preserves state and deduplicates replay", func(t *testing.T) {
		dir := t.TempDir()
		seedBaseline(dir)

		cmd := exec.Command(os.Args[0], "-test.run=^TestHelperSubprocess$")
		cmd.Env = append(os.Environ(),
			"CHECKPOINT_HELPER_MODE=crash_after_commit",
			"CHECKPOINT_HELPER_DIR="+dir,
		)
		out, err := cmd.CombinedOutput()
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) || exitErr.ExitCode() != 99 {
			t.Fatalf("expected child exit 99, got err=%v output=%s", err, string(out))
		}

		// Reopen: Page 2 must be durable on disk.
		s, err := checkpoint.Open(dir, &checkpoint.Options{Clock: func() time.Time { return t2 }})
		if err != nil {
			t.Fatalf("reopen after crash after commit: %v", err)
		}
		defer func() { _ = s.Close() }()

		snap, err := s.StreamSnapshot(key)
		if err != nil {
			t.Fatalf("StreamSnapshot: %v", err)
		}
		if !snap.HasCursor || snap.Cursor.Token != "page-2" || !snap.Cursor.HighWaterMark.Equal(t2) {
			t.Fatalf("committed cursor lost on post-commit crash: %+v", snap.Cursor)
		}
		if snap.Counters["completed"] != 6 {
			t.Fatalf("committed counter lost on post-commit crash: got %d, want 6", snap.Counters["completed"])
		}
		if len(snap.ActiveEntities) != 1 || snap.ActiveEntities[0].ID != "run-active-2" {
			t.Fatalf("committed active entities lost: %+v", snap.ActiveEntities)
		}

		// Caller replays the overlapping page (ev-2 already committed + ev-3 new).
		replay, err := s.CommitPage(key, checkpoint.PageCommit{
			Cursor: &checkpoint.Cursor{HighWaterMark: t2.Add(time.Minute), Token: "page-2-replay"},
			Events: []checkpoint.EventRecord{
				{
					ID:            "ev-2",
					CounterDeltas: []checkpoint.CounterDelta{{Name: "completed", Delta: 5}},
					Outbox:        &checkpoint.OutboxPayload{Kind: "run.transition", Attributes: map[string]string{"id": "ev-2"}},
				},
				{
					ID:            "ev-3",
					CounterDeltas: []checkpoint.CounterDelta{{Name: "completed", Delta: 2}},
					Outbox:        &checkpoint.OutboxPayload{Kind: "run.transition", Attributes: map[string]string{"id": "ev-3"}},
				},
			},
		})
		if err != nil {
			t.Fatalf("replay CommitPage: %v", err)
		}
		if replay.AppliedEvents != 1 || replay.DuplicateEvents != 1 || len(replay.OutboxSeqs) != 1 {
			t.Fatalf("unexpected replay result: %+v", replay)
		}
		counters, err := s.Counters(key)
		if err != nil {
			t.Fatalf("Counters: %v", err)
		}
		if counters["completed"] != 8 {
			t.Fatalf("expected counter=8 (1+5+2), got %d", counters["completed"])
		}
		outbox, err := s.PeekOutbox(key, 10)
		if err != nil || len(outbox) != 3 {
			t.Fatalf("expected 3 unique outbox records (ev-1, ev-2, ev-3), err=%v records=%+v", err, outbox)
		}
		if outbox[0].Payload.EventID != "ev-1" || outbox[1].Payload.EventID != "ev-2" || outbox[2].Payload.EventID != "ev-3" {
			t.Fatalf("unexpected outbox order/IDs: %+v", outbox)
		}
		if err := s.Verify(); err != nil {
			t.Fatalf("Verify after replay: %v", err)
		}
	})
}

func TestFullDiskRollsBackCleanly(t *testing.T) {
	key := testStream("org-disk", "audit")
	t0 := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)

	t.Run("bbolt MaxFileSizeBytes rolls back real commit cleanly", func(t *testing.T) {
		dir := t.TempDir()
		s, err := checkpoint.Open(dir, &checkpoint.Options{Clock: func() time.Time { return t0 }})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		if _, err := s.CommitPage(key, checkpoint.PageCommit{
			Cursor: &checkpoint.Cursor{HighWaterMark: t0, Token: "baseline"},
			Events: []checkpoint.EventRecord{
				{
					ID:            "ev-base",
					CounterDeltas: []checkpoint.CounterDelta{{Name: "events", Delta: 1}},
					Outbox:        &checkpoint.OutboxPayload{Kind: "audit.event"},
				},
			},
		}); err != nil {
			t.Fatalf("baseline CommitPage: %v", err)
		}
		info, err := os.Stat(s.Path())
		if err != nil {
			t.Fatalf("stat db: %v", err)
		}
		if err := s.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		// Reopen with MaxFileSizeBytes pinned to current file size so any growth fails inside bbolt tx.Commit.
		s, err = checkpoint.Open(dir, &checkpoint.Options{
			Clock:            func() time.Time { return t0.Add(time.Minute) },
			MaxFileSizeBytes: info.Size(),
		})
		if err != nil {
			t.Fatalf("reopen with tight MaxFileSizeBytes: %v", err)
		}

		largeBody := bytes.Repeat([]byte("a"), 256*1024)
		_, commitErr := s.CommitPage(key, checkpoint.PageCommit{
			Cursor: &checkpoint.Cursor{HighWaterMark: t0.Add(time.Minute), Token: "should-rollback"},
			Events: []checkpoint.EventRecord{
				{
					ID:            "ev-too-big",
					CounterDeltas: []checkpoint.CounterDelta{{Name: "events", Delta: 99}},
					Outbox:        &checkpoint.OutboxPayload{Kind: "audit.event", Body: largeBody},
				},
			},
		})
		if !errors.Is(commitErr, checkpoint.ErrDiskFull) {
			t.Fatalf("expected ErrDiskFull, got %v", commitErr)
		}

		// Live store handle must still read uncorrupted baseline state.
		snap, err := s.StreamSnapshot(key)
		if err != nil {
			t.Fatalf("StreamSnapshot after ErrDiskFull: %v", err)
		}
		if snap.Cursor.Token != "baseline" || snap.Counters["events"] != 1 || snap.DedupCount != 1 {
			t.Fatalf("baseline state altered after ErrDiskFull: %+v", snap)
		}
		if err := s.Verify(); err != nil {
			t.Fatalf("Verify after ErrDiskFull: %v", err)
		}
		if err := s.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		// Reopen without tight limit: store is healthy and accepts new commits.
		s, err = checkpoint.Open(dir, &checkpoint.Options{Clock: func() time.Time { return t0.Add(2 * time.Minute) }})
		if err != nil {
			t.Fatalf("reopen after freeing space: %v", err)
		}
		defer func() { _ = s.Close() }()
		if _, err := s.CommitPage(key, checkpoint.PageCommit{
			Cursor: &checkpoint.Cursor{HighWaterMark: t0.Add(2 * time.Minute), Token: "recovered"},
			Events: []checkpoint.EventRecord{{ID: "ev-after-recovery", CounterDeltas: []checkpoint.CounterDelta{{Name: "events", Delta: 1}}}},
		}); err != nil {
			t.Fatalf("CommitPage after recovery: %v", err)
		}
		if err := s.Verify(); err != nil {
			t.Fatalf("Verify after recovery: %v", err)
		}
	})

	t.Run("injected ENOSPC classifies as ErrDiskFull and rolls back", func(t *testing.T) {
		dir := t.TempDir()
		failNext := false
		s, err := checkpoint.Open(dir, &checkpoint.Options{
			Clock: func() time.Time { return t0 },
			FaultHooks: &checkpoint.FaultHooks{
				BeforeCommit: func() error {
					if failNext {
						return syscall.ENOSPC
					}
					return nil
				},
			},
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = s.Close() }()

		if _, err := s.CommitPage(key, checkpoint.PageCommit{
			Cursor: &checkpoint.Cursor{HighWaterMark: t0, Token: "ok"},
			Events: []checkpoint.EventRecord{{ID: "ev-1", CounterDeltas: []checkpoint.CounterDelta{{Name: "n", Delta: 1}}}},
		}); err != nil {
			t.Fatalf("initial commit: %v", err)
		}

		failNext = true
		_, err = s.CommitPage(key, checkpoint.PageCommit{
			Cursor: &checkpoint.Cursor{HighWaterMark: t0.Add(time.Minute), Token: "enospc"},
			Events: []checkpoint.EventRecord{{ID: "ev-2", CounterDeltas: []checkpoint.CounterDelta{{Name: "n", Delta: 5}}}},
		})
		if !errors.Is(err, checkpoint.ErrDiskFull) || !errors.Is(err, syscall.ENOSPC) {
			t.Fatalf("expected ErrDiskFull wrapping ENOSPC, got %v", err)
		}

		snap, err := s.StreamSnapshot(key)
		if err != nil {
			t.Fatalf("StreamSnapshot: %v", err)
		}
		if snap.Cursor.Token != "ok" || snap.Counters["n"] != 1 || snap.DedupCount != 1 {
			t.Fatalf("state leaked on ENOSPC rollback: %+v", snap)
		}
		if err := s.Verify(); err != nil {
			t.Fatalf("Verify: %v", err)
		}
	})

	if runtime.GOOS == "linux" {
		t.Run("kernel RLIMIT_FSIZE write failure rolls back cleanly", func(t *testing.T) {
			dir := t.TempDir()
			s, err := checkpoint.Open(dir, &checkpoint.Options{Clock: func() time.Time { return t0 }})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			if _, err := s.CommitPage(key, checkpoint.PageCommit{
				Cursor: &checkpoint.Cursor{HighWaterMark: t0, Token: "before-fsize"},
				Events: []checkpoint.EventRecord{{ID: "ev-base", CounterDeltas: []checkpoint.CounterDelta{{Name: "events", Delta: 2}}}},
			}); err != nil {
				t.Fatalf("seed: %v", err)
			}
			if err := s.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			cmd := exec.Command(os.Args[0], "-test.run=^TestHelperSubprocess$")
			cmd.Env = append(os.Environ(),
				"CHECKPOINT_HELPER_MODE=rlimit_fsize",
				"CHECKPOINT_HELPER_DIR="+dir,
			)
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("rlimit_fsize helper failed: err=%v output=%s", err, string(out))
			}

			s, err = checkpoint.Open(dir, &checkpoint.Options{Clock: func() time.Time { return t0 }})
			if err != nil {
				t.Fatalf("reopen after RLIMIT_FSIZE: %v", err)
			}
			defer func() { _ = s.Close() }()
			snap, err := s.StreamSnapshot(key)
			if err != nil {
				t.Fatalf("StreamSnapshot: %v", err)
			}
			if snap.Cursor.Token != "before-fsize" || snap.Counters["events"] != 2 || snap.DedupCount != 1 {
				t.Fatalf("baseline damaged after RLIMIT_FSIZE failure: %+v", snap)
			}
			if err := s.Verify(); err != nil {
				t.Fatalf("Verify: %v", err)
			}
		})
	}
}

func TestCorruptionDetectionNeverWipes(t *testing.T) {
	key := testStream("org-corrupt", "runs")
	t0 := time.Date(2026, 12, 12, 13, 0, 0, 0, time.UTC)
	const sentinelToken = "cursor-token-unique-sentinel-987654"

	seedStore := func(t *testing.T) string {
		t.Helper()
		dir := t.TempDir()
		s, err := checkpoint.Open(dir, &checkpoint.Options{Clock: func() time.Time { return t0 }})
		if err != nil {
			t.Fatalf("seed Open: %v", err)
		}
		if _, err := s.CommitPage(key, checkpoint.PageCommit{
			Cursor: &checkpoint.Cursor{HighWaterMark: t0, Token: sentinelToken},
			Events: []checkpoint.EventRecord{
				{
					ID:            "ev-sentinel",
					CounterDeltas: []checkpoint.CounterDelta{{Name: "runs", Delta: 1}},
					Outbox:        &checkpoint.OutboxPayload{Kind: "run.transition"},
				},
			},
		}); err != nil {
			t.Fatalf("seed CommitPage: %v", err)
		}
		if err := s.Close(); err != nil {
			t.Fatalf("seed Close: %v", err)
		}
		return dir
	}

	cases := []struct {
		name    string
		corrupt func(t *testing.T, dbPath string)
		wantErr error
	}{
		{
			name: "corrupted meta pages",
			corrupt: func(t *testing.T, dbPath string) {
				data, err := os.ReadFile(dbPath)
				if err != nil {
					t.Fatalf("ReadFile: %v", err)
				}
				// Corrupt both alternating meta pages (page 0 and page 1).
				pageSize := os.Getpagesize()
				for i := 0; i < 2*pageSize && i < len(data); i++ {
					data[i] ^= 0xFF
				}
				if err := os.WriteFile(dbPath, data, 0o600); err != nil {
					t.Fatalf("WriteFile: %v", err)
				}
			},
			wantErr: checkpoint.ErrCorrupt,
		},
		{
			name: "truncated to zero bytes",
			corrupt: func(t *testing.T, dbPath string) {
				if err := os.Truncate(dbPath, 0); err != nil {
					t.Fatalf("Truncate: %v", err)
				}
			},
			wantErr: checkpoint.ErrCorrupt,
		},
		{
			name: "truncated mid-header",
			corrupt: func(t *testing.T, dbPath string) {
				if err := os.Truncate(dbPath, 128); err != nil {
					t.Fatalf("Truncate: %v", err)
				}
			},
			wantErr: checkpoint.ErrCorrupt,
		},
		{
			name: "single-bit flip inside persisted record payload",
			corrupt: func(t *testing.T, dbPath string) {
				data, err := os.ReadFile(dbPath)
				if err != nil {
					t.Fatalf("ReadFile: %v", err)
				}
				idx := bytes.Index(data, []byte(sentinelToken))
				if idx < 0 {
					t.Fatalf("could not locate sentinel token in db file")
				}
				// Flip a single bit inside the JSON value without touching bbolt page headers.
				data[idx] ^= 0x01
				if err := os.WriteFile(dbPath, data, 0o600); err != nil {
					t.Fatalf("WriteFile: %v", err)
				}
			},
			wantErr: checkpoint.ErrCorrupt,
		},
		{
			name: "unsupported future schema version",
			corrupt: func(t *testing.T, dbPath string) {
				db, err := bbolt.Open(dbPath, 0o600, &bbolt.Options{Timeout: time.Second})
				if err != nil {
					t.Fatalf("bbolt.Open: %v", err)
				}
				defer func() { _ = db.Close() }()
				if err := db.Update(func(tx *bbolt.Tx) error {
					mb := tx.Bucket([]byte("meta"))
					raw := mb.Get([]byte("schema"))
					if len(raw) <= 5 {
						return fmt.Errorf("unexpected schema envelope length %d", len(raw))
					}
					var sm map[string]any
					if err := json.Unmarshal(raw[5:], &sm); err != nil {
						return err
					}
					sm["schema_version"] = 99
					payload, err := json.Marshal(sm)
					if err != nil {
						return err
					}
					// Recompute valid CRC32C envelope so only schema version triggers failure.
					reencoded := makeValidEnvelopeForTest(payload)
					return mb.Put([]byte("schema"), reencoded)
				}); err != nil {
					t.Fatalf("bump schema version: %v", err)
				}
			},
			wantErr: checkpoint.ErrUnsupportedSchema,
		},
		{
			name: "empty bbolt database missing schema metadata",
			corrupt: func(t *testing.T, dbPath string) {
				if err := os.Remove(dbPath); err != nil {
					t.Fatalf("Remove: %v", err)
				}
				db, err := bbolt.Open(dbPath, 0o600, &bbolt.Options{Timeout: time.Second})
				if err != nil {
					t.Fatalf("bbolt.Open: %v", err)
				}
				_ = db.Close()
			},
			wantErr: checkpoint.ErrCorrupt,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := seedStore(t)
			dbPath := filepath.Join(dir, checkpoint.DefaultDBFileName)

			tc.corrupt(t, dbPath)

			beforeBytes, err := os.ReadFile(dbPath)
			if err != nil {
				t.Fatalf("ReadFile before Open: %v", err)
			}
			beforeSum := sha256.Sum256(beforeBytes)

			s, err := checkpoint.Open(dir, nil)
			if s != nil {
				_ = s.Close()
				t.Fatalf("expected Open to fail, got store handle")
			}
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("Open error = %v, want %v", err, tc.wantErr)
			}

			// File on disk must remain bit-for-bit untouched (never silently wiped).
			afterBytes, err := os.ReadFile(dbPath)
			if err != nil {
				t.Fatalf("ReadFile after Open: %v", err)
			}
			afterSum := sha256.Sum256(afterBytes)
			if afterSum != beforeSum {
				t.Fatalf("corrupt database file was modified by failed Open")
			}
		})
	}
}

func TestSecondWriterLocking(t *testing.T) {
	dir := t.TempDir()
	key := testStream("org-lock", "runs")

	// 1. In-process second writer fails immediately while first holds lock.
	first, err := checkpoint.Open(dir, nil)
	if err != nil {
		t.Fatalf("first Open: %v", err)
	}
	if _, err := first.CommitPage(key, checkpoint.PageCommit{
		Cursor: &checkpoint.Cursor{Token: "writer-1"},
	}); err != nil {
		t.Fatalf("first CommitPage: %v", err)
	}

	second, err := checkpoint.Open(dir, nil)
	if !errors.Is(err, checkpoint.ErrLocked) || second != nil {
		t.Fatalf("expected ErrLocked on second writer, got store=%v err=%v", second, err)
	}

	// Reset and Restore must also refuse while first writer holds lock.
	if err := checkpoint.Reset(dir); !errors.Is(err, checkpoint.ErrLocked) {
		t.Fatalf("expected ErrLocked on Reset while locked, got %v", err)
	}
	backupPath := filepath.Join(t.TempDir(), "backup.db")
	if err := first.Backup(backupPath); err != nil {
		t.Fatalf("Backup: %v", err)
	}
	if err := checkpoint.Restore(dir, backupPath); !errors.Is(err, checkpoint.ErrLocked) {
		t.Fatalf("expected ErrLocked on Restore while locked, got %v", err)
	}

	if err := first.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}

	// Once first closes, second opens cleanly and sees first's state.
	second, err = checkpoint.Open(dir, nil)
	if err != nil {
		t.Fatalf("second Open after close: %v", err)
	}
	cur, ok, err := second.Cursor(key)
	if err != nil || !ok || cur.Token != "writer-1" {
		t.Fatalf("expected writer-1 cursor, got ok=%v cur=%+v err=%v", ok, cur, err)
	}
	if err := second.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}

	// 2. Separate OS process holding exclusive lock blocks parent Open until exit.
	readyFile := filepath.Join(t.TempDir(), "ready")
	releaseFile := filepath.Join(t.TempDir(), "release")
	cmd := exec.Command(os.Args[0], "-test.run=^TestHelperSubprocess$")
	cmd.Env = append(os.Environ(),
		"CHECKPOINT_HELPER_MODE=hold_lock",
		"CHECKPOINT_HELPER_DIR="+dir,
		"CHECKPOINT_HELPER_READY="+readyFile,
		"CHECKPOINT_HELPER_RELEASE="+releaseFile,
	)
	if err := cmd.Start(); err != nil {
		t.Fatalf("start lock holder subprocess: %v", err)
	}
	defer func() {
		_ = os.WriteFile(releaseFile, []byte("go"), 0o600)
		_ = cmd.Wait()
	}()

	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := os.Stat(readyFile); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for subprocess lock holder")
		}
		time.Sleep(15 * time.Millisecond)
	}

	blocked, err := checkpoint.Open(dir, &checkpoint.Options{LockTimeout: 25 * time.Millisecond})
	if !errors.Is(err, checkpoint.ErrLocked) || blocked != nil {
		t.Fatalf("expected ErrLocked against subprocess writer, got store=%v err=%v", blocked, err)
	}

	// Signal subprocess to close and exit.
	if err := os.WriteFile(releaseFile, []byte("release"), 0o600); err != nil {
		t.Fatalf("signal release: %v", err)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatalf("subprocess exit: %v", err)
	}

	afterChild, err := checkpoint.Open(dir, nil)
	if err != nil {
		t.Fatalf("Open after subprocess release: %v", err)
	}
	defer func() { _ = afterChild.Close() }()
	cur, ok, err = afterChild.Cursor(key)
	if err != nil || !ok || cur.Token != "writer-subprocess" {
		t.Fatalf("expected writer-subprocess cursor, got ok=%v cur=%+v err=%v", ok, cur, err)
	}
}

func TestSafeRecoveryBackupRestoreAndReset(t *testing.T) {
	dir := t.TempDir()
	backupDir := t.TempDir()
	backupPath := filepath.Join(backupDir, "checkpoint-backup.db")
	key := testStream("org-recovery", "runs")
	t1 := time.Date(2026, 12, 12, 14, 0, 0, 0, time.UTC)

	s, err := checkpoint.Open(dir, &checkpoint.Options{Clock: func() time.Time { return t1 }})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if _, err := s.CommitPage(key, checkpoint.PageCommit{
		Cursor: &checkpoint.Cursor{HighWaterMark: t1, Token: "snap-t1"},
		Events: []checkpoint.EventRecord{
			{
				ID:            "ev-t1",
				CounterDeltas: []checkpoint.CounterDelta{{Name: "completed", Delta: 4}},
				Outbox:        &checkpoint.OutboxPayload{Kind: "run.transition"},
			},
		},
	}); err != nil {
		t.Fatalf("CommitPage(t1): %v", err)
	}
	if err := s.Backup(backupPath); err != nil {
		t.Fatalf("Backup: %v", err)
	}

	// Mutate further at t2, then close and corrupt live db.
	if _, err := s.CommitPage(key, checkpoint.PageCommit{
		Cursor: &checkpoint.Cursor{HighWaterMark: t1.Add(time.Minute), Token: "snap-t2"},
		Events: []checkpoint.EventRecord{{ID: "ev-t2", CounterDeltas: []checkpoint.CounterDelta{{Name: "completed", Delta: 1}}}},
	}); err != nil {
		t.Fatalf("CommitPage(t2): %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	dbPath := filepath.Join(dir, checkpoint.DefaultDBFileName)
	if err := os.WriteFile(dbPath, []byte("corrupted-beyond-repair"), 0o600); err != nil {
		t.Fatalf("corrupt live db: %v", err)
	}
	if _, err := checkpoint.Open(dir, nil); !errors.Is(err, checkpoint.ErrCorrupt) {
		t.Fatalf("expected ErrCorrupt on corrupted live db, got %v", err)
	}

	// Restore must reject a corrupt backup file before replacing live db.
	badBackup := filepath.Join(backupDir, "bad-backup.db")
	if err := os.WriteFile(badBackup, []byte("not-a-valid-db"), 0o600); err != nil {
		t.Fatalf("write bad backup: %v", err)
	}
	if err := checkpoint.Restore(dir, badBackup); !errors.Is(err, checkpoint.ErrCorrupt) {
		t.Fatalf("expected ErrCorrupt when restoring bad backup, got %v", err)
	}

	// Restore from verified backupPath succeeds and recovers exact T1 state.
	if err := checkpoint.Restore(dir, backupPath); err != nil {
		t.Fatalf("Restore: %v", err)
	}

	// Attempting Restore with a corrupt backup against a HEALTHY live store
	// must fail with ErrCorrupt and leave the healthy live store untouched.
	if err := checkpoint.Restore(dir, badBackup); !errors.Is(err, checkpoint.ErrCorrupt) {
		t.Fatalf("expected ErrCorrupt when restoring bad backup over healthy store, got %v", err)
	}

	s, err = checkpoint.Open(dir, nil)
	if err != nil {
		t.Fatalf("Open after Restore: %v", err)
	}
	snap, err := s.StreamSnapshot(key)
	if err != nil {
		t.Fatalf("StreamSnapshot: %v", err)
	}
	if snap.Cursor.Token != "snap-t1" || snap.Counters["completed"] != 4 || snap.DedupCount != 1 || snap.OutboxCount != 1 {
		t.Fatalf("restored state mismatch: %+v", snap)
	}
	if err := s.Verify(); err != nil {
		t.Fatalf("Verify after Restore: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Corrupt again and recover via explicit Reset.
	if err := os.WriteFile(dbPath, []byte("corrupt-again"), 0o600); err != nil {
		t.Fatalf("corrupt live db again: %v", err)
	}
	if err := checkpoint.Reset(dir); err != nil {
		t.Fatalf("Reset: %v", err)
	}

	s, err = checkpoint.Open(dir, nil)
	if err != nil {
		t.Fatalf("Open after Reset: %v", err)
	}
	defer func() { _ = s.Close() }()
	streams, err := s.ListStreams()
	if err != nil || len(streams) != 0 {
		t.Fatalf("expected empty store after Reset, err=%v streams=%+v", err, streams)
	}
	if err := s.Verify(); err != nil {
		t.Fatalf("Verify after Reset: %v", err)
	}
}

func TestBackupRejectsLiveStorePaths(t *testing.T) {
	dir := t.TempDir()
	key := testStream("org-backup-guard", "runs")
	t1 := time.Date(2026, 12, 12, 14, 30, 0, 0, time.UTC)

	s, err := checkpoint.Open(dir, &checkpoint.Options{Clock: func() time.Time { return t1 }})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	if _, err := s.CommitPage(key, checkpoint.PageCommit{
		Cursor: &checkpoint.Cursor{HighWaterMark: t1, Token: "before-backup"},
		Events: []checkpoint.EventRecord{
			{
				ID:            "ev-1",
				CounterDeltas: []checkpoint.CounterDelta{{Name: "completed", Delta: 1}},
			},
		},
	}); err != nil {
		t.Fatalf("CommitPage(before): %v", err)
	}

	// Build a symlinked directory pointing to the live store directory.
	symlinkDir := filepath.Join(t.TempDir(), "store-link")
	if err := os.Symlink(dir, symlinkDir); err != nil {
		t.Fatalf("Symlink: %v", err)
	}

	// Relative path to the live database from the current working directory.
	cwd, err := os.Getwd()
	if err != nil {
		t.Fatalf("Getwd: %v", err)
	}
	relDBPath, err := filepath.Rel(cwd, s.Path())
	if err != nil {
		t.Fatalf("filepath.Rel: %v", err)
	}

	lockPath := filepath.Join(dir, checkpoint.DefaultLockFileName)

	rejectedPaths := []struct {
		name string
		path string
	}{
		{name: "direct live database path", path: s.Path()},
		{name: "relative path to live database", path: relDBPath},
		{name: "symlinked directory to live database", path: filepath.Join(symlinkDir, checkpoint.DefaultDBFileName)},
		{name: "live lock file path", path: lockPath},
		{name: "symlinked directory to live lock file", path: filepath.Join(symlinkDir, checkpoint.DefaultLockFileName)},
	}

	for _, tc := range rejectedPaths {
		t.Run(tc.name, func(t *testing.T) {
			err := s.Backup(tc.path)
			if !errors.Is(err, checkpoint.ErrInvalidKey) {
				t.Fatalf("Backup(%q) error = %v, want ErrInvalidKey", tc.path, err)
			}
		})
	}

	// Verify subsequent writes remain durable across Close + Open (no unlinked-inode data loss).
	t2 := t1.Add(time.Minute)
	if _, err := s.CommitPage(key, checkpoint.PageCommit{
		Cursor: &checkpoint.Cursor{HighWaterMark: t2, Token: "after-rejected-backups"},
		Events: []checkpoint.EventRecord{
			{
				ID:            "ev-2",
				CounterDeltas: []checkpoint.CounterDelta{{Name: "completed", Delta: 3}},
			},
		},
	}); err != nil {
		t.Fatalf("CommitPage(after): %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := checkpoint.Open(dir, &checkpoint.Options{Clock: func() time.Time { return t2 }})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = reopened.Close() }()

	snap, err := reopened.StreamSnapshot(key)
	if err != nil {
		t.Fatalf("StreamSnapshot: %v", err)
	}
	if !snap.HasCursor || snap.Cursor.Token != "after-rejected-backups" || snap.Counters["completed"] != 4 || snap.DedupCount != 2 {
		t.Fatalf("post-backup commit lost across reopen: %+v", snap)
	}
	if err := reopened.Verify(); err != nil {
		t.Fatalf("Verify: %v", err)
	}
}

func TestBoundedDedupRetention(t *testing.T) {
	dir := t.TempDir()
	clk := newFakeClock(time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC))
	key := testStream("org-retention", "audit")

	s, err := checkpoint.Open(dir, &checkpoint.Options{
		Clock: clk.Now,
		Retention: checkpoint.RetentionPolicy{
			MaxAge:     10 * time.Minute,
			MaxEntries: 10,
		},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = s.Close() }()

	// Commit ev-1 at T+0m, ev-2 at T+5m, ev-3 at T+9m.
	if _, err := s.CommitPage(key, checkpoint.PageCommit{
		Events: []checkpoint.EventRecord{{ID: "ev-1"}},
	}); err != nil {
		t.Fatalf("commit ev-1: %v", err)
	}
	clk.Advance(5 * time.Minute)
	if _, err := s.CommitPage(key, checkpoint.PageCommit{
		Events: []checkpoint.EventRecord{{ID: "ev-2"}},
	}); err != nil {
		t.Fatalf("commit ev-2: %v", err)
	}
	clk.Advance(4 * time.Minute)
	if _, err := s.CommitPage(key, checkpoint.PageCommit{
		Events: []checkpoint.EventRecord{{ID: "ev-3"}},
	}); err != nil {
		t.Fatalf("commit ev-3: %v", err)
	}

	// All 3 must still be retained at T+9m.
	for _, id := range []string{"ev-1", "ev-2", "ev-3"} {
		has, err := s.HasDedup(key, id)
		if err != nil || !has {
			t.Fatalf("expected %s retained at T+9m: has=%v err=%v", id, has, err)
		}
	}

	// Advance to T+11m and commit ev-4: ev-1 (age 11m > 10m) must be pruned; ev-2 (age 6m) and ev-3 (age 2m) stay.
	clk.Advance(2 * time.Minute)
	res, err := s.CommitPage(key, checkpoint.PageCommit{
		Events: []checkpoint.EventRecord{{ID: "ev-4"}},
	})
	if err != nil {
		t.Fatalf("commit ev-4: %v", err)
	}
	if res.PrunedDedup != 1 {
		t.Fatalf("expected 1 pruned dedup entry, got %d", res.PrunedDedup)
	}
	if has, _ := s.HasDedup(key, "ev-1"); has {
		t.Fatalf("ev-1 should have been pruned")
	}
	for _, id := range []string{"ev-2", "ev-3", "ev-4"} {
		if has, err := s.HasDedup(key, id); err != nil || !has {
			t.Fatalf("expected %s retained: has=%v err=%v", id, has, err)
		}
	}

	// Test MaxEntries cap via explicit PruneDedup: keep only the 2 newest (ev-3, ev-4).
	pruned, err := s.PruneDedup(key, &checkpoint.RetentionPolicy{MaxAge: -1, MaxEntries: 2})
	if err != nil {
		t.Fatalf("PruneDedup: %v", err)
	}
	if pruned != 1 {
		t.Fatalf("expected 1 entry evicted by MaxEntries=2, got %d", pruned)
	}
	if has, _ := s.HasDedup(key, "ev-2"); has {
		t.Fatalf("ev-2 should have been evicted by MaxEntries=2")
	}
	for _, id := range []string{"ev-3", "ev-4"} {
		if has, err := s.HasDedup(key, id); err != nil || !has {
			t.Fatalf("expected %s retained after MaxEntries=2: has=%v err=%v", id, has, err)
		}
	}

	if err := s.Verify(); err != nil {
		t.Fatalf("Verify after pruning: %v", err)
	}
}

func TestOutboxBoundsAckAndPartialRejectionParking(t *testing.T) {
	dir := t.TempDir()
	clk := newFakeClock(time.Date(2026, 12, 12, 16, 0, 0, 0, time.UTC))
	orgA := testStream("org-a", "audit")
	orgB := testStream("org-b", "audit")

	s, err := checkpoint.Open(dir, &checkpoint.Options{
		Clock:               clk.Now,
		MaxOutboxBytes:      900,
		MaxTotalOutboxBytes: 1500,
		MaxParkedBatches:    2,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = s.Close() }()

	// Enqueue 2 records into orgA (~500 bytes total).
	res1, err := s.CommitPage(orgA, checkpoint.PageCommit{
		Cursor: &checkpoint.Cursor{Token: "a-1"},
		Events: []checkpoint.EventRecord{
			{
				ID:            "a-ev-1",
				CounterDeltas: []checkpoint.CounterDelta{{Name: "audit", Delta: 1}},
				Outbox:        &checkpoint.OutboxPayload{Kind: "audit.event", Body: bytes.Repeat([]byte("x"), 60)},
			},
			{
				ID:            "a-ev-2",
				CounterDeltas: []checkpoint.CounterDelta{{Name: "audit", Delta: 1}},
				Outbox:        &checkpoint.OutboxPayload{Kind: "audit.event", Body: bytes.Repeat([]byte("y"), 60)},
			},
		},
	})
	if err != nil {
		t.Fatalf("CommitPage(orgA 1): %v", err)
	}
	if len(res1.OutboxSeqs) != 2 || res1.OutboxBytes == 0 {
		t.Fatalf("unexpected res1: %+v", res1)
	}

	// Next page for orgA exceeds per-stream 700-byte cap: entire transaction must roll back!
	_, fullErr := s.CommitPage(orgA, checkpoint.PageCommit{
		Cursor: &checkpoint.Cursor{Token: "a-2-should-not-commit"},
		Events: []checkpoint.EventRecord{
			{
				ID:            "a-ev-3",
				CounterDeltas: []checkpoint.CounterDelta{{Name: "audit", Delta: 1}},
				Outbox:        &checkpoint.OutboxPayload{Kind: "audit.event", Body: bytes.Repeat([]byte("z"), 400)},
			},
		},
	})
	if !errors.Is(fullErr, checkpoint.ErrOutboxFull) {
		t.Fatalf("expected ErrOutboxFull, got %v", fullErr)
	}

	snapA, err := s.StreamSnapshot(orgA)
	if err != nil {
		t.Fatalf("StreamSnapshot(orgA): %v", err)
	}
	if snapA.Cursor.Token != "a-1" || snapA.Counters["audit"] != 2 || snapA.DedupCount != 2 {
		t.Fatalf("ErrOutboxFull did not roll back full transaction: %+v", snapA)
	}

	// Noisy-neighbour isolation: orgB can still commit within its own stream cap & total cap!
	if _, err := s.CommitPage(orgB, checkpoint.PageCommit{
		Cursor: &checkpoint.Cursor{Token: "b-1"},
		Events: []checkpoint.EventRecord{
			{
				ID:     "b-ev-1",
				Outbox: &checkpoint.OutboxPayload{Kind: "audit.event", Body: bytes.Repeat([]byte("b"), 60)},
			},
		},
	}); err != nil {
		t.Fatalf("orgB should not be blocked by orgA full outbox: %v", err)
	}

	// ListOutbox across all streams returns all 3 pending records deterministically.
	allOutbox, err := s.ListOutbox(10)
	if err != nil || len(allOutbox) != 3 {
		t.Fatalf("ListOutbox: err=%v len=%d", err, len(allOutbox))
	}

	// Partial rejection on orgA: seq[0] delivered, seq[1] rejected and parked atomically.
	peekA, err := s.PeekOutbox(orgA, 10)
	if err != nil || len(peekA) != 2 {
		t.Fatalf("PeekOutbox(orgA): err=%v len=%d", err, len(peekA))
	}
	// Reject overlapping ack/park seqs.
	if _, err := s.ResolveOutbox(orgA, []uint64{peekA[0].Seq}, []uint64{peekA[0].Seq}, "bad"); !errors.Is(err, checkpoint.ErrInvalidKey) {
		t.Fatalf("expected ErrInvalidKey on overlapping ack/park, got %v", err)
	}

	resolveRes, err := s.ResolveOutbox(orgA, []uint64{peekA[0].Seq}, []uint64{peekA[1].Seq}, "otlp partial rejection: invalid attribute")
	if err != nil {
		t.Fatalf("ResolveOutbox: %v", err)
	}
	if resolveRes.AckedCount != 1 || resolveRes.ParkedBatch == nil || len(resolveRes.ParkedBatch.Records) != 1 {
		t.Fatalf("unexpected ResolveOutbox result: %+v", resolveRes)
	}
	if resolveRes.ParkedBatch.Records[0].Payload.EventID != "a-ev-2" || resolveRes.ParkedBatch.Reason != "otlp partial rejection: invalid attribute" {
		t.Fatalf("unexpected parked batch contents: %+v", resolveRes.ParkedBatch)
	}

	// Idempotent re-ack does not corrupt byte counters.
	ackedAgain, err := s.AckOutbox(orgA, []uint64{peekA[0].Seq})
	if err != nil || ackedAgain != 0 {
		t.Fatalf("expected idempotent re-ack=0, got %d err=%v", ackedAgain, err)
	}

	// orgA outbox is now empty; retrying the previously rejected page commit now succeeds!
	res3, err := s.CommitPage(orgA, checkpoint.PageCommit{
		Cursor: &checkpoint.Cursor{Token: "a-2"},
		Events: []checkpoint.EventRecord{
			{
				ID:            "a-ev-3",
				CounterDeltas: []checkpoint.CounterDelta{{Name: "audit", Delta: 1}},
				Outbox:        &checkpoint.OutboxPayload{Kind: "audit.event", Body: bytes.Repeat([]byte("z"), 300)},
			},
		},
	})
	if err != nil {
		t.Fatalf("retry CommitPage(orgA) after drain: %v", err)
	}

	// Verify global MaxTotalOutboxBytes cap across orgA + orgB rejects an orgB commit
	// even when orgB itself is under its per-stream MaxOutboxBytes cap.
	_, globalFullErr := s.CommitPage(orgB, checkpoint.PageCommit{
		Outbox: []checkpoint.OutboxPayload{{EventID: "b-global-overflow", Kind: "audit.event", Body: bytes.Repeat([]byte("g"), 350)}},
	})
	if !errors.Is(globalFullErr, checkpoint.ErrOutboxFull) {
		t.Fatalf("expected ErrOutboxFull on global cap, got %v", globalFullErr)
	}

	// Drain orgA's retried record before exercising MaxParkedBatches=2 eviction.
	if acked, err := s.AckOutbox(orgA, res3.OutboxSeqs); err != nil || acked != 1 {
		t.Fatalf("AckOutbox(orgA res3): acked=%d err=%v", acked, err)
	}

	// Test MaxParkedBatches=2 eviction by parking two more batches on orgA.
	for i := 0; i < 2; i++ {
		res, err := s.CommitPage(orgA, checkpoint.PageCommit{
			Outbox: []checkpoint.OutboxPayload{{EventID: fmt.Sprintf("extra-%d", i), Kind: "audit.event"}},
		})
		if err != nil {
			t.Fatalf("commit extra %d: %v", i, err)
		}
		if _, err := s.ParkOutbox(orgA, res.OutboxSeqs, fmt.Sprintf("reason-%d", i)); err != nil {
			t.Fatalf("ParkOutbox %d: %v", i, err)
		}
	}
	parked, err := s.ListParkedBatches(orgA)
	if err != nil {
		t.Fatalf("ListParkedBatches: %v", err)
	}
	if len(parked) != 2 || parked[0].Reason != "reason-0" || parked[1].Reason != "reason-1" {
		t.Fatalf("expected oldest parked batch evicted leaving reason-0 & reason-1, got %+v", parked)
	}
	if err := s.DeleteParkedBatch(orgA, parked[0].BatchID); err != nil {
		t.Fatalf("DeleteParkedBatch: %v", err)
	}
	parked, err = s.ListParkedBatches(orgA)
	if err != nil || len(parked) != 1 || parked[0].Reason != "reason-1" {
		t.Fatalf("expected 1 parked batch left, err=%v parked=%+v", err, parked)
	}

	if err := s.Verify(); err != nil {
		t.Fatalf("Verify: %v", err)
	}
}

func TestListOutboxBoundedLimit(t *testing.T) {
	dir := t.TempDir()
	clk := newFakeClock(time.Date(2026, 12, 12, 16, 30, 0, 0, time.UTC))

	s, err := checkpoint.Open(dir, &checkpoint.Options{Clock: clk.Now})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = s.Close() }()

	streams := []checkpoint.StreamKey{
		testStream("org-d", "audit"),
		testStream("org-b", "audit"),
		testStream("org-a", "runs"),
		testStream("org-c", "runs"),
	}

	// Enqueue 40 records across 4 streams with interleaved and equal timestamps
	// so EnqueuedAt, StreamKey, and Seq tie-breaking are all exercised.
	for round := 0; round < 5; round++ {
		for _, key := range streams {
			if _, err := s.CommitPage(key, checkpoint.PageCommit{
				Outbox: []checkpoint.OutboxPayload{
					{EventID: fmt.Sprintf("%s-r%d-0", key.Organization, round), Kind: "test.event", Body: bytes.Repeat([]byte("a"), 64)},
					{EventID: fmt.Sprintf("%s-r%d-1", key.Organization, round), Kind: "test.event", Body: bytes.Repeat([]byte("b"), 64)},
				},
			}); err != nil {
				t.Fatalf("CommitPage(%s round %d): %v", key, round, err)
			}
		}
		clk.Advance(time.Second)
	}

	all, err := s.ListOutbox(0)
	if err != nil {
		t.Fatalf("ListOutbox(0): %v", err)
	}
	if len(all) != 40 {
		t.Fatalf("ListOutbox(0) len = %d, want 40", len(all))
	}

	neg, err := s.ListOutbox(-1)
	if err != nil || len(neg) != 40 {
		t.Fatalf("ListOutbox(-1): len=%d err=%v", len(neg), err)
	}

	for _, tc := range []struct {
		name    string
		limit   int
		wantLen int
	}{
		{name: "limit 1", limit: 1, wantLen: 1},
		{name: "limit 5", limit: 5, wantLen: 5},
		{name: "limit 13", limit: 13, wantLen: 13},
		{name: "limit exceeds total", limit: 100, wantLen: 40},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := s.ListOutbox(tc.limit)
			if err != nil {
				t.Fatalf("ListOutbox(%d): %v", tc.limit, err)
			}
			if len(got) != tc.wantLen {
				t.Fatalf("ListOutbox(%d) len = %d, want %d", tc.limit, len(got), tc.wantLen)
			}
			if cap(got) != len(got) {
				t.Fatalf("ListOutbox(%d) retained oversized backing array: cap=%d len=%d", tc.limit, cap(got), len(got))
			}
			for i := range got {
				if got[i].Stream != all[i].Stream || got[i].Seq != all[i].Seq || got[i].Payload.EventID != all[i].Payload.EventID || !got[i].EnqueuedAt.Equal(all[i].EnqueuedAt) {
					t.Fatalf("ListOutbox(%d)[%d] = (%s, seq=%d, id=%s), want (%s, seq=%d, id=%s)",
						tc.limit, i,
						got[i].Stream, got[i].Seq, got[i].Payload.EventID,
						all[i].Stream, all[i].Seq, all[i].Payload.EventID)
				}
			}
		})
	}
}

func TestActiveEntitiesIndependentOfCursor(t *testing.T) {
	dir := t.TempDir()
	clk := newFakeClock(time.Date(2026, 12, 12, 17, 0, 0, 0, time.UTC))
	key := testStream("org-runs", "runs")

	s, err := checkpoint.Open(dir, &checkpoint.Options{Clock: clk.Now})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	t1 := clk.Now()
	if _, err := s.CommitPage(key, checkpoint.PageCommit{
		Cursor: &checkpoint.Cursor{HighWaterMark: t1, Token: "hwm-1"},
		ActiveUpserts: []checkpoint.ActiveEntity{
			{ID: "run-1", Metadata: []byte(`{"status":"pending"}`)},
			{ID: "run-2", Metadata: []byte(`{"status":"planning"}`)},
		},
	}); err != nil {
		t.Fatalf("CommitPage 1: %v", err)
	}

	// Advance clock and watermark; update run-1 (preserving FirstSeen), complete run-2,
	// add run-3, and test upsert+delete of run-4 in the same commit (delete wins).
	clk.Advance(15 * time.Minute)
	t2 := clk.Now()
	if _, err := s.CommitPage(key, checkpoint.PageCommit{
		Cursor: &checkpoint.Cursor{HighWaterMark: t2, Token: "hwm-2"},
		ActiveUpserts: []checkpoint.ActiveEntity{
			{ID: "run-1", Metadata: []byte(`{"status":"applying"}`)},
			{ID: "run-3", Metadata: []byte(`{"status":"queued"}`)},
			{ID: "run-4", Metadata: []byte(`{"status":"planning"}`)},
		},
		ActiveDeletes: []string{"run-2", "run-4"},
	}); err != nil {
		t.Fatalf("CommitPage 2: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	s, err = checkpoint.Open(dir, &checkpoint.Options{Clock: clk.Now})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = s.Close() }()

	active, err := s.ActiveEntities(key)
	if err != nil {
		t.Fatalf("ActiveEntities: %v", err)
	}
	if len(active) != 2 || active[0].ID != "run-1" || active[1].ID != "run-3" {
		t.Fatalf("unexpected active entities: %+v", active)
	}
	if !active[0].FirstSeen.Equal(t1) || !active[0].LastSeen.Equal(t2) || string(active[0].Metadata) != `{"status":"applying"}` {
		t.Fatalf("run-1 timestamps/metadata not preserved properly: %+v", active[0])
	}
	if err := s.Verify(); err != nil {
		t.Fatalf("Verify: %v", err)
	}
}

func TestConcurrentAccessAndCloseUnderRace(t *testing.T) {
	dir := t.TempDir()
	s, err := checkpoint.Open(dir, nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	var wg sync.WaitGroup
	errs := make(chan error, 32)
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			key := testStream(fmt.Sprintf("org-%d", workerID), "runs")
			for i := 0; i < 20; i++ {
				res, err := s.CommitPage(key, checkpoint.PageCommit{
					Cursor: &checkpoint.Cursor{Token: fmt.Sprintf("w%d-p%d", workerID, i)},
					Events: []checkpoint.EventRecord{
						{
							ID:            fmt.Sprintf("ev-%d", i),
							CounterDeltas: []checkpoint.CounterDelta{{Name: "runs", Delta: 1}},
							Outbox:        &checkpoint.OutboxPayload{Kind: "run.transition"},
						},
					},
				})
				if err != nil {
					errs <- err
					return
				}
				if _, err := s.AckOutbox(key, res.OutboxSeqs); err != nil {
					errs <- err
					return
				}
				if _, err := s.StreamSnapshot(key); err != nil {
					errs <- err
					return
				}
				if _, err := s.Stats(); err != nil {
					errs <- err
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent error: %v", err)
	}

	if err := s.Verify(); err != nil {
		t.Fatalf("Verify: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// Idempotent close and ErrClosed after Close.
	if err := s.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if _, err := s.Stats(); !errors.Is(err, checkpoint.ErrClosed) {
		t.Fatalf("expected ErrClosed after Close, got %v", err)
	}
}

func TestValidationRejectsInvalidKeysAndOptions(t *testing.T) {
	if _, err := checkpoint.Open("", nil); !errors.Is(err, checkpoint.ErrInvalidKey) {
		t.Fatalf("Open empty dir: got %v, want ErrInvalidKey", err)
	}
	if _, err := checkpoint.Open(t.TempDir(), &checkpoint.Options{MaxOutboxBytes: -1}); !errors.Is(err, checkpoint.ErrInvalidKey) {
		t.Fatalf("Open negative MaxOutboxBytes: got %v, want ErrInvalidKey", err)
	}

	s, err := checkpoint.Open(t.TempDir(), nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = s.Close() }()

	badKeys := []checkpoint.StreamKey{
		{Source: "s", Organization: "o", Stream: "st"},
		{Product: "p", Organization: "o", Stream: "st"},
		{Product: "p", Source: "s", Stream: "st"},
		{Product: "p", Source: "s", Organization: "o"},
		{Product: "p", Source: "s", Organization: "o\x00x", Stream: "st"},
	}
	for _, k := range badKeys {
		if _, err := s.CommitPage(k, checkpoint.PageCommit{}); !errors.Is(err, checkpoint.ErrInvalidKey) {
			t.Fatalf("CommitPage(%+v): got %v, want ErrInvalidKey", k, err)
		}
	}

	valid := testStream("org-valid", "runs")
	if _, err := s.CommitPage(valid, checkpoint.PageCommit{
		Events: []checkpoint.EventRecord{{ID: ""}},
	}); !errors.Is(err, checkpoint.ErrInvalidKey) {
		t.Fatalf("empty event ID: got %v, want ErrInvalidKey", err)
	}
	if _, err := s.CommitPage(valid, checkpoint.PageCommit{
		Events: []checkpoint.EventRecord{{ID: "ev-1", Outbox: &checkpoint.OutboxPayload{}}},
	}); !errors.Is(err, checkpoint.ErrInvalidKey) {
		t.Fatalf("empty outbox kind: got %v, want ErrInvalidKey", err)
	}
}

// TestHelperSubprocess is invoked by crash, locking, and RLIMIT_FSIZE tests
// via exec.Command; it is a no-op during normal test runs.
func TestHelperSubprocess(t *testing.T) {
	mode := os.Getenv("CHECKPOINT_HELPER_MODE")
	if mode == "" {
		return
	}
	dir := os.Getenv("CHECKPOINT_HELPER_DIR")
	key := testStream("org-crash", "runs")
	t2 := time.Date(2026, 12, 12, 11, 5, 0, 0, time.UTC)

	switch mode {
	case "crash_before_commit":
		s, err := checkpoint.Open(dir, &checkpoint.Options{
			Clock: func() time.Time { return t2 },
			FaultHooks: &checkpoint.FaultHooks{
				BeforeCommit: func() error {
					os.Exit(99)
					return nil
				},
			},
		})
		if err != nil {
			t.Fatalf("helper Open: %v", err)
		}
		_, _ = s.CommitPage(key, checkpoint.PageCommit{
			Cursor: &checkpoint.Cursor{HighWaterMark: t2, Token: "page-2"},
			Events: []checkpoint.EventRecord{
				{
					ID:            "ev-2",
					CounterDeltas: []checkpoint.CounterDelta{{Name: "completed", Delta: 5}},
					Outbox:        &checkpoint.OutboxPayload{Kind: "run.transition", Attributes: map[string]string{"id": "ev-2"}},
				},
			},
			ActiveUpserts: []checkpoint.ActiveEntity{{ID: "run-active-2"}},
			ActiveDeletes: []string{"run-active-1"},
		})
		t.Fatalf("expected os.Exit(99) inside BeforeCommit")

	case "crash_after_commit":
		s, err := checkpoint.Open(dir, &checkpoint.Options{
			Clock: func() time.Time { return t2 },
			FaultHooks: &checkpoint.FaultHooks{
				AfterCommit: func() error {
					os.Exit(99)
					return nil
				},
			},
		})
		if err != nil {
			t.Fatalf("helper Open: %v", err)
		}
		_, _ = s.CommitPage(key, checkpoint.PageCommit{
			Cursor: &checkpoint.Cursor{HighWaterMark: t2, Token: "page-2"},
			Events: []checkpoint.EventRecord{
				{
					ID:            "ev-2",
					CounterDeltas: []checkpoint.CounterDelta{{Name: "completed", Delta: 5}},
					Outbox:        &checkpoint.OutboxPayload{Kind: "run.transition", Attributes: map[string]string{"id": "ev-2"}},
				},
			},
			ActiveUpserts: []checkpoint.ActiveEntity{{ID: "run-active-2"}},
			ActiveDeletes: []string{"run-active-1"},
		})
		t.Fatalf("expected os.Exit(99) inside AfterCommit")

	case "hold_lock":
		lockKey := testStream("org-lock", "runs")
		s, err := checkpoint.Open(dir, nil)
		if err != nil {
			t.Fatalf("hold_lock Open: %v", err)
		}
		if _, err := s.CommitPage(lockKey, checkpoint.PageCommit{
			Cursor: &checkpoint.Cursor{Token: "writer-subprocess"},
		}); err != nil {
			t.Fatalf("hold_lock CommitPage: %v", err)
		}
		readyFile := os.Getenv("CHECKPOINT_HELPER_READY")
		releaseFile := os.Getenv("CHECKPOINT_HELPER_RELEASE")
		if err := os.WriteFile(readyFile, []byte("ready"), 0o600); err != nil {
			t.Fatalf("write readyFile: %v", err)
		}
		deadline := time.Now().Add(10 * time.Second)
		for {
			if _, err := os.Stat(releaseFile); err == nil {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("hold_lock timed out")
			}
			time.Sleep(10 * time.Millisecond)
		}
		if err := s.Close(); err != nil {
			t.Fatalf("hold_lock Close: %v", err)
		}

	case "rlimit_fsize":
		runRlimitFsizeHelper(t, dir)
	}
}

func TestAckOutboxAndUpsertActiveAtomic(t *testing.T) {
	dir := t.TempDir()
	clk := newFakeClock(time.Date(2026, 12, 12, 18, 0, 0, 0, time.UTC))
	outboxStream := testStream("org-atomic", "runs")
	stateStream := checkpoint.StreamKey{
		Product:      "hcp2otel",
		Source:       "service",
		Organization: "_global",
		Stream:       "snapshot_state",
	}

	failBeforeCommit := false
	faultErr := errors.New("injected before-commit fault")
	s, err := checkpoint.Open(dir, &checkpoint.Options{
		Clock: clk.Now,
		FaultHooks: &checkpoint.FaultHooks{
			BeforeCommit: func() error {
				if failBeforeCommit {
					return faultErr
				}
				return nil
			},
		},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	commitRes, err := s.CommitPage(outboxStream, checkpoint.PageCommit{
		Outbox: []checkpoint.OutboxPayload{
			{EventID: "delta-1", Kind: "run.metric_delta", Body: []byte(`{"v":1}`)},
			{EventID: "delta-2", Kind: "run.metric_delta", Body: []byte(`{"v":2}`)},
			{EventID: "trans-1", Kind: "run.transition", Body: []byte(`{"status":"applied"}`)},
		},
	})
	if err != nil {
		t.Fatalf("CommitPage: %v", err)
	}
	if len(commitRes.OutboxSeqs) != 3 {
		t.Fatalf("expected 3 outbox seqs, got %d", len(commitRes.OutboxSeqs))
	}
	deltaSeqs := commitRes.OutboxSeqs[:2]

	// 1. Fault before commit must roll back BOTH the outbox ack and the active upsert.
	failBeforeCommit = true
	acked, err := s.AckOutboxAndUpsertActive(outboxStream, deltaSeqs, stateStream, checkpoint.ActiveEntity{
		ID:       "cumulative_v1",
		Metadata: []byte(`{"total":2}`),
	})
	if !errors.Is(err, faultErr) {
		t.Fatalf("expected faultErr, got acked=%d err=%v", acked, err)
	}
	rem, err := s.PeekOutbox(outboxStream, 0)
	if err != nil || len(rem) != 3 {
		t.Fatalf("expected all 3 outbox records intact after rollback, got len=%d err=%v", len(rem), err)
	}
	ents, err := s.ActiveEntities(stateStream)
	if err != nil || len(ents) != 0 {
		t.Fatalf("expected 0 active entities after rollback, got len=%d err=%v", len(ents), err)
	}

	// 2. Successful atomic commit retires deltaSeqs, preserves trans-1, and upserts cumulative_v1.
	failBeforeCommit = false
	clk.Advance(10 * time.Second)
	acked, err = s.AckOutboxAndUpsertActive(outboxStream, deltaSeqs, stateStream, checkpoint.ActiveEntity{
		ID:       "cumulative_v1",
		Metadata: []byte(`{"total":2}`),
	})
	if err != nil {
		t.Fatalf("AckOutboxAndUpsertActive: %v", err)
	}
	if acked != 2 {
		t.Fatalf("acked = %d, want 2", acked)
	}
	if err := s.Verify(); err != nil {
		t.Fatalf("Verify after atomic commit: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// 3. Reopen and confirm durability + exact accounting.
	s2, err := checkpoint.Open(dir, &checkpoint.Options{Clock: clk.Now})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = s2.Close() }()

	if err := s2.Verify(); err != nil {
		t.Fatalf("Verify on reopen: %v", err)
	}
	rem2, err := s2.PeekOutbox(outboxStream, 0)
	if err != nil || len(rem2) != 1 || rem2[0].Payload.Kind != "run.transition" {
		t.Fatalf("expected only trans-1 remaining after reopen, got %+v (err=%v)", rem2, err)
	}
	ents2, err := s2.ActiveEntities(stateStream)
	if err != nil || len(ents2) != 1 || string(ents2[0].Metadata) != `{"total":2}` {
		t.Fatalf("expected persisted cumulative_v1 after reopen, got %+v (err=%v)", ents2, err)
	}
}

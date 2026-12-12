package scheduler

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
)

func testPartition(org, collector string) snapshot.PartitionKey {
	return snapshot.PartitionKey{
		Product:        "terraform",
		Host:           "app.terraform.io",
		OrganizationID: org,
		Collector:      collector,
		Scope:          telemetry.ScopeOrganization,
	}
}

func intPtr(v int) *int { return &v }

func TestSchedulerConfigAndRegisterValidation(t *testing.T) {
	if _, err := New(Config{Workers: -1}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for Workers=-1, got %v", err)
	}
	if _, err := New(Config{Workers: 2, ReservedWorkers: intPtr(2)}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig when ReservedWorkers == Workers, got %v", err)
	}
	if _, err := New(Config{Workers: 1, ReservedWorkers: intPtr(1)}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig when Workers=1 and ReservedWorkers=1, got %v", err)
	}

	s, err := New(Config{Workers: 2, Clock: NewFakeClock(time.Time{})})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := s.Register(Job{Partition: testPartition("org-a", "inventory"), Interval: time.Minute}); !errors.Is(err, ErrInvalidJob) {
		t.Fatalf("expected ErrInvalidJob for nil Run, got %v", err)
	}
	if err := s.Register(Job{
		Partition: testPartition("org-a", "inventory"),
		Interval:  0,
		Run:       func(context.Context, RunContext) error { return nil },
	}); !errors.Is(err, ErrInvalidJob) {
		t.Fatalf("expected ErrInvalidJob for Interval=0, got %v", err)
	}
	job := Job{
		Partition: testPartition("org-a", "inventory"),
		Class:     ClassInventory,
		Interval:  time.Minute,
		Run:       func(context.Context, RunContext) error { return nil },
	}
	if err := s.Register(job); err != nil {
		t.Fatalf("first Register: %v", err)
	}
	if err := s.Register(job); !errors.Is(err, ErrDuplicateJob) {
		t.Fatalf("expected ErrDuplicateJob on duplicate partition, got %v", err)
	}
}

func TestSchedulerReservedCapacityProtectsInventoryAndEvents(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	s, err := New(Config{
		Workers:       2, // 1 general + 1 reserved by default
		InitialJitter: NoJitter,
		Clock:         clk,
		Rand:          ZeroRand,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	detailStarted := make(chan struct{}, 2)
	detailRelease := make(chan struct{})
	invRuns := make(chan RunContext, 10)
	eventRuns := make(chan RunContext, 10)

	// Two slow detail jobs in org-alpha compete for the single general slot.
	for _, col := range []string{"cost", "policy"} {
		if err := s.Register(Job{
			Partition: testPartition("org-alpha", col),
			Principal: "shared-reader",
			Class:     ClassDetail,
			Interval:  5 * time.Minute,
			Run: func(ctx context.Context, _ RunContext) error {
				detailStarted <- struct{}{}
				select {
				case <-detailRelease:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			},
		}); err != nil {
			t.Fatalf("Register detail %s: %v", col, err)
		}
	}

	if err := s.Register(Job{
		Partition: testPartition("org-beta", "inventory"),
		Principal: "shared-reader",
		Class:     ClassInventory,
		Interval:  10 * time.Second,
		Run: func(_ context.Context, rc RunContext) error {
			invRuns <- rc
			return nil
		},
	}); err != nil {
		t.Fatalf("Register inventory: %v", err)
	}

	if err := s.Register(Job{
		Partition: testPartition("org-beta", "runs"),
		Principal: "shared-reader",
		Class:     ClassEvent,
		Interval:  10 * time.Second,
		Run: func(_ context.Context, rc RunContext) error {
			eventRuns <- rc
			return nil
		},
	}); err != nil {
		t.Fatalf("Register event: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer s.Stop()

	// Wait for the initial inventory, event, and one slow detail job to start.
	select {
	case <-detailStarted:
	case <-ctx.Done():
		t.Fatal("slow detail job did not start")
	}
	select {
	case <-invRuns:
	case <-ctx.Done():
		t.Fatal("initial inventory run did not execute")
	}
	select {
	case <-eventRuns:
	case <-ctx.Done():
		t.Fatal("initial event run did not execute")
	}

	// Only 1 detail job may occupy the general slot while the 2nd waits.
	select {
	case <-detailStarted:
		t.Fatal("second detail job must not steal the reserved worker slot")
	default:
	}

	// While the slow detail job remains blocked across 4 full intervals, both
	// inventory and event jobs MUST execute every interval on the reserved worker.
	for tick := 1; tick <= 4; tick++ {
		if err := clk.WaitForWaiters(ctx, 1); err != nil {
			t.Fatalf("tick %d WaitForWaiters: %v", tick, err)
		}
		clk.Advance(10 * time.Second)
		select {
		case rc := <-invRuns:
			if rc.Backlog != 0 {
				t.Fatalf("tick %d inventory backlog = %v, want 0", tick, rc.Backlog)
			}
		case <-ctx.Done():
			t.Fatalf("tick %d inventory starved by slow detail job", tick)
		}
		select {
		case rc := <-eventRuns:
			if rc.Backlog != 0 {
				t.Fatalf("tick %d event backlog = %v, want 0", tick, rc.Backlog)
			}
		case <-ctx.Done():
			t.Fatalf("tick %d event starved by slow detail job", tick)
		}
	}

	stats := s.Stats()
	if stats.ActiveGeneral != 1 {
		t.Fatalf("ActiveGeneral = %d, want 1", stats.ActiveGeneral)
	}

	close(detailRelease)
	// Second detail job can now proceed once the first completes.
	select {
	case <-detailStarted:
	case <-ctx.Done():
		t.Fatal("second detail job did not start after first released")
	}
}

func TestSchedulerStarvationBoundsAcrossOrgsAndClasses(t *testing.T) {
	// Part 1: Two orgs sharing 1 worker with equal-class jobs ready together must
	// strictly alternate (max skew <= 1).
	clk := NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	s, err := New(Config{
		Workers:         1,
		ReservedWorkers: intPtr(0),
		InitialJitter:   NoJitter,
		Clock:           clk,
		Rand:            ZeroRand,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	execOrder := make(chan string, 20)
	for _, org := range []string{"org-alpha", "org-beta"} {
		for i := range 3 {
			col := fmt.Sprintf("collector_%d", i)
			orgName := org
			if err := s.Register(Job{
				ID:           orgName + "/" + col,
				Organization: orgName,
				Principal:    "shared-reader",
				Class:        ClassInventory,
				Interval:     time.Minute,
				Run: func(_ context.Context, _ RunContext) error {
					execOrder <- orgName
					return nil
				},
			}); err != nil {
				t.Fatalf("Register %s/%s: %v", orgName, col, err)
			}
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	order := make([]string, 0, 6)
	for i := range 6 {
		select {
		case org := <-execOrder:
			order = append(order, org)
		case <-ctx.Done():
			t.Fatalf("timed out waiting for job %d", i)
		}
	}
	s.Stop()

	countA, countB := 0, 0
	for i, org := range order {
		if org == "org-alpha" {
			countA++
		} else {
			countB++
		}
		if diff := countA - countB; diff < -1 || diff > 1 {
			t.Fatalf("org starvation bound violated at step %d (%v): A=%d B=%d", i, order, countA, countB)
		}
	}

	// Part 2: General-class job is never starved by continuously ready reserved jobs
	// on general slots (bounded by MaxConsecutiveReserved).
	clk2 := NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	s2, err := New(Config{
		Workers:                1,
		ReservedWorkers:        intPtr(0),
		MaxConsecutiveReserved: 2,
		InitialJitter:          NoJitter,
		Clock:                  clk2,
		Rand:                   ZeroRand,
	})
	if err != nil {
		t.Fatalf("New s2: %v", err)
	}

	classOrder := make(chan JobClass, 10)
	for i := range 4 {
		if err := s2.Register(Job{
			ID:           fmt.Sprintf("org-alpha/inv-%d", i),
			Organization: "org-alpha",
			Class:        ClassInventory,
			Interval:     time.Minute,
			Run: func(_ context.Context, rc RunContext) error {
				classOrder <- rc.Class
				return nil
			},
		}); err != nil {
			t.Fatalf("Register inv-%d: %v", i, err)
		}
	}
	if err := s2.Register(Job{
		ID:           "org-beta/standard-0",
		Organization: "org-beta",
		Class:        ClassStandard,
		Interval:     time.Minute,
		Run: func(_ context.Context, rc RunContext) error {
			classOrder <- rc.Class
			return nil
		},
	}); err != nil {
		t.Fatalf("Register standard: %v", err)
	}

	if err := s2.Start(ctx); err != nil {
		t.Fatalf("Start s2: %v", err)
	}
	defer s2.Stop()

	seen := make([]JobClass, 0, 5)
	for i := range 5 {
		select {
		case c := <-classOrder:
			seen = append(seen, c)
		case <-ctx.Done():
			t.Fatalf("timed out waiting for class dispatch %d", i)
		}
	}
	// With MaxConsecutiveReserved=2, ClassStandard MUST run by dispatch index 2 (3rd slot).
	stdIdx := -1
	for i, c := range seen {
		if c == ClassStandard {
			stdIdx = i
			break
		}
	}
	if stdIdx < 0 || stdIdx > 2 {
		t.Fatalf("ClassStandard ran at index %d (order=%v), want <= 2", stdIdx, seen)
	}
}

func TestSchedulerZeroOverlappingScansOverrunAndCoalescedHints(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	s, err := New(Config{
		Workers:       4,
		InitialJitter: NoJitter,
		Clock:         clk,
		Rand:          ZeroRand,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	part := testPartition("org-alpha", "runs")
	var (
		inFlight      atomic.Int32
		maxConcurrent atomic.Int32
		runNumber     atomic.Int32
	)
	run1Started := make(chan struct{})
	run1Release := make(chan struct{})
	run2Started := make(chan RunContext, 1)
	run2Release := make(chan struct{})
	run3Started := make(chan RunContext, 1)

	if err := s.Register(Job{
		Partition: part,
		Principal: "shared-reader",
		Class:     ClassEvent,
		Interval:  10 * time.Second,
		Run: func(ctx context.Context, rc RunContext) error {
			cur := inFlight.Add(1)
			defer inFlight.Add(-1)
			for {
				prev := maxConcurrent.Load()
				if cur <= prev || maxConcurrent.CompareAndSwap(prev, cur) {
					break
				}
			}

			n := runNumber.Add(1)
			switch n {
			case 1:
				close(run1Started)
				select {
				case <-run1Release:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			case 2:
				run2Started <- rc
				select {
				case <-run2Release:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			default:
				run3Started <- rc
				return nil
			}
		},
	}); err != nil {
		t.Fatalf("Register: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer s.Stop()

	select {
	case <-run1Started:
	case <-ctx.Done():
		t.Fatal("run1 did not start")
	}

	// Advance past >2x interval (25s vs 10s interval) while firing 5 concurrent
	// Trigger hints. Zero overlapping scans may occur!
	var trigWG sync.WaitGroup
	for step := range 5 {
		clk.Advance(5 * time.Second)
		trigWG.Add(1)
		go func() {
			defer trigWG.Done()
			if !s.Trigger(part) {
				t.Errorf("Trigger returned false for running job")
			}
		}()
		_ = step
	}
	trigWG.Wait()

	if got := maxConcurrent.Load(); got != 1 {
		t.Fatalf("maxConcurrent = %d, want 1", got)
	}
	if got := runNumber.Load(); got != 1 {
		t.Fatalf("runNumber while run1 in flight = %d, want 1", got)
	}
	st := s.Stats()
	if len(st.Jobs) != 1 || st.Jobs[0].State != JobStateRunning || !st.Jobs[0].PendingHint {
		t.Fatalf("unexpected running job status: %+v", st.Jobs)
	}

	// Complete run1 at t=25s (>10s interval => overrun!).
	close(run1Release)

	// The 5 hints MUST coalesce into exactly ONE immediate TriggerHint follow-up.
	var rc2 RunContext
	select {
	case rc2 = <-run2Started:
	case <-ctx.Done():
		t.Fatal("coalesced hint follow-up run2 did not start")
	}
	if rc2.Trigger != TriggerHint {
		t.Fatalf("run2 Trigger = %q, want %q", rc2.Trigger, TriggerHint)
	}

	// Finish run2 quickly at t=26s.
	clk.Advance(time.Second)
	close(run2Release)

	// Wait for coordinator to arm the next scheduled timer (at t=35s).
	if err := clk.WaitForWaiters(ctx, 1); err != nil {
		t.Fatalf("WaitForWaiters after run2: %v", err)
	}

	// No extra follow-up run3 may start at t=26s (the 5 hints coalesced to 1).
	select {
	case rc := <-run3Started:
		t.Fatalf("unexpected extra run3 started immediately: %+v", rc)
	default:
	}

	// Advance 9s (to t=35s = run2.StartedAt(25s) + Interval(10s)): run3 executes cleanly!
	clk.Advance(9 * time.Second)
	select {
	case rc3 := <-run3Started:
		if rc3.Trigger != TriggerScheduled {
			t.Fatalf("run3 Trigger = %q, want %q", rc3.Trigger, TriggerScheduled)
		}
	case <-ctx.Done():
		t.Fatal("run3 did not execute at next scheduled interval")
	}

	if got := maxConcurrent.Load(); got != 1 {
		t.Fatalf("final maxConcurrent = %d, want 1 (zero overlapping scans)", got)
	}
	finalStats := s.Stats()
	if finalStats.TotalOverrunScans != 1 || finalStats.Jobs[0].OverrunScans != 1 {
		t.Fatalf("expected 1 overrun scan, got stats=%+v", finalStats)
	}
}

func TestSchedulerDeterministicJitterAndBackoffWithRetryAfter(t *testing.T) {
	// Part 1: Deterministic startup jitter prevents t=0 stampede and is reproducible.
	collectStartOffsets := func(seed uint64) []time.Duration {
		start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
		clk := NewFakeClock(start)
		s, err := New(Config{
			Workers:       4,
			InitialJitter: 10 * time.Second,
			Clock:         clk,
			Rand:          NewSeededRand(seed),
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		for i := range 4 {
			if err := s.Register(Job{
				ID:       fmt.Sprintf("job-%d", i),
				Interval: time.Minute,
				Run:      func(context.Context, RunContext) error { return nil },
			}); err != nil {
				t.Fatalf("Register: %v", err)
			}
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		if err := s.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer s.Stop()
		st := s.Stats()
		offsets := make([]time.Duration, len(st.Jobs))
		for i, j := range st.Jobs {
			offsets[i] = j.NextRunAt.Sub(start)
		}
		return offsets
	}

	off1 := collectStartOffsets(12345)
	off2 := collectStartOffsets(12345)
	nonZero := false
	for i := range off1 {
		if off1[i] != off2[i] {
			t.Fatalf("jitter not deterministic at job %d: %v != %v", i, off1[i], off2[i])
		}
		if off1[i] > 0 && off1[i] < 10*time.Second {
			nonZero = true
		}
	}
	if !nonZero {
		t.Fatalf("expected non-zero deterministic startup jitter offsets, got %v", off1)
	}

	// Part 2: Exponential backoff + Retry-After floor + reset on success.
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := NewFakeClock(start)
	s, err := New(Config{
		Workers:       2,
		InitialJitter: NoJitter,
		Backoff: BackoffPolicy{
			Initial: 2 * time.Second,
			Max:     30 * time.Second,
			Factor:  2.0,
			Jitter:  0, // exact exponential check
		},
		Clock: clk,
		Rand:  ZeroRand,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	runs := make(chan RunContext, 10)
	var attempt atomic.Int32
	if err := s.Register(Job{
		Partition: testPartition("org-alpha", "runs"),
		Class:     ClassEvent,
		Interval:  60 * time.Second,
		Run: func(_ context.Context, rc RunContext) error {
			runs <- rc
			switch attempt.Add(1) {
			case 1:
				return AsTransient(errors.New("503 unavailable")) // backoff: 2s
			case 2:
				return AsRateLimited(errors.New("429"), 12*time.Second) // Retry-After 12s > backoff 4s
			case 3:
				return AsTransient(errors.New("502 bad gateway")) // backoff: 2s * 2^2 = 8s
			default:
				return nil // recovers to 60s interval
			}
		},
	}); err != nil {
		t.Fatalf("Register: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer s.Stop()

	// Attempt 1 at t=0.
	rc1 := <-runs
	if !rc1.StartedAt.Equal(start) || rc1.Attempt != 1 {
		t.Fatalf("attempt 1 = %+v", rc1)
	}

	// Attempt 2 after 2s transient backoff.
	if err := clk.WaitForWaiters(ctx, 1); err != nil {
		t.Fatalf("wait 1: %v", err)
	}
	clk.Advance(time.Second)
	select {
	case rc := <-runs:
		t.Fatalf("attempt 2 ran too early at %v", rc.StartedAt)
	default:
	}
	clk.Advance(time.Second)
	rc2 := <-runs
	if !rc2.StartedAt.Equal(start.Add(2*time.Second)) || rc2.Trigger != TriggerRetry || rc2.Attempt != 2 {
		t.Fatalf("attempt 2 = %+v", rc2)
	}

	// Attempt 3 MUST wait full 12s Retry-After (t=14s).
	if err := clk.WaitForWaiters(ctx, 1); err != nil {
		t.Fatalf("wait 2: %v", err)
	}
	clk.Advance(11 * time.Second)
	select {
	case rc := <-runs:
		t.Fatalf("attempt 3 violated Retry-After at %v", rc.StartedAt)
	default:
	}
	clk.Advance(time.Second)
	rc3 := <-runs
	if !rc3.StartedAt.Equal(start.Add(14*time.Second)) || rc3.Attempt != 3 {
		t.Fatalf("attempt 3 = %+v", rc3)
	}

	// Attempt 4 waits 8s exponential backoff (t=22s) and succeeds.
	if err := clk.WaitForWaiters(ctx, 1); err != nil {
		t.Fatalf("wait 3: %v", err)
	}
	clk.Advance(8 * time.Second)
	rc4 := <-runs
	if !rc4.StartedAt.Equal(start.Add(22*time.Second)) || rc4.Attempt != 4 {
		t.Fatalf("attempt 4 = %+v", rc4)
	}

	// Attempt 5 resumes normal 60s interval (t=82s) with Attempt reset to 1.
	if err := clk.WaitForWaiters(ctx, 1); err != nil {
		t.Fatalf("wait 4: %v", err)
	}
	clk.Advance(60 * time.Second)
	rc5 := <-runs
	if !rc5.StartedAt.Equal(start.Add(82*time.Second)) || rc5.Trigger != TriggerScheduled || rc5.Attempt != 1 {
		t.Fatalf("attempt 5 = %+v", rc5)
	}
}

func TestSchedulerDeniedReadSuspensionAndCapabilityRecheck(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := NewFakeClock(start)
	s, err := New(Config{
		Workers:                   2,
		InitialJitter:             NoJitter,
		CapabilityRecheckInterval: 1 * time.Hour,
		Clock:                     clk,
		Rand:                      ZeroRand,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	part := testPartition("org-alpha", "tokens")
	var denied atomic.Bool
	denied.Store(true)
	runs := make(chan RunContext, 10)

	if err := s.Register(Job{
		Partition: part,
		Class:     ClassDetail,
		Interval:  1 * time.Minute,
		Run: func(_ context.Context, rc RunContext) error {
			runs <- rc
			if denied.Load() {
				return AsDenied(errors.New("403 forbidden"))
			}
			return nil
		},
	}); err != nil {
		t.Fatalf("Register: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer s.Stop()

	// Initial attempt fails with ErrorDenied.
	<-runs
	if err := clk.WaitForWaiters(ctx, 1); err != nil {
		t.Fatalf("WaitForWaiters after denied: %v", err)
	}

	st := s.Stats()
	if st.SuspendedJobs != 1 || st.Jobs[0].State != JobStateSuspended {
		t.Fatalf("expected suspended job, got %+v", st)
	}
	if !st.Jobs[0].SuspendedUntil.Equal(start.Add(time.Hour)) {
		t.Fatalf("SuspendedUntil = %v, want %v", st.Jobs[0].SuspendedUntil, start.Add(time.Hour))
	}

	// Hints during denied suspension MUST be ignored so forbidden endpoints are not hammered.
	if s.Trigger(part) {
		t.Fatal("expected Trigger on suspended job to return false")
	}

	// Advance 59 minutes across 59 normal 1m intervals: zero runs allowed!
	clk.Advance(59 * time.Minute)
	select {
	case rc := <-runs:
		t.Fatalf("suspended job ran early at %v", rc.StartedAt)
	default:
	}

	// Restore capability and advance the final minute (total 1h): recheck runs!
	denied.Store(false)
	clk.Advance(1 * time.Minute)
	rcRecheck := <-runs
	if rcRecheck.Trigger != TriggerCapabilityRecheck {
		t.Fatalf("recheck Trigger = %q, want %q", rcRecheck.Trigger, TriggerCapabilityRecheck)
	}
	if !rcRecheck.StartedAt.Equal(start.Add(time.Hour)) {
		t.Fatalf("recheck StartedAt = %v, want %v", rcRecheck.StartedAt, start.Add(time.Hour))
	}

	// After recovery, normal 1m interval resumes.
	if err := clk.WaitForWaiters(ctx, 1); err != nil {
		t.Fatalf("WaitForWaiters after recovery: %v", err)
	}
	clk.Advance(1 * time.Minute)
	rcRecovered := <-runs
	if rcRecovered.Trigger != TriggerScheduled {
		t.Fatalf("recovered Trigger = %q, want %q", rcRecovered.Trigger, TriggerScheduled)
	}
}

func TestSchedulerBacklogTimeoutShutdownAndNoGoroutineLeaks(t *testing.T) {
	baseGoroutines := runtime.NumGoroutine()

	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := NewFakeClock(start)
	s, err := New(Config{
		Workers:         1,
		ReservedWorkers: intPtr(0),
		InitialJitter:   NoJitter,
		Backoff: BackoffPolicy{
			Initial: 5 * time.Second,
			Max:     30 * time.Second,
			Factor:  2.0,
			Jitter:  0,
		},
		Clock: clk,
		Rand:  ZeroRand,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	jobAStarted := make(chan struct{}, 2)
	jobACanceled := make(chan struct{}, 2)
	jobBRuns := make(chan RunContext, 2)

	// Job A hangs until its per-run Timeout (3s) cancels it, causing Backlog on Job B.
	if err := s.Register(Job{
		ID:           "org-alpha/slow",
		Organization: "org-alpha",
		Class:        ClassInventory,
		Interval:     time.Minute,
		Timeout:      3 * time.Second,
		Run: func(ctx context.Context, _ RunContext) error {
			jobAStarted <- struct{}{}
			<-ctx.Done()
			jobACanceled <- struct{}{}
			return ctx.Err()
		},
	}); err != nil {
		t.Fatalf("Register jobA: %v", err)
	}

	// Job B is due at t=0 too, so it waits 3s behind Job A -> Backlog == 3s!
	if err := s.Register(Job{
		ID:           "org-beta/fast",
		Organization: "org-beta",
		Class:        ClassInventory,
		Interval:     time.Minute,
		Run: func(ctx context.Context, rc RunContext) error {
			jobBRuns <- rc
			// Hold on second run to test Shutdown canceling an in-flight job.
			<-ctx.Done()
			return ctx.Err()
		},
	}); err != nil {
		t.Fatalf("Register jobB: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// Wait for Job A to start and arm its 3s FakeClock timeout timer.
	<-jobAStarted
	if err := clk.WaitForWaiters(ctx, 1); err != nil {
		t.Fatalf("WaitForWaiters for jobA timeout: %v", err)
	}

	// Advance 2s: Job B is waiting with CurrentBacklog == 2s!
	clk.Advance(2 * time.Second)
	midStats := s.Stats()
	if midStats.MaxCurrentBacklog != 2*time.Second {
		t.Fatalf("MaxCurrentBacklog = %v, want 2s", midStats.MaxCurrentBacklog)
	}

	// Advance 1s (total 3s): Job A times out (AbandonedScans=1) and Job B starts with Backlog=3s!
	clk.Advance(1 * time.Second)
	<-jobACanceled
	rcB := <-jobBRuns
	if rcB.Backlog != 3*time.Second {
		t.Fatalf("Job B Backlog = %v, want 3s", rcB.Backlog)
	}

	// Graceful Shutdown while Job B is in flight cancels Job B cleanly (AbandonedScans=2).
	if err := s.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	<-s.Done()

	finalStats := s.Stats()
	if finalStats.Running {
		t.Fatal("expected Running=false after Shutdown")
	}
	if finalStats.TotalAbandonedScans != 2 {
		t.Fatalf("TotalAbandonedScans = %d, want 2 (1 timeout + 1 shutdown)", finalStats.TotalAbandonedScans)
	}
	if finalStats.MaxObservedBacklog != 3*time.Second {
		t.Fatalf("MaxObservedBacklog = %v, want 3s", finalStats.MaxObservedBacklog)
	}

	// Verify goroutine count settles back near baseline (no leaked workers/watchers).
	deadline := time.Now().Add(2 * time.Second)
	for runtime.NumGoroutine() > baseGoroutines+2 && time.Now().Before(deadline) {
		runtime.Gosched()
	}
	if got := runtime.NumGoroutine(); got > baseGoroutines+2 {
		t.Fatalf("goroutine leak detected: baseline=%d current=%d", baseGoroutines, got)
	}
}

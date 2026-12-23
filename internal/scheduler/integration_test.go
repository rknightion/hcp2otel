package scheduler_test

import (
	"context"
	"net/http"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/fixture"
	"github.com/rknightion/hcp2otel/internal/terraform/schedule"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

type trackingRoundTripper struct {
	base     http.RoundTripper
	inFlight *atomic.Int32
}

func (t trackingRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	t.inFlight.Add(1)
	defer t.inFlight.Add(-1)
	return t.base.RoundTrip(req)
}

// advanceWhenParked moves clk to its next deadline, but only when no loopback
// HTTP call is mid-flight and every running worker has parked on a FakeClock
// budget or retry timer. Otherwise it returns so that the caller can try again
// with fresh stats. st is the caller's latest result from stats.
func advanceWhenParked(
	ctx context.Context,
	clk *scheduler.FakeClock,
	stats func() scheduler.SchedulerStats,
	st scheduler.SchedulerStats,
	inFlightHTTP *atomic.Int32,
	horizon time.Time,
) {
	if inFlightHTTP.Load() > 0 {
		runtime.Gosched()
		return
	}
	needWaiters := st.ActiveWorkers
	if st.SuspendedJobs > 0 || st.ActiveWorkers < len(st.Jobs) {
		needWaiters++ // coordinator timer
	}
	if needWaiters > 0 && clk.Waiters() < needWaiters {
		wctx, wcancel := context.WithTimeout(ctx, 20*time.Millisecond)
		_ = clk.WaitForWaiters(wctx, needWaiters)
		wcancel()
		return
	}
	if inFlightHTTP.Load() > 0 {
		runtime.Gosched()
		return
	}
	// st may predate a dispatch, and then needWaiters is too low for the timers
	// counted above. Trust the count only if no job was dispatched or finished
	// since st was read.
	if cur := stats(); cur.TotalDispatches != st.TotalDispatches || cur.ActiveWorkers != st.ActiveWorkers {
		return
	}
	next, ok := clk.NextDeadline()
	if !ok || next.After(horizon) {
		runtime.Gosched()
		return
	}
	clk.Set(next)
}

// TestAdvanceWhenParkedRejectsStaleStats forces the order in which the driver
// reads the stats, the coordinator then dispatches, and one job parks on the
// clock while another is still working. Moving the clock there would let a
// request start before a 429 that has already arrived is recorded.
func TestAdvanceWhenParkedRejectsStaleStats(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)
	sched, err := scheduler.New(scheduler.Config{
		Workers:       2,
		InitialJitter: scheduler.NoJitter,
		Clock:         clk,
		Rand:          scheduler.ZeroRand,
	})
	if err != nil {
		t.Fatalf("scheduler.New: %v", err)
	}

	working := make(chan struct{})
	release := make(chan struct{})
	for id, run := range map[string]scheduler.JobFunc{
		"parked": func(ctx context.Context, _ scheduler.RunContext) error {
			return clk.Sleep(ctx, time.Second)
		},
		"working": func(ctx context.Context, _ scheduler.RunContext) error {
			close(working)
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
			return clk.Sleep(ctx, 2*time.Second)
		},
	} {
		if err := sched.Register(scheduler.Job{
			ID: id, Class: scheduler.ClassInventory, Interval: time.Hour, Run: run,
		}); err != nil {
			t.Fatalf("Register(%s): %v", id, err)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stale := sched.Stats() // read before the coordinator dispatches
	if err := sched.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer sched.Stop()
	select {
	case <-working:
	case <-ctx.Done():
		t.Fatal("working job did not start")
	}
	if err := clk.WaitForWaiters(ctx, 1); err != nil {
		t.Fatalf("WaitForWaiters(1): %v", err)
	}

	var inFlight atomic.Int32
	horizon := start.Add(time.Minute)
	advanceWhenParked(ctx, clk, sched.Stats, stale, &inFlight, horizon)
	if got := clk.Now(); !got.Equal(start) {
		t.Fatalf("clock moved to %v while a job was still working, want %v", got, start)
	}

	// Once both jobs are parked the same step must move the clock.
	close(release)
	if err := clk.WaitForWaiters(ctx, 2); err != nil {
		t.Fatalf("WaitForWaiters(2): %v", err)
	}
	advanceWhenParked(ctx, clk, sched.Stats, sched.Stats(), &inFlight, horizon)
	if got, want := clk.Now(), start.Add(time.Second); !got.Equal(want) {
		t.Fatalf("clock = %v after both jobs parked, want %v", got, want)
	}
}

// TestTwoOrganizationsSharedPrincipalEndToEnd proves with a single FakeClock,
// the offline Terraform fixture server, the read-only transport, and the
// scheduler/budget stack that:
//  1. Two organisations sharing one principal never exceed the rolling RPS limit
//     across multi-page pagination and 503 retries.
//  2. Organisation runs reads never exceed the rolling per-org runs/min limit.
//  3. HTTP 429 Retry-After pauses the shared principal across both orgs.
//  4. HTTP 403 suspends denied reads until the capability recheck interval.
//  5. http.client.request.duration counts all wire requests (pages + retries + errors).
func TestTwoOrganizationsSharedPrincipalEndToEnd(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)

	srv, ts, err := fixture.StartTestServer(fixture.Options{
		Clock:           clk,
		DefaultPageSize: 1, // Force multi-page pagination on every list read!
		ValidTokens:     []string{"synthetic-shared-token-a", "synthetic-shared-token-b"},
	})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	defer ts.Close()

	// Inject one transient 503 on example-org workspaces page 1 (proves retries
	// count against the rolling principal budget).
	srv.AddFault(fixture.FaultRule{
		Route:     "/api/v2/organizations/example-org/workspaces",
		Page:      1,
		Remaining: 1,
		Kind:      fixture.FaultServiceUnavailable,
	})
	// Inject one 429 Retry-After: 4s on sandbox-org workspaces page 1 (proves
	// shared-principal Retry-After pauses both orgs globally!).
	srv.AddFault(fixture.FaultRule{
		Route:      "/api/v2/organizations/sandbox-org/workspaces",
		Page:       1,
		Remaining:  1,
		Kind:       fixture.FaultTooManyRequests,
		RetryAfter: 4 * time.Second,
	})
	// Inject persistent 403 on sandbox-org team-tokens (proves denied-read suspension).
	srv.AddFault(fixture.FaultRule{
		Route: "/api/v2/organizations/sandbox-org/team-tokens",
		Kind:  fixture.FaultForbidden,
	})

	store, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	budget, err := schedule.NewBudgetFromConfig(
		config.SchedulerConfig{
			RequestsPerSecond:         3, // tight rolling limit to prove enforcement across pages & retries
			OrganizationRunsPerMinute: 2, // tight per-org runs/min limit
		},
		schedule.WithBudgetClock(clk),
		schedule.WithRequestRecorder(store),
	)
	if err != nil {
		t.Fatalf("NewBudgetFromConfig: %v", err)
	}

	adapter := schedule.NewTransportAdapter(budget, schedule.WithOrganizationIDs(map[string]string{
		"example-org": "org-example-01",
		"sandbox-org": "org-sandbox-02",
	}))

	var inFlightHTTP atomic.Int32
	baseRT := trackingRoundTripper{
		base:     ts.Client().Transport,
		inFlight: &inFlightHTTP,
	}

	newClient := func(orgName, token string) *transport.Client {
		t.Helper()
		c, err := transport.NewClient(transport.ClientConfig{
			Origin:        ts.URL,
			Organization:  orgName,
			Principal:     "shared-reader",
			AuthScope:     transport.AuthScopeAPI,
			Token:         config.NewSecret(token),
			Clock:         clk,
			Sleep:         clk.Sleep,
			BudgetHook:    adapter,
			Observer:      adapter,
			BaseTransport: baseRT,
			Retry: transport.RetryPolicy{
				MaxAttempts:       3,
				InitialBackoff:    500 * time.Millisecond,
				MaxBackoff:        2 * time.Second,
				DisableRetryOn429: true, // Let scheduler handle 429 retry after global bucket pause.
			},
		})
		if err != nil {
			t.Fatalf("NewClient(%s): %v", orgName, err)
		}
		return c
	}

	clientAlpha := newClient("example-org", "synthetic-shared-token-a")
	clientBeta := newClient("sandbox-org", "synthetic-shared-token-b")

	sched, err := scheduler.New(scheduler.Config{
		Workers:                   4,
		InitialJitter:             scheduler.NoJitter,
		CapabilityRecheckInterval: 1 * time.Hour,
		Backoff: scheduler.BackoffPolicy{
			Initial: 1 * time.Second,
			Max:     10 * time.Second,
			Factor:  2.0,
			Jitter:  0,
		},
		Clock:         clk,
		Rand:          scheduler.ZeroRand,
		ClassifyError: schedule.ClassifyError,
		Budget:        budget,
	})
	if err != nil {
		t.Fatalf("scheduler.New: %v", err)
	}

	var (
		alphaWSDone   atomic.Int32
		betaWSDone    atomic.Int32
		alphaRunsDone atomic.Int32
		betaTokenRuns atomic.Int32
		alphaInFlight atomic.Int32
		alphaMaxConc  atomic.Int32
	)

	// Job 1: example-org workspaces (multi-page + 503 retry).
	if err := sched.Register(scheduler.Job{
		Partition: snapshot.PartitionKey{
			Product:        "terraform",
			Host:           "fixture.local",
			OrganizationID: "org-example-01",
			Collector:      "inventory",
			Scope:          telemetry.ScopeOrganization,
		},
		Organization: "example-org",
		Principal:    "shared-reader",
		Class:        scheduler.ClassInventory,
		Interval:     5 * time.Minute,
		Run: func(ctx context.Context, _ scheduler.RunContext) error {
			cur := alphaInFlight.Add(1)
			defer alphaInFlight.Add(-1)
			for {
				prev := alphaMaxConc.Load()
				if cur <= prev || alphaMaxConc.CompareAndSwap(prev, cur) {
					break
				}
			}
			err := clientAlpha.IterateJSONAPI(ctx, "/api/v2/organizations/example-org/workspaces", func(_ *transport.JSONAPIPage) error {
				return nil
			}, transport.WithPage(1, 1))
			if err == nil {
				alphaWSDone.Add(1)
			}
			return err
		},
	}); err != nil {
		t.Fatalf("Register alpha workspaces: %v", err)
	}

	// Job 2: sandbox-org workspaces (hits 429 Retry-After: 4s once, then succeeds).
	if err := sched.Register(scheduler.Job{
		Partition: snapshot.PartitionKey{
			Product:        "terraform",
			Host:           "fixture.local",
			OrganizationID: "org-sandbox-02",
			Collector:      "inventory",
			Scope:          telemetry.ScopeOrganization,
		},
		Organization: "sandbox-org",
		Principal:    "shared-reader",
		Class:        scheduler.ClassInventory,
		Interval:     5 * time.Minute,
		Run: func(ctx context.Context, _ scheduler.RunContext) error {
			err := clientBeta.IterateJSONAPI(ctx, "/api/v2/organizations/sandbox-org/workspaces", func(_ *transport.JSONAPIPage) error {
				return nil
			}, transport.WithPage(1, 1))
			if err == nil {
				betaWSDone.Add(1)
			}
			return err
		},
	}); err != nil {
		t.Fatalf("Register beta workspaces: %v", err)
	}

	// Job 3: example-org runs (fetches 3 pages, constrained by 2 req/min org runs limit).
	if err := sched.Register(scheduler.Job{
		Partition: snapshot.PartitionKey{
			Product:        "terraform",
			Host:           "fixture.local",
			OrganizationID: "org-example-01",
			Collector:      "runs",
			Scope:          telemetry.ScopeOrganization,
		},
		Organization: "example-org",
		Principal:    "shared-reader",
		Class:        scheduler.ClassEvent,
		Interval:     5 * time.Minute,
		Run: func(ctx context.Context, _ scheduler.RunContext) error {
			err := clientAlpha.IterateJSONAPI(ctx, "/api/v2/organizations/example-org/runs", func(_ *transport.JSONAPIPage) error {
				return nil
			}, transport.WithPage(1, 2))
			if err == nil {
				alphaRunsDone.Add(1)
			}
			return err
		},
	}); err != nil {
		t.Fatalf("Register alpha runs: %v", err)
	}

	// Job 4: sandbox-org team-tokens (403 -> suspends for 1h).
	if err := sched.Register(scheduler.Job{
		Partition: snapshot.PartitionKey{
			Product:        "terraform",
			Host:           "fixture.local",
			OrganizationID: "org-sandbox-02",
			Collector:      "tokens",
			Scope:          telemetry.ScopeOrganization,
		},
		Organization: "sandbox-org",
		Principal:    "shared-reader",
		Class:        scheduler.ClassDetail,
		Interval:     1 * time.Minute,
		Run: func(ctx context.Context, _ scheduler.RunContext) error {
			betaTokenRuns.Add(1)
			_, err := clientBeta.GetJSONAPIPage(ctx, "/api/v2/organizations/sandbox-org/team-tokens")
			return err
		},
	}); err != nil {
		t.Fatalf("Register beta tokens: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := sched.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer sched.Stop()

	// Drive the fake clock forward to each scheduled/budget/retry deadline until
	// all three succeeding jobs complete once and the denied job is suspended.
	horizon := start.Add(3 * time.Minute)
	for {
		st := sched.Stats()
		if alphaWSDone.Load() >= 1 && betaWSDone.Load() >= 1 && alphaRunsDone.Load() >= 1 && betaTokenRuns.Load() == 1 && st.SuspendedJobs == 1 {
			break
		}
		if err := ctx.Err(); err != nil {
			t.Fatalf("timed out waiting for jobs: alphaWS=%d betaWS=%d alphaRuns=%d stats=%+v",
				alphaWSDone.Load(), betaWSDone.Load(), alphaRunsDone.Load(), st)
		}
		advanceWhenParked(ctx, clk, sched.Stats, st, &inFlightHTTP, horizon)
	}

	if alphaWSDone.Load() < 1 || betaWSDone.Load() < 1 || alphaRunsDone.Load() < 1 {
		t.Fatalf("expected all active jobs to succeed: alphaWS=%d betaWS=%d alphaRuns=%d stats=%+v",
			alphaWSDone.Load(), betaWSDone.Load(), alphaRunsDone.Load(), sched.Stats())
	}
	if betaTokenRuns.Load() != 1 {
		t.Fatalf("denied tokens job ran %d times within 90s, want exactly 1 (suspended for 1h)", betaTokenRuns.Load())
	}
	if alphaMaxConc.Load() != 1 {
		t.Fatalf("alpha workspaces max concurrency = %d, want 1", alphaMaxConc.Load())
	}

	// Inspect every single wire request recorded by the fixture server!
	acct := srv.Accounting().Snapshot()
	if acct.Total == 0 {
		t.Fatal("expected recorded wire requests")
	}

	var (
		allTimes []time.Time
		runTimes []time.Time
		saw429At time.Time
		saw503   bool
		saw403   bool
	)
	for _, rec := range acct.History {
		allTimes = append(allTimes, rec.Timestamp)
		if rec.Route == "/api/v2/organizations/{organization_name}/runs" {
			runTimes = append(runTimes, rec.Timestamp)
		}
		switch rec.Status {
		case 429:
			if saw429At.IsZero() {
				saw429At = rec.Timestamp
			}
		case 503:
			saw503 = true
		case 403:
			saw403 = true
		}
	}
	if !saw503 || saw429At.IsZero() || !saw403 {
		t.Fatalf("expected injected 503, 429 and 403 on wire; got saw503=%v saw429At=%v saw403=%v", saw503, saw429At, saw403)
	}

	// Proof 1: Rolling 1-second principal limit <= 3 across BOTH orgs (including pages & retries).
	slices.SortFunc(allTimes, func(a, b time.Time) int { return a.Compare(b) })
	for i, ts := range allTimes {
		end := ts.Add(time.Second)
		count := 0
		for j := i; j < len(allTimes) && allTimes[j].Before(end); j++ {
			count++
		}
		if count > 3 {
			t.Fatalf("rolling 1s principal window at %v had %d wire requests (> 3)", ts, count)
		}
	}

	// Proof 2: Rolling 1-minute org runs limit <= 2 on example-org.
	if len(runTimes) < 3 {
		t.Fatalf("expected >= 3 runs page requests to prove 2/min limit, got %d", len(runTimes))
	}
	slices.SortFunc(runTimes, func(a, b time.Time) int { return a.Compare(b) })
	for i, ts := range runTimes {
		end := ts.Add(time.Minute)
		count := 0
		for j := i; j < len(runTimes) && runTimes[j].Before(end); j++ {
			count++
		}
		if count > 2 {
			t.Fatalf("rolling 1m org runs window at %v had %d wire requests (> 2)", ts, count)
		}
	}

	// Proof 3: After the 429 Retry-After: 4s at saw429At, NO new shared-principal
	// requests may start strictly inside (saw429At, saw429At+4s).
	// (In-flight requests already acquired before 429 may finish at the exact same
	// fake-clock timestamp saw429At, so we verify the strict interior window.)
	pauseEnd := saw429At.Add(4 * time.Second)
	for _, rec := range acct.History {
		if rec.Timestamp.After(saw429At) && rec.Timestamp.Before(pauseEnd) {
			t.Fatalf("request %s (%s) fired at %v inside 4s Retry-After pause (%v..%v)",
				rec.Path, rec.Route, rec.Timestamp, saw429At, pauseEnd)
		}
	}

	// Proof 4: http.client.request.duration in snapshot.Store counts every wire request.
	rv := store.Read()
	var totalMetric uint64
	for _, h := range rv.Histograms {
		if h.Observation.Instrument == telemetry.MetricRequestDuration {
			totalMetric += h.Observation.Histogram.Count
		}
	}
	if int(totalMetric) != acct.Total {
		t.Fatalf("http.client.request.duration count = %d, want wire total %d", totalMetric, acct.Total)
	}

	// Avoid unused sync import if not needed; verify Stats() is safe under concurrent reads.
	var statsWG sync.WaitGroup
	for range 4 {
		statsWG.Add(1)
		go func() {
			defer statsWG.Done()
			st := sched.Stats()
			if st.Budget == nil || len(st.Budget.Buckets) == 0 {
				t.Errorf("expected non-empty BudgetStats in SchedulerStats")
			}
		}()
	}
	statsWG.Wait()
}

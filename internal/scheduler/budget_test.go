package scheduler

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
)

func TestBudgetConfigValidationAndFractionalRPS(t *testing.T) {
	if _, err := NewBudget(BudgetConfig{RequestsPerSecond: -1}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for negative RPS, got %v", err)
	}
	if _, err := NewBudget(BudgetConfig{
		Overrides: []BudgetOverride{{Limit: RateLimit{Limit: 1, Window: time.Second}}},
	}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for override without source/route, got %v", err)
	}
	if _, err := NewBudget(BudgetConfig{
		Overrides: []BudgetOverride{{Route: "organizations_runs", Scope: "bad", Limit: RateLimit{Limit: 1, Window: time.Second}}},
	}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for invalid scope, got %v", err)
	}

	limHalf, err := RateLimitFromRPS(0.5)
	if err != nil {
		t.Fatalf("RateLimitFromRPS(0.5): %v", err)
	}
	if limHalf.Limit != 1 || limHalf.Window != 2*time.Second {
		t.Fatalf("RateLimitFromRPS(0.5) = %+v, want {1, 2s}", limHalf)
	}

	limTen, err := RateLimitFromRPS(10.0)
	if err != nil {
		t.Fatalf("RateLimitFromRPS(10): %v", err)
	}
	if limTen.Limit != 10 || limTen.Window != time.Second {
		t.Fatalf("RateLimitFromRPS(10) = %+v, want {10, 1s}", limTen)
	}
}

func TestBudgetRollingPrincipalLimitSharedAcrossTwoOrgs(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	b, err := NewBudget(BudgetConfig{
		RequestsPerSecond: 10,
		Clock:             clk,
	})
	if err != nil {
		t.Fatalf("NewBudget: %v", err)
	}

	const total = 25
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var (
		mu         sync.Mutex
		timestamps []time.Time
		wg         sync.WaitGroup
		errCh      = make(chan error, total)
	)

	// Two organisations sharing the same principal ("shared-reader").
	for i := range total {
		org := "org-alpha"
		if i%2 == 1 {
			org = "org-beta"
		}
		wg.Add(1)
		go func(org string) {
			defer wg.Done()
			if err := b.Acquire(ctx, BudgetRequest{
				Principal:     "shared-reader",
				Organization:  org,
				Source:        "api",
				RouteTemplate: "organizations_workspaces",
			}); err != nil {
				errCh <- err
				return
			}
			mu.Lock()
			timestamps = append(timestamps, clk.Now())
			mu.Unlock()
		}(org)
	}

	// waitRecorded blocks until n granted goroutines have stamped their grant
	// time, so the fake clock never moves while a grant is still unrecorded
	// (otherwise a t=1s grant can be stamped at t=2.5s and fake a burst).
	waitRecorded := func(n int) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for {
			mu.Lock()
			got := len(timestamps)
			mu.Unlock()
			if got >= n {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("only %d of %d grants recorded", got, n)
			}
			time.Sleep(time.Millisecond)
		}
	}

	// 10 should succeed at t=0, leaving 15 waiters.
	if err := clk.WaitForWaiters(ctx, 15); err != nil {
		t.Fatalf("WaitForWaiters(15): %v", err)
	}
	waitRecorded(10)

	// Step through 100ms increments to verify strict sliding window enforcement
	// (no premature refill before a full 1s elapses).
	for step := range 25 {
		clk.Advance(100 * time.Millisecond)
		if step == 9 {
			// At t=1.0s, 10 more should succeed leaving 5 waiters.
			if err := clk.WaitForWaiters(ctx, 5); err != nil {
				t.Fatalf("WaitForWaiters(5) at t=1s: %v", err)
			}
			waitRecorded(20)
		}
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("Acquire failed: %v", err)
	}

	if len(timestamps) != total {
		t.Fatalf("recorded %d timestamps, want %d", len(timestamps), total)
	}
	slices.SortFunc(timestamps, func(a, b time.Time) int { return a.Compare(b) })

	// Strict rolling window invariant: in EVERY half-open 1s window [t_i, t_i+1s),
	// at most 10 requests may occur across both orgs combined.
	for i, ts := range timestamps {
		end := ts.Add(time.Second)
		count := 0
		for j := i; j < len(timestamps) && timestamps[j].Before(end); j++ {
			count++
		}
		if count > 10 {
			t.Fatalf("rolling 1s window starting at %v had %d requests (> 10)", ts, count)
		}
	}

	// Confirm empty/unknown principal groups into config.DefaultPrincipal.
	if err := b.Acquire(ctx, BudgetRequest{Organization: "org-gamma", RouteTemplate: "organizations_projects"}); err != nil {
		t.Fatalf("Acquire default principal: %v", err)
	}
	stats := b.Stats()
	foundDefault := false
	for _, bs := range stats.Buckets {
		if bs.Scope == BucketScopePrincipal && bs.Key == config.DefaultPrincipal {
			foundDefault = true
			if bs.TotalAcquired != 1 {
				t.Fatalf("default principal TotalAcquired = %d, want 1", bs.TotalAcquired)
			}
		}
	}
	if !foundDefault {
		t.Fatalf("expected bucket for %q in %+v", config.DefaultPrincipal, stats.Buckets)
	}
}

func TestBudgetOrganizationRunsLimitAndCrossBucketIsolation(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	b, err := NewBudget(BudgetConfig{
		RequestsPerSecond: 10,
		Overrides: []BudgetOverride{
			{
				Name:     "organization_runs",
				Route:    "organizations_runs",
				Scope:    BucketScopeOrganization,
				Limit:    RateLimit{Limit: 20, Window: time.Minute},
				Isolated: false,
			},
		},
		Clock: clk,
	})
	if err != nil {
		t.Fatalf("NewBudget: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Send 20 org-alpha runs requests across 2 seconds (10/s principal limit).
	var runTimes []time.Time
	for i := range 20 {
		if i == 10 {
			clk.Advance(time.Second)
		}
		if err := b.Acquire(ctx, BudgetRequest{
			Principal:     "shared-reader",
			Organization:  "org-alpha",
			Source:        "api",
			RouteTemplate: "organizations_runs",
		}); err != nil {
			t.Fatalf("run acquire %d: %v", i, err)
		}
		runTimes = append(runTimes, clk.Now())
	}

	// 21st org-alpha runs request must block until t=60s (1 minute after first request).
	run21Done := make(chan time.Time, 1)
	go func() {
		if err := b.Acquire(ctx, BudgetRequest{
			Principal:     "shared-reader",
			Organization:  "org-alpha",
			Source:        "api",
			RouteTemplate: "organizations_runs",
		}); err == nil {
			run21Done <- clk.Now()
		}
	}()
	if err := clk.WaitForWaiters(ctx, 1); err != nil {
		t.Fatalf("WaitForWaiters for run21: %v", err)
	}

	// Advance 1s so principal bucket is completely clear, while org-alpha runs bucket
	// is still saturated for another 58s.
	clk.Advance(time.Second)

	// Org B sharing the SAME principal MUST still be able to call both
	// organizations_workspaces AND its own organizations_runs without being blocked by org-alpha!
	if err := b.Acquire(ctx, BudgetRequest{
		Principal:     "shared-reader",
		Organization:  "org-beta",
		Source:        "api",
		RouteTemplate: "organizations_workspaces",
	}); err != nil {
		t.Fatalf("org-beta workspaces blocked by org-alpha runs limit: %v", err)
	}
	if err := b.Acquire(ctx, BudgetRequest{
		Principal:     "shared-reader",
		Organization:  "org-beta",
		Source:        "api",
		RouteTemplate: "organizations_runs",
	}); err != nil {
		t.Fatalf("org-beta runs blocked by org-alpha runs limit: %v", err)
	}

	// Advance to t=59s: run21 must STILL be waiting.
	clk.Advance(57 * time.Second)
	select {
	case ts := <-run21Done:
		t.Fatalf("run21 acquired early at %v", ts)
	default:
	}

	// Advance to t=60s: run21 acquires immediately!
	clk.Advance(time.Second)
	select {
	case ts := <-run21Done:
		runTimes = append(runTimes, ts)
	case <-ctx.Done():
		t.Fatal("timed out waiting for run21 at t=60s")
	}

	// Verify strict rolling 1-minute window <= 20 for org-alpha runs.
	for i, ts := range runTimes {
		end := ts.Add(time.Minute)
		count := 0
		for j := i; j < len(runTimes) && runTimes[j].Before(end); j++ {
			count++
		}
		if count > 20 {
			t.Fatalf("rolling 1m window starting at %v had %d runs requests (> 20)", ts, count)
		}
	}
}

func TestBudgetPerSourceOverridesAndRetryAfterGlobalPause(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := NewFakeClock(start)

	b, err := NewBudget(BudgetConfig{
		RequestsPerSecond: 10,
		Overrides: []BudgetOverride{
			{
				Name:     "audit",
				Source:   "audit",
				Scope:    BucketScopeOrganization,
				Limit:    RateLimit{Limit: 2, Window: time.Second},
				Isolated: true,
			},
			{
				Name:     "explorer",
				Route:    "explorer_workspaces",
				Scope:    BucketScopePrincipal,
				Limit:    RateLimit{Limit: 2, Window: time.Second},
				Isolated: false,
			},
		},
		Clock: clk,
	})
	if err != nil {
		t.Fatalf("NewBudget: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Normal 200 OK carrying X-RateLimit-Reset must NOT pause the bucket.
	b.Observe(ctx, RequestOutcome{
		Principal:      "shared-reader",
		Organization:   "org-alpha",
		Source:         "api",
		RouteTemplate:  "organizations_workspaces",
		StatusCode:     200,
		RateLimited:    false,
		RateLimitReset: start.Add(30 * time.Second),
	})
	if err := b.Acquire(ctx, BudgetRequest{
		Principal:     "shared-reader",
		Organization:  "org-beta",
		Source:        "api",
		RouteTemplate: "organizations_workspaces",
	}); err != nil {
		t.Fatalf("200 OK with X-RateLimit-Reset unexpectedly paused bucket: %v", err)
	}

	// Layered override (Explorer 2 req/s inside shared 10 req/s principal):
	for i := range 2 {
		if err := b.Acquire(ctx, BudgetRequest{
			Principal:     "shared-reader",
			Organization:  "org-alpha",
			Source:        "api",
			RouteTemplate: "explorer_workspaces",
		}); err != nil {
			t.Fatalf("explorer acquire %d: %v", i, err)
		}
	}
	explorer3Done := make(chan time.Time, 1)
	go func() {
		if err := b.Acquire(ctx, BudgetRequest{
			Principal:     "shared-reader",
			Organization:  "org-beta",
			Source:        "api",
			RouteTemplate: "explorer_workspaces",
		}); err == nil {
			explorer3Done <- clk.Now()
		}
	}()
	if err := clk.WaitForWaiters(ctx, 1); err != nil {
		t.Fatalf("WaitForWaiters explorer3: %v", err)
	}
	clk.Advance(time.Second)
	select {
	case ts := <-explorer3Done:
		if !ts.Equal(start.Add(time.Second)) {
			t.Fatalf("explorer3 acquired at %v, want %v", ts, start.Add(time.Second))
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for explorer3")
	}

	// 429 Retry-After: 5s on org-alpha must pause the shared principal globally for org-beta!
	b.Observe(ctx, RequestOutcome{
		Principal:     "shared-reader",
		Organization:  "org-alpha",
		Source:        "api",
		RouteTemplate: "organizations_workspaces",
		StatusCode:    429,
		RateLimited:   true,
		RetryAfter:    5 * time.Second,
	})

	betaUnblocked := make(chan time.Time, 1)
	go func() {
		if err := b.Acquire(ctx, BudgetRequest{
			Principal:     "shared-reader",
			Organization:  "org-beta",
			Source:        "api",
			RouteTemplate: "organizations_workspaces",
		}); err == nil {
			betaUnblocked <- clk.Now()
		}
	}()
	if err := clk.WaitForWaiters(ctx, 1); err != nil {
		t.Fatalf("WaitForWaiters for org-beta after 429: %v", err)
	}

	// Isolated per-source override ("audit") MUST NOT be paused by the API principal 429!
	if err := b.Acquire(ctx, BudgetRequest{
		Principal:     "shared-reader",
		Organization:  "org-beta",
		Source:        "audit",
		RouteTemplate: "audit_trail",
	}); err != nil {
		t.Fatalf("isolated audit source paused by API 429: %v", err)
	}

	// Advance 4s: org-beta MUST still be paused.
	clk.Advance(4 * time.Second)
	select {
	case ts := <-betaUnblocked:
		t.Fatalf("org-beta unblocked early at %v during 5s Retry-After", ts)
	default:
	}

	// Advance final 1s (total 5s after 429 at t=1s -> t=6s): org-beta unblocks!
	clk.Advance(1 * time.Second)
	select {
	case ts := <-betaUnblocked:
		want := start.Add(6 * time.Second)
		if !ts.Equal(want) {
			t.Fatalf("org-beta unblocked at %v, want %v", ts, want)
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for org-beta after Retry-After elapsed")
	}
}

func TestBudgetFairRoundRobinAcrossContendingOrgs(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	b, err := NewBudget(BudgetConfig{
		RequestsPerSecond: 1,
		Clock:             clk,
	})
	if err != nil {
		t.Fatalf("NewBudget: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Consume the initial t=0 slot as org-alpha so both orgs queue up simultaneously.
	if err := b.Acquire(ctx, BudgetRequest{Principal: "shared-reader", Organization: "org-alpha"}); err != nil {
		t.Fatalf("initial Acquire: %v", err)
	}

	const perOrg = 4
	var (
		mu      sync.Mutex
		served  []string
		wg      sync.WaitGroup
		errCh   = make(chan error, perOrg*2)
		granted = make(chan string, perOrg*2)
	)

	for range perOrg {
		for _, org := range []string{"org-alpha", "org-beta"} {
			wg.Add(1)
			go func(org string) {
				defer wg.Done()
				if err := b.Acquire(ctx, BudgetRequest{
					Principal:    "shared-reader",
					Organization: org,
				}); err != nil {
					errCh <- err
					return
				}
				mu.Lock()
				served = append(served, org)
				mu.Unlock()
				granted <- org
			}(org)
		}
	}

	// Wait until all 8 callers are queued on the fake clock.
	if err := clk.WaitForWaiters(ctx, perOrg*2); err != nil {
		t.Fatalf("WaitForWaiters(8): %v", err)
	}

	// Advance 1s at a time and record exact turn-taking order.
	order := make([]string, 0, perOrg*2)
	for step := range perOrg * 2 {
		clk.Advance(time.Second)
		select {
		case org := <-granted:
			order = append(order, org)
		case <-ctx.Done():
			t.Fatalf("timed out waiting for grant %d", step)
		}
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("Acquire error: %v", err)
	}

	// Because org-alpha took t=0, turns MUST strictly alternate beta, alpha, beta, alpha...
	countA, countB := 0, 0
	for i, org := range order {
		if org == "org-alpha" {
			countA++
		} else {
			countB++
		}
		diff := countA - countB
		if diff < -1 || diff > 1 {
			t.Fatalf("fairness bound violated at step %d (%v): countA=%d countB=%d", i, order, countA, countB)
		}
		if i == 0 && org != "org-beta" {
			t.Fatalf("expected org-beta first after org-alpha consumed t=0, got %v", order)
		}
	}
}

func TestBudgetRequestMetricNeverUsesOrganizationNameAsID(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	store, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	b, err := NewBudget(BudgetConfig{RequestsPerSecond: 1, Clock: clk, RequestRecorder: store})
	if err != nil {
		t.Fatalf("NewBudget: %v", err)
	}
	b.Observe(context.Background(), RequestOutcome{
		Organization:  "alpha",
		RouteTemplate: "organizations_workspaces",
		Method:        "GET",
		ServerAddress: "api.example",
		ServerPort:    "443",
		StatusCode:    200,
	})
	rv := store.Read()
	if len(rv.Histograms) != 1 {
		t.Fatalf("got %d request series, want 1", len(rv.Histograms))
	}
	obs := rv.Histograms[0].Observation
	if obs.Scope != telemetry.ScopeGlobal || obs.OrganizationID != "" {
		t.Fatalf("unresolved organisation must record at global scope without an ID, got %+v", obs)
	}
}

func TestBudgetRecordsRequestMetricAndHandlesCancel(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	store, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	b, err := NewBudget(BudgetConfig{
		RequestsPerSecond: 1,
		Clock:             clk,
		RequestRecorder:   store,
	})
	if err != nil {
		t.Fatalf("NewBudget: %v", err)
	}

	ctx := context.Background()
	b.Observe(ctx, RequestOutcome{
		Principal:      "shared-reader",
		Organization:   "alpha",
		OrganizationID: "org-alpha-id",
		RouteTemplate:  "organizations_workspaces",
		StatusCode:     200,
		Method:         "GET",
		ServerAddress:  "api.example",
		ServerPort:     "443",
		Duration:       300 * time.Millisecond,
	})
	// An unrecognised route or error must become "unknown", never a new label value.
	b.Observe(ctx, RequestOutcome{
		Principal:     "shared-reader",
		RouteTemplate: "unrecognized_route",
		ErrorType:     "weird_error",
		Method:        "GET",
		ServerAddress: "api.example",
		ServerPort:    "443",
	})

	rv := store.Read()
	if len(rv.Histograms) != 2 {
		t.Fatalf("got %d request series, want 2: %+v", len(rv.Histograms), rv.Histograms)
	}
	foundOrg := false
	foundGlobal := false
	for _, cp := range rv.Histograms {
		if cp.Observation.Instrument != telemetry.MetricRequestDuration {
			t.Fatalf("unexpected instrument %q", cp.Observation.Instrument)
		}
		switch cp.Observation.Scope {
		case telemetry.ScopeOrganization:
			foundOrg = true
			if cp.Observation.OrganizationID != "org-alpha-id" || cp.Observation.Histogram.Count != 1 || cp.Observation.Histogram.Sum != 0.3 {
				t.Fatalf("unexpected org series: %+v", cp.Observation)
			}
		case telemetry.ScopeGlobal:
			foundGlobal = true
			for _, a := range cp.Observation.Attributes {
				if (a.Key == telemetry.AttrRouteTemplate || a.Key == telemetry.AttrErrorType) && a.Value != telemetry.ValueUnknown {
					t.Fatalf("expected normalized unknown attribute for %s, got %q", a.Key, a.Value)
				}
				if a.Key == telemetry.AttrResponseStatus {
					t.Fatalf("a request without a response must have no status code, got %q", a.Value)
				}
			}
		default:
			t.Fatalf("unexpected scope %q", cp.Observation.Scope)
		}
	}
	if !foundOrg || !foundGlobal {
		t.Fatalf("missing expected series: foundOrg=%v foundGlobal=%v", foundOrg, foundGlobal)
	}

	// Verify canceled Acquire leaves zero waiters.
	if err := b.Acquire(ctx, BudgetRequest{Principal: "p1", Organization: "org-alpha"}); err != nil {
		t.Fatalf("first Acquire: %v", err)
	}
	waitCtx, cancel := context.WithCancel(ctx)
	errCh := make(chan error, 1)
	go func() {
		errCh <- b.Acquire(waitCtx, BudgetRequest{Principal: "p1", Organization: "org-beta"})
	}()
	if err := clk.WaitForWaiters(ctx, 1); err != nil {
		t.Fatalf("WaitForWaiters: %v", err)
	}
	cancel()
	if err := <-errCh; !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if got := b.Stats().Waiting; got != 0 {
		t.Fatalf("Waiting after cancel = %d, want 0", got)
	}
}

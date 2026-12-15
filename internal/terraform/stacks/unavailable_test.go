package stacks_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/admin"
	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/terraform/schedule"
	"github.com/rknightion/hcp2otel/internal/terraform/stacks"
)

// A plain 404 on the whole-feature stacks list is a stable capability answer:
// coverage unavailable with a non-transient failure class, re-checked on the
// capability-recheck interval rather than retried with backoff.
func TestStacks404IsStableUnavailableNotTransient(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)
	srv := newSyntheticStacksServer("plan-org", "org-plan-01")
	srv.stacksStatus = http.StatusNotFound
	srv.stacksBodyErr = "not found"
	ts := httptest.NewServer(srv)
	defer ts.Close()

	cat := extendedCatalogue(t)
	store, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	coll, err := stacks.NewCollector(stacks.Config{Writer: store, Catalogue: cat, Clock: clk.Now})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}
	sched, err := scheduler.New(scheduler.Config{
		Workers:       1,
		InitialJitter: scheduler.NoJitter,
		Clock:         clk,
		ClassifyError: schedule.ClassifyError,
	})
	if err != nil {
		t.Fatalf("scheduler.New: %v", err)
	}

	// No configured organisation id and no inventory: the job partition key
	// falls back to the name while the published partition uses the resolved id.
	org := config.OrganizationConfig{Name: "plan-org", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk)
	if err := sched.Register(coll.Job(org, client, stacks.WithJobInterval(5*time.Minute), stacks.WithJobMaxJitter(scheduler.NoJitter))); err != nil {
		t.Fatalf("Register: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := sched.Start(ctx); err != nil {
		t.Fatalf("sched.Start: %v", err)
	}
	defer sched.Stop()

	waitUntil(t, ctx, func() bool {
		st := sched.Stats()
		return len(st.Jobs) == 1 && st.Jobs[0].TotalRuns == 1 && st.Jobs[0].State != scheduler.JobStateRunning
	})

	job := sched.Stats().Jobs[0]
	if job.State != scheduler.JobStateSuspended {
		t.Errorf("job state = %q, want %q (re-checked on the capability interval, not backoff)", job.State, scheduler.JobStateSuspended)
	}
	if want := now.Add(scheduler.DefaultCapabilityRecheckInterval); !job.NextRunAt.Equal(want) {
		t.Errorf("next run = %v, want capability recheck at %v", job.NextRunAt, want)
	}

	// The answer stays "unavailable" across several scan intervals while the
	// job is suspended; it must not age into stale before the recheck.
	clk.Advance(30 * time.Minute) // 6 scan intervals, past the 3-interval stale window, before the 1h recheck
	if rv := store.ReadAt(clk.Now()); len(rv.Partitions) != 1 || rv.Partitions[0].Coverage != snapshot.CoverageUnavailable {
		t.Errorf("after 6 scan intervals coverage = %+v, want unavailable", rv.Partitions)
	}

	handler := admin.NewHandler(admin.Config{
		StatusPageEnabled: true,
		Clock:             clk.Now,
		SnapshotReader:    store,
		SchedulerReader:   sched,
		RuntimeProvider: func() admin.RuntimeState {
			return admin.RuntimeState{Version: "test", Started: true}
		},
	})
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/status", nil))
	var report admin.StatusReport
	if err := json.Unmarshal(rec.Body.Bytes(), &report); err != nil {
		t.Fatalf("decode status: %v", err)
	}
	var found bool
	for _, p := range report.Partitions {
		if p.Collector != "stacks" {
			continue
		}
		found = true
		if p.Coverage != snapshot.CoverageUnavailable {
			t.Fatalf("coverage = %q, want unavailable", p.Coverage)
		}
		if p.FailureClass != admin.FailureUnavailable {
			t.Fatalf("failure_class = %q, want %q", p.FailureClass, admin.FailureUnavailable)
		}
	}
	if !found {
		t.Fatalf("no stacks partition in status: %+v", report.Partitions)
	}
}

// A stable unavailable answer after a healthy scan must not extend how long the
// previously good gauges are exported: they expire three scan intervals after
// the last success, whatever the capability recheck interval is.
func TestStacks404AfterHealthyScanKeepsScanIntervalExpiry(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	scan := 5 * time.Minute
	clk := scheduler.NewFakeClock(now)
	srv := newSyntheticStacksServer("plan-org", "org-plan-01")
	ts := httptest.NewServer(srv)
	defer ts.Close()

	cat := extendedCatalogue(t)
	store, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	coll, err := stacks.NewCollector(stacks.Config{Writer: store, Catalogue: cat, Clock: clk.Now})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}
	org := config.OrganizationConfig{Name: "plan-org", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk)

	if _, err := coll.CollectAt(context.Background(), org, client, now, scan); err != nil {
		t.Fatalf("healthy CollectAt: %v", err)
	}
	if !hasInstrument(store.ReadAt(now).Gauges, stacks.MetricStackCount) {
		t.Fatalf("healthy scan published no stack gauges")
	}

	srv.mu.Lock()
	srv.stacksStatus = http.StatusNotFound
	srv.stacksBodyErr = "not found"
	srv.mu.Unlock()
	failedAt := now.Add(scan)
	clk.Advance(scan)
	if _, err := coll.CollectAt(context.Background(), org, client, failedAt, scan); err == nil {
		t.Fatal("expected error for 404 stacks list")
	}

	// Three scan intervals after the last success plus a margin; the job is
	// suspended for an hour but the old gauges must be gone.
	at := now.Add(3*scan + time.Minute)
	rv := store.ReadAt(at)
	if hasInstrument(rv.Gauges, stacks.MetricStackCount) {
		t.Errorf("stale stack gauges still exported %v after the last success", at.Sub(now))
	}
	if len(rv.Partitions) != 1 {
		t.Fatalf("partitions = %+v, want one", rv.Partitions)
	}
	if got := rv.Partitions[0].Interval; got != scan {
		t.Errorf("partition interval = %v, want the scan interval %v", got, scan)
	}
}

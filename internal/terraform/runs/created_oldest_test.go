package runs_test

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/runs"
)

const ageOrgID = "org-example-01"

type ageHarness struct {
	t     *testing.T
	clk   *scheduler.FakeClock
	dyn   *dynamicRunServer
	snap  *snapshot.Store
	coll  *runs.Collector
	org   config.OrganizationConfig
	runFn func() error
}

func newAgeHarness(t *testing.T, wsToProj map[string]string) *ageHarness {
	t.Helper()
	clk := scheduler.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	dyn := newDynamicRunServer()
	ts := httptest.NewServer(dyn)
	t.Cleanup(ts.Close)

	snapStore, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("snapshot.NewStore: %v", err)
	}
	cpStore := openTestCheckpointStore(t, t.TempDir(), clk, nil)
	t.Cleanup(func() { _ = cpStore.Close() })

	invProv := newStaticInventoryProvider(buildTestInventory(t, "example-org", ageOrgID, mustURLHost(t, ts.URL), wsToProj, 10))
	coll, err := runs.NewCollector(runs.Config{
		Writer:      snapStore,
		Checkpoints: cpStore,
		Inventory:   invProv,
		Clock:       clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}
	org := config.OrganizationConfig{Name: "example-org", ID: ageOrgID, APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk)
	h := &ageHarness{t: t, clk: clk, dyn: dyn, snap: snapStore, coll: coll, org: org}
	h.runFn = func() error {
		_, err := coll.Collect(context.Background(), org, client)
		return err
	}
	return h
}

func (h *ageHarness) collect() *snapshot.ReadView {
	h.t.Helper()
	if err := h.runFn(); err != nil {
		h.t.Fatalf("Collect: %v", err)
	}
	return h.snap.ReadAt(h.clk.Now())
}

func ageGauges(rv *snapshot.ReadView) []telemetry.Observation {
	var out []telemetry.Observation
	for _, g := range rv.Gauges {
		if g.Instrument == telemetry.MetricRunOldestAge {
			out = append(out, g)
		}
	}
	return out
}

func wantAge(t *testing.T, rv *snapshot.ReadView, scope telemetry.Scope, proj, phase string, want float64) {
	t.Helper()
	g, ok := findGauge(rv.Gauges, telemetry.MetricRunOldestAge, scope, ageOrgID, proj, "", map[string]string{telemetry.AttrPhase: phase})
	if !ok {
		t.Fatalf("no oldest_age gauge for scope=%s project=%q phase=%q; have %+v", scope, proj, phase, ageGauges(rv))
	}
	assertFloatNear(t, "oldest_age "+string(scope)+"/"+proj+"/"+phase, g.Value, want)
}

func TestOldestActiveRunAgeByPhaseAndScope(t *testing.T) {
	h := newAgeHarness(t, map[string]string{"ws-a": "prj-a", "ws-b": "prj-b"})

	// Now is 12:00:00Z.
	h.dyn.setOrgRuns([]syntheticRunSpec{
		// Two runs awaiting confirmation in prj-a: status timestamps 10 and 30 minutes old.
		{ID: "run-1", WorkspaceID: "ws-a", Status: "planned", Source: "tfe-api", CreatedAt: "2026-12-12T09:00:00Z",
			StatusTimestamps: map[string]string{"planned-at": "2026-12-12T11:30:00Z"}},
		{ID: "run-2", WorkspaceID: "ws-a", Status: "planned", Source: "tfe-api", CreatedAt: "2026-12-12T09:00:00Z",
			StatusTimestamps: map[string]string{"planned-at": "2026-12-12T11:50:00Z"}},
		// Same phase in prj-b, newer.
		{ID: "run-3", WorkspaceID: "ws-b", Status: "planned", Source: "tfe-api", CreatedAt: "2026-12-12T11:55:00Z",
			StatusTimestamps: map[string]string{"planned-at": "2026-12-12T11:56:00Z"}},
		// Pending without any status timestamp: falls back to created-at (2h old).
		{ID: "run-4", WorkspaceID: "ws-b", Status: "pending", Source: "tfe-ui", CreatedAt: "2026-12-12T10:00:00Z"},
	})
	rv := h.collect()

	wantAge(t, rv, telemetry.ScopeOrganization, "", "awaiting_confirmation", 1800)
	wantAge(t, rv, telemetry.ScopeProject, "prj-a", "awaiting_confirmation", 1800)
	wantAge(t, rv, telemetry.ScopeProject, "prj-b", "awaiting_confirmation", 240)
	wantAge(t, rv, telemetry.ScopeOrganization, "", "pending", 7200)
	wantAge(t, rv, telemetry.ScopeProject, "prj-b", "pending", 7200)

	// Cardinality: org and project points only for phases that have a run, and never workspace scope.
	if got := len(ageGauges(rv)); got != 5 {
		t.Fatalf("oldest_age points = %d, want 5: %+v", got, ageGauges(rv))
	}
	for _, g := range ageGauges(rv) {
		if g.Scope == telemetry.ScopeWorkspace || g.WorkspaceID != "" {
			t.Fatalf("oldest_age must not be workspace scoped: %+v", g)
		}
	}

	// Time passes with no upstream change: ages grow from the persisted entry time.
	h.clk.Advance(10 * time.Minute)
	rv = h.collect()
	wantAge(t, rv, telemetry.ScopeOrganization, "", "awaiting_confirmation", 2400)
	wantAge(t, rv, telemetry.ScopeOrganization, "", "pending", 7800)
}

func TestOldestActiveRunAgeSurvivesUnrefreshedRunsAndVanishesWhenNoneActive(t *testing.T) {
	h := newAgeHarness(t, map[string]string{"ws-a": "prj-a"})
	h.dyn.setOrgRuns([]syntheticRunSpec{
		{ID: "run-stuck", WorkspaceID: "ws-a", Status: "planned", Source: "tfe-api", CreatedAt: "2026-12-12T11:00:00Z",
			StatusTimestamps: map[string]string{"planned-at": "2026-12-12T11:20:00Z"}},
	})
	rv := h.collect()
	wantAge(t, rv, telemetry.ScopeOrganization, "", "awaiting_confirmation", 2400)

	// The run drops off the list and its detail read fails: the persisted
	// entry time keeps the age growing.
	h.dyn.setOrgRuns(nil)
	h.dyn.setRunDetailStatus("run-stuck", 500)
	h.clk.Advance(5 * time.Minute)
	rv = h.collect()
	wantAge(t, rv, telemetry.ScopeOrganization, "", "awaiting_confirmation", 2700)
	wantAge(t, rv, telemetry.ScopeProject, "prj-a", "awaiting_confirmation", 2700)

	// It finishes: no active run, so no oldest_age point at all.
	h.dyn.setRunDetailStatus("run-stuck", 0)
	h.dyn.putRunDetail(syntheticRunSpec{ID: "run-stuck", WorkspaceID: "ws-a", Status: "applied", Source: "tfe-api", CreatedAt: "2026-12-12T11:00:00Z",
		StatusTimestamps: map[string]string{"planned-at": "2026-12-12T11:20:00Z", "applied-at": "2026-12-12T12:04:00Z"}})
	h.clk.Advance(time.Minute)
	rv = h.collect()
	if got := ageGauges(rv); len(got) != 0 {
		t.Fatalf("expected no oldest_age points with no active runs, got %+v", got)
	}
}

func TestRunCreatedCountedOncePerRunBySourceAndOperation(t *testing.T) {
	h := newAgeHarness(t, map[string]string{"ws-a": "prj-a"})
	h.dyn.setOrgRuns([]syntheticRunSpec{
		{ID: "run-1", WorkspaceID: "ws-a", Status: "planning", Source: "tfe-configuration-version", CreatedAt: "2026-12-12T11:55:00Z"},
		{ID: "run-2", WorkspaceID: "ws-a", Status: "planning", Source: "tfe-configuration-version", CreatedAt: "2026-12-12T11:56:00Z"},
		{ID: "run-3", WorkspaceID: "ws-a", Status: "applied", Source: "tfe-api", PlanOnly: false, CreatedAt: "2026-12-12T11:57:00Z",
			StatusTimestamps: map[string]string{"applied-at": "2026-12-12T11:58:00Z"}},
		{ID: "run-4", WorkspaceID: "ws-a", Status: "planned_and_finished", Source: "tfe-ui", PlanOnly: true, CreatedAt: "2026-12-12T11:57:30Z",
			StatusTimestamps: map[string]string{"planned-and-finished-at": "2026-12-12T11:58:00Z"}},
		// Unrecognised upstream source folds into the bounded enum.
		{ID: "run-5", WorkspaceID: "ws-a", Status: "planning", Source: "tfe-some-future-source", CreatedAt: "2026-12-12T11:58:00Z"},
	})

	check := func(label string, rv *snapshot.ReadView) {
		t.Helper()
		for _, tc := range []struct {
			scope    telemetry.Scope
			proj, ws string
			src, op  string
			want     float64
		}{
			{telemetry.ScopeOrganization, "", "", "tfe-configuration-version", "plan_apply", 2},
			{telemetry.ScopeOrganization, "", "", "tfe-api", "plan_apply", 1},
			{telemetry.ScopeOrganization, "", "", "tfe-ui", "plan_only", 1},
			{telemetry.ScopeOrganization, "", "", "unknown", "plan_apply", 1},
			{telemetry.ScopeProject, "prj-a", "", "tfe-configuration-version", "plan_apply", 2},
			{telemetry.ScopeWorkspace, "prj-a", "ws-a", "tfe-configuration-version", "plan_apply", 2},
		} {
			cp, ok := findCounter(rv.Counters, telemetry.MetricRunCreated, tc.scope, ageOrgID, tc.proj, tc.ws, map[string]string{
				telemetry.AttrSource: tc.src, telemetry.AttrOperation: tc.op,
			})
			if !ok || cp.Observation.Value != tc.want {
				t.Fatalf("%s: created %s/%s/%s source=%s op=%s = ok:%v val:%v, want %v", label, tc.scope, tc.proj, tc.ws, tc.src, tc.op, ok, cp.Observation.Value, tc.want)
			}
		}
		// Cardinality: only bounded source values ever appear.
		for _, cp := range rv.Counters {
			if cp.Observation.Instrument != telemetry.MetricRunCreated {
				continue
			}
			for _, a := range cp.Observation.Attributes {
				if a.Key == telemetry.AttrSource && a.Value == "tfe-some-future-source" {
					t.Fatalf("%s: unbounded source value leaked: %+v", label, cp.Observation)
				}
			}
		}
	}

	check("tick 1", h.collect())

	// Re-polling the same runs never recounts them.
	h.clk.Advance(time.Minute)
	check("tick 2", h.collect())

	// Active runs finishing is a completion, not a second creation, and
	// a later run adds exactly one.
	h.dyn.setOrgRuns([]syntheticRunSpec{
		{ID: "run-1", WorkspaceID: "ws-a", Status: "applied", Source: "tfe-configuration-version", CreatedAt: "2026-12-12T11:55:00Z",
			StatusTimestamps: map[string]string{"applied-at": "2026-12-12T12:01:00Z"}},
		{ID: "run-2", WorkspaceID: "ws-a", Status: "planning", Source: "tfe-configuration-version", CreatedAt: "2026-12-12T11:56:00Z"},
		{ID: "run-3", WorkspaceID: "ws-a", Status: "applied", Source: "tfe-api", CreatedAt: "2026-12-12T11:57:00Z",
			StatusTimestamps: map[string]string{"applied-at": "2026-12-12T11:58:00Z"}},
		{ID: "run-4", WorkspaceID: "ws-a", Status: "planned_and_finished", Source: "tfe-ui", PlanOnly: true, CreatedAt: "2026-12-12T11:57:30Z",
			StatusTimestamps: map[string]string{"planned-and-finished-at": "2026-12-12T11:58:00Z"}},
		{ID: "run-5", WorkspaceID: "ws-a", Status: "planning", Source: "tfe-some-future-source", CreatedAt: "2026-12-12T11:58:00Z"},
	})
	h.clk.Advance(time.Minute)
	rv := h.collect()
	check("tick 3", rv)
}

func TestRunCreatedNotRecountedAfterRestartOrDedupExpiry(t *testing.T) {
	h := newAgeHarness(t, map[string]string{"ws-a": "prj-a"})
	h.dyn.setOrgRuns([]syntheticRunSpec{
		{ID: "run-long", WorkspaceID: "ws-a", Status: "planned", Source: "tfe-api", CreatedAt: "2026-12-12T11:55:00Z",
			StatusTimestamps: map[string]string{"planned-at": "2026-12-12T11:56:00Z"}},
	})
	created := func(rv *snapshot.ReadView) float64 {
		cp, ok := findCounter(rv.Counters, telemetry.MetricRunCreated, telemetry.ScopeOrganization, ageOrgID, "", "", map[string]string{
			telemetry.AttrSource: "tfe-api", telemetry.AttrOperation: "plan_apply",
		})
		if !ok {
			t.Fatalf("created counter missing")
		}
		return cp.Observation.Value
	}
	if got := created(h.collect()); got != 1 {
		t.Fatalf("created = %v, want 1", got)
	}

	// The run waits for confirmation for longer than the 24h dedup retention,
	// then completes. It is still one creation.
	for _, step := range []time.Duration{10 * time.Hour, 10 * time.Hour, 10 * time.Hour} {
		h.clk.Advance(step)
		if got := created(h.collect()); got != 1 {
			t.Fatalf("created after +%v = %v, want 1", step, got)
		}
	}
	h.dyn.setOrgRuns([]syntheticRunSpec{
		{ID: "run-long", WorkspaceID: "ws-a", Status: "applied", Source: "tfe-api", CreatedAt: "2026-12-12T11:55:00Z",
			StatusTimestamps: map[string]string{"planned-at": "2026-12-12T11:56:00Z", "applied-at": "2026-12-13T18:00:00Z"}},
	})
	h.clk.Advance(time.Minute)
	if got := created(h.collect()); got != 1 {
		t.Fatalf("created after completion = %v, want 1", got)
	}
}

package assessments_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/otlp"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/assessments"
	"github.com/rknightion/hcp2otel/internal/terraform/fixture"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
	"github.com/rknightion/hcp2otel/internal/terraform/schedule"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

func newTestClient(t *testing.T, origin, orgName string, clk *scheduler.FakeClock, maxAttempts int) *transport.Client {
	t.Helper()
	if maxAttempts <= 0 {
		maxAttempts = 1
	}
	c, err := transport.NewClient(transport.ClientConfig{
		Origin:       origin,
		Organization: orgName,
		Principal:    "test-reader",
		AuthScope:    transport.AuthScopeAPI,
		Token:        config.NewSecret("synthetic-assessments-token"),
		Clock:        clk,
		Sleep:        clk.Sleep,
		Retry: transport.RetryPolicy{
			MaxAttempts:       maxAttempts,
			DisableRetryOn429: true,
		},
	})
	if err != nil {
		t.Fatalf("NewClient(%s): %v", orgName, err)
	}
	return c
}

type staticInventoryProvider struct {
	mu    sync.RWMutex
	snaps map[string]inventory.OrgInventory
}

func (p *staticInventoryProvider) set(orgName string, inv inventory.OrgInventory) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.snaps == nil {
		p.snaps = make(map[string]inventory.OrgInventory)
	}
	p.snaps[orgName] = inv.Clone()
}

func (p *staticInventoryProvider) Snapshot(orgName string) (inventory.OrgInventory, bool) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	inv, ok := p.snaps[orgName]
	if !ok {
		return inventory.OrgInventory{}, false
	}
	return inv.Clone(), true
}

type recordingDriftSink struct {
	mu     sync.Mutex
	events []assessments.DriftEvent
}

func (s *recordingDriftSink) EmitDriftEvents(_ context.Context, events []assessments.DriftEvent) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, events...)
	return nil
}

func (s *recordingDriftSink) Events() []assessments.DriftEvent {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]assessments.DriftEvent, len(s.events))
	copy(out, s.events)
	return out
}

func findAssessmentGauges(view *snapshot.ReadView, orgID string, scope telemetry.Scope) []telemetry.Observation {
	var out []telemetry.Observation
	for _, obs := range view.Gauges {
		if obs.Instrument == telemetry.MetricAssessmentCount &&
			obs.OrganizationID == orgID &&
			obs.Scope == scope {
			out = append(out, obs)
		}
	}
	return out
}

func assessmentCountFor(view *snapshot.ReadView, orgID string, scope telemetry.Scope, projID, wsID, result string) (float64, bool) {
	for _, obs := range view.Gauges {
		if obs.Instrument != telemetry.MetricAssessmentCount ||
			obs.OrganizationID != orgID ||
			obs.Scope != scope ||
			obs.ProjectID != projID ||
			obs.WorkspaceID != wsID {
			continue
		}
		for _, a := range obs.Attributes {
			if a.Key == telemetry.AttrResult && a.Value == result {
				return obs.Value, true
			}
		}
	}
	return 0, false
}

func assertNoCleanAssessments(t *testing.T, view *snapshot.ReadView, orgID string) {
	t.Helper()
	for _, obs := range view.Gauges {
		if obs.Instrument != telemetry.MetricAssessmentCount || obs.OrganizationID != orgID {
			continue
		}
		for _, a := range obs.Attributes {
			if a.Key == telemetry.AttrResult && a.Value == "clean" && obs.Value > 0 {
				t.Fatalf("unexpected clean assessment observation for org %q: %+v", orgID, obs)
			}
		}
	}
}

func assertCollectionStatus(t *testing.T, view *snapshot.ReadView, orgID, collector string, want snapshot.Coverage) {
	t.Helper()
	for _, obs := range view.Gauges {
		if obs.Instrument != telemetry.MetricCollectionStatus ||
			obs.OrganizationID != orgID ||
			obs.Scope != telemetry.ScopeOrganization {
			continue
		}
		var gotCollector, gotCoverage string
		for _, a := range obs.Attributes {
			switch a.Key {
			case telemetry.AttrCollector:
				gotCollector = a.Value
			case telemetry.AttrCoverage:
				gotCoverage = a.Value
			}
		}
		if gotCollector == collector && gotCoverage == want.String() {
			if obs.Value != 1 {
				t.Fatalf("collection status %s/%s/%s = %v, want 1", orgID, collector, want, obs.Value)
			}
			return
		}
	}
	t.Fatalf("missing collection status gauge for org=%q collector=%q coverage=%q", orgID, collector, want)
}

func TestFixtureAssessmentClassificationAndRollups(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)

	_, ts, err := fixture.StartTestServer(fixture.Options{
		Clock:       clk,
		ValidTokens: []string{"synthetic-assessments-token"},
	})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	defer ts.Close()

	store, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	invColl, err := inventory.NewCollector(inventory.Config{
		Writer: store,
		Clock:  clk.Now,
	})
	if err != nil {
		t.Fatalf("inventory.NewCollector: %v", err)
	}
	driftSink := &recordingDriftSink{}
	asmtColl, err := assessments.NewCollector(assessments.Config{
		Writer:    store,
		Inventory: invColl,
		DriftSink: driftSink,
		Clock:     clk.Now,
	})
	if err != nil {
		t.Fatalf("assessments.NewCollector: %v", err)
	}

	ctx := context.Background()
	orgExample := config.OrganizationConfig{Name: "example-org", APIURL: ts.URL}
	clientExample := newTestClient(t, ts.URL, orgExample.EffectiveName(), clk, 1)

	if _, err := invColl.Collect(ctx, orgExample, clientExample); err != nil {
		t.Fatalf("inventory.Collect(example-org): %v", err)
	}
	snap, err := asmtColl.Collect(ctx, orgExample, clientExample)
	if err != nil {
		t.Fatalf("assessments.Collect(example-org): %v", err)
	}

	if snap.OrganizationID != "org-example-01" {
		t.Fatalf("OrganizationID = %q, want org-example-01", snap.OrganizationID)
	}
	if snap.Coverage != snapshot.CoverageHealthy {
		t.Fatalf("Coverage = %q, want healthy", snap.Coverage)
	}
	if snap.FetchedThisTick != 4 || snap.PendingBackfill != 0 {
		t.Fatalf("FetchedThisTick=%d PendingBackfill=%d, want 4 and 0", snap.FetchedThisTick, snap.PendingBackfill)
	}

	// Verify exact per-workspace classifications in example-org:
	// ws-ex-01: drifted=true, succeeded=true -> drifted
	// ws-ex-02: drifted=false, succeeded=true, all-checks-succeeded=true -> clean
	// ws-ex-03: assessments-enabled=false -> disabled (telemetry: disabled, NEVER clean despite Explorer drifted:0)
	// ws-ex-04: succeeded=false, all-checks-succeeded=false -> assessment_failed
	// ws-ex-05: assessments-enabled=true, 404 current-assessment-result -> never_assessed (NEVER clean despite Explorer drifted:0)
	wantResults := map[string]assessments.Result{
		"ws-ex-01": assessments.ResultDrifted,
		"ws-ex-02": assessments.ResultClean,
		"ws-ex-03": assessments.ResultDisabled,
		"ws-ex-04": "assessment_failed",
		"ws-ex-05": assessments.ResultNeverAssessed,
	}
	for id, want := range wantResults {
		got, ok := snap.Workspaces[id]
		if !ok {
			t.Fatalf("missing workspace %q in snapshot", id)
		}
		if got.Result != want {
			t.Fatalf("workspace %q Result = %q, want %q", id, got.Result, want)
		}
		if got.TelemetryResult != want.TelemetryValue() {
			t.Fatalf("workspace %q TelemetryResult = %q, want %q", id, got.TelemetryResult, want.TelemetryValue())
		}
	}

	view := store.Read()
	assertCollectionStatus(t, view, "org-example-01", "assessments", snapshot.CoverageHealthy)

	// Verify organization-scoped rollups sum all 5 workspaces accurately.
	for _, tc := range []struct {
		result string
		want   float64
	}{
		{"clean", 1},
		{"drifted", 1},
		{"assessment_failed", 1},
		{"never_assessed", 1},
		{"disabled", 1},
	} {
		got, ok := assessmentCountFor(view, "org-example-01", telemetry.ScopeOrganization, "", "", tc.result)
		if !ok || got != tc.want {
			t.Fatalf("org rollup result=%q = (%v, %v), want (%v, true)", tc.result, got, ok, tc.want)
		}
	}

	// Verify project-scoped rollups:
	// prj-platform-01: ws-ex-01 (drifted), ws-ex-04 (assessment_failed), ws-ex-05 (never_assessed)
	// prj-app-02: ws-ex-02 (clean), ws-ex-03 (disabled)
	if v, ok := assessmentCountFor(view, "org-example-01", telemetry.ScopeProject, "prj-platform-01", "", "drifted"); !ok || v != 1 {
		t.Fatalf("prj-platform-01 drifted = (%v, %v), want 1", v, ok)
	}
	if v, ok := assessmentCountFor(view, "org-example-01", telemetry.ScopeProject, "prj-platform-01", "", "assessment_failed"); !ok || v != 1 {
		t.Fatalf("prj-platform-01 assessment_failed = (%v, %v), want 1", v, ok)
	}
	if v, ok := assessmentCountFor(view, "org-example-01", telemetry.ScopeProject, "prj-platform-01", "", "never_assessed"); !ok || v != 1 {
		t.Fatalf("prj-platform-01 never_assessed = (%v, %v), want 1", v, ok)
	}
	if v, ok := assessmentCountFor(view, "org-example-01", telemetry.ScopeProject, "prj-app-02", "", "clean"); !ok || v != 1 {
		t.Fatalf("prj-app-02 clean = (%v, %v), want 1", v, ok)
	}
	if v, ok := assessmentCountFor(view, "org-example-01", telemetry.ScopeProject, "prj-app-02", "", "disabled"); !ok || v != 1 {
		t.Fatalf("prj-app-02 disabled = (%v, %v), want 1", v, ok)
	}

	if _, ok := assessmentCountFor(view, "org-example-01", telemetry.ScopeOrganization, "", "", "unknown"); ok {
		t.Fatal("a disabled workspace must not be counted as unknown")
	}

	// Verify ws-ex-03 (disabled) and ws-ex-05 (never_assessed) NEVER appear as clean at workspace scope.
	if _, ok := assessmentCountFor(view, "org-example-01", telemetry.ScopeWorkspace, "prj-app-02", "ws-ex-03", "clean"); ok {
		t.Fatal("disabled workspace ws-ex-03 must never appear as clean")
	}
	if _, ok := assessmentCountFor(view, "org-example-01", telemetry.ScopeWorkspace, "prj-platform-01", "ws-ex-05", "clean"); ok {
		t.Fatal("never_assessed workspace ws-ex-05 must never appear as clean")
	}

	// Verify drift transition event emitted for ws-ex-01 and passes OTLP log sanitization.
	events := driftSink.Events()
	if len(events) != 1 || events[0].WorkspaceID != "ws-ex-01" || !events[0].Drifted {
		t.Fatalf("unexpected drift events: %+v", events)
	}
	sanitized, err := otlp.SanitizeLogEvent(events[0].LogEvent(), clk.Now())
	if err != nil {
		t.Fatalf("SanitizeLogEvent(drift event): %v", err)
	}
	if sanitized.Action != "drift_detected" || sanitized.WorkspaceID != "ws-ex-01" {
		t.Fatalf("unexpected sanitized drift log event: %+v", sanitized)
	}

	// Verify sandbox-org (all workspaces assessments-enabled=false) publishes healthy coverage (nothing is missing) and NO clean assessments.
	orgSandbox := config.OrganizationConfig{Name: "sandbox-org", APIURL: ts.URL}
	clientSandbox := newTestClient(t, ts.URL, orgSandbox.EffectiveName(), clk, 1)
	if _, err := invColl.Collect(ctx, orgSandbox, clientSandbox); err != nil {
		t.Fatalf("inventory.Collect(sandbox-org): %v", err)
	}
	sbxSnap, err := asmtColl.Collect(ctx, orgSandbox, clientSandbox)
	if err != nil {
		t.Fatalf("assessments.Collect(sandbox-org): %v", err)
	}
	if sbxSnap.Coverage != snapshot.CoverageHealthy {
		t.Fatalf("sandbox coverage = %q, want healthy", sbxSnap.Coverage)
	}
	if sbxSnap.Workspaces["ws-sbx-01"].Result != assessments.ResultDisabled {
		t.Fatalf("sandbox-org ws-sbx-01 Result = %q, want disabled", sbxSnap.Workspaces["ws-sbx-01"].Result)
	}
	sbxView := store.Read()
	assertNoCleanAssessments(t, sbxView, "org-sandbox-02")
	assertCollectionStatus(t, sbxView, "org-sandbox-02", "assessments", snapshot.CoverageHealthy)
}

func TestStaleOverdueAndMissingPermissionNeverClean(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)

	srv, ts, err := fixture.StartTestServer(fixture.Options{
		Clock:       clk,
		ValidTokens: []string{"synthetic-assessments-token"},
	})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	defer ts.Close()

	cat, err := telemetry.DefaultCatalogue().WithExtra(assessments.ExtraInstruments()...)
	if err != nil {
		t.Fatalf("WithExtra: %v", err)
	}
	store, err := snapshot.NewStore(snapshot.WithClock(clk.Now), snapshot.WithCatalogue(cat))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	invColl, err := inventory.NewCollector(inventory.Config{
		Writer:    store,
		Catalogue: cat,
		Clock:     clk.Now,
	})
	if err != nil {
		t.Fatalf("inventory.NewCollector: %v", err)
	}
	asmtColl, err := assessments.NewCollector(assessments.Config{
		Writer:           store,
		Inventory:        invColl,
		Catalogue:        cat,
		OverdueThreshold: 24 * time.Hour,
		Clock:            clk.Now,
	})
	if err != nil {
		t.Fatalf("assessments.NewCollector: %v", err)
	}

	ctx := context.Background()
	org := config.OrganizationConfig{Name: "example-org", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk, 1)

	if _, err := invColl.Collect(ctx, org, client); err != nil {
		t.Fatalf("inventory.Collect: %v", err)
	}
	if _, err := asmtColl.Collect(ctx, org, client); err != nil {
		t.Fatalf("assessments.Collect(t0): %v", err)
	}

	// Advance FakeClock past 24h after ws-ex-02's created-at (2026-12-12T11:15:00Z).
	clk.Set(time.Date(2026, 12, 13, 11, 16, 0, 0, time.UTC))
	if _, err := invColl.Collect(ctx, org, client); err != nil {
		t.Fatalf("inventory.Collect(stale): %v", err)
	}
	staleSnap, err := asmtColl.Collect(ctx, org, client)
	if err != nil {
		t.Fatalf("assessments.Collect(stale): %v", err)
	}

	if got := staleSnap.Workspaces["ws-ex-02"].Result; got != assessments.ResultStale {
		t.Fatalf("ws-ex-02 after overdue = %q, want stale", got)
	}
	if !staleSnap.Workspaces["ws-ex-02"].Overdue {
		t.Fatal("expected ws-ex-02 Overdue=true")
	}

	view := store.Read()
	assertNoCleanAssessments(t, view, "org-example-01")
	if v, ok := assessmentCountFor(view, "org-example-01", telemetry.ScopeWorkspace, "prj-app-02", "ws-ex-02", "stale"); !ok || v != 1 {
		t.Fatalf("ws-ex-02 stale gauge = (%v, %v), want 1", v, ok)
	}

	// Verify extra instrument hcp.terraform.assessment.last_success.age is emitted and non-zero.
	foundAge := false
	for _, obs := range view.Gauges {
		if obs.Instrument == assessments.MetricAssessmentLastSuccessAge &&
			obs.Scope == telemetry.ScopeWorkspace &&
			obs.WorkspaceID == "ws-ex-02" {
			foundAge = true
			if obs.Value <= 24*3600 {
				t.Fatalf("ws-ex-02 last_success.age = %v, want > 86400s", obs.Value)
			}
		}
	}
	if !foundAge {
		t.Fatal("expected MetricAssessmentLastSuccessAge gauge for ws-ex-02")
	}

	// Now inject 403 Forbidden on ws-ex-02's current-assessment-result (partial denial).
	srv.AddFault(fixture.FaultRule{
		Route: "/api/v2/workspaces/ws-ex-02/current-assessment-result",
		Kind:  fixture.FaultForbidden,
	})
	partialSnap, err := asmtColl.Collect(ctx, org, client)
	if err != nil {
		t.Fatalf("assessments.Collect(partial 403): %v", err)
	}
	if partialSnap.Coverage != snapshot.CoveragePartial {
		t.Fatalf("Coverage = %q, want partial", partialSnap.Coverage)
	}
	if partialSnap.Workspaces["ws-ex-02"].Result != assessments.ResultDenied {
		t.Fatalf("ws-ex-02 with 403 = %q, want denied", partialSnap.Workspaces["ws-ex-02"].Result)
	}
	view = store.Read()
	assertNoCleanAssessments(t, view, "org-example-01")
	assertCollectionStatus(t, view, "org-example-01", "assessments", snapshot.CoveragePartial)

	// Now inject 403 Forbidden across ALL current-assessment-result endpoints -> CoverageDenied + error.
	srv.ClearFaults()
	srv.AddFault(fixture.FaultRule{
		Route: "/api/v2/workspaces/{workspace_id}/current-assessment-result",
		Kind:  fixture.FaultForbidden,
	})
	_, err = asmtColl.Collect(ctx, org, client)
	if err == nil {
		t.Fatal("expected error when all assessment endpoints return 403")
	}
	if cls := schedule.ClassifyError(err); cls.Kind != scheduler.ErrorDenied {
		t.Fatalf("ClassifyError = %q, want ErrorDenied", cls.Kind)
	}
	view = store.Read()
	assertCollectionStatus(t, view, "org-example-01", "assessments", snapshot.CoverageDenied)
}

func TestBoundedPerTickBackfillResumesCleanlyAndAdmissionRollups(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)

	// Synthetic HTTP server with 5 eligible workspaces:
	// ws-1: clean, ws-2: drifted, ws-3: failed_checks (succeeded=true, all-checks-succeeded=false),
	// ws-4: stale (>24h), ws-5: never_assessed (404).
	// Explorer intentionally claims drifted=0, all-checks-succeeded=true for ws-1, ws-4, ws-5
	// to prove unbackfilled workspaces NEVER trust Explorer to emit "clean".
	var (
		mu      sync.Mutex
		fetches []string
	)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.api+json")
		mu.Lock()
		fetches = append(fetches, r.URL.Path)
		mu.Unlock()

		writeRes := func(id, wsID string, succeeded, drifted, allChecks bool, failed, errored int, createdAt time.Time) {
			var drift, undrift any
			switch wsID {
			case "ws-01":
				drift, undrift = 0, 2
			case "ws-02":
				drift, undrift = 3, 7
			case "ws-03":
				drift = 0
			}
			payload := map[string]any{
				"data": map[string]any{
					"id":   id,
					"type": "assessment-results",
					"attributes": map[string]any{
						"succeeded":            succeeded,
						"drifted":              drifted,
						"all-checks-succeeded": allChecks,
						"checks-failed":        failed,
						"checks-errored":       errored,
						"checks-passed":        3,
						"resources-drifted":    drift,
						"resources-undrifted":  undrift,
						"created-at":           createdAt.UTC().Format(time.RFC3339),
					},
					"relationships": map[string]any{
						"workspace": map[string]any{
							"data": map[string]any{"id": wsID, "type": "workspaces"},
						},
					},
				},
			}
			_ = json.NewEncoder(w).Encode(payload)
		}

		switch r.URL.Path {
		case "/api/v2/workspaces/ws-01/current-assessment-result":
			writeRes("asmt-01", "ws-01", true, false, true, 0, 0, start.Add(-1*time.Hour))
		case "/api/v2/workspaces/ws-02/current-assessment-result":
			writeRes("asmt-02", "ws-02", true, true, true, 0, 0, start.Add(-30*time.Minute))
		case "/api/v2/workspaces/ws-03/current-assessment-result":
			writeRes("asmt-03", "ws-03", true, false, false, 2, 0, start.Add(-20*time.Minute))
		case "/api/v2/workspaces/ws-04/current-assessment-result":
			writeRes("asmt-04", "ws-04", true, false, true, 0, 0, start.Add(-48*time.Hour))
		case "/api/v2/workspaces/ws-05/current-assessment-result":
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"errors":[{"status":"404","title":"Not Found","detail":"No assessment result"}]}`))
		case "/api/v2/assessment-results/asmt-hint-01":
			writeRes("asmt-hint-01", "ws-01", true, true, true, 0, 0, start.Add(-5*time.Minute))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer ts.Close()

	store, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	invProv := &staticInventoryProvider{}

	// Configure WorkspaceLimit=2 to verify complete org/project rollups even when workspace series are capped.
	admitter, err := telemetry.NewEntityAdmitter(2)
	if err != nil {
		t.Fatalf("NewEntityAdmitter: %v", err)
	}
	wsIDs := []string{"ws-01", "ws-02", "ws-03", "ws-04", "ws-05"}
	admission, err := admitter.Admit("org-backfill-01", wsIDs)
	if err != nil {
		t.Fatalf("Admit: %v", err)
	}

	boolPtr := func(v bool) *bool { return &v }
	invProv.set("backfill-org", inventory.OrgInventory{
		OrganizationName: "backfill-org",
		OrganizationID:   "org-backfill-01",
		Host:             "127.0.0.1",
		CollectedAt:      start,
		Admission:        admission,
		Workspaces: map[string]inventory.WorkspaceRecord{
			"ws-01": {ID: "ws-01", ProjectID: "prj-1", AssessmentsEnabled: true, Drifted: boolPtr(false), AllChecksSucceeded: boolPtr(true)},
			"ws-02": {ID: "ws-02", ProjectID: "prj-1", AssessmentsEnabled: true, Drifted: boolPtr(true), AllChecksSucceeded: boolPtr(true)},
			"ws-03": {ID: "ws-03", ProjectID: "prj-2", AssessmentsEnabled: true, Drifted: boolPtr(false), AllChecksSucceeded: boolPtr(false)},
			"ws-04": {ID: "ws-04", ProjectID: "prj-2", AssessmentsEnabled: true, Drifted: boolPtr(false), AllChecksSucceeded: boolPtr(true)},
			"ws-05": {ID: "ws-05", ProjectID: "prj-2", AssessmentsEnabled: true, Drifted: boolPtr(false), AllChecksSucceeded: boolPtr(true)},
		},
	})

	coll, err := assessments.NewCollector(assessments.Config{
		Writer:         store,
		Inventory:      invProv,
		BackfillBudget: 2,
		Clock:          clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	ctx := context.Background()
	org := config.OrganizationConfig{Name: "backfill-org", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk, 1)

	// Tick 1 (budget=2): fetches ws-01, ws-02. ws-03 (Explorer failed), ws-04 & ws-05 (unknown, NOT clean!).
	snap1, err := coll.Collect(ctx, org, client)
	if err != nil {
		t.Fatalf("Tick 1 Collect: %v", err)
	}
	if snap1.FetchedThisTick != 2 || snap1.PendingBackfill != 3 {
		t.Fatalf("Tick 1 fetched=%d pending=%d, want 2 and 3", snap1.FetchedThisTick, snap1.PendingBackfill)
	}
	if snap1.Coverage != snapshot.CoveragePartial {
		t.Fatalf("Tick 1 coverage = %q, want partial", snap1.Coverage)
	}
	if snap1.Workspaces["ws-04"].Result != assessments.ResultUnknown || snap1.Workspaces["ws-05"].Result != assessments.ResultUnknown {
		t.Fatalf("unbackfilled workspaces must be unknown, got ws-04=%q ws-05=%q", snap1.Workspaces["ws-04"].Result, snap1.Workspaces["ws-05"].Result)
	}

	// Tick 2 (budget=2): resumes at ws-03, ws-04.
	clk.Advance(15 * time.Minute)
	snap2, err := coll.Collect(ctx, org, client)
	if err != nil {
		t.Fatalf("Tick 2 Collect: %v", err)
	}
	if snap2.FetchedThisTick != 2 || snap2.PendingBackfill != 1 {
		t.Fatalf("Tick 2 fetched=%d pending=%d, want 2 and 1", snap2.FetchedThisTick, snap2.PendingBackfill)
	}
	if snap2.Workspaces["ws-03"].Result != assessments.ResultFailedChecks || snap2.Workspaces["ws-04"].Result != assessments.ResultStale {
		t.Fatalf("Tick 2 got ws-03=%q ws-04=%q", snap2.Workspaces["ws-03"].Result, snap2.Workspaces["ws-04"].Result)
	}

	// Tick 3 (budget=2): fetches ws-05 (completing backfill) and rotates oldest ws-01.
	clk.Advance(15 * time.Minute)
	snap3, err := coll.Collect(ctx, org, client)
	if err != nil {
		t.Fatalf("Tick 3 Collect: %v", err)
	}
	if snap3.FetchedThisTick != 2 || snap3.PendingBackfill != 0 {
		t.Fatalf("Tick 3 fetched=%d pending=%d, want 2 and 0", snap3.FetchedThisTick, snap3.PendingBackfill)
	}
	if snap3.Coverage != snapshot.CoverageHealthy {
		t.Fatalf("Tick 3 coverage = %q, want healthy", snap3.Coverage)
	}
	if snap3.Workspaces["ws-05"].Result != assessments.ResultNeverAssessed {
		t.Fatalf("ws-05 = %q, want never_assessed", snap3.Workspaces["ws-05"].Result)
	}

	mu.Lock()
	totalCalls := len(fetches)
	mu.Unlock()
	if totalCalls != 6 {
		t.Fatalf("total upstream requests across 3 ticks = %d, want 6 (<= 2 per tick)", totalCalls)
	}

	// Verify cardinality-admitted workspace series vs complete org/project rollups.
	view := store.Read()
	wsGauges := findAssessmentGauges(view, "org-backfill-01", telemetry.ScopeWorkspace)
	if len(wsGauges) != 2 {
		t.Fatalf("admitted workspace gauge count = %d, want 2 (WorkspaceLimit=2)", len(wsGauges))
	}
	for _, want := range []string{"clean", "drifted", "failed_checks", "stale", "never_assessed"} {
		if v, ok := assessmentCountFor(view, "org-backfill-01", telemetry.ScopeOrganization, "", "", want); !ok || v != 1 {
			t.Fatalf("org rollup %q = (%v, %v), want 1", want, v, ok)
		}
	}

	// One of the two projects has no known undrifted count. It must not
	// appear as a zero, unlike an explicit zero for drifted resources.
	wantResources := map[string]float64{
		"organization///drifted":   3,
		"organization///undrifted": 9,
		"project/prj-1//drifted":   3,
		"project/prj-1//undrifted": 9,
		"project/prj-2//drifted":   0,
	}
	for _, tc := range []struct {
		id, project, state string
		count              float64
	}{
		{"ws-01", "prj-1", "drifted", 0}, {"ws-01", "prj-1", "undrifted", 2},
		{"ws-02", "prj-1", "drifted", 3}, {"ws-02", "prj-1", "undrifted", 7},
		{"ws-03", "prj-2", "drifted", 0},
	} {
		if admission.IsAdmitted(tc.id) {
			wantResources["workspace/"+tc.project+"/"+tc.id+"/"+tc.state] = tc.count
		}
	}
	for _, obs := range view.Gauges {
		if obs.Instrument != "hcp.terraform.assessment.resource.count" {
			continue
		}
		if len(obs.Attributes) != 1 || obs.Attributes[0].Key != "drift_state" {
			t.Fatalf("unexpected resource dimensions: %+v", obs)
		}
		key := obs.Scope.String() + "/" + obs.ProjectID + "/" + obs.WorkspaceID + "/" + obs.Attributes[0].Value
		if want, ok := wantResources[key]; !ok || obs.Value != want {
			t.Fatalf("unexpected resource observation %s = %g, want %g (expected %t)", key, obs.Value, want, ok)
		}
		delete(wantResources, key)
	}
	if len(wantResources) != 0 {
		t.Fatalf("missing assessment resource counts: %v", wantResources)
	}

	// Verify HintAssessment uses /api/v2/assessment-results/{id} within budget.
	coll.HintAssessment("backfill-org", "ws-01", "asmt-hint-01")
	clk.Advance(15 * time.Minute)
	snap4, err := coll.Collect(ctx, org, client)
	if err != nil {
		t.Fatalf("Tick 4 Collect(hint): %v", err)
	}
	if snap4.Workspaces["ws-01"].Result != assessments.ResultDrifted || snap4.Workspaces["ws-01"].AssessmentID != "asmt-hint-01" {
		t.Fatalf("ws-01 after hint = %+v, want drifted/asmt-hint-01", snap4.Workspaces["ws-01"])
	}
}

func TestDriftTransitionEventsAndLastSuccessPreservedOnFailure(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)

	var phase atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.api+json")
		p := phase.Load()
		var asmtID string
		var succeeded, drifted, allChecks bool
		var createdAt time.Time
		switch p {
		case 0:
			asmtID = "asmt-p0"
			succeeded, drifted, allChecks = true, false, true
			createdAt = start.Add(-10 * time.Minute)
		case 1:
			asmtID = "asmt-p1"
			succeeded, drifted, allChecks = true, true, true
			createdAt = start.Add(5 * time.Minute)
		case 2:
			// Assessment failed after previously succeeding; LastSuccessAt must remain at p1's createdAt.
			asmtID = "asmt-p2"
			succeeded, drifted, allChecks = false, false, false
			createdAt = start.Add(20 * time.Minute)
		default:
			asmtID = "asmt-p3"
			succeeded, drifted, allChecks = true, false, true
			createdAt = start.Add(35 * time.Minute)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{
				"id":   asmtID,
				"type": "assessment-results",
				"attributes": map[string]any{
					"succeeded":            succeeded,
					"drifted":              drifted,
					"all-checks-succeeded": allChecks,
					"checks-failed":        0,
					"checks-errored":       0,
					"created-at":           createdAt.UTC().Format(time.RFC3339),
				},
			},
		})
	}))
	defer ts.Close()

	store, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	invProv := &staticInventoryProvider{}
	admitter, _ := telemetry.NewEntityAdmitter(10)
	admission, _ := admitter.Admit("org-drift-01", []string{"ws-d1"})
	invProv.set("drift-org", inventory.OrgInventory{
		OrganizationName: "drift-org",
		OrganizationID:   "org-drift-01",
		Host:             "127.0.0.1",
		CollectedAt:      start,
		Admission:        admission,
		Workspaces: map[string]inventory.WorkspaceRecord{
			"ws-d1": {ID: "ws-d1", ProjectID: "prj-d1", AssessmentsEnabled: true},
		},
	})

	driftSink := &recordingDriftSink{}
	coll, err := assessments.NewCollector(assessments.Config{
		Writer:    store,
		Inventory: invProv,
		DriftSink: driftSink,
		Clock:     clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	ctx := context.Background()
	org := config.OrganizationConfig{Name: "drift-org", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk, 1)

	// Phase 0: clean (no drift event).
	if _, err := coll.Collect(ctx, org, client); err != nil {
		t.Fatalf("phase 0 Collect: %v", err)
	}
	if len(driftSink.Events()) != 0 {
		t.Fatalf("expected 0 events on initial clean scan, got %+v", driftSink.Events())
	}

	// Phase 1: clean -> drifted (emits drift_detected).
	phase.Store(1)
	clk.Advance(15 * time.Minute)
	snap1, err := coll.Collect(ctx, org, client)
	if err != nil {
		t.Fatalf("phase 1 Collect: %v", err)
	}
	expectedSuccessAt := start.Add(5 * time.Minute)
	if !snap1.LastSuccessAt.Equal(expectedSuccessAt) {
		t.Fatalf("LastSuccessAt = %v, want %v", snap1.LastSuccessAt, expectedSuccessAt)
	}

	// Phase 2: drifted -> assessment_failed; LastSuccessAt must stay at p1's timestamp.
	phase.Store(2)
	clk.Advance(15 * time.Minute)
	snap2, err := coll.Collect(ctx, org, client)
	if err != nil {
		t.Fatalf("phase 2 Collect: %v", err)
	}
	if !snap2.Workspaces["ws-d1"].LastSuccessAt.Equal(expectedSuccessAt) {
		t.Fatalf("LastSuccessAt overwritten on failed assessment: got %v, want %v", snap2.Workspaces["ws-d1"].LastSuccessAt, expectedSuccessAt)
	}
	if snap2.Workspaces["ws-d1"].Result != "assessment_failed" {
		t.Fatalf("phase 2 result = %q, want assessment_failed", snap2.Workspaces["ws-d1"].Result)
	}

	// Phase 3: remediated -> clean.
	phase.Store(3)
	clk.Advance(15 * time.Minute)
	if _, err := coll.Collect(ctx, org, client); err != nil {
		t.Fatalf("phase 3 Collect: %v", err)
	}

	events := driftSink.Events()
	if len(events) != 2 {
		t.Fatalf("expected 2 drift transitions, got %d: %+v", len(events), events)
	}
	if events[0].PreviousState != assessments.ResultClean || events[0].CurrentState != assessments.ResultDrifted || !events[0].Drifted {
		t.Fatalf("unexpected first transition: %+v", events[0])
	}
	if events[1].PreviousState != assessments.ResultDrifted || events[1].CurrentState != "assessment_failed" || events[1].Drifted {
		t.Fatalf("unexpected second transition: %+v", events[1])
	}
}

type mockLogSink struct {
	mu      sync.Mutex
	events  []otlp.LogEvent
	failErr error
}

func (m *mockLogSink) ExportLogs(_ context.Context, events []otlp.LogEvent) (otlp.LogExportResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.failErr != nil {
		return otlp.LogExportResult{}, m.failErr
	}
	m.events = append(m.events, events...)
	return otlp.LogExportResult{
		Status:    otlp.LogDeliveryAccepted,
		Submitted: len(events),
		Accepted:  len(events),
	}, nil
}

func (m *mockLogSink) Flush(context.Context) error    { return nil }
func (m *mockLogSink) Shutdown(context.Context) error { return nil }

func TestHealthTransitionsRequireConsecutiveReadableResults(t *testing.T) {
	clk := scheduler.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	var phase atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.api+json")
		p := phase.Load()
		if p == 3 {
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"errors":[{"status":"403","title":"Forbidden"}]}`))
			return
		}
		attrs := map[string]any{
			"created-at": clk.Now(), "succeeded": p != 1, "drifted": false,
			"all-checks-succeeded": p != 2, "resources-drifted": 0, "resources-undrifted": 17,
		}
		if p == 1 || p == 4 {
			attrs["resources-drifted"], attrs["resources-undrifted"] = nil, nil
		}
		if p == 4 {
			attrs["succeeded"], attrs["drifted"] = nil, nil
		}
		if p == 5 {
			delete(attrs, "drifted")
		}
		if p == 6 {
			delete(attrs, "all-checks-succeeded")
		}
		id := []string{"asmt-clean", "asmt-failed", "asmt-checks", "", "asmt-pending", "asmt-no-drift-flag", "asmt-no-check-flag"}[p]
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{"type": "assessment-results", "id": id, "attributes": attrs},
		})
	}))
	defer ts.Close()
	org := config.OrganizationConfig{Name: "health-org", APIURL: ts.URL}
	inv := &staticInventoryProvider{}
	inv.set(org.Name, inventory.OrgInventory{
		OrganizationID: "org-health",
		Workspaces: map[string]inventory.WorkspaceRecord{
			"ws-health": {ID: "ws-health", ProjectID: "prj-health", AssessmentsEnabled: true},
		},
	})
	client := newTestClient(t, ts.URL, org.Name, clk, 1)
	store, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatal(err)
	}
	logs := &mockLogSink{}
	limit := 0
	restart := func() *assessments.Collector {
		c, err := assessments.NewCollector(assessments.Config{
			Writer: store, Clock: clk.Now, LogSink: logs, Inventory: inv, WorkspaceLimit: &limit,
		})
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	coll := restart()
	scan := func(p int32, want string) {
		t.Helper()
		phase.Store(p)
		clk.Advance(15 * time.Minute)
		snap, err := coll.Collect(t.Context(), org, client)
		if want == "denied" {
			if !transport.IsDeniedOrHidden(err) {
				t.Fatalf("expected denied read, got %v", err)
			}
			return
		}
		if err != nil || string(snap.Workspaces["ws-health"].Result) != want {
			t.Fatalf("phase %d: want %s, got %+v, err %v", p, want, snap.Workspaces, err)
		}
	}
	scan(0, "clean")
	scan(1, "assessment_failed")
	scan(1, "assessment_failed")
	coll = restart()
	scan(1, "assessment_failed")
	// Explorer is eventually consistent. Neither a stale failed check nor
	// a stale drift flag should hide a confirmed recovery.
	lagging, _ := inv.Snapshot(org.Name)
	ws := lagging.Workspaces["ws-health"]
	ws.Drifted, ws.AllChecksSucceeded = new(true), new(false)
	lagging.Workspaces[ws.ID] = ws
	inv.set(org.Name, lagging)
	scan(0, "clean")
	scan(4, "unknown")
	scan(1, "assessment_failed")
	scan(3, "denied")
	scan(2, "failed_checks")
	if len(logs.events) != 2 {
		t.Fatalf("want two confirmed changes across restart and denied reads, got %+v", logs.events)
	}
	for i, want := range []struct{ previous, current, id string }{
		{"clean", "assessment_failed", "asmt-failed"},
		{"assessment_failed", "clean", "asmt-clean"},
	} {
		ev, err := otlp.SanitizeLogEvent(logs.events[i], clk.Now())
		if err != nil || ev.EventName != "hcp.terraform.assessment.health_transition" || ev.Action != "health_transition" ||
			ev.ProjectID != "prj-health" || ev.WorkspaceID != "ws-health" || ev.OrganizationID != "org-health" ||
			ev.Attributes["previous_result"] != want.previous || ev.Attributes["current_result"] != want.current ||
			ev.Attributes["assessment_id"] != want.id {
			t.Fatalf("transition %d: got %+v, err %v", i, ev, err)
		}
		if i == 0 && (ev.Attributes["resources_drifted"] != "" || ev.Attributes["resources_undrifted"] != "") ||
			i == 1 && (ev.Attributes["resources_drifted"] != "0" || ev.Attributes["resources_undrifted"] != "17") {
			t.Fatalf("transition %d: unexpected resource counts: %+v", i, ev.Attributes)
		}
	}
	off := false
	org.Signals.AssessmentDetail.Metrics = &off
	scan(1, "assessment_failed")
	if len(logs.events) != 3 || logs.events[2].Attributes["previous_result"] != "failed_checks" {
		t.Fatalf("expected a change from failed checks to failed assessment with metrics off: %+v", logs.events)
	}
	org.Signals.AssessmentDetail.Logs = &off
	scan(0, "clean")
	if len(logs.events) != 3 {
		t.Fatalf("health change emitted with logs disabled: %+v", logs.events[3:])
	}
	for _, obs := range store.Read().Gauges {
		if obs.Instrument == "hcp.terraform.assessment.resource.count" {
			t.Fatalf("resource gauge present with metrics off: %+v", obs)
		}
	}
	// Each absent field can still use its own Explorer hint.
	scan(5, "drifted")
	scan(6, "failed_checks")
}

func TestCheckCountsNilFieldsPruningAndLogSink(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.api+json")
		switch r.URL.Path {
		case "/api/v2/workspaces/ws-err-count/current-assessment-result":
			// all-checks-succeeded omitted, but checks-errored=1 -> failed_checks (never clean).
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"id":   "asmt-ec",
					"type": "assessment-results",
					"attributes": map[string]any{
						"succeeded":      true,
						"drifted":        false,
						"checks-errored": 1,
						"checks-failed":  0,
						"created-at":     start.Add(-10 * time.Minute).UTC().Format(time.RFC3339),
					},
				},
			})
		case "/api/v2/workspaces/ws-missing-bools/current-assessment-result":
			// succeeded and drifted missing -> unknown (never clean).
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"id":   "asmt-mb",
					"type": "assessment-results",
					"attributes": map[string]any{
						"created-at": start.Add(-10 * time.Minute).UTC().Format(time.RFC3339),
					},
				},
			})
		case "/api/v2/workspaces/ws-hidden-404/current-assessment-result":
			// 404 with permission detail -> ClassHidden -> denied (never clean, not never_assessed).
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"errors":[{"status":"404","title":"Not Found","detail":"Access denied for workspace"}]}`))
		case "/api/v2/workspaces/ws-disappeared/current-assessment-result":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"id":   "asmt-disp",
					"type": "assessment-results",
					"attributes": map[string]any{
						"succeeded":  true,
						"drifted":    true,
						"created-at": start.Add(-10 * time.Minute).UTC().Format(time.RFC3339),
					},
				},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer ts.Close()

	store, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	invProv := &staticInventoryProvider{}
	admitter, _ := telemetry.NewEntityAdmitter(10)
	admission, _ := admitter.Admit("org-edge-01", []string{"ws-disappeared", "ws-err-count", "ws-hidden-404", "ws-missing-bools"})
	invProv.set("edge-org", inventory.OrgInventory{
		OrganizationName: "edge-org",
		OrganizationID:   "org-edge-01",
		Host:             "127.0.0.1",
		CollectedAt:      start,
		Admission:        admission,
		Workspaces: map[string]inventory.WorkspaceRecord{
			"ws-err-count":     {ID: "ws-err-count", ProjectID: "prj-1", AssessmentsEnabled: true},
			"ws-missing-bools": {ID: "ws-missing-bools", ProjectID: "prj-1", AssessmentsEnabled: true},
			"ws-hidden-404":    {ID: "ws-hidden-404", ProjectID: "prj-1", AssessmentsEnabled: true},
			"ws-disappeared":   {ID: "ws-disappeared", ProjectID: "prj-1", AssessmentsEnabled: true},
		},
	})

	logSink := &mockLogSink{}
	coll, err := assessments.NewCollector(assessments.Config{
		Writer:    store,
		Inventory: invProv,
		LogSink:   logSink,
		Clock:     clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	ctx := context.Background()
	org := config.OrganizationConfig{Name: "edge-org", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk, 1)

	snap1, err := coll.Collect(ctx, org, client)
	if err != nil {
		t.Fatalf("Tick 1 Collect: %v", err)
	}
	if snap1.Workspaces["ws-err-count"].Result != assessments.ResultFailedChecks {
		t.Fatalf("ws-err-count = %q, want failed_checks", snap1.Workspaces["ws-err-count"].Result)
	}
	counts := snap1.Workspaces["ws-err-count"]
	if counts.ChecksFailed == nil || *counts.ChecksFailed != 0 || counts.ChecksPassed != nil ||
		counts.ChecksErrored == nil || *counts.ChecksErrored != 1 || counts.ChecksUnknown != nil {
		t.Fatalf("absent check counts must remain distinct from zero: %+v", counts)
	}
	*counts.ChecksFailed = 10
	saved, _ := coll.Snapshot(org.Name)
	if *saved.Workspaces["ws-err-count"].ChecksFailed != 0 {
		t.Fatal("changing a returned count mutated the published snapshot")
	}
	if snap1.Workspaces["ws-missing-bools"].Result != assessments.ResultUnknown {
		t.Fatalf("ws-missing-bools = %q, want unknown", snap1.Workspaces["ws-missing-bools"].Result)
	}
	if snap1.Workspaces["ws-hidden-404"].Result != assessments.ResultDenied {
		t.Fatalf("ws-hidden-404 = %q, want denied", snap1.Workspaces["ws-hidden-404"].Result)
	}
	if snap1.Coverage != snapshot.CoveragePartial {
		t.Fatalf("coverage = %q, want partial", snap1.Coverage)
	}
	assertNoCleanAssessments(t, store.Read(), "org-edge-01")

	logSink.mu.Lock()
	loggedCount := len(logSink.events)
	logSink.mu.Unlock()
	if loggedCount != 1 {
		t.Fatalf("expected 1 drift log event for ws-disappeared, got %d", loggedCount)
	}

	// Remove ws-disappeared from inventory and verify it disappears from snapshot and gauges.
	clk.Advance(15 * time.Minute)
	admission2, _ := admitter.Admit("org-edge-01", []string{"ws-err-count", "ws-hidden-404", "ws-missing-bools"})
	invProv.set("edge-org", inventory.OrgInventory{
		OrganizationName: "edge-org",
		OrganizationID:   "org-edge-01",
		Host:             "127.0.0.1",
		CollectedAt:      clk.Now(),
		Admission:        admission2,
		Workspaces: map[string]inventory.WorkspaceRecord{
			"ws-err-count":     {ID: "ws-err-count", ProjectID: "prj-1", AssessmentsEnabled: true},
			"ws-missing-bools": {ID: "ws-missing-bools", ProjectID: "prj-1", AssessmentsEnabled: true},
			"ws-hidden-404":    {ID: "ws-hidden-404", ProjectID: "prj-1", AssessmentsEnabled: true},
		},
	})
	snap2, err := coll.Collect(ctx, org, client)
	if err != nil {
		t.Fatalf("Tick 2 Collect: %v", err)
	}
	if _, exists := snap2.Workspaces["ws-disappeared"]; exists {
		t.Fatal("expected ws-disappeared to be pruned")
	}
	if _, ok := assessmentCountFor(store.Read(), "org-edge-01", telemetry.ScopeWorkspace, "prj-1", "ws-disappeared", "drifted"); ok {
		t.Fatal("expected ws-disappeared gauge to be removed")
	}
}

func TestRateLimitMidTickPreservesProgressAndRetries(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)

	srv, ts, err := fixture.StartTestServer(fixture.Options{
		Clock:       clk,
		ValidTokens: []string{"synthetic-assessments-token"},
	})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	defer ts.Close()

	store, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	invColl, err := inventory.NewCollector(inventory.Config{
		Writer: store,
		Clock:  clk.Now,
	})
	if err != nil {
		t.Fatalf("inventory.NewCollector: %v", err)
	}
	asmtColl, err := assessments.NewCollector(assessments.Config{
		Writer:         store,
		Inventory:      invColl,
		BackfillBudget: 3,
		Clock:          clk.Now,
	})
	if err != nil {
		t.Fatalf("assessments.NewCollector: %v", err)
	}

	ctx := context.Background()
	org := config.OrganizationConfig{Name: "example-org", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk, 1)

	if _, err := invColl.Collect(ctx, org, client); err != nil {
		t.Fatalf("inventory.Collect: %v", err)
	}

	// Inject 429 on ws-ex-02 (second eligible workspace).
	srv.AddFault(fixture.FaultRule{
		Route:      "/api/v2/workspaces/ws-ex-02/current-assessment-result",
		Kind:       fixture.FaultTooManyRequests,
		RetryAfter: 5 * time.Second,
		Remaining:  1,
	})

	_, err = asmtColl.Collect(ctx, org, client)
	if err == nil {
		t.Fatal("expected rate-limit error")
	}
	if cls := schedule.ClassifyError(err); cls.Kind != scheduler.ErrorRateLimited || cls.RetryAfter != 5*time.Second {
		t.Fatalf("ClassifyError = %+v, want ErrorRateLimited/5s", cls)
	}

	// Next tick should resume cleanly without losing ws-ex-01 and complete all 4 eligible workspaces.
	clk.Advance(10 * time.Second)
	snap, err := asmtColl.Collect(ctx, org, client)
	if err != nil {
		t.Fatalf("resumed Collect: %v", err)
	}
	if snap.Coverage != snapshot.CoverageHealthy || snap.FetchedThisTick != 3 || snap.PendingBackfill != 0 {
		t.Fatalf("expected healthy complete recovery, got coverage=%q fetched=%d pending=%d", snap.Coverage, snap.FetchedThisTick, snap.PendingBackfill)
	}
}

func TestSchedulerIntegrationClassStandard(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)

	_, ts, err := fixture.StartTestServer(fixture.Options{
		Clock:       clk,
		ValidTokens: []string{"synthetic-assessments-token"},
	})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	defer ts.Close()

	store, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	invColl, err := inventory.NewCollector(inventory.Config{
		Writer: store,
		Clock:  clk.Now,
	})
	if err != nil {
		t.Fatalf("inventory.NewCollector: %v", err)
	}
	asmtColl, err := assessments.NewCollector(assessments.Config{
		Writer:    store,
		Inventory: invColl,
		Clock:     clk.Now,
	})
	if err != nil {
		t.Fatalf("assessments.NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "example-org", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk, 1)

	invJob := invColl.Job(org, client, inventory.WithJobMaxJitter(scheduler.NoJitter))
	asmtJob := asmtColl.Job(org, client, assessments.WithJobMaxJitter(scheduler.NoJitter))

	if asmtJob.Class != scheduler.ClassStandard {
		t.Fatalf("assessments job Class = %q, want %q", asmtJob.Class, scheduler.ClassStandard)
	}
	if asmtJob.Interval != config.DefaultAssessmentsInterval {
		t.Fatalf("assessments job Interval = %v, want %v", asmtJob.Interval, config.DefaultAssessmentsInterval)
	}

	sched, err := scheduler.New(scheduler.Config{
		Workers:       2,
		InitialJitter: scheduler.NoJitter,
		Clock:         clk,
		ClassifyError: schedule.ClassifyError,
	})
	if err != nil {
		t.Fatalf("scheduler.New: %v", err)
	}
	if err := sched.Register(invJob); err != nil {
		t.Fatalf("Register(invJob): %v", err)
	}
	if err := sched.Register(asmtJob); err != nil {
		t.Fatalf("Register(asmtJob): %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := sched.Start(ctx); err != nil {
		t.Fatalf("sched.Start: %v", err)
	}
	defer sched.Stop()

	// Wait until both inventory and assessments publish healthy snapshots.
	deadline := time.Now().Add(3 * time.Second)
	for {
		snap, ok := asmtColl.Snapshot(org.EffectiveName())
		if ok && snap.Coverage == snapshot.CoverageHealthy {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for scheduled assessments collection; stats=%+v", sched.Stats())
		}
		clk.Advance(1 * time.Second)
		time.Sleep(10 * time.Millisecond)
	}

	view := store.Read()
	assertCollectionStatus(t, view, "org-example-01", "assessments", snapshot.CoverageHealthy)
}

func TestCollectorValidationErrors(t *testing.T) {
	store, err := snapshot.NewStore()
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	inv := &staticInventoryProvider{}

	if _, err := assessments.NewCollector(assessments.Config{Inventory: inv}); err == nil {
		t.Fatal("expected error for nil Writer")
	}
	if _, err := assessments.NewCollector(assessments.Config{Writer: store}); err == nil {
		t.Fatal("expected error for nil Inventory")
	}
	if _, err := assessments.NewCollector(assessments.Config{Writer: store, Inventory: inv, BackfillBudget: -1}); err == nil {
		t.Fatal("expected error for negative BackfillBudget")
	}
	if _, err := assessments.NewCollector(assessments.Config{Writer: store, Inventory: inv, OverdueThreshold: -1}); err == nil {
		t.Fatal("expected error for negative OverdueThreshold")
	}

	coll, err := assessments.NewCollector(assessments.Config{Writer: store, Inventory: inv})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}
	if _, err := coll.Collect(context.Background(), config.OrganizationConfig{Name: "example-org"}, nil); err == nil {
		t.Fatal("expected error for nil client")
	}
	if _, err := coll.Collect(context.Background(), config.OrganizationConfig{}, &transport.Client{}); err == nil {
		t.Fatal("expected error for empty org name")
	}

	// Missing inventory snapshot returns transient error without panicking or fabricating clean.
	clk := scheduler.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	_, ts, err := fixture.StartTestServer(fixture.Options{Clock: clk})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	defer ts.Close()
	client := newTestClient(t, ts.URL, "missing-org", clk, 1)
	_, err = coll.Collect(context.Background(), config.OrganizationConfig{Name: "missing-org", APIURL: ts.URL}, client)
	if err == nil {
		t.Fatal("expected error when inventory snapshot is missing")
	}
	var ce *scheduler.ClassifiedError
	if !errors.As(err, &ce) || ce.Kind != scheduler.ErrorTransient {
		t.Fatalf("expected ErrorTransient when inventory snapshot is missing, got %v", err)
	}
}

type failingDriftSink struct {
	mu      sync.Mutex
	failErr error
	events  []assessments.DriftEvent
}

func (s *failingDriftSink) EmitDriftEvents(_ context.Context, events []assessments.DriftEvent) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failErr != nil {
		return s.failErr
	}
	s.events = append(s.events, events...)
	return nil
}

func (s *failingDriftSink) setErr(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failErr = err
}

func (s *failingDriftSink) Events() []assessments.DriftEvent {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]assessments.DriftEvent, len(s.events))
	copy(out, s.events)
	return out
}

type failingWriter struct {
	snapshot.Writer
	mu         sync.Mutex
	publishErr error
}

func (w *failingWriter) Publish(update snapshot.PartitionUpdate) error {
	w.mu.Lock()
	err := w.publishErr
	w.mu.Unlock()
	if err != nil {
		return err
	}
	return w.Writer.Publish(update)
}

func (w *failingWriter) setPublishErr(err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.publishErr = err
}

func TestDriftTransitionRetainedOnPublishOrSinkFailure(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)

	var phase atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.api+json")
		p := phase.Load()
		drifted := p == 1 || p == 2
		asmtID := "asmt-r0"
		if drifted {
			asmtID = "asmt-r1"
		}
		if p == 3 {
			asmtID = "asmt-r3"
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{
				"id":   asmtID,
				"type": "assessment-results",
				"attributes": map[string]any{
					"succeeded":            true,
					"drifted":              drifted,
					"all-checks-succeeded": true,
					"checks-failed":        0,
					"checks-errored":       0,
					"created-at":           clk.Now().UTC().Format(time.RFC3339),
				},
			},
		})
	}))
	defer ts.Close()

	baseStore, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	writer := &failingWriter{Writer: baseStore}
	invProv := &staticInventoryProvider{}
	admitter, _ := telemetry.NewEntityAdmitter(10)
	admission, _ := admitter.Admit("org-retry-01", []string{"ws-r1"})
	invProv.set("retry-org", inventory.OrgInventory{
		OrganizationName: "retry-org",
		OrganizationID:   "org-retry-01",
		Host:             "127.0.0.1",
		CollectedAt:      start,
		Admission:        admission,
		Workspaces: map[string]inventory.WorkspaceRecord{
			"ws-r1": {ID: "ws-r1", ProjectID: "prj-r1", AssessmentsEnabled: true},
		},
	})

	sink := &failingDriftSink{}
	logs := &mockLogSink{}
	coll, err := assessments.NewCollector(assessments.Config{
		Writer:    writer,
		Inventory: invProv,
		DriftSink: sink,
		LogSink:   logs,
		Clock:     clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	ctx := context.Background()
	org := config.OrganizationConfig{Name: "retry-org", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk, 1)

	// Tick 0: initial clean baseline.
	if _, err := coll.Collect(ctx, org, client); err != nil {
		t.Fatalf("tick 0 Collect: %v", err)
	}

	// Tick 1: clean -> drifted, but writer.Publish fails -> baseline must not advance.
	phase.Store(1)
	clk.Advance(15 * time.Minute)
	writer.setPublishErr(errors.New("simulated publish error"))
	if _, err := coll.Collect(ctx, org, client); err == nil {
		t.Fatal("expected publish error on tick 1")
	}
	if len(sink.Events()) != 0 {
		t.Fatalf("expected 0 delivered events on publish failure, got %+v", sink.Events())
	}

	// Tick 2: Publish succeeds, but DriftSink returns error (e.g. OTLP partial rejection) -> event must be retained.
	writer.setPublishErr(nil)
	sink.setErr(errors.New("simulated otlp partial rejection"))
	logs.failErr = errors.New("logs temporarily unavailable")
	clk.Advance(15 * time.Minute)
	changeTime := clk.Now()
	if _, err := coll.Collect(ctx, org, client); err == nil {
		t.Fatal("expected sink error on tick 2")
	}
	if len(sink.Events()) != 0 {
		t.Fatalf("expected 0 delivered events while sink fails, got %+v", sink.Events())
	}

	// Tick 3: state remains drifted, sink recovers -> retained clean->drifted transition is delivered now.
	phase.Store(2)
	sink.setErr(nil)
	logs.failErr = nil
	clk.Advance(15 * time.Minute)
	if _, err := coll.Collect(ctx, org, client); err != nil {
		t.Fatalf("tick 3 Collect: %v", err)
	}
	events := sink.Events()
	if len(events) != 1 {
		t.Fatalf("expected exactly 1 retained drift event delivered on tick 3, got %d: %+v", len(events), events)
	}
	if events[0].PreviousState != assessments.ResultClean || events[0].CurrentState != assessments.ResultDrifted || !events[0].Drifted {
		t.Fatalf("unexpected delivered transition: %+v", events[0])
	}

	// Tick 4: steady state drifted -> must NOT duplicate the delivered event.
	clk.Advance(15 * time.Minute)
	if _, err := coll.Collect(ctx, org, client); err != nil {
		t.Fatalf("tick 4 Collect: %v", err)
	}
	if len(sink.Events()) != 1 {
		t.Fatalf("expected no duplicate event on steady tick 4, got %d", len(sink.Events()))
	}
	if len(logs.events) != 1 || logs.events[0].ObservedTime != changeTime ||
		logs.events[0].Attributes["previous_result"] != "clean" || logs.events[0].Attributes["current_result"] != "drifted" {
		t.Fatalf("want the original health change once after recovery, got %+v", logs.events)
	}

	// Tick 5: drifted -> clean while sink fails, followed by Tick 6 recovery -> transition retained across state change.
	phase.Store(3)
	sink.setErr(errors.New("transient sink outage"))
	clk.Advance(15 * time.Minute)
	if _, err := coll.Collect(ctx, org, client); err == nil {
		t.Fatal("expected sink error on tick 5")
	}
	sink.setErr(nil)
	clk.Advance(15 * time.Minute)
	if _, err := coll.Collect(ctx, org, client); err != nil {
		t.Fatalf("tick 6 Collect: %v", err)
	}
	events = sink.Events()
	if len(events) != 2 {
		t.Fatalf("expected 2 total transitions after recovery, got %d: %+v", len(events), events)
	}
	if events[1].PreviousState != assessments.ResultDrifted || events[1].CurrentState != assessments.ResultClean || events[1].Drifted {
		t.Fatalf("unexpected second transition: %+v", events[1])
	}
}

func TestExplorerDivergenceDoesNotStarveOrdinaryCachedRefreshes(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)

	var (
		mu          sync.Mutex
		fetchCounts = make(map[string]int)
	)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.api+json")
		now := clk.Now().UTC()
		mu.Lock()
		fetchCounts[r.URL.Path]++
		mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{
				"id":   "asmt-fresh",
				"type": "assessment-results",
				"attributes": map[string]any{
					"succeeded":            true,
					"drifted":              false,
					"all-checks-succeeded": true,
					"checks-failed":        0,
					"checks-errored":       0,
					"created-at":           now.Format(time.RFC3339),
				},
			},
		})
	}))
	defer ts.Close()

	store, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	invProv := &staticInventoryProvider{}
	admitter, _ := telemetry.NewEntityAdmitter(10)
	wsIDs := []string{"ws-div-01", "ws-div-02", "ws-div-03", "ws-ok-01", "ws-ok-02"}
	admission, _ := admitter.Admit("org-div-01", wsIDs)

	boolPtr := func(v bool) *bool { return &v }
	// 3 persistently Explorer-divergent workspaces (>= BackfillBudget=2) where Explorer reports
	// drifted=true while current-assessment-result consistently reports drifted=false, plus 2
	// ordinary cached workspaces where Explorer agrees (drifted=false).
	invProv.set("div-org", inventory.OrgInventory{
		OrganizationName: "div-org",
		OrganizationID:   "org-div-01",
		Host:             "127.0.0.1",
		CollectedAt:      start,
		Admission:        admission,
		Workspaces: map[string]inventory.WorkspaceRecord{
			"ws-div-01": {ID: "ws-div-01", ProjectID: "prj-1", AssessmentsEnabled: true, Drifted: boolPtr(true), AllChecksSucceeded: boolPtr(true)},
			"ws-div-02": {ID: "ws-div-02", ProjectID: "prj-1", AssessmentsEnabled: true, Drifted: boolPtr(true), AllChecksSucceeded: boolPtr(true)},
			"ws-div-03": {ID: "ws-div-03", ProjectID: "prj-1", AssessmentsEnabled: true, Drifted: boolPtr(true), AllChecksSucceeded: boolPtr(true)},
			"ws-ok-01":  {ID: "ws-ok-01", ProjectID: "prj-1", AssessmentsEnabled: true, Drifted: boolPtr(false), AllChecksSucceeded: boolPtr(true)},
			"ws-ok-02":  {ID: "ws-ok-02", ProjectID: "prj-1", AssessmentsEnabled: true, Drifted: boolPtr(false), AllChecksSucceeded: boolPtr(true)},
		},
	})

	coll, err := assessments.NewCollector(assessments.Config{
		Writer:           store,
		Inventory:        invProv,
		BackfillBudget:   2,
		OverdueThreshold: 1 * time.Hour,
		Clock:            clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	ctx := context.Background()
	org := config.OrganizationConfig{Name: "div-org", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk, 1)

	// Run 8 ticks at 15m intervals (2 hours total, well past OverdueThreshold=1h).
	var lastSnap assessments.OrgAssessments
	for tick := 0; tick < 8; tick++ {
		if tick > 0 {
			clk.Advance(15 * time.Minute)
		}
		snap, err := coll.Collect(ctx, org, client)
		if err != nil {
			t.Fatalf("tick %d Collect: %v", tick, err)
		}
		if snap.FetchedThisTick > 2 {
			t.Fatalf("tick %d exceeded BackfillBudget=2: fetched %d", tick, snap.FetchedThisTick)
		}
		lastSnap = snap
	}

	mu.Lock()
	ok1Count := fetchCounts["/api/v2/workspaces/ws-ok-01/current-assessment-result"]
	ok2Count := fetchCounts["/api/v2/workspaces/ws-ok-02/current-assessment-result"]
	mu.Unlock()

	if ok1Count < 2 || ok2Count < 2 {
		t.Fatalf("ordinary cached workspaces starved by persistent Explorer divergence: ws-ok-01=%d ws-ok-02=%d", ok1Count, ok2Count)
	}
	if lastSnap.Workspaces["ws-ok-01"].Result != assessments.ResultClean || lastSnap.Workspaces["ws-ok-02"].Result != assessments.ResultClean {
		t.Fatalf("ordinary cached workspaces went stale instead of refreshing: ws-ok-01=%q ws-ok-02=%q",
			lastSnap.Workspaces["ws-ok-01"].Result, lastSnap.Workspaces["ws-ok-02"].Result)
	}
}

func TestDriftTransitionsIndependentOfFailedChecks(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)

	var phase atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.api+json")
		p := phase.Load()
		var (
			asmtID       string
			drifted      bool
			allChecks    bool
			checksFailed int
		)
		switch p {
		case 0:
			// Clean baseline.
			asmtID = "asmt-fc-0"
			drifted = false
			allChecks = true
			checksFailed = 0
		case 1:
			// Fresh successful assessment with both drifted=true and checks-failed=1.
			asmtID = "asmt-fc-1"
			drifted = true
			allChecks = false
			checksFailed = 1
		default:
			// Drift resolves while checks still fail.
			asmtID = "asmt-fc-2"
			drifted = false
			allChecks = false
			checksFailed = 1
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{
				"id":   asmtID,
				"type": "assessment-results",
				"attributes": map[string]any{
					"succeeded":            true,
					"drifted":              drifted,
					"all-checks-succeeded": allChecks,
					"checks-failed":        checksFailed,
					"checks-errored":       0,
					"created-at":           clk.Now().UTC().Format(time.RFC3339),
				},
			},
		})
	}))
	defer ts.Close()

	store, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	invProv := &staticInventoryProvider{}
	admitter, _ := telemetry.NewEntityAdmitter(10)
	admission, _ := admitter.Admit("org-fc-01", []string{"ws-fc-1"})
	invProv.set("fc-org", inventory.OrgInventory{
		OrganizationName: "fc-org",
		OrganizationID:   "org-fc-01",
		Host:             "127.0.0.1",
		CollectedAt:      start,
		Admission:        admission,
		Workspaces: map[string]inventory.WorkspaceRecord{
			"ws-fc-1": {ID: "ws-fc-1", ProjectID: "prj-fc-1", AssessmentsEnabled: true},
		},
	})

	driftSink := &recordingDriftSink{}
	coll, err := assessments.NewCollector(assessments.Config{
		Writer:    store,
		Inventory: invProv,
		DriftSink: driftSink,
		Clock:     clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	ctx := context.Background()
	org := config.OrganizationConfig{Name: "fc-org", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk, 1)

	// Tick 0: clean baseline -> 0 events.
	snap0, err := coll.Collect(ctx, org, client)
	if err != nil {
		t.Fatalf("tick 0 Collect: %v", err)
	}
	if snap0.Workspaces["ws-fc-1"].Result != assessments.ResultClean {
		t.Fatalf("tick 0 result = %q, want clean", snap0.Workspaces["ws-fc-1"].Result)
	}
	if len(driftSink.Events()) != 0 {
		t.Fatalf("expected 0 events on tick 0, got %+v", driftSink.Events())
	}

	// Tick 1: drifted=true + checks_failed=1 -> classified failed_checks, emits drift_detected.
	phase.Store(1)
	clk.Advance(15 * time.Minute)
	snap1, err := coll.Collect(ctx, org, client)
	if err != nil {
		t.Fatalf("tick 1 Collect: %v", err)
	}
	if snap1.Workspaces["ws-fc-1"].Result != assessments.ResultFailedChecks {
		t.Fatalf("tick 1 result = %q, want failed_checks", snap1.Workspaces["ws-fc-1"].Result)
	}
	events := driftSink.Events()
	if len(events) != 1 || events[0].Action != "drift_detected" || !events[0].Drifted {
		t.Fatalf("tick 1 drift events = %+v, want 1 drift_detected", events)
	}
	if logEv := events[0].LogEvent(); logEv.Action != "drift_detected" {
		t.Fatalf("tick 1 LogEvent.Action = %q, want drift_detected", logEv.Action)
	}

	// Tick 2: drifted=false + checks_failed=1 -> still classified failed_checks, emits drift_resolved.
	phase.Store(2)
	clk.Advance(15 * time.Minute)
	snap2, err := coll.Collect(ctx, org, client)
	if err != nil {
		t.Fatalf("tick 2 Collect: %v", err)
	}
	if snap2.Workspaces["ws-fc-1"].Result != assessments.ResultFailedChecks {
		t.Fatalf("tick 2 result = %q, want failed_checks", snap2.Workspaces["ws-fc-1"].Result)
	}
	events = driftSink.Events()
	if len(events) != 2 || events[1].Action != "drift_resolved" || events[1].Drifted {
		t.Fatalf("tick 2 drift events = %+v, want drift_resolved as 2nd event", events)
	}
	if logEv := events[1].LogEvent(); logEv.Action != "drift_resolved" {
		t.Fatalf("tick 2 LogEvent.Action = %q, want drift_resolved", logEv.Action)
	}
}

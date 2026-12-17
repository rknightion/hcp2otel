package inventory_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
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
		Token:        config.NewSecret("synthetic-inventory-token"),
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

func TestFixtureExplorerEnabledVsDeniedAndMissingWorkspace(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)

	srv, ts, err := fixture.StartTestServer(fixture.Options{
		Clock:       clk,
		ValidTokens: []string{"synthetic-inventory-token"},
	})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	defer ts.Close()

	// Run 1: Explorer enabled against built-in fixture server.
	storeEnabled, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	collEnabled, err := inventory.NewCollector(inventory.Config{
		Writer: storeEnabled,
		Clock:  clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	orgExample := config.OrganizationConfig{
		Name:   "example-org",
		APIURL: ts.URL,
	}
	clientExample := newTestClient(t, ts.URL, orgExample.EffectiveName(), clk, 1)

	ctx := context.Background()
	invEnabled, err := collEnabled.Collect(ctx, orgExample, clientExample)
	if err != nil {
		t.Fatalf("Collect(explorer enabled): %v", err)
	}

	if invEnabled.OrganizationID != "org-example-01" {
		t.Fatalf("OrganizationID = %q, want org-example-01", invEnabled.OrganizationID)
	}
	if !invEnabled.ExplorerAvailable {
		t.Fatal("expected ExplorerAvailable = true")
	}
	if !invEnabled.Capabilities["explorer"] || !invEnabled.Capabilities["cost-estimation-enabled"] || invEnabled.Capabilities["assessments-enforced"] {
		t.Fatalf("unexpected capabilities: %+v", invEnabled.Capabilities)
	}
	if len(invEnabled.Projects) != 2 || invEnabled.Projects["prj-platform-01"].Name != "platform" || invEnabled.Projects["prj-app-02"].Name != "app" {
		t.Fatalf("unexpected projects: %+v", invEnabled.Projects)
	}
	if len(invEnabled.Workspaces) != 5 {
		t.Fatalf("len(Workspaces) = %d, want 5", len(invEnabled.Workspaces))
	}

	// Verify Explorer + workspace enrichment fields joined by immutable ID.
	ws1 := invEnabled.Workspaces["ws-ex-01"]
	if ws1.Name != "network-core" || ws1.ProjectID != "prj-platform-01" || ws1.ExecutionMode != "remote" || ws1.Locked || ws1.TerraformVersion != "1.9.8" ||
		!ws1.AutoApplyKnown || ws1.AutoApply || ws1.LockState != "unlocked" ||
		ws1.ResourceCount == nil || *ws1.ResourceCount != 42 || ws1.CurrentRunID != "run-ex-01" || ws1.CurrentRunStatus != "applied" ||
		ws1.Drifted == nil || !*ws1.Drifted || ws1.AllChecksSucceeded == nil || !*ws1.AllChecksSucceeded || !ws1.AssessmentsEnabled {
		t.Fatalf("unexpected ws-ex-01 record: %+v", ws1)
	}
	ws2 := invEnabled.Workspaces["ws-ex-02"]
	if ws2.ProjectID != "prj-app-02" || ws2.ExecutionMode != "agent" || !ws2.Locked || ws2.AgentPoolID != "apool-ex-01" ||
		ws2.CurrentRunStatus != "planning" || ws2.Drifted == nil || *ws2.Drifted {
		t.Fatalf("unexpected ws-ex-02 record: %+v", ws2)
	}
	// In explorer/workspaces.json, ws-ex-03 has current-rum-count: null -> ResourceCount MUST be nil.
	ws3 := invEnabled.Workspaces["ws-ex-03"]
	if ws3.ProjectID != "prj-app-02" || ws3.ExecutionMode != "local" || ws3.Locked || ws3.ResourceCount != nil || ws3.CurrentRunStatus != "errored" {
		t.Fatalf("unexpected ws-ex-03 record (expected nil ResourceCount): %+v", ws3)
	}
	ws4 := invEnabled.Workspaces["ws-ex-04"]
	if !ws4.AutoApply || ws4.AllChecksSucceeded == nil || *ws4.AllChecksSucceeded {
		t.Fatalf("unexpected ws-ex-04 record: %+v", ws4)
	}

	// Verify sandbox-org (0 explorer rows, 1 workspace in /workspaces) still collects ws-sbx-01.
	orgSandbox := config.OrganizationConfig{
		Name:   "sandbox-org",
		APIURL: ts.URL,
	}
	clientSandbox := newTestClient(t, ts.URL, orgSandbox.EffectiveName(), clk, 1)
	invSandbox, err := collEnabled.Collect(ctx, orgSandbox, clientSandbox)
	if err != nil {
		t.Fatalf("Collect(sandbox-org): %v", err)
	}
	if invSandbox.OrganizationID != "org-sandbox-02" || len(invSandbox.Workspaces) != 1 {
		t.Fatalf("unexpected sandbox inventory: %+v", invSandbox)
	}
	if wsSbx := invSandbox.Workspaces["ws-sbx-01"]; wsSbx.ResourceCount != nil || wsSbx.ResourceAllCount == nil || *wsSbx.ResourceAllCount != 3 || wsSbx.ProjectID != "prj-sbx-01" {
		t.Fatalf("unexpected ws-sbx-01 record: %+v", wsSbx)
	}

	// Run 2: Explorer denied (403) on a fresh store/collector.
	srv.SetExplorerDenied(true)
	storeDenied, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore(denied): %v", err)
	}
	collDenied, err := inventory.NewCollector(inventory.Config{
		Writer: storeDenied,
		Clock:  clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector(denied): %v", err)
	}
	invDenied, err := collDenied.Collect(ctx, orgExample, clientExample)
	if err != nil {
		t.Fatalf("Collect(explorer denied): %v", err)
	}
	if invDenied.ExplorerAvailable {
		t.Fatal("expected ExplorerAvailable = false when Explorer returns 403")
	}
	if invDenied.Capabilities["explorer"] {
		t.Fatal("expected Capabilities[explorer] = false when Explorer returns 403")
	}

	// The workspace-list zero is known even though RUM is unknown.
	if ws3Denied := invDenied.Workspaces["ws-ex-03"]; ws3Denied.ResourceCount != nil || ws3Denied.ResourceAllCount == nil || *ws3Denied.ResourceAllCount != 0 {
		t.Fatalf("expected ws-ex-03 zero total with no RUM, got %+v", ws3Denied)
	}

	// Compare published gauges between Explorer-enabled and Explorer-denied.
	rvEnabled := storeEnabled.ReadAt(start)
	rvDenied := storeDenied.ReadAt(start)

	wsSeriesEnabled := filterOrgObservations(rvEnabled.Gauges, "org-example-01", telemetry.MetricWorkspaceCount)
	wsSeriesDenied := filterOrgObservations(rvDenied.Gauges, "org-example-01", telemetry.MetricWorkspaceCount)
	if !observationsEqual(wsSeriesEnabled, wsSeriesDenied) {
		t.Fatalf("workspace.count series diverged between Explorer enabled and denied:\nenabled=%+v\ndenied=%+v", wsSeriesEnabled, wsSeriesDenied)
	}

	// Only the total is available without Explorer.
	assertResourceGauge(t, rvEnabled.Gauges, "org-example-01", telemetry.ScopeOrganization, "", "", 186)
	assertResourceGauge(t, rvEnabled.Gauges, "org-example-01", telemetry.ScopeProject, "prj-platform-01", "", 68)
	assertResourceGauge(t, rvEnabled.Gauges, "org-example-01", telemetry.ScopeProject, "prj-app-02", "", 118)
	if got := filterOrgObservations(rvDenied.Gauges, "org-example-01", telemetry.MetricResourceCount); len(got) != 0 {
		t.Fatalf("published RUM without Explorer: %+v", got)
	}
	for _, rv := range []*snapshot.ReadView{rvEnabled, rvDenied} {
		assertAllResourceGauge(t, rv.Gauges, "org-example-01", telemetry.ScopeOrganization, "", "", 186)
		assertAllResourceGauge(t, rv.Gauges, "org-example-01", telemetry.ScopeProject, "prj-platform-01", "", 68)
		assertAllResourceGauge(t, rv.Gauges, "org-example-01", telemetry.ScopeProject, "prj-app-02", "", 118)
		assertAllResourceGauge(t, rv.Gauges, "org-example-01", telemetry.ScopeWorkspace, "prj-app-02", "ws-ex-03", 0)
	}

	if hasWorkspaceMetric(rvEnabled.Gauges, telemetry.MetricResourceCount, "ws-ex-03") {
		t.Fatal("expected ws-ex-03 with null current-rum-count to be omitted from MetricResourceCount")
	}

	// Verify Provider.Snapshot immutability: mutating returned copy does not affect stored snapshot.
	snapCopy, ok := collEnabled.Snapshot("example-org")
	if !ok {
		t.Fatal("expected Snapshot(example-org) to exist")
	}
	snapCopy.Projects["mutated"] = inventory.ProjectRecord{ID: "mutated"}
	*snapCopy.Workspaces["ws-ex-01"].ResourceCount = 9999
	*snapCopy.Workspaces["ws-ex-01"].ResourceAllCount = 8888
	snapFresh, ok := collEnabled.Snapshot("example-org")
	if !ok {
		t.Fatal("expected Snapshot(example-org) on second read")
	}
	if _, leaked := snapFresh.Projects["mutated"]; leaked {
		t.Fatal("mutating returned OrgInventory leaked into stored snapshot")
	}
	if *snapFresh.Workspaces["ws-ex-01"].ResourceCount != 42 || *snapFresh.Workspaces["ws-ex-01"].ResourceAllCount != 42 {
		t.Fatal("mutating returned WorkspaceRecord pointers leaked into inventory")
	}
}

func TestResourceCountsKeepSeparateSourcesAcrossExplorerDenial(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)

	mock := newSyntheticInventoryServer()
	mock.workspaces = []syntheticWorkspace{
		{ID: "ws-1", ProjectID: "prj-a", ExecutionMode: "remote", Locked: false, ResourceCount: intPtr(10), Extra: map[string]any{"resource-count": 47}},
		{ID: "ws-2", ProjectID: "prj-a", ExecutionMode: "agent", Locked: true, ResourceCount: intPtr(0)},
		{ID: "ws-3", ProjectID: "prj-b", ExecutionMode: "local", Locked: false, ResourceCount: nil},
	}
	ts := httptest.NewServer(mock)
	defer ts.Close()

	org := config.OrganizationConfig{Name: "synth-org", ID: "org-synth-1", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk, 1)

	runOnce := func(denyExplorer bool) *snapshot.ReadView {
		mock.setExplorerDenied(denyExplorer)
		store, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
		if err != nil {
			t.Fatalf("NewStore: %v", err)
		}
		coll, err := inventory.NewCollector(inventory.Config{Writer: store, Clock: clk.Now})
		if err != nil {
			t.Fatalf("NewCollector: %v", err)
		}
		if _, err := coll.Collect(context.Background(), org, client); err != nil {
			t.Fatalf("Collect(denyExplorer=%v): %v", denyExplorer, err)
		}
		return store.ReadAt(start)
	}

	rvEnabled := runOnce(false)
	rvDenied := runOnce(true)

	if got := filterOrgObservations(rvDenied.Gauges, "org-synth-1", telemetry.MetricResourceCount); len(got) != 0 {
		t.Fatalf("Explorer denied, but RUM was published: %+v", got)
	}
	const all = "hcp.terraform.resource.all.count"
	for _, metric := range []string{telemetry.MetricWorkspaceCount, all, telemetry.MetricCardinalityExcluded} {
		a := filterOrgObservations(rvEnabled.Gauges, "org-synth-1", metric)
		b := filterOrgObservations(rvDenied.Gauges, "org-synth-1", metric)
		if !observationsEqual(a, b) {
			t.Fatalf("metric %s differed between Explorer enabled and denied:\nenabled=%+v\ndenied=%+v", metric, a, b)
		}
	}
	if v, ok := wsValue(rvEnabled.Gauges, all, "ws-1"); !ok || v != 47 {
		t.Fatalf("workspace total = %v (present=%v), want 47", v, ok)
	}
	assertResourceGauge(t, rvEnabled.Gauges, "org-synth-1", telemetry.ScopeWorkspace, "prj-a", "ws-1", 10)
	assertAllResourceGauge(t, rvEnabled.Gauges, "org-synth-1", telemetry.ScopeOrganization, "", "", 47)
	assertAllResourceGauge(t, rvEnabled.Gauges, "org-synth-1", telemetry.ScopeProject, "prj-a", "", 47)
	if hasWorkspaceMetric(rvEnabled.Gauges, all, "ws-3") || hasProjectMetric(rvEnabled.Gauges, all, "prj-b") {
		t.Fatal("unexpected total for a workspace or project with only null resource counts")
	}
	// Verify ws-2 explicit 0 is present, ws-3 null is omitted.
	assertResourceGauge(t, rvEnabled.Gauges, "org-synth-1", telemetry.ScopeWorkspace, "prj-a", "ws-2", 0)
	if hasWorkspaceMetric(rvEnabled.Gauges, telemetry.MetricResourceCount, "ws-3") {
		t.Fatal("expected ws-3 with null resource count to be omitted")
	}
	assertResourceGauge(t, rvEnabled.Gauges, "org-synth-1", telemetry.ScopeProject, "prj-a", "", 10)
	if hasProjectMetric(rvEnabled.Gauges, telemetry.MetricResourceCount, "prj-b") {
		t.Fatal("expected prj-b with only null resource-count workspaces to be omitted from MetricResourceCount")
	}
}

func TestInfoGaugesTrackCurrentNamesAndOptOutIndependently(t *testing.T) {
	clk := scheduler.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	mock := newSyntheticInventoryServer()
	ts := httptest.NewServer(mock)
	defer ts.Close()
	store, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatal(err)
	}
	coll, err := inventory.NewCollector(inventory.Config{Writer: store, Clock: clk.Now})
	if err != nil {
		t.Fatal(err)
	}
	org := config.OrganizationConfig{Name: "synth-org", Alias: "primary-alias", ID: "org-synth-1", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk, 1)
	collect := func(raw string) []telemetry.Observation {
		t.Helper()
		mock.setWorkspaces([]syntheticWorkspace{{
			ID: "ws-primary", ProjectID: "prj-a", ResourceCount: intPtr(3),
			Extra: map[string]any{"name": raw, "locked": nil, "resource-count": 11},
		}})
		clk.Advance(5 * time.Minute)
		inv, err := coll.Collect(t.Context(), org, client)
		if err != nil {
			t.Fatal(err)
		}
		ws := inv.Workspaces["ws-primary"]
		if ws.Name != raw || ws.LockState != "unknown" || ws.AutoApplyKnown ||
			ws.ResourceCount == nil || *ws.ResourceCount != 3 || ws.ResourceAllCount == nil || *ws.ResourceAllCount != 11 {
			t.Fatalf("snapshot lost workspace detail: %+v", ws)
		}
		return store.ReadAt(clk.Now()).Gauges
	}
	for _, tc := range []struct{ raw, clean string }{{"test\u0001 München", "test München"}, {"renamed", "renamed"}} {
		gauges := collect(tc.raw)
		names := filterOrgObservations(gauges, org.ID, telemetry.MetricWorkspaceInfo)
		if len(names) != 1 || names[0].Scope != telemetry.ScopeWorkspace || names[0].WorkspaceID != "ws-primary" ||
			names[0].ProjectID != "prj-a" || names[0].Value != 1 || attrOf(names[0], "workspace_name") != tc.clean {
			t.Fatalf("want one workspace with current name %q, got %+v", tc.clean, names)
		}
		for id, want := range map[string]string{"prj-a": "Default Project", "prj-b": "Équipe test"} {
			if v, ok := countAt(gauges, telemetry.MetricProjectInfo, telemetry.ScopeProject, id, map[string]string{"project_name": want}); !ok || v != 1 {
				t.Errorf("missing project info for %q with name %q", id, want)
			}
		}
		if ws, project := coll.LookupNames(org.ID, "", "ws-primary"); ws != tc.clean || project != "Default Project" {
			t.Errorf("log lookup returned (%q, %q)", ws, project)
		}
		if ws, project := coll.LookupNames(org.ID, "prj-b", ""); ws != "" || project != "Équipe test" {
			t.Errorf("project-only log lookup returned (%q, %q)", ws, project)
		}
		if ws, project := coll.LookupNames("org-other", "prj-a", "ws-primary"); ws != "" || project != "" {
			t.Errorf("names leaked across organisations: (%q, %q)", ws, project)
		}
	}
	if names := filterOrgObservations(collect("https://invalid.example/source"), org.ID, telemetry.MetricWorkspaceInfo); len(names) != 0 {
		t.Fatalf("unsafe name in workspace info: %+v", names)
	}
	if ws, _ := coll.LookupNames(org.ID, "", "ws-primary"); ws != "" {
		t.Errorf("unsafe name returned by log lookup: %q", ws)
	}
	org.Signals.Names.Metrics = new(false)
	gauges := collect("internal")
	for _, g := range gauges {
		if g.Instrument == telemetry.MetricWorkspaceInfo || g.Instrument == telemetry.MetricProjectInfo ||
			attrOf(g, "workspace_name") != "" || attrOf(g, "project_name") != "" {
			t.Fatalf("name exported after opting out: %+v", g)
		}
	}
	assertAllResourceGauge(t, gauges, org.ID, telemetry.ScopeWorkspace, "prj-a", "ws-primary", 11)
	org.Signals.Names.Metrics = new(true)
	org.Signals.WorkspaceDetail.Metrics = new(false)
	gauges = collect("internal")
	if len(filterOrgObservations(gauges, org.ID, telemetry.MetricResourceAllCount)) != 0 || !hasWorkspaceMetric(gauges, telemetry.MetricWorkspaceInfo, "ws-primary") {
		t.Fatal("workspace detail opt-out must suppress totals and preserve names")
	}
	assertResourceGauge(t, gauges, org.ID, telemetry.ScopeWorkspace, "prj-a", "ws-primary", 3)
}

func TestAllNullAndEmptyOrganizationResourceCounts(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)

	mock := newSyntheticInventoryServer()
	// Case 1: workspaces exist, all have null resource counts -> omit MetricResourceCount completely.
	mock.workspaces = []syntheticWorkspace{
		{ID: "ws-null-1", ProjectID: "prj-a", ExecutionMode: "remote", Locked: false, ResourceCount: nil},
		{ID: "ws-null-2", ProjectID: "prj-a", ExecutionMode: "local", Locked: true, ResourceCount: nil},
	}
	ts := httptest.NewServer(mock)
	defer ts.Close()

	store, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	coll, err := inventory.NewCollector(inventory.Config{Writer: store, Clock: clk.Now})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "synth-org", ID: "org-synth-1", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk, 1)

	if _, err := coll.Collect(context.Background(), org, client); err != nil {
		t.Fatalf("Collect(all null): %v", err)
	}
	rvNull := store.ReadAt(start)
	for _, metric := range []string{telemetry.MetricResourceCount, telemetry.MetricResourceAllCount} {
		if resObs := filterOrgObservations(rvNull.Gauges, "org-synth-1", metric); len(resObs) != 0 {
			t.Fatalf("all workspaces have null counts, got %+v", resObs)
		}
	}
	if wsObs := filterOrgObservations(rvNull.Gauges, "org-synth-1", telemetry.MetricWorkspaceCount); len(wsObs) == 0 {
		t.Fatal("expected MetricWorkspaceCount observations even when resource counts are null")
	}

	// Case 2: genuinely empty organization (0 workspaces) -> explicit 0 org rollups.
	mock.setWorkspaces(nil)
	t2 := start.Add(5 * time.Minute)
	clk.Set(t2)
	if _, err := coll.Collect(context.Background(), org, client); err != nil {
		t.Fatalf("Collect(empty): %v", err)
	}
	rvEmpty := store.ReadAt(t2)
	for _, metric := range []string{telemetry.MetricResourceCount, telemetry.MetricResourceAllCount} {
		resObs := filterOrgObservations(rvEmpty.Gauges, "org-synth-1", metric)
		if len(resObs) != 1 || resObs[0].Scope != telemetry.ScopeOrganization || resObs[0].Value != 0 {
			t.Fatalf("expected single explicit 0 org %s rollup for empty org, got %+v", metric, resObs)
		}
	}
	wsObs := filterOrgObservations(rvEmpty.Gauges, "org-synth-1", telemetry.MetricWorkspaceCount)
	if len(wsObs) != 1 || wsObs[0].Scope != telemetry.ScopeOrganization || wsObs[0].Value != 0 {
		t.Fatalf("expected single explicit 0 org MetricWorkspaceCount rollup for empty org, got %+v", wsObs)
	}
	exclObs := filterOrgObservations(rvEmpty.Gauges, "org-synth-1", telemetry.MetricCardinalityExcluded)
	if len(exclObs) != 1 || exclObs[0].Value != 0 {
		t.Fatalf("expected single explicit 0 MetricCardinalityExcluded for empty org, got %+v", exclObs)
	}
}

func TestMovedWorkspaceUpdatesProjectTotalsAtomically(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)

	mock := newSyntheticInventoryServer()
	mock.workspaces = []syntheticWorkspace{
		{ID: "ws-move", ProjectID: "prj-a", ExecutionMode: "remote", Locked: false, ResourceCount: intPtr(25)},
		{ID: "ws-stay", ProjectID: "prj-b", ExecutionMode: "remote", Locked: false, ResourceCount: intPtr(10)},
	}
	ts := httptest.NewServer(mock)
	defer ts.Close()

	store, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	coll, err := inventory.NewCollector(inventory.Config{Writer: store, Clock: clk.Now})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}
	org := config.OrganizationConfig{Name: "synth-org", ID: "org-synth-1", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk, 1)

	if _, err := coll.Collect(context.Background(), org, client); err != nil {
		t.Fatalf("Collect(tick 1): %v", err)
	}
	rv1 := store.ReadAt(start)
	assertResourceGauge(t, rv1.Gauges, "org-synth-1", telemetry.ScopeProject, "prj-a", "", 25)
	assertResourceGauge(t, rv1.Gauges, "org-synth-1", telemetry.ScopeProject, "prj-b", "", 10)
	assertResourceGauge(t, rv1.Gauges, "org-synth-1", telemetry.ScopeWorkspace, "prj-a", "ws-move", 25)

	// Move ws-move from prj-a to prj-b.
	mock.setWorkspaces([]syntheticWorkspace{
		{ID: "ws-move", ProjectID: "prj-b", ExecutionMode: "remote", Locked: false, ResourceCount: intPtr(25)},
		{ID: "ws-stay", ProjectID: "prj-b", ExecutionMode: "remote", Locked: false, ResourceCount: intPtr(10)},
	})
	t2 := start.Add(5 * time.Minute)
	clk.Set(t2)
	if _, err := coll.Collect(context.Background(), org, client); err != nil {
		t.Fatalf("Collect(tick 2): %v", err)
	}

	rv2 := store.ReadAt(t2)
	// prj-a now has 0 workspaces -> no stale prj-a gauges anywhere.
	if hasProjectMetric(rv2.Gauges, telemetry.MetricWorkspaceCount, "prj-a") ||
		hasProjectMetric(rv2.Gauges, telemetry.MetricResourceCount, "prj-a") {
		t.Fatalf("stale prj-a rollup remained after workspace moved out: %+v", rv2.Gauges)
	}
	for _, g := range rv2.Gauges {
		if g.Scope == telemetry.ScopeWorkspace && g.WorkspaceID == "ws-move" && g.ProjectID != "prj-b" {
			t.Fatalf("stale workspace project label on ws-move: %+v", g)
		}
	}
	assertResourceGauge(t, rv2.Gauges, "org-synth-1", telemetry.ScopeProject, "prj-b", "", 35)
	assertResourceGauge(t, rv2.Gauges, "org-synth-1", telemetry.ScopeWorkspace, "prj-b", "ws-move", 25)
	assertWorkspaceCountGauge(t, rv2.Gauges, "org-synth-1", telemetry.ScopeProject, "prj-b", "remote", "unlocked", 2)
}

func TestFailedFinalPagePreservesPreviousGenerationAndCoverage(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)

	srv, ts, err := fixture.StartTestServer(fixture.Options{
		Clock:           clk,
		DefaultPageSize: 3, // 5 workspaces -> 2 pages.
		ValidTokens:     []string{"synthetic-inventory-token"},
	})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	defer ts.Close()

	store, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	coll, err := inventory.NewCollector(inventory.Config{Writer: store, Clock: clk.Now})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "example-org", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk, 1)

	ctx := context.Background()
	if _, err := coll.Collect(ctx, org, client); err != nil {
		t.Fatalf("Collect(tick 1): %v", err)
	}
	rv1 := store.ReadAt(start)
	assertResourceGauge(t, rv1.Gauges, "org-example-01", telemetry.ScopeOrganization, "", "", 186)

	// Inject 503 on page 2 of workspaces list (the final page).
	srv.AddFault(fixture.FaultRule{
		Route: "/api/v2/organizations/example-org/workspaces",
		Page:  2,
		Kind:  fixture.FaultServiceUnavailable,
	})

	t2 := start.Add(5 * time.Minute)
	clk.Set(t2)
	_, err = coll.Collect(ctx, org, client)
	if err == nil || !transport.IsTransient(err) {
		t.Fatalf("expected transient error on page 2 503, got %v", err)
	}

	// Verify previous totals are intact and unavailable coverage is surfaced!
	rv2 := store.ReadAt(t2)
	assertResourceGauge(t, rv2.Gauges, "org-example-01", telemetry.ScopeOrganization, "", "", 186)
	assertResourceGauge(t, rv2.Gauges, "org-example-01", telemetry.ScopeProject, "prj-platform-01", "", 68)
	assertResourceGauge(t, rv2.Gauges, "org-example-01", telemetry.ScopeProject, "prj-app-02", "", 118)

	if len(rv2.Partitions) != 1 {
		t.Fatalf("expected 1 partition status, got %d", len(rv2.Partitions))
	}
	ps := rv2.Partitions[0]
	if ps.Coverage != snapshot.CoverageUnavailable || ps.ReportedCoverage != snapshot.CoverageUnavailable ||
		!ps.LastSuccessAt.Equal(start) || !ps.LastAttemptAt.Equal(t2) || ps.Generation != 1 || ps.LastError == "" {
		t.Fatalf("unexpected partition status after failed page 2: %+v", ps)
	}
	assertCollectionStatus(t, rv2.Gauges, "org-example-01", "inventory", snapshot.CoverageUnavailable, 1)
	assertCollectionStatus(t, rv2.Gauges, "org-example-01", "inventory", snapshot.CoverageHealthy, 0)

	// Provider.Snapshot still preserves tick 1 inventory.
	snap, ok := coll.Snapshot("example-org")
	if !ok || !snap.CollectedAt.Equal(start) || len(snap.Workspaces) != 5 {
		t.Fatalf("expected preserved snapshot from tick 1, got ok=%v snap=%+v", ok, snap)
	}
}

func TestDeniedOrgRecordsCoverageDeniedAndSuspendsSchedulerJob(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)

	srv, ts, err := fixture.StartTestServer(fixture.Options{
		Clock:       clk,
		ValidTokens: []string{"synthetic-inventory-token"},
	})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	defer ts.Close()

	srv.AddFault(fixture.FaultRule{
		Route: "/api/v2/organizations/example-org",
		Kind:  fixture.FaultForbidden,
	})

	store, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	coll, err := inventory.NewCollector(inventory.Config{
		Writer:                    store,
		Interval:                  5 * time.Minute,
		CapabilityRecheckInterval: 1 * time.Hour,
		Clock:                     clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	sched, err := scheduler.New(scheduler.Config{
		Workers:                   2,
		InitialJitter:             scheduler.NoJitter,
		CapabilityRecheckInterval: 1 * time.Hour,
		Clock:                     clk,
		Rand:                      scheduler.ZeroRand,
		ClassifyError:             schedule.ClassifyError,
	})
	if err != nil {
		t.Fatalf("scheduler.New: %v", err)
	}

	org := config.OrganizationConfig{
		Name:   "example-org",
		ID:     "org-example-01",
		APIURL: ts.URL,
	}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk, 1)

	if err := sched.Register(coll.Job(org, client, inventory.WithJobMaxJitter(scheduler.NoJitter))); err != nil {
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
		return len(st.Jobs) == 1 && st.Jobs[0].TotalRuns == 1 && st.Jobs[0].State == scheduler.JobStateSuspended
	})

	st := sched.Stats()
	js := st.Jobs[0]
	if js.LastErrorClass != scheduler.ErrorDenied || !js.SuspendedUntil.Equal(start.Add(1*time.Hour)) {
		t.Fatalf("unexpected suspended job status: %+v", js)
	}

	rvDenied := store.ReadAt(clk.Now())
	if len(rvDenied.Partitions) != 1 || rvDenied.Partitions[0].Coverage != snapshot.CoverageDenied {
		t.Fatalf("expected CoverageDenied partition status, got %+v", rvDenied.Partitions)
	}
	if len(filterOrgObservations(rvDenied.Gauges, "org-example-01", telemetry.MetricWorkspaceCount)) != 0 ||
		len(filterOrgObservations(rvDenied.Gauges, "org-example-01", telemetry.MetricResourceCount)) != 0 {
		t.Fatalf("expected no fabricated zeros when org is denied, got %+v", rvDenied.Gauges)
	}
	assertCollectionStatus(t, rvDenied.Gauges, "org-example-01", "inventory", snapshot.CoverageDenied, 1)

	// Advance 30 minutes: suspended job must NOT run again.
	clk.Advance(30 * time.Minute)
	if runs := sched.Stats().Jobs[0].TotalRuns; runs != 1 {
		t.Fatalf("expected job to stay suspended at +30m, got %d runs", runs)
	}

	// Restore access and advance to +1h capability recheck.
	srv.ClearFaults()
	clk.Advance(30 * time.Minute)
	waitUntil(t, ctx, func() bool {
		st := sched.Stats()
		return st.Jobs[0].TotalSuccesses == 1 && st.Jobs[0].State == scheduler.JobStateIdle
	})

	rvHealthy := store.ReadAt(clk.Now())
	assertResourceGauge(t, rvHealthy.Gauges, "org-example-01", telemetry.ScopeOrganization, "", "", 186)
	assertCollectionStatus(t, rvHealthy.Gauges, "org-example-01", "inventory", snapshot.CoverageHealthy, 1)
}

func TestCardinalityLimitAndExplorerSuspensionRecovery(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)

	srv, ts, err := fixture.StartTestServer(fixture.Options{
		Clock:       clk,
		ValidTokens: []string{"synthetic-inventory-token"},
	})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	defer ts.Close()

	srv.SetExplorerDenied(true)

	store, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	limit := 2
	coll, err := inventory.NewCollector(inventory.Config{
		Writer:                    store,
		WorkspaceLimit:            &limit,
		CapabilityRecheckInterval: 1 * time.Hour,
		Clock:                     clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "example-org", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk, 1)
	ctx := context.Background()

	// Tick 1: Explorer returns 403. Admission caps workspace series at 2.
	inv1, err := coll.Collect(ctx, org, client)
	if err != nil {
		t.Fatalf("Collect(tick 1): %v", err)
	}
	if inv1.Admission.TotalCount != 5 || inv1.Admission.AdmittedCount != 2 || inv1.Admission.ExcludedCount != 3 {
		t.Fatalf("unexpected admission: %+v", inv1.Admission)
	}
	rv1 := store.ReadAt(start)
	// Complete org & project rollups stay intact even with limit=2.
	assertAllResourceGauge(t, rv1.Gauges, "org-example-01", telemetry.ScopeOrganization, "", "", 186)
	assertAllResourceGauge(t, rv1.Gauges, "org-example-01", telemetry.ScopeProject, "prj-platform-01", "", 68)
	assertAllResourceGauge(t, rv1.Gauges, "org-example-01", telemetry.ScopeProject, "prj-app-02", "", 118)

	var wsScopeCount int
	var excludedVal float64
	for _, g := range rv1.Gauges {
		if g.Instrument == telemetry.MetricWorkspaceCount && g.Scope == telemetry.ScopeWorkspace {
			wsScopeCount++
			if !inv1.Admission.IsAdmitted(g.WorkspaceID) {
				t.Fatalf("unadmitted workspace %q leaked to workspace scope", g.WorkspaceID)
			}
		}
		if g.Instrument == telemetry.MetricCardinalityExcluded {
			excludedVal = g.Value
		}
	}
	if wsScopeCount != 2 || excludedVal != 3 {
		t.Fatalf("wsScopeCount=%d excludedVal=%v, want 2 and 3", wsScopeCount, excludedVal)
	}
	for id, ws := range inv1.Workspaces {
		for _, metric := range []string{telemetry.MetricWorkspaceInfo, telemetry.MetricResourceAllCount} {
			if hasWorkspaceMetric(rv1.Gauges, metric, id) != inv1.Admission.IsAdmitted(id) {
				t.Errorf("%s ignored workspace limit for %q", metric, id)
			}
		}
		if name, project := coll.LookupNames(inv1.OrganizationID, "", id); name != ws.Name || project != inv1.Projects[ws.ProjectID].Name {
			t.Errorf("log lookup skipped %q outside metric admission", id)
		}
	}

	explorerHitsAfterTick1 := srv.Accounting().RouteCount("/api/v2/organizations/{organization_name}/explorer")

	// Tick 2 at +5m: Explorer must remain suspended (no new Explorer HTTP calls).
	clk.Advance(5 * time.Minute)
	inv2, err := coll.Collect(ctx, org, client)
	if err != nil {
		t.Fatalf("Collect(tick 2): %v", err)
	}
	if inv2.ExplorerAvailable {
		t.Fatal("expected ExplorerAvailable = false during suspension window")
	}
	if hits := srv.Accounting().RouteCount("/api/v2/organizations/{organization_name}/explorer"); hits != explorerHitsAfterTick1 {
		t.Fatalf("expected 0 Explorer requests during suspension, got %d new hits", hits-explorerHitsAfterTick1)
	}

	// Re-enable Explorer and advance past 1h recheck -> Explorer probes and recovers.
	srv.SetExplorerDenied(false)
	clk.Advance(55 * time.Minute)
	inv3, err := coll.Collect(ctx, org, client)
	if err != nil {
		t.Fatalf("Collect(tick 3): %v", err)
	}
	if !inv3.ExplorerAvailable {
		t.Fatal("expected ExplorerAvailable = true after capability recheck")
	}
	rv3 := store.ReadAt(clk.Now())
	assertResourceGauge(t, rv3.Gauges, "org-example-01", telemetry.ScopeOrganization, "", "", 186)
	assertResourceGauge(t, rv3.Gauges, "org-example-01", telemetry.ScopeProject, "prj-platform-01", "", 68)
	assertResourceGauge(t, rv3.Gauges, "org-example-01", telemetry.ScopeProject, "prj-app-02", "", 118)
}

func TestProjectsDeniedPublishesPartialCoverage(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)

	srv, ts, err := fixture.StartTestServer(fixture.Options{
		Clock:       clk,
		ValidTokens: []string{"synthetic-inventory-token"},
	})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	defer ts.Close()

	srv.AddFault(fixture.FaultRule{
		Route: "/api/v2/organizations/example-org/projects",
		Kind:  fixture.FaultForbidden,
	})

	store, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	coll, err := inventory.NewCollector(inventory.Config{Writer: store, Clock: clk.Now})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "example-org", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk, 1)
	inv, err := coll.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect(projects denied): %v", err)
	}
	if inv.Capabilities["projects"] {
		t.Fatal("expected Capabilities[projects] = false")
	}
	if len(inv.Projects) != 0 || len(inv.Workspaces) != 5 {
		t.Fatalf("unexpected projects/workspaces counts: %d/%d", len(inv.Projects), len(inv.Workspaces))
	}
	rv := store.ReadAt(start)
	if len(rv.Partitions) != 1 || rv.Partitions[0].Coverage != snapshot.CoveragePartial {
		t.Fatalf("expected CoveragePartial, got %+v", rv.Partitions)
	}
	assertCollectionStatus(t, rv.Gauges, "org-example-01", "inventory", snapshot.CoveragePartial, 1)
}

func TestSafetyInvariantsConcurrencyAndExplorer404Fallback(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)

	srv, ts, err := fixture.StartTestServer(fixture.Options{
		Clock:       clk,
		ValidTokens: []string{"synthetic-inventory-token"},
	})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	defer ts.Close()

	// 404 on Explorer must be treated as hidden/unavailable and fall back cleanly.
	srv.AddFault(fixture.FaultRule{
		Route: "/api/v2/organizations/{organization_name}/explorer",
		Kind:  fixture.FaultNotFound,
	})

	store, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	coll, err := inventory.NewCollector(inventory.Config{Writer: store, Clock: clk.Now})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{
		Name:   "example-org",
		Alias:  "primary-alias",
		APIURL: ts.URL,
	}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk, 1)

	ctx := context.Background()
	inv, err := coll.Collect(ctx, org, client)
	if err != nil {
		t.Fatalf("Collect(explorer 404): %v", err)
	}
	if inv.ExplorerAvailable || inv.Capabilities["explorer"] {
		t.Fatal("expected ExplorerAvailable = false when Explorer returns 404")
	}
	if _, ok := coll.Snapshot("primary-alias"); !ok {
		t.Fatal("expected Snapshot lookup by alias to succeed")
	}
	if _, ok := coll.Snapshot("example-org"); !ok {
		t.Fatal("expected Snapshot lookup by organization name to succeed")
	}

	// Verify all emitted gauges pass catalogue validation and contain zero forbidden keys.
	cat := telemetry.DefaultCatalogue()
	rv := store.ReadAt(start)
	for _, g := range rv.Gauges {
		if err := cat.ValidateObservation(g); err != nil {
			t.Fatalf("invalid observation %+v: %v", g, err)
		}
		for _, a := range g.AllAttributes() {
			if telemetry.IsForbiddenAttributeKey(a.Key) {
				t.Fatalf("forbidden OTLP attribute %q on %s", a.Key, g.Instrument)
			}
		}
		promLabels, err := g.PrometheusLabels()
		if err != nil {
			t.Fatalf("PrometheusLabels: %v", err)
		}
		for _, a := range promLabels {
			if telemetry.IsForbiddenAttributeKey(a.Key) {
				t.Fatalf("forbidden Prometheus label %q on %s", a.Key, g.Instrument)
			}
		}
	}

	// Verify concurrent Snapshot reads and Collect calls remain race-free.
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 10 {
				if snap, ok := coll.Snapshot("primary-alias"); ok {
					_ = len(snap.Workspaces)
					_, _ = coll.LookupNames(snap.OrganizationID, "", "ws-ex-01")
				}
			}
		}()
	}
	for range 3 {
		if _, err := coll.Collect(ctx, org, client); err != nil {
			t.Fatalf("concurrent Collect: %v", err)
		}
	}
	wg.Wait()
}

func intPtr(v int) *int { return &v }

func filterOrgObservations(obs []telemetry.Observation, orgID, instrument string) []telemetry.Observation {
	var out []telemetry.Observation
	for _, o := range obs {
		if o.OrganizationID == orgID && o.Instrument == instrument {
			out = append(out, o)
		}
	}
	return out
}

func observationsEqual(a, b []telemetry.Observation) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Instrument != b[i].Instrument ||
			a[i].Scope != b[i].Scope ||
			a[i].OrganizationID != b[i].OrganizationID ||
			a[i].ProjectID != b[i].ProjectID ||
			a[i].WorkspaceID != b[i].WorkspaceID ||
			a[i].Value != b[i].Value ||
			!slices.Equal(a[i].Attributes, b[i].Attributes) {
			return false
		}
	}
	return true
}

func hasWorkspaceMetric(obs []telemetry.Observation, instrument, wsID string) bool {
	for _, o := range obs {
		if o.Instrument == instrument && o.Scope == telemetry.ScopeWorkspace && o.WorkspaceID == wsID {
			return true
		}
	}
	return false
}

func hasProjectMetric(obs []telemetry.Observation, instrument, projID string) bool {
	for _, o := range obs {
		if o.Instrument == instrument && o.Scope == telemetry.ScopeProject && o.ProjectID == projID {
			return true
		}
	}
	return false
}

func assertResourceGauge(t *testing.T, obs []telemetry.Observation, orgID string, scope telemetry.Scope, projID, wsID string, want float64) {
	t.Helper()
	assertResourceFamily(t, obs, telemetry.MetricResourceCount, orgID, scope, projID, wsID, want)
}

func assertAllResourceGauge(t *testing.T, obs []telemetry.Observation, orgID string, scope telemetry.Scope, projID, wsID string, want float64) {
	t.Helper()
	assertResourceFamily(t, obs, telemetry.MetricResourceAllCount, orgID, scope, projID, wsID, want)
}

func assertResourceFamily(t *testing.T, obs []telemetry.Observation, metric, orgID string, scope telemetry.Scope, projID, wsID string, want float64) {
	t.Helper()
	for _, o := range obs {
		if o.Instrument == metric &&
			o.OrganizationID == orgID &&
			o.Scope == scope &&
			o.ProjectID == projID &&
			o.WorkspaceID == wsID {
			if o.Value != want {
				t.Fatalf("%s (%s proj=%q ws=%q) = %v, want %v", metric, scope, projID, wsID, o.Value, want)
			}
			return
		}
	}
	t.Fatalf("missing %s (%s proj=%q ws=%q)", metric, scope, projID, wsID)
}

func assertWorkspaceCountGauge(t *testing.T, obs []telemetry.Observation, orgID string, scope telemetry.Scope, projID, mode, lock string, want float64) {
	t.Helper()
	for _, o := range obs {
		if o.Instrument == telemetry.MetricWorkspaceCount &&
			o.OrganizationID == orgID &&
			o.Scope == scope &&
			o.ProjectID == projID {
			attrs := o.AllAttributes()
			hasMode := slices.Contains(attrs, telemetry.Attribute{Key: telemetry.AttrExecutionMode, Value: mode})
			hasLock := slices.Contains(attrs, telemetry.Attribute{Key: telemetry.AttrLockState, Value: lock})
			if hasMode && hasLock {
				if o.Value != want {
					t.Fatalf("workspace.count (%s proj=%q mode=%s lock=%s) = %v, want %v", scope, projID, mode, lock, o.Value, want)
				}
				return
			}
		}
	}
	t.Fatalf("missing workspace.count (%s proj=%q mode=%s lock=%s)", scope, projID, mode, lock)
}

func assertCollectionStatus(t *testing.T, obs []telemetry.Observation, orgID, collector string, cov snapshot.Coverage, want float64) {
	t.Helper()
	for _, o := range obs {
		if o.Instrument == telemetry.MetricCollectionStatus && o.OrganizationID == orgID {
			attrs := o.AllAttributes()
			hasCol := slices.Contains(attrs, telemetry.Attribute{Key: telemetry.AttrCollector, Value: collector})
			hasCov := slices.Contains(attrs, telemetry.Attribute{Key: telemetry.AttrCoverage, Value: cov.String()})
			if hasCol && hasCov {
				if o.Value != want {
					t.Fatalf("collection.status (collector=%s coverage=%s) = %v, want %v", collector, cov, o.Value, want)
				}
				return
			}
		}
	}
	t.Fatalf("missing collection.status (collector=%s coverage=%s)", collector, cov)
}

func waitUntil(t *testing.T, ctx context.Context, pred func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if pred() {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("context canceled while waiting: %v", ctx.Err())
		case <-time.After(5 * time.Millisecond):
		}
	}
	t.Fatal("timed out waiting for condition")
}

type syntheticWorkspace struct {
	ID            string
	ProjectID     string
	ExecutionMode string
	Locked        bool
	ResourceCount *int
	// Extra holds additional workspace-list attributes (KPIs, settings).
	Extra map[string]any
}

type syntheticInventoryServer struct {
	mu             sync.RWMutex
	explorerDenied atomic.Bool
	workspaces     []syntheticWorkspace
}

func newSyntheticInventoryServer() *syntheticInventoryServer {
	return &syntheticInventoryServer{}
}

func (s *syntheticInventoryServer) setExplorerDenied(denied bool) {
	s.explorerDenied.Store(denied)
}

func (s *syntheticInventoryServer) setWorkspaces(ws []syntheticWorkspace) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.workspaces = slices.Clone(ws)
}

func (s *syntheticInventoryServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/vnd.api+json")

	switch r.URL.Path {
	case "/api/v2/organizations/synth-org":
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{
				"id":   "synth-org",
				"type": "organizations",
				"attributes": map[string]any{
					"external-id": "org-synth-1",
				},
			},
		})
	case "/api/v2/organizations/synth-org/projects":
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": []map[string]any{
				{"id": "prj-a", "type": "projects", "attributes": map[string]any{"name": "Default Project"}},
				{"id": "prj-b", "type": "projects", "attributes": map[string]any{"name": "Équipe\u0002 test"}},
			},
		})
	case "/api/v2/organizations/synth-org/explorer":
		if s.explorerDenied.Load() {
			w.WriteHeader(http.StatusForbidden)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"errors": []map[string]any{{"status": "403", "title": "Forbidden", "detail": "Explorer disabled"}},
			})
			return
		}
		s.mu.RLock()
		wsList := slices.Clone(s.workspaces)
		s.mu.RUnlock()
		rows := make([]map[string]any, 0, len(wsList))
		for _, ws := range wsList {
			// The Explorer reference shows a row ID distinct from the
			// workspace external ID. The inventory join must use the latter.
			rows = append(rows, map[string]any{
				"id":   "row-" + ws.ID,
				"type": "visibility-workspace",
				"attributes": map[string]any{
					"external-id":                 ws.ID,
					"current-rum-count":           ws.ResourceCount,
					"workspace-terraform-version": "1.9.8",
				},
			})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": rows})
	case "/api/v2/organizations/synth-org/workspaces":
		s.mu.RLock()
		wsList := slices.Clone(s.workspaces)
		s.mu.RUnlock()
		rows := make([]map[string]any, 0, len(wsList))
		for _, ws := range wsList {
			attrs := map[string]any{
				"execution-mode":    ws.ExecutionMode,
				"locked":            ws.Locked,
				"resource-count":    ws.ResourceCount,
				"terraform-version": "1.9.8",
			}
			for k, v := range ws.Extra {
				attrs[k] = v
			}
			rows = append(rows, map[string]any{
				"id":         ws.ID,
				"type":       "workspaces",
				"attributes": attrs,
				"relationships": map[string]any{
					"project": map[string]any{
						"data": map[string]any{"id": ws.ProjectID, "type": "projects"},
					},
				},
			})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": rows})
	default:
		w.WriteHeader(http.StatusNotFound)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"errors": []map[string]any{{"status": "404", "title": "Not Found"}},
		})
	}
}

func TestScheduledJobTimeoutRecordsUnavailableAndPreservesTotals(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)

	srv, err := fixture.NewServer(fixture.Options{
		Clock:       clk,
		ValidTokens: []string{"synthetic-inventory-token"},
	})
	if err != nil {
		t.Fatalf("fixture.NewServer: %v", err)
	}

	var blockWorkspaces atomic.Bool
	blockedEntered := make(chan struct{}, 2)

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if blockWorkspaces.Load() && r.URL.Path == "/api/v2/organizations/example-org/workspaces" {
			select {
			case blockedEntered <- struct{}{}:
			default:
			}
			<-r.Context().Done()
			return
		}
		srv.ServeHTTP(w, r)
	}))
	defer ts.Close()

	store, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	coll, err := inventory.NewCollector(inventory.Config{
		Writer:   store,
		Interval: 5 * time.Minute,
		Clock:    clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	sched, err := scheduler.New(scheduler.Config{
		Workers:       2,
		InitialJitter: scheduler.NoJitter,
		Backoff: scheduler.BackoffPolicy{
			Initial: 1 * time.Minute,
			Max:     5 * time.Minute,
			Factor:  2.0,
			Jitter:  0,
		},
		Clock:         clk,
		Rand:          scheduler.ZeroRand,
		ClassifyError: schedule.ClassifyError,
	})
	if err != nil {
		t.Fatalf("scheduler.New: %v", err)
	}

	org := config.OrganizationConfig{
		Name:   "example-org",
		ID:     "org-example-01",
		APIURL: ts.URL,
	}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk, 1)

	job := coll.Job(
		org,
		client,
		inventory.WithJobInterval(5*time.Minute),
		inventory.WithJobTimeout(10*time.Second),
		inventory.WithJobMaxJitter(scheduler.NoJitter),
	)
	if err := sched.Register(job); err != nil {
		t.Fatalf("Register: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := sched.Start(ctx); err != nil {
		t.Fatalf("sched.Start: %v", err)
	}
	defer sched.Stop()

	// Tick 1 succeeds at t0.
	waitUntil(t, ctx, func() bool {
		st := sched.Stats()
		return len(st.Jobs) == 1 && st.Jobs[0].TotalSuccesses == 1 && st.Jobs[0].State == scheduler.JobStateIdle
	})

	rv1 := store.ReadAt(clk.Now())
	assertResourceGauge(t, rv1.Gauges, "org-example-01", telemetry.ScopeOrganization, "", "", 186)
	assertCollectionStatus(t, rv1.Gauges, "org-example-01", "inventory", snapshot.CoverageHealthy, 1)

	// Block /workspaces on tick 2 and advance 5m to trigger the scheduled run.
	blockWorkspaces.Store(true)
	clk.Advance(5 * time.Minute)
	select {
	case <-blockedEntered:
	case <-ctx.Done():
		t.Fatal("timed out waiting for tick 2 to hit blocked /workspaces")
	}

	// Advance 10s to trigger WithJobTimeout(10s).
	clk.Advance(10 * time.Second)
	waitUntil(t, ctx, func() bool {
		st := sched.Stats()
		return st.Jobs[0].TotalRuns == 2 && st.Jobs[0].AbandonedScans == 1 && st.Jobs[0].State == scheduler.JobStateBackoff
	})

	// Per-run timeout MUST record CoverageUnavailable while preserving prior totals intact!
	rv2 := store.ReadAt(clk.Now())
	assertResourceGauge(t, rv2.Gauges, "org-example-01", telemetry.ScopeOrganization, "", "", 186)
	assertResourceGauge(t, rv2.Gauges, "org-example-01", telemetry.ScopeProject, "prj-platform-01", "", 68)
	assertResourceGauge(t, rv2.Gauges, "org-example-01", telemetry.ScopeProject, "prj-app-02", "", 118)

	if len(rv2.Partitions) != 1 {
		t.Fatalf("expected 1 partition status, got %d", len(rv2.Partitions))
	}
	ps := rv2.Partitions[0]
	wantAttemptAt := start.Add(5*time.Minute + 10*time.Second)
	if ps.Coverage != snapshot.CoverageUnavailable || ps.ReportedCoverage != snapshot.CoverageUnavailable ||
		!ps.LastSuccessAt.Equal(start) || !ps.LastAttemptAt.Equal(wantAttemptAt) || ps.Generation != 1 {
		t.Fatalf("unexpected partition status after job timeout: %+v", ps)
	}
	assertCollectionStatus(t, rv2.Gauges, "org-example-01", "inventory", snapshot.CoverageUnavailable, 1)
	assertCollectionStatus(t, rv2.Gauges, "org-example-01", "inventory", snapshot.CoverageHealthy, 0)
}

func TestJobCapabilityRecheckOverrideAppliesToExplorerSuspension(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)

	srv, ts, err := fixture.StartTestServer(fixture.Options{
		Clock:       clk,
		ValidTokens: []string{"synthetic-inventory-token"},
	})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	defer ts.Close()

	srv.SetExplorerDenied(true)

	store, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	// Collector defaults to 1h CapabilityRecheckInterval.
	coll, err := inventory.NewCollector(inventory.Config{
		Writer:                    store,
		Interval:                  1 * time.Minute,
		CapabilityRecheckInterval: 1 * time.Hour,
		Clock:                     clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	sched, err := scheduler.New(scheduler.Config{
		Workers:                   2,
		InitialJitter:             scheduler.NoJitter,
		CapabilityRecheckInterval: 1 * time.Hour,
		Clock:                     clk,
		Rand:                      scheduler.ZeroRand,
		ClassifyError:             schedule.ClassifyError,
	})
	if err != nil {
		t.Fatalf("scheduler.New: %v", err)
	}

	org := config.OrganizationConfig{
		Name:   "example-org",
		ID:     "org-example-01",
		APIURL: ts.URL,
	}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk, 1)

	// Override job recheck interval to 5m (much shorter than collector's 1h default).
	job := coll.Job(
		org,
		client,
		inventory.WithJobInterval(1*time.Minute),
		inventory.WithJobCapabilityRecheckInterval(5*time.Minute),
		inventory.WithJobMaxJitter(scheduler.NoJitter),
	)
	if err := sched.Register(job); err != nil {
		t.Fatalf("Register: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := sched.Start(ctx); err != nil {
		t.Fatalf("sched.Start: %v", err)
	}
	defer sched.Stop()

	// Tick 1 at t0: Explorer returns 403 -> suspended for 5m, fallback succeeds.
	waitUntil(t, ctx, func() bool {
		st := sched.Stats()
		return len(st.Jobs) == 1 && st.Jobs[0].TotalSuccesses == 1 && st.Jobs[0].State == scheduler.JobStateIdle
	})
	snap1, ok := coll.Snapshot("example-org")
	if !ok || snap1.ExplorerAvailable {
		t.Fatalf("expected ExplorerAvailable=false on tick 1, ok=%v snap=%+v", ok, snap1)
	}
	explorerHits := srv.Accounting().RouteCount("/api/v2/organizations/{organization_name}/explorer")

	// Restore Explorer on the server, then step through minutes 1..4: must stay suspended until +5m.
	srv.SetExplorerDenied(false)
	for step := 1; step <= 4; step++ {
		clk.Advance(1 * time.Minute)
		wantSuccess := uint64(step + 1)
		waitUntil(t, ctx, func() bool {
			st := sched.Stats()
			return st.Jobs[0].TotalSuccesses == wantSuccess && st.Jobs[0].State == scheduler.JobStateIdle
		})
		if hits := srv.Accounting().RouteCount("/api/v2/organizations/{organization_name}/explorer"); hits != explorerHits {
			t.Fatalf("tick %d (+%dm) probed Explorer before 5m override expired (hits %d -> %d)", step+1, step, explorerHits, hits)
		}
	}

	// Minute 5 (+5m): Explorer suspension expires per job override, probes and recovers!
	clk.Advance(1 * time.Minute)
	waitUntil(t, ctx, func() bool {
		st := sched.Stats()
		return st.Jobs[0].TotalSuccesses == 6 && st.Jobs[0].State == scheduler.JobStateIdle
	})
	snap6, ok := coll.Snapshot("example-org")
	if !ok || !snap6.ExplorerAvailable || !snap6.Capabilities["explorer"] {
		t.Fatalf("expected ExplorerAvailable=true at +5m per job recheck override, ok=%v snap=%+v", ok, snap6)
	}
}

// The immutable organisation ID is published as soon as the organisation
// metadata is read, before the scan finishes, so a scan that fails later
// (here on projects) still leaves the ID available to other collectors.
func TestResolvedOrganizationIDPublishedBeforeScanCompletes(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)

	srv, ts, err := fixture.StartTestServer(fixture.Options{
		Clock:       clk,
		ValidTokens: []string{"synthetic-inventory-token"},
	})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	defer ts.Close()
	srv.AddFault(fixture.FaultRule{
		Route: "/api/v2/organizations/example-org/projects",
		Kind:  fixture.FaultServiceUnavailable,
	})

	store, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	coll, err := inventory.NewCollector(inventory.Config{Writer: store, Clock: clk.Now})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}
	org := config.OrganizationConfig{Name: "example-org", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk, 1)

	if _, err := coll.Collect(context.Background(), org, client); err == nil {
		t.Fatal("Collect with failing projects: want an error")
	}
	if _, ok := coll.Snapshot("example-org"); ok {
		t.Fatal("no snapshot should be published by a failed first scan")
	}
	if got := coll.ResolvedOrganizationID("example-org"); got != "org-example-01" {
		t.Errorf("ResolvedOrganizationID = %q, want org-example-01", got)
	}
}

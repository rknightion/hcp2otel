package agents_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/promexporter"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/agents"
	"github.com/rknightion/hcp2otel/internal/terraform/fixture"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
	"github.com/rknightion/hcp2otel/internal/terraform/schedule"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

func mustExtendedCatalogue(t *testing.T) *telemetry.Catalogue {
	t.Helper()
	cat, err := telemetry.DefaultCatalogue().WithExtra(agents.ExtraInstruments()...)
	if err != nil {
		t.Fatalf("DefaultCatalogue().WithExtra(agents.ExtraInstruments()): %v", err)
	}
	return cat
}

func newTestClient(t *testing.T, origin, orgName string, clk *scheduler.FakeClock) *transport.Client {
	t.Helper()
	c, err := transport.NewClient(transport.ClientConfig{
		Origin:       origin,
		Organization: orgName,
		Principal:    "test-reader",
		AuthScope:    transport.AuthScopeAPI,
		Token:        config.NewSecret("synthetic-agents-token"),
		Clock:        clk,
		Sleep:        clk.Sleep,
		Retry: transport.RetryPolicy{
			MaxAttempts:       1,
			DisableRetryOn429: true,
		},
	})
	if err != nil {
		t.Fatalf("NewClient(%s): %v", orgName, err)
	}
	return c
}

func findGauge(t *testing.T, gauges []telemetry.Observation, instrument string, attrs ...telemetry.Attribute) (telemetry.Observation, bool) {
	t.Helper()
	for _, g := range gauges {
		if g.Instrument != instrument {
			continue
		}
		matched := true
		for _, want := range attrs {
			found := false
			for _, got := range g.Attributes {
				if got == want {
					found = true
					break
				}
			}
			if !found {
				matched = false
				break
			}
		}
		if matched {
			return g, true
		}
	}
	return telemetry.Observation{}, false
}

func mustGaugeValue(t *testing.T, gauges []telemetry.Observation, instrument string, attrs ...telemetry.Attribute) float64 {
	t.Helper()
	obs, ok := findGauge(t, gauges, instrument, attrs...)
	if !ok {
		t.Fatalf("expected gauge %s with attrs %+v, not found", instrument, attrs)
	}
	return obs.Value
}

func assertNoGauge(t *testing.T, gauges []telemetry.Observation, instrument string, attrs ...telemetry.Attribute) {
	t.Helper()
	if obs, ok := findGauge(t, gauges, instrument, attrs...); ok {
		t.Fatalf("expected gauge %s with attrs %+v to be omitted, got %v", instrument, attrs, obs.Value)
	}
}

type staticInventoryProvider struct {
	snapshots map[string]inventory.OrgInventory
}

func (s staticInventoryProvider) Snapshot(orgName string) (inventory.OrgInventory, bool) {
	inv, ok := s.snapshots[orgName]
	if !ok {
		return inventory.OrgInventory{}, false
	}
	return inv.Clone(), true
}

type staticQueuedProvider struct {
	byOrg map[string]map[string]int
}

func (s staticQueuedProvider) QueuedRunsByPool(orgName string) (map[string]int, bool) {
	m, ok := s.byOrg[orgName]
	return m, ok
}

type scriptedRouteResponse struct {
	status int
	body   any
}

func newScriptedJSONAPIServer(t *testing.T, routes map[string]scriptedRouteResponse) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := r.URL.RequestURI()
		resp, ok := routes[key]
		if !ok {
			resp, ok = routes[r.URL.Path]
		}
		if !ok {
			w.Header().Set("Content-Type", "application/vnd.api+json")
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"errors": []map[string]string{{"status": "404", "title": "Not Found", "detail": "missing route " + key}},
			})
			return
		}
		w.Header().Set("Content-Type", "application/vnd.api+json")
		w.WriteHeader(resp.status)
		_ = json.NewEncoder(w).Encode(resp.body)
	}))
}

func TestFixtureIntegrationAndPrometheusExposition(t *testing.T) {
	start := fixture.DefaultClockTime // 2026-12-12T12:00:00Z
	clk := scheduler.NewFakeClock(start)

	_, ts, err := fixture.StartTestServer(fixture.Options{
		Clock:       clk,
		ValidTokens: []string{"synthetic-agents-token"},
	})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	defer ts.Close()

	cat := mustExtendedCatalogue(t)
	store, err := snapshot.NewStore(
		snapshot.WithCatalogue(cat),
		snapshot.WithClock(clk.Now),
	)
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

	orgExample := config.OrganizationConfig{
		Name:   "example-org",
		APIURL: ts.URL,
	}
	client := newTestClient(t, ts.URL, orgExample.EffectiveName(), clk)

	ctx := context.Background()
	if _, err := invColl.Collect(ctx, orgExample, client); err != nil {
		t.Fatalf("inventory.Collect(example-org): %v", err)
	}

	agentsColl, err := agents.NewCollector(agents.Config{
		Writer:    store,
		Catalogue: cat,
		Inventory: invColl,
		Clock:     clk.Now,
	})
	if err != nil {
		t.Fatalf("agents.NewCollector: %v", err)
	}

	snap, err := agentsColl.Collect(ctx, orgExample, client)
	if err != nil {
		t.Fatalf("agents.Collect(example-org): %v", err)
	}

	if snap.OrganizationID != "org-example-01" {
		t.Fatalf("OrganizationID = %q, want org-example-01", snap.OrganizationID)
	}
	if snap.Coverage != snapshot.CoverageHealthy {
		t.Fatalf("Coverage = %q, want healthy", snap.Coverage)
	}
	if len(snap.Pools) != 2 {
		t.Fatalf("len(Pools) = %d, want 2", len(snap.Pools))
	}

	// apool-ex-01: agent-ex-01 (busy, 30s ago), agent-ex-02 (idle, 15s ago), agent-ex-03 (errored, 20m ago).
	// ws-ex-02 is agent-mode with CurrentRunStatus=planning -> 1 workspace, 0 queued runs.
	p1 := snap.Pools["apool-ex-01"]
	if !p1.AgentsReadable || p1.ConcurrencyLimit != nil {
		t.Fatalf("unexpected apool-ex-01 metadata: %+v", p1)
	}
	if p1.OnlineBusyCount != 1 || p1.OnlineIdleCount != 1 || p1.OfflineCount != 1 {
		t.Fatalf("apool-ex-01 counts: busy=%d idle=%d offline=%d, want 1/1/1", p1.OnlineBusyCount, p1.OnlineIdleCount, p1.OfflineCount)
	}
	if p1.LastContactAge == nil || *p1.LastContactAge != 15*time.Second {
		t.Fatalf("apool-ex-01 LastContactAge = %v, want 15s", p1.LastContactAge)
	}
	if p1.WorkspaceCount != 1 || p1.QueuedRuns != 0 || p1.Saturation == nil || *p1.Saturation != 0.5 {
		t.Fatalf("apool-ex-01 workspace/saturation = ws:%d queued:%d sat:%v, want 1/0/0.5", p1.WorkspaceCount, p1.QueuedRuns, p1.Saturation)
	}

	// apool-ex-02: agent-ex-04 (unknown, null ping), agent-ex-05 (exited, 2h ago) -> 0 online capacity, saturation omitted.
	p2 := snap.Pools["apool-ex-02"]
	if !p2.AgentsReadable || p2.OfflineCount != 2 || p2.OnlineIdleCount != 0 || p2.OnlineBusyCount != 0 {
		t.Fatalf("apool-ex-02 counts: %+v", p2)
	}
	if p2.LastContactAge == nil || *p2.LastContactAge != 2*time.Hour {
		t.Fatalf("apool-ex-02 LastContactAge = %v, want 2h", p2.LastContactAge)
	}
	if p2.Saturation != nil {
		t.Fatalf("apool-ex-02 Saturation = %v, want nil when online capacity is 0", *p2.Saturation)
	}

	rv := store.ReadAt(start)
	pool1Attr := telemetry.Attribute{Key: telemetry.AttrPool, Value: "apool-ex-01"}
	pool2Attr := telemetry.Attribute{Key: telemetry.AttrPool, Value: "apool-ex-02"}

	if got := mustGaugeValue(t, rv.Gauges, telemetry.MetricAgentCount, pool1Attr, telemetry.Attribute{Key: telemetry.AttrStatus, Value: "busy"}); got != 1 {
		t.Fatalf("apool-ex-01 busy = %v, want 1", got)
	}
	if got := mustGaugeValue(t, rv.Gauges, telemetry.MetricAgentCount, pool1Attr, telemetry.Attribute{Key: telemetry.AttrStatus, Value: "idle"}); got != 1 {
		t.Fatalf("apool-ex-01 idle = %v, want 1", got)
	}
	if got := mustGaugeValue(t, rv.Gauges, telemetry.MetricAgentCount, pool1Attr, telemetry.Attribute{Key: telemetry.AttrStatus, Value: "errored"}); got != 1 {
		t.Fatalf("apool-ex-01 errored = %v, want 1", got)
	}
	if got := mustGaugeValue(t, rv.Gauges, agents.MetricPoolIdleCapacity, pool1Attr); got != 1 {
		t.Fatalf("apool-ex-01 idle_capacity = %v, want 1", got)
	}
	if got := mustGaugeValue(t, rv.Gauges, agents.MetricPoolLastContactAge, pool1Attr); got != 15 {
		t.Fatalf("apool-ex-01 last_contact_age = %v, want 15", got)
	}
	if got := mustGaugeValue(t, rv.Gauges, agents.MetricPoolSaturation, pool1Attr); got != 0.5 {
		t.Fatalf("apool-ex-01 saturation = %v, want 0.5", got)
	}

	if got := mustGaugeValue(t, rv.Gauges, telemetry.MetricAgentCount, pool2Attr, telemetry.Attribute{Key: telemetry.AttrStatus, Value: "exited"}); got != 1 {
		t.Fatalf("apool-ex-02 exited = %v, want 1", got)
	}
	if got := mustGaugeValue(t, rv.Gauges, telemetry.MetricAgentCount, pool2Attr, telemetry.Attribute{Key: telemetry.AttrStatus, Value: "unknown"}); got != 1 {
		t.Fatalf("apool-ex-02 unknown = %v, want 1", got)
	}
	if got := mustGaugeValue(t, rv.Gauges, agents.MetricPoolOffline, pool2Attr); got != 2 {
		t.Fatalf("apool-ex-02 offline = %v, want 2", got)
	}
	assertNoGauge(t, rv.Gauges, agents.MetricPoolSaturation, pool2Attr)

	// Verify no sensitive IP addresses leaked into observations.
	for _, g := range rv.Gauges {
		for _, a := range g.Attributes {
			if strings.Contains(a.Key, "ip") || strings.Contains(a.Value, "192.0.2.") {
				t.Fatalf("sensitive IP attribute leaked into gauge: %+v", g)
			}
		}
	}

	// Verify Prometheus exposition with ExtraInstruments registered on the store.
	promColl, err := promexporter.NewCollector(store)
	if err != nil {
		t.Fatalf("promexporter.NewCollector: %v", err)
	}
	reg := prometheus.NewRegistry()
	if err := reg.Register(promColl); err != nil {
		t.Fatalf("prometheus Register: %v", err)
	}
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("prometheus Gather: %v", err)
	}
	foundSaturation := false
	for _, mf := range mfs {
		if mf.GetName() == "hcp_terraform_agent_pool_saturation_ratio" {
			foundSaturation = true
		}
	}
	if !foundSaturation {
		t.Fatal("expected hcp_terraform_agent_pool_saturation_ratio in Prometheus gather output")
	}

	// Verify sandbox-org (0 pools in fixture) completes cleanly with CoverageHealthy.
	orgSandbox := config.OrganizationConfig{
		Name:   "sandbox-org",
		APIURL: ts.URL,
	}
	clientSandbox := newTestClient(t, ts.URL, orgSandbox.EffectiveName(), clk)
	sbxSnap, err := agentsColl.Collect(ctx, orgSandbox, clientSandbox)
	if err != nil {
		t.Fatalf("agents.Collect(sandbox-org): %v", err)
	}
	if sbxSnap.OrganizationID != "org-sandbox-02" || len(sbxSnap.Pools) != 0 || sbxSnap.Coverage != snapshot.CoverageHealthy {
		t.Fatalf("unexpected sandbox snapshot: %+v", sbxSnap)
	}
}

func TestStaleLastPingAndNormalizedStatuses(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)

	srv := newScriptedJSONAPIServer(t, map[string]scriptedRouteResponse{
		"/api/v2/organizations/org-one/agent-pools": {
			status: http.StatusOK,
			body: map[string]any{
				"data": []map[string]any{
					{"id": "apool-1", "type": "agent-pools", "attributes": map[string]any{"name": "pool-one"}},
				},
			},
		},
		"/api/v2/agent-pools/apool-1/agents": {
			status: http.StatusOK,
			body: map[string]any{
				"data": []map[string]any{
					// Fresh idle -> online idle capacity.
					{"id": "ag-fresh-idle", "type": "agents", "attributes": map[string]any{"name": "a1", "status": "idle", "last-ping-at": "2026-12-12T11:58:00Z"}},
					// Stale idle (10m ago > 5m threshold) -> offline, NOT idle capacity!
					{"id": "ag-stale-idle", "type": "agents", "attributes": map[string]any{"name": "a2", "status": "idle", "last-ping-at": "2026-12-12T11:50:00Z"}},
					// Null ping busy -> stale/offline, NOT online busy!
					{"id": "ag-null-busy", "type": "agents", "attributes": map[string]any{"name": "a3", "status": "busy", "last-ping-at": nil}},
					// Fresh busy -> online busy.
					{"id": "ag-fresh-busy", "type": "agents", "attributes": map[string]any{"name": "a4", "status": "busy", "last-ping-at": "2026-12-12T11:59:30Z"}},
					// Exited, errored, and unrecognized status ("draining" -> "unknown").
					{"id": "ag-exited", "type": "agents", "attributes": map[string]any{"name": "a5", "status": "exited", "last-ping-at": "2026-12-12T11:59:00Z"}},
					{"id": "ag-errored", "type": "agents", "attributes": map[string]any{"name": "a6", "status": "errored", "last-ping-at": "2026-12-12T11:59:00Z"}},
					{"id": "ag-weird", "type": "agents", "attributes": map[string]any{"name": "a7", "status": "draining", "last-ping-at": "2026-12-12T11:59:00Z"}},
				},
			},
		},
	})
	defer srv.Close()

	cat := mustExtendedCatalogue(t)
	store, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	coll, err := agents.NewCollector(agents.Config{
		Writer:           store,
		Catalogue:        cat,
		OfflineThreshold: 5 * time.Minute,
		Clock:            clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "org-one", ID: "org-1", APIURL: srv.URL}
	client := newTestClient(t, srv.URL, org.EffectiveName(), clk)

	snap, err := coll.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}

	p := snap.Pools["apool-1"]
	if p.OnlineIdleCount != 1 || p.OnlineBusyCount != 1 {
		t.Fatalf("online counts = idle:%d busy:%d, want 1/1", p.OnlineIdleCount, p.OnlineBusyCount)
	}
	if p.OfflineCount != 5 || p.StaleContactCount != 2 {
		t.Fatalf("offline=%d stale=%d, want 5/2", p.OfflineCount, p.StaleContactCount)
	}
	if p.StatusCounts["idle"] != 2 || p.StatusCounts["busy"] != 2 || p.StatusCounts["exited"] != 1 || p.StatusCounts["errored"] != 1 || p.StatusCounts["unknown"] != 1 {
		t.Fatalf("unexpected StatusCounts: %+v", p.StatusCounts)
	}
	if p.LastContactAge == nil || *p.LastContactAge != 30*time.Second {
		t.Fatalf("LastContactAge = %v, want 30s", p.LastContactAge)
	}

	rv := store.ReadAt(now)
	poolAttr := telemetry.Attribute{Key: telemetry.AttrPool, Value: "apool-1"}
	if got := mustGaugeValue(t, rv.Gauges, agents.MetricPoolIdleCapacity, poolAttr); got != 1 {
		t.Fatalf("MetricPoolIdleCapacity = %v, want 1 (stale idle must not count as idle capacity)", got)
	}
	if got := mustGaugeValue(t, rv.Gauges, agents.MetricPoolOffline, poolAttr); got != 5 {
		t.Fatalf("MetricPoolOffline = %v, want 5", got)
	}
}

func TestEmptyPoolExplicitZeroVsDeniedPoolCoveragePartial(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)

	srv := newScriptedJSONAPIServer(t, map[string]scriptedRouteResponse{
		"/api/v2/organizations/org-vis/agent-pools": {
			status: http.StatusOK,
			body: map[string]any{
				"data": []map[string]any{
					{"id": "apool-empty", "type": "agent-pools", "attributes": map[string]any{"name": "empty-pool", "agent-count": 0}},
					{"id": "apool-denied", "type": "agent-pools", "attributes": map[string]any{"name": "denied-pool", "agent-count": 4}},
					{"id": "apool-hidden404", "type": "agent-pools", "attributes": map[string]any{"name": "hidden-pool", "agent-count": 2}},
				},
			},
		},
		"/api/v2/agent-pools/apool-empty/agents": {
			status: http.StatusOK,
			body:   map[string]any{"data": []any{}},
		},
		"/api/v2/agent-pools/apool-denied/agents": {
			status: http.StatusForbidden,
			body: map[string]any{
				"errors": []map[string]string{{"status": "403", "title": "Forbidden", "detail": "missing pool read"}},
			},
		},
		"/api/v2/agent-pools/apool-hidden404/agents": {
			status: http.StatusNotFound,
			body: map[string]any{
				"errors": []map[string]string{{"status": "404", "title": "Not Found"}},
			},
		},
	})
	defer srv.Close()

	cat := mustExtendedCatalogue(t)
	store, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	inv := staticInventoryProvider{
		snapshots: map[string]inventory.OrgInventory{
			"org-vis": {
				OrganizationID:    "org-vis-01",
				CollectedAt:       now,
				ExplorerAvailable: true,
				Workspaces: map[string]inventory.WorkspaceRecord{
					"ws-1": {ID: "ws-1", ExecutionMode: "agent", AgentPoolID: "apool-empty", CurrentRunStatus: "queued"},
					"ws-2": {ID: "ws-2", ExecutionMode: "agent", AgentPoolID: "apool-denied", CurrentRunStatus: "pending"},
				},
			},
		},
	}

	coll, err := agents.NewCollector(agents.Config{
		Writer:    store,
		Catalogue: cat,
		Inventory: inv,
		Clock:     clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "org-vis", ID: "org-vis-01", APIURL: srv.URL}
	client := newTestClient(t, srv.URL, org.EffectiveName(), clk)

	snap, err := coll.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}

	if snap.Coverage != snapshot.CoveragePartial {
		t.Fatalf("Coverage = %q, want partial", snap.Coverage)
	}
	if !slices.Equal(snap.PartialPools, []string{"apool-denied", "apool-hidden404"}) {
		t.Fatalf("PartialPools = %v, want [apool-denied apool-hidden404]", snap.PartialPools)
	}

	rv := store.ReadAt(now)
	emptyAttr := telemetry.Attribute{Key: telemetry.AttrPool, Value: "apool-empty"}
	deniedAttr := telemetry.Attribute{Key: telemetry.AttrPool, Value: "apool-denied"}
	hiddenAttr := telemetry.Attribute{Key: telemetry.AttrPool, Value: "apool-hidden404"}

	// Empty pool MUST publish explicit 0 across all AgentStatuses, plus 0 idle_capacity & offline.
	for _, st := range telemetry.AgentStatuses {
		if got := mustGaugeValue(t, rv.Gauges, telemetry.MetricAgentCount, emptyAttr, telemetry.Attribute{Key: telemetry.AttrStatus, Value: st}); got != 0 {
			t.Fatalf("apool-empty status %s = %v, want explicit 0", st, got)
		}
	}
	if got := mustGaugeValue(t, rv.Gauges, agents.MetricPoolIdleCapacity, emptyAttr); got != 0 {
		t.Fatalf("apool-empty idle_capacity = %v, want 0", got)
	}
	if got := mustGaugeValue(t, rv.Gauges, agents.MetricPoolOffline, emptyAttr); got != 0 {
		t.Fatalf("apool-empty offline = %v, want 0", got)
	}
	if got := mustGaugeValue(t, rv.Gauges, agents.MetricPoolQueuedRuns, emptyAttr); got != 1 {
		t.Fatalf("apool-empty queued_runs = %v, want 1", got)
	}
	// Empty pool has no last-ping-at and 0 online capacity -> omit last_contact_age and saturation.
	assertNoGauge(t, rv.Gauges, agents.MetricPoolLastContactAge, emptyAttr)
	assertNoGauge(t, rv.Gauges, agents.MetricPoolSaturation, emptyAttr)

	// Denied and hidden-404 pools MUST NOT fabricate 0s for agent counts, idle_capacity, offline, or saturation.
	for _, poolAttr := range []telemetry.Attribute{deniedAttr, hiddenAttr} {
		assertNoGauge(t, rv.Gauges, telemetry.MetricAgentCount, poolAttr)
		assertNoGauge(t, rv.Gauges, agents.MetricPoolIdleCapacity, poolAttr)
		assertNoGauge(t, rv.Gauges, agents.MetricPoolOffline, poolAttr)
		assertNoGauge(t, rv.Gauges, agents.MetricPoolLastContactAge, poolAttr)
		assertNoGauge(t, rv.Gauges, agents.MetricPoolSaturation, poolAttr)
	}
	// Inventory-derived queued_runs for denied pool is still known and reported!
	if got := mustGaugeValue(t, rv.Gauges, agents.MetricPoolQueuedRuns, deniedAttr); got != 1 {
		t.Fatalf("apool-denied queued_runs = %v, want 1", got)
	}

	// Verify collector status gauge shows partial=1.
	if got := mustGaugeValue(t, rv.Gauges, telemetry.MetricCollectionStatus,
		telemetry.Attribute{Key: telemetry.AttrCollector, Value: "agents"},
		telemetry.Attribute{Key: telemetry.AttrCoverage, Value: "partial"},
	); got != 1 {
		t.Fatalf("hcp2otel.collection.status{collector=agents,coverage=partial} = %v, want 1", got)
	}
}

func TestSharedPoolsDeduplicationAndUnknownLimits(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)

	srv := newScriptedJSONAPIServer(t, map[string]scriptedRouteResponse{
		// Pagination churn: page 1 and page 2 repeat apool-shared!
		"/api/v2/organizations/org-shared/agent-pools": {
			status: http.StatusOK,
			body: map[string]any{
				"data": []map[string]any{
					{"id": "apool-shared", "type": "agent-pools", "attributes": map[string]any{"name": "shared", "organization-scoped": true}},
				},
				"meta": map[string]any{"pagination": map[string]any{"current-page": 1, "next-page": 2}},
			},
		},
		"/api/v2/organizations/org-shared/agent-pools?page%5Bnumber%5D=2": {
			status: http.StatusOK,
			body: map[string]any{
				"data": []map[string]any{
					{"id": "apool-shared", "type": "agent-pools", "attributes": map[string]any{"name": "shared", "organization-scoped": true}},
					{"id": "apool-other", "type": "agent-pools", "attributes": map[string]any{"name": "other", "organization-scoped": false}},
				},
				"meta": map[string]any{"pagination": map[string]any{"current-page": 2, "next-page": nil}},
			},
		},
		// apool-other (sorted before apool-shared!) has ag-1 (busy) and ag-2 (idle) across 2 pages with duplicate ag-1.
		"/api/v2/agent-pools/apool-other/agents": {
			status: http.StatusOK,
			body: map[string]any{
				"data": []map[string]any{
					{"id": "ag-1", "type": "agents", "attributes": map[string]any{"name": "a1", "status": "busy", "last-ping-at": "2026-12-12T11:59:00Z"}},
				},
				"meta": map[string]any{"pagination": map[string]any{"current-page": 1, "next-page": 2}},
			},
		},
		"/api/v2/agent-pools/apool-other/agents?page%5Bnumber%5D=2": {
			status: http.StatusOK,
			body: map[string]any{
				"data": []map[string]any{
					// Duplicate ag-1 from page churn!
					{"id": "ag-1", "type": "agents", "attributes": map[string]any{"name": "a1", "status": "busy", "last-ping-at": "2026-12-12T11:59:00Z"}},
					{"id": "ag-2", "type": "agents", "attributes": map[string]any{"name": "a2", "status": "idle", "last-ping-at": "2026-12-12T11:59:30Z"}},
				},
				"meta": map[string]any{"pagination": map[string]any{"current-page": 2, "next-page": nil}},
			},
		},
		// apool-shared returns ag-2 again (already counted in org!) plus ag-3 (busy) and ag-4 (busy).
		"/api/v2/agent-pools/apool-shared/agents": {
			status: http.StatusOK,
			body: map[string]any{
				"data": []map[string]any{
					{"id": "ag-2", "type": "agents", "attributes": map[string]any{"name": "a2", "status": "idle", "last-ping-at": "2026-12-12T11:59:30Z"}},
					{"id": "ag-3", "type": "agents", "attributes": map[string]any{"name": "a3", "status": "busy", "last-ping-at": "2026-12-12T11:59:45Z"}},
					{"id": "ag-4", "type": "agents", "attributes": map[string]any{"name": "a4", "status": "busy", "last-ping-at": "2026-12-12T11:59:50Z"}},
				},
			},
		},
	})
	defer srv.Close()

	cat := mustExtendedCatalogue(t)
	store, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	// 4 agent-mode workspaces share apool-shared (2 queued/pending, 1 planning, 1 applied).
	// ws-remote is remote mode with stale AgentPoolID -> must be excluded from pool join!
	inv := staticInventoryProvider{
		snapshots: map[string]inventory.OrgInventory{
			"org-shared": {
				OrganizationID:    "org-shared-01",
				CollectedAt:       now,
				ExplorerAvailable: true,
				Workspaces: map[string]inventory.WorkspaceRecord{
					"ws-1":      {ID: "ws-1", ExecutionMode: "agent", AgentPoolID: "apool-shared", CurrentRunStatus: "queued"},
					"ws-2":      {ID: "ws-2", ExecutionMode: "agent", AgentPoolID: "apool-shared", CurrentRunStatus: "pending"},
					"ws-3":      {ID: "ws-3", ExecutionMode: "agent", AgentPoolID: "apool-shared", CurrentRunStatus: "planning"},
					"ws-4":      {ID: "ws-4", ExecutionMode: "agent", AgentPoolID: "apool-shared", CurrentRunStatus: "applied"},
					"ws-remote": {ID: "ws-remote", ExecutionMode: "remote", AgentPoolID: "apool-shared", CurrentRunStatus: "queued"},
				},
			},
		},
	}

	coll, err := agents.NewCollector(agents.Config{
		Writer:    store,
		Catalogue: cat,
		Inventory: inv,
		Clock:     clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "org-shared", ID: "org-shared-01", APIURL: srv.URL}
	client := newTestClient(t, srv.URL, org.EffectiveName(), clk)

	snap, err := coll.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}

	if snap.DuplicateAgentsSkipped != 2 {
		t.Fatalf("DuplicateAgentsSkipped = %d, want 2 (1 page dup + 1 cross-pool dup)", snap.DuplicateAgentsSkipped)
	}

	// Total unique agents across org: ag-1, ag-2 (in apool-other) + ag-3, ag-4 (in apool-shared) = 4.
	totalAgents := len(snap.Pools["apool-other"].Agents) + len(snap.Pools["apool-shared"].Agents)
	if totalAgents != 4 {
		t.Fatalf("total org agents = %d, want 4", totalAgents)
	}

	shared := snap.Pools["apool-shared"]
	if shared.ConcurrencyLimit != nil {
		t.Fatalf("ConcurrencyLimit = %v, want nil (unknown)", *shared.ConcurrencyLimit)
	}
	// Shared pool has 4 assigned workspaces, 2 queued runs, 2 busy online agents, 0 idle online agents.
	// Agent count MUST NOT be multiplied by 4 workspaces!
	if shared.OnlineBusyCount != 2 || shared.OnlineIdleCount != 0 {
		t.Fatalf("apool-shared online busy=%d idle=%d, want 2/0", shared.OnlineBusyCount, shared.OnlineIdleCount)
	}
	if shared.WorkspaceCount != 4 || shared.QueuedRuns != 2 {
		t.Fatalf("apool-shared workspaces=%d queued=%d, want 4/2", shared.WorkspaceCount, shared.QueuedRuns)
	}
	if shared.Saturation == nil || *shared.Saturation != 2.0 {
		t.Fatalf("apool-shared saturation = %v, want (2+2)/2 = 2.0", shared.Saturation)
	}

	rv := store.ReadAt(now)
	sharedAttr := telemetry.Attribute{Key: telemetry.AttrPool, Value: "apool-shared"}
	if got := mustGaugeValue(t, rv.Gauges, telemetry.MetricAgentCount, sharedAttr, telemetry.Attribute{Key: telemetry.AttrStatus, Value: "busy"}); got != 2 {
		t.Fatalf("apool-shared busy gauge = %v, want 2", got)
	}
	if got := mustGaugeValue(t, rv.Gauges, agents.MetricPoolIdleCapacity, sharedAttr); got != 0 {
		t.Fatalf("apool-shared idle_capacity = %v, want 0", got)
	}
	if got := mustGaugeValue(t, rv.Gauges, agents.MetricPoolWorkspaces, sharedAttr); got != 4 {
		t.Fatalf("apool-shared workspaces = %v, want 4", got)
	}
	if got := mustGaugeValue(t, rv.Gauges, agents.MetricPoolQueuedRuns, sharedAttr); got != 2 {
		t.Fatalf("apool-shared queued_runs = %v, want 2", got)
	}
	if got := mustGaugeValue(t, rv.Gauges, agents.MetricPoolSaturation, sharedAttr); got != 2.0 {
		t.Fatalf("apool-shared saturation = %v, want 2.0", got)
	}
}

func TestExplorerDeniedOmitsUnknownQueuedWorkAndQueuedProviderOverride(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)

	srv := newScriptedJSONAPIServer(t, map[string]scriptedRouteResponse{
		"/api/v2/organizations/org-q/agent-pools": {
			status: http.StatusOK,
			body: map[string]any{
				"data": []map[string]any{
					{"id": "apool-1", "type": "agent-pools", "attributes": map[string]any{"name": "pool-1"}},
				},
			},
		},
		"/api/v2/agent-pools/apool-1/agents": {
			status: http.StatusOK,
			body: map[string]any{
				"data": []map[string]any{
					{"id": "ag-1", "type": "agents", "attributes": map[string]any{"name": "a1", "status": "busy", "last-ping-at": "2026-12-12T11:59:50Z"}},
				},
			},
		},
	})
	defer srv.Close()

	cat := mustExtendedCatalogue(t)
	store, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	// Explorer denied -> CurrentRunID is set, CurrentRunStatus is empty (unknown).
	inv := staticInventoryProvider{
		snapshots: map[string]inventory.OrgInventory{
			"org-q": {
				OrganizationID:    "org-q-01",
				CollectedAt:       now,
				ExplorerAvailable: false,
				Workspaces: map[string]inventory.WorkspaceRecord{
					"ws-1": {ID: "ws-1", ExecutionMode: "agent", AgentPoolID: "apool-1", CurrentRunID: "run-123", CurrentRunStatus: ""},
				},
			},
		},
	}

	coll, err := agents.NewCollector(agents.Config{
		Writer:    store,
		Catalogue: cat,
		Inventory: inv,
		Clock:     clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "org-q", ID: "org-q-01", APIURL: srv.URL}
	client := newTestClient(t, srv.URL, org.EffectiveName(), clk)

	snap, err := coll.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if snap.Pools["apool-1"].QueuedWorkKnown {
		t.Fatal("expected QueuedWorkKnown = false when Explorer unavailable and CurrentRunStatus empty")
	}

	rv := store.ReadAt(now)
	poolAttr := telemetry.Attribute{Key: telemetry.AttrPool, Value: "apool-1"}
	assertNoGauge(t, rv.Gauges, agents.MetricPoolQueuedRuns, poolAttr)
	assertNoGauge(t, rv.Gauges, agents.MetricPoolSaturation, poolAttr)
	if got := mustGaugeValue(t, rv.Gauges, agents.MetricPoolWorkspaces, poolAttr); got != 1 {
		t.Fatalf("workspaces = %v, want 1", got)
	}

	// With QueuedWorkProvider supplying counts, queued_runs and saturation become known!
	collWithQueued, err := agents.NewCollector(agents.Config{
		Writer:     store,
		Catalogue:  cat,
		Inventory:  inv,
		QueuedWork: staticQueuedProvider{byOrg: map[string]map[string]int{"org-q": {"apool-1": 2}}},
		Clock:      clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector(queued): %v", err)
	}
	snap2, err := collWithQueued.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect(queued): %v", err)
	}
	if !snap2.Pools["apool-1"].QueuedWorkKnown || snap2.Pools["apool-1"].QueuedRuns != 2 {
		t.Fatalf("unexpected QueuedRuns with provider: %+v", snap2.Pools["apool-1"])
	}
	rv2 := store.ReadAt(now)
	if got := mustGaugeValue(t, rv2.Gauges, agents.MetricPoolQueuedRuns, poolAttr); got != 2 {
		t.Fatalf("queued_runs = %v, want 2", got)
	}
	if got := mustGaugeValue(t, rv2.Gauges, agents.MetricPoolSaturation, poolAttr); got != 3.0 {
		t.Fatalf("saturation = %v, want 3.0", got)
	}
}

func TestFailurePreservesPriorObservationsAndSchedulerJob(t *testing.T) {
	start := fixture.DefaultClockTime
	clk := scheduler.NewFakeClock(start)

	srv, ts, err := fixture.StartTestServer(fixture.Options{
		Clock:       clk,
		ValidTokens: []string{"synthetic-agents-token"},
	})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	defer ts.Close()

	cat := mustExtendedCatalogue(t)
	store, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	coll, err := agents.NewCollector(agents.Config{
		Writer:    store,
		Catalogue: cat,
		Clock:     clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "example-org", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk)

	job := coll.Job(org, client, agents.WithJobMaxJitter(scheduler.NoJitter))
	if job.Class != scheduler.ClassStandard {
		t.Fatalf("Job.Class = %q, want standard", job.Class)
	}
	if job.Interval != 2*time.Minute {
		t.Fatalf("Job.Interval = %v, want 2m", job.Interval)
	}

	// Register and run under scheduler.Scheduler with FakeClock.
	var runs atomic.Int32
	origRun := job.Run
	job.Run = func(ctx context.Context, rc scheduler.RunContext) error {
		err := origRun(ctx, rc)
		runs.Add(1)
		return err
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
	if err := sched.Register(job); err != nil {
		t.Fatalf("sched.Register: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := sched.Start(ctx); err != nil {
		t.Fatalf("sched.Start: %v", err)
	}
	defer sched.Stop()

	deadline := time.Now().Add(2 * time.Second)
	for runs.Load() < 1 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if runs.Load() < 1 {
		t.Fatal("expected initial scheduled agents run to complete")
	}

	// Inject 403 on agent-pools list: prior good observations must stay intact while coverage becomes denied.
	srv.AddFault(fixture.FaultRule{
		Route: "/api/v2/organizations/{organization_name}/agent-pools",
		Kind:  fixture.FaultForbidden,
	})

	clk.Advance(2 * time.Minute)
	deadline = time.Now().Add(2 * time.Second)
	for runs.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if runs.Load() < 2 {
		t.Fatal("expected second scheduled agents run to complete")
	}

	rv := store.ReadAt(clk.Now())
	pool1Attr := telemetry.Attribute{Key: telemetry.AttrPool, Value: "apool-ex-01"}
	if got := mustGaugeValue(t, rv.Gauges, telemetry.MetricAgentCount, pool1Attr, telemetry.Attribute{Key: telemetry.AttrStatus, Value: "busy"}); got != 1 {
		t.Fatalf("prior busy agent count = %v, want 1 preserved during denied failure", got)
	}
	if got := mustGaugeValue(t, rv.Gauges, telemetry.MetricCollectionStatus,
		telemetry.Attribute{Key: telemetry.AttrCollector, Value: "agents"},
		telemetry.Attribute{Key: telemetry.AttrCoverage, Value: "denied"},
	); got != 1 {
		t.Fatalf("expected denied coverage after /agent-pools 403, got %v", got)
	}
}

func TestSingleDeniedPoolDisappearedPoolTransientFailureAndDefaultCatalogue(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)

	// 1. Single-pool org with 403 on /agents reports CoveragePartial without fabricating 0.
	srvSingleDenied := newScriptedJSONAPIServer(t, map[string]scriptedRouteResponse{
		"/api/v2/organizations/org-single/agent-pools": {
			status: http.StatusOK,
			body: map[string]any{
				"data": []map[string]any{
					{"id": "apool-only", "type": "agent-pools", "attributes": map[string]any{"name": "only"}},
				},
			},
		},
		"/api/v2/agent-pools/apool-only/agents": {
			status: http.StatusForbidden,
			body: map[string]any{
				"errors": []map[string]string{{"status": "403", "title": "Forbidden"}},
			},
		},
	})
	defer srvSingleDenied.Close()

	cat := mustExtendedCatalogue(t)
	store1, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	coll1, err := agents.NewCollector(agents.Config{
		Writer:    store1,
		Catalogue: cat,
		Clock:     clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}
	org1 := config.OrganizationConfig{Name: "org-single", ID: "org-single-01", Alias: "single-alias", APIURL: srvSingleDenied.URL}
	client1 := newTestClient(t, srvSingleDenied.URL, org1.EffectiveName(), clk)

	snap1, err := coll1.Collect(context.Background(), org1, client1)
	if err != nil {
		t.Fatalf("Collect(single denied): %v", err)
	}
	if snap1.Coverage != snapshot.CoveragePartial {
		t.Fatalf("Coverage = %q, want partial", snap1.Coverage)
	}
	rv1 := store1.ReadAt(now)
	assertNoGauge(t, rv1.Gauges, telemetry.MetricAgentCount, telemetry.Attribute{Key: telemetry.AttrPool, Value: "apool-only"})

	// Verify Snapshot lookup works by both Alias and Name, and returns an isolated clone.
	if byAlias, ok := coll1.Snapshot("single-alias"); !ok || byAlias.OrganizationID != "org-single-01" {
		t.Fatalf("Snapshot(alias) failed: ok=%v snap=%+v", ok, byAlias)
	}
	byName, ok := coll1.Snapshot("org-single")
	if !ok {
		t.Fatal("Snapshot(name) returned false")
	}
	delete(byName.Pools, "apool-only")
	if checkAgain, ok := coll1.Snapshot("org-single"); !ok || len(checkAgain.Pools) != 1 {
		t.Fatal("expected Snapshot to return deep copy isolated from caller mutations")
	}

	// 2. DefaultCatalogue (without ExtraInstruments) + disappeared pool + transient 500 error preservation.
	var phase atomic.Int32
	srvDynamic := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.api+json")
		switch r.URL.Path {
		case "/api/v2/organizations/org-dyn/agent-pools":
			switch phase.Load() {
			case 0, 2:
				_ = json.NewEncoder(w).Encode(map[string]any{
					"data": []map[string]any{
						{"id": "apool-a", "type": "agent-pools", "attributes": map[string]any{"name": "a"}},
						{"id": "apool-b", "type": "agent-pools", "attributes": map[string]any{"name": "b"}},
					},
				})
			case 1:
				_ = json.NewEncoder(w).Encode(map[string]any{
					"data": []map[string]any{
						{"id": "apool-a", "type": "agent-pools", "attributes": map[string]any{"name": "a"}},
					},
				})
			}
		case "/api/v2/agent-pools/apool-a/agents":
			if phase.Load() == 2 {
				w.WriteHeader(http.StatusInternalServerError)
				_ = json.NewEncoder(w).Encode(map[string]any{"errors": []map[string]string{{"status": "500", "title": "Internal"}}})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": []map[string]any{
					{"id": "ag-a1", "type": "agents", "attributes": map[string]any{"name": "a1", "status": "idle", "last-ping-at": "2026-12-12T11:59:50Z"}},
				},
			})
		case "/api/v2/agent-pools/apool-b/agents":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": []map[string]any{
					{"id": "ag-b1", "type": "agents", "attributes": map[string]any{"name": "b1", "status": "busy", "last-ping-at": "2026-12-12T11:59:50Z"}},
				},
			})
		}
	}))
	defer srvDynamic.Close()

	storeDefault, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore(default): %v", err)
	}
	collDefault, err := agents.NewCollector(agents.Config{
		Writer: storeDefault,
		Clock:  clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector(default): %v", err)
	}
	orgDyn := config.OrganizationConfig{Name: "org-dyn", ID: "org-dyn-01", APIURL: srvDynamic.URL}
	clientDyn := newTestClient(t, srvDynamic.URL, orgDyn.EffectiveName(), clk)

	if _, err := collDefault.Collect(context.Background(), orgDyn, clientDyn); err != nil {
		t.Fatalf("Collect(phase 0): %v", err)
	}
	rvDyn0 := storeDefault.ReadAt(now)
	if got := mustGaugeValue(t, rvDyn0.Gauges, telemetry.MetricAgentCount,
		telemetry.Attribute{Key: telemetry.AttrPool, Value: "apool-b"},
		telemetry.Attribute{Key: telemetry.AttrStatus, Value: "busy"},
	); got != 1 {
		t.Fatalf("phase 0 apool-b busy = %v, want 1", got)
	}

	// Phase 1: apool-b disappears -> removed atomically on complete scan.
	phase.Store(1)
	clk.Advance(2 * time.Minute)
	if _, err := collDefault.Collect(context.Background(), orgDyn, clientDyn); err != nil {
		t.Fatalf("Collect(phase 1): %v", err)
	}
	rvDyn1 := storeDefault.ReadAt(clk.Now())
	assertNoGauge(t, rvDyn1.Gauges, telemetry.MetricAgentCount, telemetry.Attribute{Key: telemetry.AttrPool, Value: "apool-b"})

	// Phase 2: transient 500 on /agents -> returns error, preserves phase 1 apool-a observations, marks unavailable.
	phase.Store(2)
	clk.Advance(2 * time.Minute)
	if _, err := collDefault.Collect(context.Background(), orgDyn, clientDyn); err == nil {
		t.Fatal("expected error on transient 500")
	}
	rvDyn2 := storeDefault.ReadAt(clk.Now())
	if got := mustGaugeValue(t, rvDyn2.Gauges, telemetry.MetricAgentCount,
		telemetry.Attribute{Key: telemetry.AttrPool, Value: "apool-a"},
		telemetry.Attribute{Key: telemetry.AttrStatus, Value: "idle"},
	); got != 1 {
		t.Fatalf("phase 2 preserved apool-a idle = %v, want 1", got)
	}
	if got := mustGaugeValue(t, rvDyn2.Gauges, telemetry.MetricCollectionStatus,
		telemetry.Attribute{Key: telemetry.AttrCollector, Value: "agents"},
		telemetry.Attribute{Key: telemetry.AttrCoverage, Value: "unavailable"},
	); got != 1 {
		t.Fatalf("expected unavailable coverage on transient 500, got %v", got)
	}
}

func TestExplorerAvailableOmitsMissingWorkspaceRunStatus(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)

	srv := newScriptedJSONAPIServer(t, map[string]scriptedRouteResponse{
		"/api/v2/organizations/org-exp-partial/agent-pools": {
			status: http.StatusOK,
			body: map[string]any{
				"data": []map[string]any{
					{"id": "apool-1", "type": "agent-pools", "attributes": map[string]any{"name": "pool-1"}},
				},
			},
		},
		"/api/v2/agent-pools/apool-1/agents": {
			status: http.StatusOK,
			body: map[string]any{
				"data": []map[string]any{
					{"id": "ag-1", "type": "agents", "attributes": map[string]any{"name": "a1", "status": "busy", "last-ping-at": "2026-12-12T11:59:50Z"}},
				},
			},
		},
	})
	defer srv.Close()

	cat := mustExtendedCatalogue(t)
	store, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	// Explorer succeeded at org level (ExplorerAvailable: true), yet omitted ws-missing
	// so ws-missing has CurrentRunID from workspace relationship and empty CurrentRunStatus.
	inv := staticInventoryProvider{
		snapshots: map[string]inventory.OrgInventory{
			"org-exp-partial": {
				OrganizationID:    "org-exp-partial-01",
				CollectedAt:       now,
				ExplorerAvailable: true,
				Workspaces: map[string]inventory.WorkspaceRecord{
					"ws-known":   {ID: "ws-known", ExecutionMode: "agent", AgentPoolID: "apool-1", CurrentRunID: "run-1", CurrentRunStatus: "applied"},
					"ws-missing": {ID: "ws-missing", ExecutionMode: "agent", AgentPoolID: "apool-1", CurrentRunID: "run-2", CurrentRunStatus: ""},
				},
			},
		},
	}

	coll, err := agents.NewCollector(agents.Config{
		Writer:    store,
		Catalogue: cat,
		Inventory: inv,
		Clock:     clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "org-exp-partial", ID: "org-exp-partial-01", APIURL: srv.URL}
	client := newTestClient(t, srv.URL, org.EffectiveName(), clk)

	snap, err := coll.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}

	p := snap.Pools["apool-1"]
	if p.QueuedWorkKnown {
		t.Fatalf("expected QueuedWorkKnown = false when workspace has non-empty CurrentRunID and empty CurrentRunStatus, got %+v", p)
	}
	if p.Saturation != nil {
		t.Fatalf("expected Saturation = nil when queue status is unknown, got %v", *p.Saturation)
	}

	rv := store.ReadAt(now)
	poolAttr := telemetry.Attribute{Key: telemetry.AttrPool, Value: "apool-1"}
	if got := mustGaugeValue(t, rv.Gauges, agents.MetricPoolWorkspaces, poolAttr); got != 2 {
		t.Fatalf("workspaces = %v, want 2", got)
	}
	assertNoGauge(t, rv.Gauges, agents.MetricPoolQueuedRuns, poolAttr)
	assertNoGauge(t, rv.Gauges, agents.MetricPoolSaturation, poolAttr)
}

func TestStaleInventoryOmitsDemandAndDegradesCoverage(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.api+json")
		switch r.URL.Path {
		case "/api/v2/organizations/org-stale/agent-pools":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": []map[string]any{
					{"id": "apool-1", "type": "agent-pools", "attributes": map[string]any{"name": "pool-1"}},
				},
			})
		case "/api/v2/agent-pools/apool-1/agents":
			pingAt := clk.Now().UTC().Add(-15 * time.Second).Format(time.RFC3339)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": []map[string]any{
					{"id": "ag-1", "type": "agents", "attributes": map[string]any{"name": "a1", "status": "busy", "last-ping-at": pingAt}},
					{"id": "ag-2", "type": "agents", "attributes": map[string]any{"name": "a2", "status": "idle", "last-ping-at": pingAt}},
				},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	cat := mustExtendedCatalogue(t)
	store, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	// Inventory collected at 12:00:00Z and never refreshed.
	inv := staticInventoryProvider{
		snapshots: map[string]inventory.OrgInventory{
			"org-stale": {
				OrganizationID:    "org-stale-01",
				CollectedAt:       start,
				ExplorerAvailable: true,
				Workspaces: map[string]inventory.WorkspaceRecord{
					"ws-1": {ID: "ws-1", ExecutionMode: "agent", AgentPoolID: "apool-1", CurrentRunID: "run-1", CurrentRunStatus: "queued"},
					"ws-2": {ID: "ws-2", ExecutionMode: "agent", AgentPoolID: "apool-1", CurrentRunID: "run-2", CurrentRunStatus: "planning"},
				},
			},
		},
	}

	coll, err := agents.NewCollector(agents.Config{
		Writer:          store,
		Catalogue:       cat,
		Inventory:       inv,
		InventoryMaxAge: 15 * time.Minute,
		Clock:           clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "org-stale", ID: "org-stale-01", APIURL: srv.URL}
	client := newTestClient(t, srv.URL, org.EffectiveName(), clk)
	poolAttr := telemetry.Attribute{Key: telemetry.AttrPool, Value: "apool-1"}

	// Run 1 at 12:00:00Z: inventory is fresh -> demand and saturation are published, CoverageHealthy.
	snap1, err := coll.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect(fresh): %v", err)
	}
	if snap1.InventoryStale || snap1.Coverage != snapshot.CoverageHealthy {
		t.Fatalf("fresh collect: InventoryStale=%v Coverage=%q, want false/healthy", snap1.InventoryStale, snap1.Coverage)
	}
	rv1 := store.ReadAt(clk.Now())
	if got := mustGaugeValue(t, rv1.Gauges, agents.MetricPoolWorkspaces, poolAttr); got != 2 {
		t.Fatalf("fresh workspaces = %v, want 2", got)
	}
	if got := mustGaugeValue(t, rv1.Gauges, agents.MetricPoolQueuedRuns, poolAttr); got != 1 {
		t.Fatalf("fresh queued_runs = %v, want 1", got)
	}
	if got := mustGaugeValue(t, rv1.Gauges, agents.MetricPoolSaturation, poolAttr); got != 1.0 {
		t.Fatalf("fresh saturation = %v, want 1.0", got)
	}

	// Advance clock 16m (past 15m InventoryMaxAge) while agent endpoints keep succeeding.
	clk.Advance(16 * time.Minute)
	snap2, err := coll.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect(stale inventory): %v", err)
	}
	if !snap2.InventoryStale || snap2.Coverage != snapshot.CoveragePartial {
		t.Fatalf("stale collect: InventoryStale=%v Coverage=%q, want true/partial", snap2.InventoryStale, snap2.Coverage)
	}
	p2 := snap2.Pools["apool-1"]
	if p2.WorkspacesKnown || p2.QueuedWorkKnown || p2.Saturation != nil {
		t.Fatalf("expected stale inventory demand to be omitted, got %+v", p2)
	}

	rv2 := store.ReadAt(clk.Now())
	assertNoGauge(t, rv2.Gauges, agents.MetricPoolWorkspaces, poolAttr)
	assertNoGauge(t, rv2.Gauges, agents.MetricPoolQueuedRuns, poolAttr)
	assertNoGauge(t, rv2.Gauges, agents.MetricPoolSaturation, poolAttr)
	// Agent pool gauges remain fresh and coverage degrades to partial.
	if got := mustGaugeValue(t, rv2.Gauges, agents.MetricPoolIdleCapacity, poolAttr); got != 1 {
		t.Fatalf("stale-inv idle_capacity = %v, want 1", got)
	}
	if got := mustGaugeValue(t, rv2.Gauges, telemetry.MetricCollectionStatus,
		telemetry.Attribute{Key: telemetry.AttrCollector, Value: "agents"},
		telemetry.Attribute{Key: telemetry.AttrCoverage, Value: "partial"},
	); got != 1 {
		t.Fatalf("expected partial coverage when inventory is stale, got %v", got)
	}

	// Zero CollectedAt on inventory must also be treated as stale.
	invZero := staticInventoryProvider{
		snapshots: map[string]inventory.OrgInventory{
			"org-stale": {
				OrganizationID:    "org-stale-01",
				ExplorerAvailable: true,
				Workspaces: map[string]inventory.WorkspaceRecord{
					"ws-1": {ID: "ws-1", ExecutionMode: "agent", AgentPoolID: "apool-1", CurrentRunID: "run-1", CurrentRunStatus: "queued"},
				},
			},
		},
	}
	collZero, err := agents.NewCollector(agents.Config{
		Writer:    store,
		Catalogue: cat,
		Inventory: invZero,
		Clock:     clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector(zero): %v", err)
	}
	snapZero, err := collZero.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect(zero CollectedAt): %v", err)
	}
	if !snapZero.InventoryStale || snapZero.Coverage != snapshot.CoveragePartial {
		t.Fatalf("zero CollectedAt: InventoryStale=%v Coverage=%q, want true/partial", snapZero.InventoryStale, snapZero.Coverage)
	}
	if snapZero.Pools["apool-1"].WorkspacesKnown || snapZero.Pools["apool-1"].QueuedWorkKnown {
		t.Fatalf("expected zero CollectedAt inventory demand to be omitted: %+v", snapZero.Pools["apool-1"])
	}
}

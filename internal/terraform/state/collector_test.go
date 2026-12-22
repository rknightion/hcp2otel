package state_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/promexporter"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/fixture"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
	"github.com/rknightion/hcp2otel/internal/terraform/schedule"
	"github.com/rknightion/hcp2otel/internal/terraform/state"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

type staticInventoryProvider struct {
	mu    sync.RWMutex
	snaps map[string]inventory.OrgInventory
}

func newStaticInventoryProvider() *staticInventoryProvider {
	return &staticInventoryProvider{
		snaps: make(map[string]inventory.OrgInventory),
	}
}

func (p *staticInventoryProvider) Set(orgName string, inv inventory.OrgInventory) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.snaps[orgName] = inv.Clone()
}

func (p *staticInventoryProvider) RefreshCollectedAt(orgName string, collectedAt time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if inv, ok := p.snaps[orgName]; ok {
		inv.CollectedAt = collectedAt
		p.snaps[orgName] = inv
	}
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

func newTestClient(t *testing.T, origin, orgName string, clk *scheduler.FakeClock) *transport.Client {
	t.Helper()
	c, err := transport.NewClient(transport.ClientConfig{
		Origin:       origin,
		Organization: orgName,
		Principal:    "test-reader",
		AuthScope:    transport.AuthScopeAPI,
		Token:        config.NewSecret("synthetic-state-token"),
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

func extendedCatalogue(t *testing.T) *telemetry.Catalogue {
	t.Helper()
	cat, err := telemetry.DefaultCatalogue().WithExtra(state.ExtraInstruments()...)
	if err != nil {
		t.Fatalf("WithExtra(state.ExtraInstruments): %v", err)
	}
	return cat
}

func intPtr(v int) *int       { return &v }
func int64Ptr(v int64) *int64 { return &v }

func findGauge(view *snapshot.ReadView, instrument string, scope telemetry.Scope, orgID, projID, wsID string, attrs ...telemetry.Attribute) (telemetry.Observation, bool) {
	for _, g := range view.Gauges {
		if g.Instrument != instrument || g.Scope != scope || g.OrganizationID != orgID || g.ProjectID != projID || g.WorkspaceID != wsID {
			continue
		}
		if attrsMatch(g.Attributes, attrs) {
			return g, true
		}
	}
	return telemetry.Observation{}, false
}

func findCounter(view *snapshot.ReadView, instrument string, scope telemetry.Scope, orgID, projID, wsID string, attrs ...telemetry.Attribute) (snapshot.CounterPoint, bool) {
	for _, c := range view.Counters {
		obs := c.Observation
		if obs.Instrument != instrument || obs.Scope != scope || obs.OrganizationID != orgID || obs.ProjectID != projID || obs.WorkspaceID != wsID {
			continue
		}
		if attrsMatch(obs.Attributes, attrs) {
			return c, true
		}
	}
	return snapshot.CounterPoint{}, false
}

func attrsMatch(got, want []telemetry.Attribute) bool {
	if len(got) != len(want) {
		return false
	}
	for _, w := range want {
		found := false
		for _, g := range got {
			if g == w {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

func TestExtraInstrumentsCataloguePrometheusAndBudget(t *testing.T) {
	cat := extendedCatalogue(t)
	extra := state.ExtraInstruments()
	if len(extra) != 6 {
		t.Fatalf("len(ExtraInstruments) = %d, want 6", len(extra))
	}

	// Default catalogue must remain unmutated.
	for _, inst := range extra {
		if _, ok := telemetry.DefaultCatalogue().Lookup(inst.Name); ok {
			t.Fatalf("DefaultCatalogue unexpectedly contains %q", inst.Name)
		}
		if _, ok := cat.Lookup(inst.Name); !ok {
			t.Fatalf("extended catalogue missing %q", inst.Name)
		}
		if inst.Default != telemetry.DefaultOptIn {
			t.Fatalf("instrument %q Default = %q, want opt-in", inst.Name, inst.Default)
		}
	}

	if state.ManagedResourceBreakdownAvailable {
		t.Fatal("expected ManagedResourceBreakdownAvailable to be false")
	}

	// Verify Prometheus translations and zero collisions via promexporter.NewCollector.
	clk := scheduler.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	store, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	promColl, err := promexporter.NewCollector(store)
	if err != nil {
		t.Fatalf("promexporter.NewCollector: %v", err)
	}
	reg := prometheus.NewRegistry()
	if err := reg.Register(promColl); err != nil {
		t.Fatalf("prometheus Register: %v", err)
	}

	// Verify series budget remains bounded under DefaultBudgetProfile with opt-in enabled.
	profile := telemetry.DefaultBudgetProfile()
	profile.IncludeOptIn = true
	report, err := cat.EstimateSeries(profile)
	if err != nil {
		t.Fatalf("EstimateSeries: %v", err)
	}
	if report.TotalSeries <= 0 {
		t.Fatalf("unexpected total series budget %d", report.TotalSeries)
	}

	wantPromNames := map[string]string{
		state.MetricStateSerial:          "hcp_terraform_state_serial",
		state.MetricStateAge:             "hcp_terraform_state_age_seconds",
		state.MetricStateSize:            "hcp_terraform_state_size_bytes",
		state.MetricStateResourceDelta:   "hcp_terraform_state_resource_delta",
		state.MetricStateResourceChanges: "hcp_terraform_state_resource_changes_total",
		state.MetricStateSerialResets:    "hcp_terraform_state_serial_resets_total",
	}
	for otlpName, wantFamily := range wantPromNames {
		tr, ok := cat.Prometheus(otlpName)
		if !ok || tr.FamilyName != wantFamily {
			t.Fatalf("Prometheus(%q) = %+v (ok=%v), want family %q", otlpName, tr, ok, wantFamily)
		}
	}
}

func TestReplayImportsDeletionsMissingCountsAndSerialResets(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)

	type svSpec struct {
		statusCode       int
		id               string
		serial           *int64
		createdAt        string
		size             int64
		status           string
		processed        bool
		billableRUMCount *int
		omitRUMField     bool
		tfVersion        string
	}

	var mu sync.Mutex
	responses := map[string]svSpec{
		"ws-1": {
			statusCode:       http.StatusOK,
			id:               "sv-10",
			serial:           int64Ptr(10),
			createdAt:        start.Add(-10 * time.Minute).Format(time.RFC3339),
			size:             2048,
			status:           "finalized",
			processed:        true,
			billableRUMCount: intPtr(20),
			tfVersion:        "1.9.8",
		},
		"ws-2": {
			statusCode:       http.StatusOK,
			id:               "sv-12",
			serial:           int64Ptr(12),
			createdAt:        start.Add(-20 * time.Minute).Format(time.RFC3339),
			size:             4096,
			status:           "finalized",
			processed:        true,
			billableRUMCount: intPtr(15),
			tfVersion:        "1.9.8",
		},
		"ws-3": {
			statusCode: http.StatusNotFound,
		},
	}

	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("include") != "" {
			t.Errorf("unexpected include query param %q on %s", r.URL.RawQuery, r.URL.Path)
		}
		const prefix = "/api/v2/workspaces/"
		const suffix = "/current-state-version"
		if !strings.HasPrefix(r.URL.Path, prefix) || !strings.HasSuffix(r.URL.Path, suffix) {
			http.NotFound(w, r)
			return
		}
		wsID := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, prefix), suffix)
		mu.Lock()
		spec, ok := responses[wsID]
		mu.Unlock()
		if !ok || spec.statusCode == http.StatusNotFound {
			w.Header().Set("Content-Type", "application/vnd.api+json")
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"errors":[{"status":"404","title":"Not Found","detail":"state-version not found"}]}`))
			return
		}

		attrs := map[string]any{
			"created-at":          spec.createdAt,
			"size":                spec.size,
			"status":              spec.status,
			"resources-processed": spec.processed,
			"terraform-version":   spec.tfVersion,
		}
		if spec.serial != nil {
			attrs["serial"] = *spec.serial
		}
		if !spec.omitRUMField {
			if spec.billableRUMCount == nil {
				attrs["billable-rum-count"] = nil
			} else {
				attrs["billable-rum-count"] = *spec.billableRUMCount
			}
		}

		payload := map[string]any{
			"data": map[string]any{
				"id":         spec.id,
				"type":       "state-versions",
				"attributes": attrs,
			},
		}
		w.Header().Set("Content-Type", "application/vnd.api+json")
		_ = json.NewEncoder(w).Encode(payload)
	}))
	defer apiSrv.Close()

	cat := extendedCatalogue(t)
	store, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	admitter, err := telemetry.NewEntityAdmitter(100)
	if err != nil {
		t.Fatalf("NewEntityAdmitter: %v", err)
	}
	admission, err := admitter.Admit("org-synth-01", []string{"ws-1", "ws-2", "ws-3"})
	if err != nil {
		t.Fatalf("Admit: %v", err)
	}

	invProvider := newStaticInventoryProvider()
	invProvider.Set("example-org", inventory.OrgInventory{
		OrganizationName: "example-org",
		OrganizationID:   "org-synth-01",
		Host:             strings.TrimPrefix(apiSrv.URL, "http://"),
		CollectedAt:      start,
		Workspaces: map[string]inventory.WorkspaceRecord{
			"ws-1": {ID: "ws-1", ProjectID: "prj-1", ResourceCount: intPtr(20)},
			"ws-2": {ID: "ws-2", ProjectID: "prj-1", ResourceCount: intPtr(15)},
			"ws-3": {ID: "ws-3", ProjectID: "prj-2", ResourceCount: intPtr(0)},
		},
		Admission: admission,
	})

	coll, err := state.NewCollector(state.Config{
		Writer:    store,
		Inventory: invProvider,
		Catalogue: cat,
		Clock:     clk.Now,
	})
	if err != nil {
		t.Fatalf("state.NewCollector: %v", err)
	}

	orgCfg := config.OrganizationConfig{
		Name:   "example-org",
		ID:     "org-synth-01",
		APIURL: apiSrv.URL,
	}
	client := newTestClient(t, apiSrv.URL, orgCfg.EffectiveName(), clk)
	ctx := context.Background()

	// Tick 1: Establish baseline. No deltas or resets emitted yet.
	snap1, err := coll.Collect(ctx, orgCfg, client)
	if err != nil {
		t.Fatalf("Tick 1 Collect: %v", err)
	}
	if snap1.ManagedBreakdownAvailable {
		t.Fatal("expected ManagedBreakdownAvailable = false")
	}
	if !snap1.Workspaces["ws-1"].HasState || snap1.Workspaces["ws-3"].HasState {
		t.Fatalf("unexpected HasState flags: ws-1=%v ws-3=%v", snap1.Workspaces["ws-1"].HasState, snap1.Workspaces["ws-3"].HasState)
	}
	view1 := store.ReadAt(clk.Now())
	if g, ok := findGauge(view1, state.MetricStateSerial, telemetry.ScopeWorkspace, "org-synth-01", "prj-1", "ws-1"); !ok || g.Value != 10 {
		t.Fatalf("ws-1 serial = %+v (ok=%v), want 10", g, ok)
	}
	if g, ok := findGauge(view1, state.MetricStateAge, telemetry.ScopeWorkspace, "org-synth-01", "prj-1", "ws-1"); !ok || g.Value != 600 {
		t.Fatalf("ws-1 age = %+v (ok=%v), want 600s", g, ok)
	}
	if g, ok := findGauge(view1, state.MetricStateSize, telemetry.ScopeOrganization, "org-synth-01", "", ""); !ok || g.Value != 6144 {
		t.Fatalf("org state size = %+v (ok=%v), want 6144", g, ok)
	}
	if _, ok := findGauge(view1, state.MetricStateResourceDelta, telemetry.ScopeWorkspace, "org-synth-01", "prj-1", "ws-1"); ok {
		t.Fatal("expected no MetricStateResourceDelta on initial baseline tick")
	}
	if len(view1.Counters) != 0 {
		t.Fatalf("expected 0 counters on baseline tick, got %+v", view1.Counters)
	}
	if stObs, ok := findGauge(view1, telemetry.MetricCollectionStatus, telemetry.ScopeOrganization, "org-synth-01", "", "",
		telemetry.Attribute{Key: telemetry.AttrCollector, Value: "state"},
		telemetry.Attribute{Key: telemetry.AttrCoverage, Value: "healthy"},
	); !ok || stObs.Value != 1 {
		t.Fatalf("expected hcp2otel.collection.status{collector=state,coverage=healthy}=1, got %+v (ok=%v)", stObs, ok)
	}
	if ls, ok := findGauge(view1, telemetry.MetricCollectionLastSuccess, telemetry.ScopeOrganization, "org-synth-01", "", "",
		telemetry.Attribute{Key: telemetry.AttrCollector, Value: "state"},
	); !ok || ls.Value != float64(clk.Now().Unix()) {
		t.Fatalf("last success of the state collector = %+v (ok=%v), want now", ls, ok)
	}
	if _, ok := findGauge(view1, telemetry.MetricCollectionLastSuccess, telemetry.ScopeOrganization, "org-synth-01", "", "",
		telemetry.Attribute{Key: telemetry.AttrCollector, Value: telemetry.ValueUnknown},
	); ok {
		t.Fatal("unexpected last success emitted with collector=unknown")
	}

	// Tick 2: Import on ws-1 (20 -> 35, +15), deletion on ws-2 (15 -> 9, -6).
	clk.Advance(30 * time.Minute)
	invProvider.RefreshCollectedAt("example-org", clk.Now())
	mu.Lock()
	responses["ws-1"] = svSpec{
		statusCode:       http.StatusOK,
		id:               "sv-11",
		serial:           int64Ptr(11),
		createdAt:        clk.Now().Add(-2 * time.Minute).Format(time.RFC3339),
		size:             3500,
		status:           "finalized",
		processed:        true,
		billableRUMCount: intPtr(35),
		tfVersion:        "1.9.8",
	}
	responses["ws-2"] = svSpec{
		statusCode:       http.StatusOK,
		id:               "sv-13",
		serial:           int64Ptr(13),
		createdAt:        clk.Now().Add(-5 * time.Minute).Format(time.RFC3339),
		size:             2900,
		status:           "finalized",
		processed:        true,
		billableRUMCount: intPtr(9),
		tfVersion:        "1.9.8",
	}
	mu.Unlock()

	snap2, err := coll.Collect(ctx, orgCfg, client)
	if err != nil {
		t.Fatalf("Tick 2 Collect: %v", err)
	}
	if snap2.Workspaces["ws-1"].ResourceDelta != 15 || snap2.Workspaces["ws-1"].ResourcesAdded != 15 {
		t.Fatalf("unexpected ws-1 import trend: %+v", snap2.Workspaces["ws-1"])
	}
	if snap2.Workspaces["ws-2"].ResourceDelta != -6 || snap2.Workspaces["ws-2"].ResourcesRemoved != 6 {
		t.Fatalf("unexpected ws-2 deletion trend: %+v", snap2.Workspaces["ws-2"])
	}

	view2 := store.ReadAt(clk.Now())
	if g, ok := findGauge(view2, state.MetricStateResourceDelta, telemetry.ScopeWorkspace, "org-synth-01", "prj-1", "ws-1"); !ok || g.Value != 15 {
		t.Fatalf("ws-1 delta gauge = %+v (ok=%v), want 15", g, ok)
	}
	if g, ok := findGauge(view2, state.MetricStateResourceDelta, telemetry.ScopeWorkspace, "org-synth-01", "prj-1", "ws-2"); !ok || g.Value != -6 {
		t.Fatalf("ws-2 delta gauge = %+v (ok=%v), want -6", g, ok)
	}
	if g, ok := findGauge(view2, state.MetricStateResourceDelta, telemetry.ScopeOrganization, "org-synth-01", "", ""); !ok || g.Value != 9 {
		t.Fatalf("org net delta gauge = %+v (ok=%v), want 9", g, ok)
	}
	if c, ok := findCounter(view2, state.MetricStateResourceChanges, telemetry.ScopeOrganization, "org-synth-01", "", "", telemetry.Attribute{Key: state.AttrDirection, Value: "added"}); !ok || c.Observation.Value != 15 {
		t.Fatalf("org added counter = %+v (ok=%v), want 15", c, ok)
	}
	if c, ok := findCounter(view2, state.MetricStateResourceChanges, telemetry.ScopeOrganization, "org-synth-01", "", "", telemetry.Attribute{Key: state.AttrDirection, Value: "removed"}); !ok || c.Observation.Value != 6 {
		t.Fatalf("org removed counter = %+v (ok=%v), want 6", c, ok)
	}

	// Tick 3: Missing/null resource count on ws-1 (even though inventory still holds old 20!).
	// Must omit ws-1 delta and NOT fabricate 0 (no false -35 deletion!).
	clk.Advance(30 * time.Minute)
	invProvider.RefreshCollectedAt("example-org", clk.Now())
	mu.Lock()
	responses["ws-1"] = svSpec{
		statusCode:       http.StatusOK,
		id:               "sv-12",
		serial:           int64Ptr(12),
		createdAt:        clk.Now().Add(-1 * time.Minute).Format(time.RFC3339),
		size:             3550,
		status:           "pending",
		processed:        false,
		billableRUMCount: nil, // explicit null
		tfVersion:        "1.9.8",
	}
	mu.Unlock()

	snap3, err := coll.Collect(ctx, orgCfg, client)
	if err != nil {
		t.Fatalf("Tick 3 Collect: %v", err)
	}
	if snap3.Workspaces["ws-1"].ResourceCount != nil || snap3.Workspaces["ws-1"].HasResourceDelta {
		t.Fatalf("expected nil ResourceCount and HasResourceDelta=false for ws-1, got %+v", snap3.Workspaces["ws-1"])
	}
	view3 := store.ReadAt(clk.Now())
	if _, ok := findGauge(view3, state.MetricStateResourceDelta, telemetry.ScopeWorkspace, "org-synth-01", "prj-1", "ws-1"); ok {
		t.Fatal("expected ws-1 delta gauge to be omitted when resource count is null")
	}
	if c, ok := findCounter(view3, state.MetricStateResourceChanges, telemetry.ScopeOrganization, "org-synth-01", "", "", telemetry.Attribute{Key: state.AttrDirection, Value: "removed"}); !ok || c.Observation.Value != 6 {
		t.Fatalf("expected removed counter to remain 6 (no false deletion), got %+v (ok=%v)", c, ok)
	}

	// Tick 4: ws-1 recovers count=38 (+3 from 35), AND ws-2 experiences a serial reset (13 -> 1, count=4).
	clk.Advance(30 * time.Minute)
	invProvider.RefreshCollectedAt("example-org", clk.Now())
	mu.Lock()
	responses["ws-1"] = svSpec{
		statusCode:       http.StatusOK,
		id:               "sv-13",
		serial:           int64Ptr(13),
		createdAt:        clk.Now().Add(-1 * time.Minute).Format(time.RFC3339),
		size:             3800,
		status:           "finalized",
		processed:        true,
		billableRUMCount: intPtr(38),
		tfVersion:        "1.9.8",
	}
	responses["ws-2"] = svSpec{
		statusCode:       http.StatusOK,
		id:               "sv-reset-1",
		serial:           int64Ptr(1), // dropped from 13 -> 1
		createdAt:        clk.Now().Add(-30 * time.Second).Format(time.RFC3339),
		size:             1024,
		status:           "finalized",
		processed:        true,
		billableRUMCount: intPtr(4),
		tfVersion:        "1.9.8",
	}
	mu.Unlock()

	snap4, err := coll.Collect(ctx, orgCfg, client)
	if err != nil {
		t.Fatalf("Tick 4 Collect: %v", err)
	}
	if !snap4.Workspaces["ws-2"].SerialReset {
		t.Fatal("expected ws-2 SerialReset = true when serial dropped 13 -> 1")
	}
	if snap4.Workspaces["ws-2"].HasResourceDelta {
		t.Fatal("expected ws-2 HasResourceDelta = false across serial reset")
	}
	if snap4.Workspaces["ws-1"].ResourceDelta != 3 {
		t.Fatalf("ws-1 recovered delta = %d, want 3 (38 - 35)", snap4.Workspaces["ws-1"].ResourceDelta)
	}

	view4 := store.ReadAt(clk.Now())
	if g, ok := findGauge(view4, state.MetricStateSerial, telemetry.ScopeWorkspace, "org-synth-01", "prj-1", "ws-2"); !ok || g.Value != 1 {
		t.Fatalf("ws-2 serial gauge after reset = %+v (ok=%v), want 1", g, ok)
	}
	if c, ok := findCounter(view4, state.MetricStateSerialResets, telemetry.ScopeWorkspace, "org-synth-01", "prj-1", "ws-2"); !ok || c.Observation.Value != 1 {
		t.Fatalf("ws-2 serial resets counter = %+v (ok=%v), want 1", c, ok)
	}
	if c, ok := findCounter(view4, state.MetricStateSerialResets, telemetry.ScopeOrganization, "org-synth-01", "", ""); !ok || c.Observation.Value != 1 {
		t.Fatalf("org serial resets counter = %+v (ok=%v), want 1", c, ok)
	}
	if c, ok := findCounter(view4, state.MetricStateResourceChanges, telemetry.ScopeOrganization, "org-synth-01", "", "", telemetry.Attribute{Key: state.AttrDirection, Value: "added"}); !ok || c.Observation.Value != 18 {
		t.Fatalf("org added counter = %+v (ok=%v), want 18 (15 + 3)", c, ok)
	}
	if c, ok := findCounter(view4, state.MetricStateResourceChanges, telemetry.ScopeOrganization, "org-synth-01", "", "", telemetry.Attribute{Key: state.AttrDirection, Value: "removed"}); !ok || c.Observation.Value != 6 {
		t.Fatalf("org removed counter = %+v (ok=%v), want 6", c, ok)
	}

	// Tick 5: Post-reset apply on ws-2 (serial 1 -> 2, count 4 -> 7, +3 added).
	clk.Advance(30 * time.Minute)
	invProvider.RefreshCollectedAt("example-org", clk.Now())
	mu.Lock()
	responses["ws-2"] = svSpec{
		statusCode:       http.StatusOK,
		id:               "sv-reset-2",
		serial:           int64Ptr(2),
		createdAt:        clk.Now().Add(-15 * time.Second).Format(time.RFC3339),
		size:             1400,
		status:           "finalized",
		processed:        true,
		billableRUMCount: intPtr(7),
		tfVersion:        "1.9.8",
	}
	mu.Unlock()

	snap5, err := coll.Collect(ctx, orgCfg, client)
	if err != nil {
		t.Fatalf("Tick 5 Collect: %v", err)
	}
	if snap5.Workspaces["ws-2"].SerialReset {
		t.Fatal("did not expect SerialReset on 1 -> 2")
	}
	if snap5.Workspaces["ws-2"].ResourceDelta != 3 {
		t.Fatalf("ws-2 post-reset delta = %d, want 3 (7 - 4)", snap5.Workspaces["ws-2"].ResourceDelta)
	}
	view5 := store.ReadAt(clk.Now())
	if c, ok := findCounter(view5, state.MetricStateResourceChanges, telemetry.ScopeOrganization, "org-synth-01", "", "", telemetry.Attribute{Key: state.AttrDirection, Value: "added"}); !ok || c.Observation.Value != 21 {
		t.Fatalf("org added counter = %+v (ok=%v), want 21 (18 + 3)", c, ok)
	}
	if c, ok := findCounter(view5, state.MetricStateSerialResets, telemetry.ScopeOrganization, "org-synth-01", "", ""); !ok || c.Observation.Value != 1 {
		t.Fatalf("org serial resets counter = %+v (ok=%v), want 1", c, ok)
	}
}

func TestNeverFollowsStateDownloadOrOutputURLsAndNeverSendsIncludeOutputs(t *testing.T) {
	// Verify transport itself rejects include=outputs on current-state-version.
	if err := transport.ValidateApprovedQuery(
		transport.AuthScopeAPI,
		"/api/v2/workspaces/{workspace_id}/current-state-version",
		"include=outputs",
	); err == nil {
		t.Fatal("expected ValidateApprovedQuery to reject include=outputs on current-state-version")
	}

	var trapHits atomic.Int64
	trapSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		trapHits.Add(1)
		http.Error(w, "TRAP HIT: "+r.URL.String(), http.StatusTeapot)
	}))
	defer trapSrv.Close()

	var observedQueries []string
	var qMu sync.Mutex

	const (
		canaryStatePayload  = "CANARY_RAW_STATE_CONTENT_SECRET"
		canaryJSONState     = "CANARY_JSON_STATE_RESOURCE_SECRET"
		canaryOutputPayload = "CANARY_STATE_OUTPUT_VALUE_SECRET"
	)

	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		qMu.Lock()
		observedQueries = append(observedQueries, r.URL.RequestURI())
		qMu.Unlock()

		if r.URL.Path != "/api/v2/workspaces/ws-trap-01/current-state-version" {
			http.NotFound(w, r)
			return
		}
		if r.URL.RawQuery != "" {
			t.Errorf("unexpected query string %q on current-state-version", r.URL.RawQuery)
		}

		payload := map[string]any{
			"data": map[string]any{
				"id":   "sv-trap-01",
				"type": "state-versions",
				"attributes": map[string]any{
					"serial":                         7,
					"created-at":                     "2026-12-12T11:30:00Z",
					"status":                         "finalized",
					"size":                           8192,
					"resources-processed":            true,
					"billable-rum-count":             24,
					"terraform-version":              "1.9.8",
					"hosted-state-download-url":      trapSrv.URL + "/hosted-state.tfstate?sig=trap1",
					"hosted-json-state-download-url": trapSrv.URL + "/hosted-json-state.json?sig=trap2",
					"encrypted-state-download-url":   trapSrv.URL + "/encrypted-state?sig=trap3",
					"sanitized-state-download-url":   trapSrv.URL + "/sanitized-state?sig=trap4",
					"hosted-state-upload-url":        trapSrv.URL + "/upload-state?sig=trap5",
					"state":                          canaryStatePayload,
					"json-state":                     canaryJSONState,
					"json-state-outputs":             canaryOutputPayload,
				},
				"relationships": map[string]any{
					"outputs": map[string]any{
						"data":  []map[string]any{{"id": "out-trap-1", "type": "state-version-outputs"}},
						"links": map[string]any{"related": trapSrv.URL + "/rel/outputs"},
					},
					"state-version-outputs": map[string]any{
						"links": map[string]any{"related": trapSrv.URL + "/rel/state-version-outputs"},
					},
				},
				"links": map[string]any{
					"self":     "/api/v2/state-versions/sv-trap-01",
					"outputs":  trapSrv.URL + "/links/outputs",
					"download": trapSrv.URL + "/links/download",
				},
			},
		}
		w.Header().Set("Content-Type", "application/vnd.api+json")
		_ = json.NewEncoder(w).Encode(payload)
	}))
	defer apiSrv.Close()

	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)
	cat := extendedCatalogue(t)
	store, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	admitter, err := telemetry.NewEntityAdmitter(100)
	if err != nil {
		t.Fatalf("NewEntityAdmitter: %v", err)
	}
	admission, err := admitter.Admit("org-trap-01", []string{"ws-trap-01"})
	if err != nil {
		t.Fatalf("Admit: %v", err)
	}

	invProvider := newStaticInventoryProvider()
	invProvider.Set("trap-org", inventory.OrgInventory{
		OrganizationName: "trap-org",
		OrganizationID:   "org-trap-01",
		Host:             strings.TrimPrefix(apiSrv.URL, "http://"),
		CollectedAt:      start,
		Workspaces: map[string]inventory.WorkspaceRecord{
			"ws-trap-01": {ID: "ws-trap-01", ProjectID: "prj-trap-01", ResourceCount: intPtr(24)},
		},
		Admission: admission,
	})

	coll, err := state.NewCollector(state.Config{
		Writer:    store,
		Inventory: invProvider,
		Catalogue: cat,
		Clock:     clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	orgCfg := config.OrganizationConfig{
		Name:   "trap-org",
		ID:     "org-trap-01",
		APIURL: apiSrv.URL,
	}
	client := newTestClient(t, apiSrv.URL, orgCfg.EffectiveName(), clk)

	snap, err := coll.Collect(context.Background(), orgCfg, client)
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if trapHits.Load() != 0 {
		t.Fatalf("trap download/output server was hit %d times, want 0", trapHits.Load())
	}

	qMu.Lock()
	for _, uri := range observedQueries {
		if strings.Contains(uri, "include") {
			t.Fatalf("observed forbidden include query in %q", uri)
		}
	}
	if len(observedQueries) != 1 || observedQueries[0] != "/api/v2/workspaces/ws-trap-01/current-state-version" {
		t.Fatalf("unexpected requests: %v", observedQueries)
	}
	qMu.Unlock()

	// Ensure neither the returned snapshot nor Prometheus scrape output leaks any canary/URL.
	snapBytes, err := json.Marshal(snap)
	if err != nil {
		t.Fatalf("marshal snapshot: %v", err)
	}
	promColl, err := promexporter.NewCollector(store)
	if err != nil {
		t.Fatalf("promexporter.NewCollector: %v", err)
	}
	reg := prometheus.NewRegistry()
	if err := reg.Register(promColl); err != nil {
		t.Fatalf("Register: %v", err)
	}
	rec := httptest.NewRecorder()
	promhttp.HandlerFor(reg, promhttp.HandlerOpts{}).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	metricsBody, _ := io.ReadAll(rec.Result().Body)

	for _, forbidden := range []string{canaryStatePayload, canaryJSONState, canaryOutputPayload, trapSrv.URL} {
		if strings.Contains(string(snapBytes), forbidden) {
			t.Fatalf("snapshot leaked forbidden string %q", forbidden)
		}
		if strings.Contains(string(metricsBody), forbidden) {
			t.Fatalf("Prometheus metrics leaked forbidden string %q", forbidden)
		}
	}
}

func TestDenied403PartialAndFullAndTransientBaselinePreservation(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)

	var mu sync.Mutex
	mode := "partial_denied" // ws-1: 200, ws-2: 403
	ws1Serial := int64(5)
	ws1Count := 10

	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		curMode := mode
		s := ws1Serial
		cnt := ws1Count
		mu.Unlock()

		w.Header().Set("Content-Type", "application/vnd.api+json")
		switch curMode {
		case "all_denied":
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"errors":[{"status":"403","title":"Forbidden","detail":"insufficient permissions"}]}`))
		case "transient_on_ws2":
			if strings.Contains(r.URL.Path, "ws-2") {
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte(`{"errors":[{"status":"500","title":"Internal Server Error"}]}`))
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"id":   "sv-ws1",
					"type": "state-versions",
					"attributes": map[string]any{
						"serial":             s,
						"created-at":         start.Format(time.RFC3339),
						"size":               1000,
						"status":             "finalized",
						"billable-rum-count": cnt,
					},
				},
			})
		case "partial_denied":
			if strings.Contains(r.URL.Path, "ws-2") {
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(`{"errors":[{"status":"403","title":"Forbidden","detail":"workspace state access denied"}]}`))
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"id":   "sv-ws1",
					"type": "state-versions",
					"attributes": map[string]any{
						"serial":             s,
						"created-at":         start.Format(time.RFC3339),
						"size":               1000,
						"status":             "finalized",
						"billable-rum-count": cnt,
					},
				},
			})
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"id":   "sv-ws",
					"type": "state-versions",
					"attributes": map[string]any{
						"serial":             s,
						"created-at":         start.Format(time.RFC3339),
						"size":               1000,
						"status":             "finalized",
						"billable-rum-count": cnt,
					},
				},
			})
		}
	}))
	defer apiSrv.Close()

	cat := extendedCatalogue(t)
	store, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	admitter, err := telemetry.NewEntityAdmitter(100)
	if err != nil {
		t.Fatalf("NewEntityAdmitter: %v", err)
	}
	admission, err := admitter.Admit("org-cov-01", []string{"ws-1", "ws-2"})
	if err != nil {
		t.Fatalf("Admit: %v", err)
	}

	invProvider := newStaticInventoryProvider()
	invProvider.Set("cov-org", inventory.OrgInventory{
		OrganizationName: "cov-org",
		OrganizationID:   "org-cov-01",
		Host:             strings.TrimPrefix(apiSrv.URL, "http://"),
		CollectedAt:      start,
		Workspaces: map[string]inventory.WorkspaceRecord{
			"ws-1": {ID: "ws-1", ProjectID: "prj-1", ResourceCount: intPtr(10)},
			"ws-2": {ID: "ws-2", ProjectID: "prj-1", ResourceCount: intPtr(5)},
		},
		Admission: admission,
	})

	coll, err := state.NewCollector(state.Config{
		Writer:    store,
		Inventory: invProvider,
		Catalogue: cat,
		Clock:     clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	orgCfg := config.OrganizationConfig{
		Name:   "cov-org",
		ID:     "org-cov-01",
		APIURL: apiSrv.URL,
	}
	client := newTestClient(t, apiSrv.URL, orgCfg.EffectiveName(), clk)
	ctx := context.Background()

	// 1. Partial denial (ws-1 readable, ws-2 403) -> CoveragePartial, baseline recorded for ws-1.
	snap1, err := coll.Collect(ctx, orgCfg, client)
	if err != nil {
		t.Fatalf("partial Collect: %v", err)
	}
	if !snap1.Workspaces["ws-2"].Denied || snap1.Workspaces["ws-2"].HasState {
		t.Fatalf("expected ws-2 Denied=true, HasState=false; got %+v", snap1.Workspaces["ws-2"])
	}
	view1 := store.ReadAt(clk.Now())
	if len(view1.Partitions) != 1 || view1.Partitions[0].Coverage != snapshot.CoveragePartial {
		t.Fatalf("expected CoveragePartial, got %+v", view1.Partitions)
	}

	// 2. Transient 500 on ws-2 after ws-1 advances (10 -> 14) -> whole scan fails cleanly
	//    WITHOUT committing ws-1's new baseline, so retry still detects +4!
	clk.Advance(30 * time.Minute)
	invProvider.RefreshCollectedAt("cov-org", clk.Now())
	mu.Lock()
	mode = "transient_on_ws2"
	ws1Serial = 6
	ws1Count = 14
	mu.Unlock()

	if _, err := coll.Collect(ctx, orgCfg, client); err == nil {
		t.Fatal("expected error when ws-2 returned 500")
	}

	// 3. Retry with ws-2 healthy -> ws-1 still emits +4 delta!
	mu.Lock()
	mode = "all_ok"
	mu.Unlock()
	snap3, err := coll.Collect(ctx, orgCfg, client)
	if err != nil {
		t.Fatalf("retry Collect: %v", err)
	}
	if snap3.Workspaces["ws-1"].ResourceDelta != 4 {
		t.Fatalf("ws-1 delta after retry = %d, want 4", snap3.Workspaces["ws-1"].ResourceDelta)
	}

	// 4. All workspaces denied (403) -> CoverageDenied and classified ErrorDenied.
	clk.Advance(30 * time.Minute)
	invProvider.RefreshCollectedAt("cov-org", clk.Now())
	mu.Lock()
	mode = "all_denied"
	mu.Unlock()
	_, err = coll.Collect(ctx, orgCfg, client)
	if !transport.IsDenied(err) {
		t.Fatalf("expected transport.IsDenied error, got %v", err)
	}
	if cls := schedule.ClassifyError(err); cls.Kind != scheduler.ErrorDenied {
		t.Fatalf("ClassifyError = %+v, want ErrorDenied", cls)
	}
	view4 := store.ReadAt(clk.Now())
	if len(view4.Partitions) != 1 || view4.Partitions[0].Coverage != snapshot.CoverageDenied {
		t.Fatalf("expected CoverageDenied, got %+v", view4.Partitions)
	}
}

func TestFixtureServerEndToEndAndSchedulerJob(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)

	_, ts, err := fixture.StartTestServer(fixture.Options{
		Clock:       clk,
		ValidTokens: []string{"synthetic-state-token"},
	})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	defer ts.Close()

	cat := extendedCatalogue(t)
	store, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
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
	stateColl, err := state.NewCollector(state.Config{
		Writer:    store,
		Inventory: invColl,
		Catalogue: cat,
		Clock:     clk.Now,
	})
	if err != nil {
		t.Fatalf("state.NewCollector: %v", err)
	}

	orgCfg := config.OrganizationConfig{
		Name:   "example-org",
		APIURL: ts.URL,
	}
	client := newTestClient(t, ts.URL, orgCfg.EffectiveName(), clk)

	// Verify Job metadata defaults (ClassDetail, 30m interval).
	job := stateColl.Job(orgCfg, client, state.WithJobMaxJitter(scheduler.NoJitter))
	if job.Class != scheduler.ClassDetail {
		t.Fatalf("job.Class = %q, want %q", job.Class, scheduler.ClassDetail)
	}
	if job.Interval != state.DefaultInterval {
		t.Fatalf("job.Interval = %v, want %v", job.Interval, state.DefaultInterval)
	}

	// Run inventory first, then run state via Scheduler + FakeClock.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if _, err := invColl.Collect(ctx, orgCfg, client); err != nil {
		t.Fatalf("inventory.Collect: %v", err)
	}

	sched, err := scheduler.New(scheduler.Config{
		Clock:         clk,
		InitialJitter: scheduler.NoJitter,
		ClassifyError: schedule.ClassifyError,
	})
	if err != nil {
		t.Fatalf("scheduler.New: %v", err)
	}
	if err := sched.Register(job); err != nil {
		t.Fatalf("sched.Register: %v", err)
	}
	if err := sched.Start(ctx); err != nil {
		t.Fatalf("sched.Start: %v", err)
	}
	defer sched.Stop()

	// Wait for initial execution.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if _, ok := stateColl.Snapshot("example-org"); ok {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	snap, ok := stateColl.Snapshot("example-org")
	if !ok {
		t.Fatal("state collector job did not produce snapshot")
	}
	if snap.OrganizationID != "org-example-01" {
		t.Fatalf("OrganizationID = %q, want org-example-01", snap.OrganizationID)
	}
	ws1 := snap.Workspaces["ws-ex-01"]
	if !ws1.HasState || ws1.Metadata.ID != "sv-ex-01" || ws1.Metadata.Serial == nil || *ws1.Metadata.Serial != 17 ||
		ws1.Metadata.SizeBytes == nil || *ws1.Metadata.SizeBytes != 4096 || ws1.Metadata.TerraformVersion != "1.9.8" ||
		ws1.ResourceCount == nil || *ws1.ResourceCount != 42 {
		t.Fatalf("unexpected ws-ex-01 state metadata: %+v", ws1)
	}
	// ws-ex-02..05 have no current-state-version in fixture (404 -> HasState=false, AccessUnknown=true because ResourceCount>0 or nil).
	if snap.Workspaces["ws-ex-02"].HasState || snap.Workspaces["ws-ex-03"].HasState {
		t.Fatalf("expected HasState=false for workspaces without state version: ws-02=%v ws-03=%v",
			snap.Workspaces["ws-ex-02"].HasState, snap.Workspaces["ws-ex-03"].HasState)
	}
	if !snap.Workspaces["ws-ex-02"].AccessUnknown || !snap.Workspaces["ws-ex-03"].AccessUnknown {
		t.Fatalf("expected AccessUnknown=true for ambiguous 404s on fixture workspaces: ws-02=%+v ws-03=%+v",
			snap.Workspaces["ws-ex-02"], snap.Workspaces["ws-ex-03"])
	}

	view := store.ReadAt(clk.Now())
	var statePart *snapshot.PartitionStatus
	for i := range view.Partitions {
		if view.Partitions[i].Key.Collector == "state" {
			statePart = &view.Partitions[i]
			break
		}
	}
	if statePart == nil || statePart.Coverage != snapshot.CoveragePartial {
		t.Fatalf("expected partial state partition due to ambiguous 404s on ws-ex-02..05, got %+v", statePart)
	}
	if stObs, ok := findGauge(view, telemetry.MetricCollectionStatus, telemetry.ScopeOrganization, "org-example-01", "", "",
		telemetry.Attribute{Key: telemetry.AttrCollector, Value: "state"},
		telemetry.Attribute{Key: telemetry.AttrCoverage, Value: "partial"},
	); !ok || stObs.Value != 1 {
		t.Fatalf("expected hcp2otel.collection.status{collector=state,coverage=partial}=1, got %+v (ok=%v)", stObs, ok)
	}
	if g, ok := findGauge(view, state.MetricStateSerial, telemetry.ScopeWorkspace, "org-example-01", "prj-platform-01", "ws-ex-01"); !ok || g.Value != 17 {
		t.Fatalf("ws-ex-01 serial gauge = %+v (ok=%v), want 17", g, ok)
	}
}

func TestCardinalityAdmissionRespected(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)

	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.api+json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{
				"id":   "sv-adm",
				"type": "state-versions",
				"attributes": map[string]any{
					"serial":             4,
					"created-at":         start.Add(-1 * time.Minute).Format(time.RFC3339),
					"size":               512,
					"status":             "finalized",
					"billable-rum-count": 5,
				},
			},
		})
	}))
	defer apiSrv.Close()

	cat := extendedCatalogue(t)
	store, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	admitter, err := telemetry.NewEntityAdmitter(1)
	if err != nil {
		t.Fatalf("NewEntityAdmitter: %v", err)
	}
	admission, err := admitter.Admit("org-adm-01", []string{"ws-a", "ws-b", "ws-c"})
	if err != nil {
		t.Fatalf("Admit: %v", err)
	}

	invProvider := newStaticInventoryProvider()
	invProvider.Set("adm-org", inventory.OrgInventory{
		OrganizationName: "adm-org",
		OrganizationID:   "org-adm-01",
		Host:             strings.TrimPrefix(apiSrv.URL, "http://"),
		CollectedAt:      start,
		Workspaces: map[string]inventory.WorkspaceRecord{
			"ws-a": {ID: "ws-a", ProjectID: "prj-1", ResourceCount: intPtr(5)},
			"ws-b": {ID: "ws-b", ProjectID: "prj-1", ResourceCount: intPtr(5)},
			"ws-c": {ID: "ws-c", ProjectID: "prj-1", ResourceCount: intPtr(5)},
		},
		Admission: admission,
	})

	coll, err := state.NewCollector(state.Config{
		Writer:    store,
		Inventory: invProvider,
		Catalogue: cat,
		Clock:     clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	orgCfg := config.OrganizationConfig{
		Name:   "adm-org",
		ID:     "org-adm-01",
		APIURL: apiSrv.URL,
	}
	client := newTestClient(t, apiSrv.URL, orgCfg.EffectiveName(), clk)

	if _, err := coll.Collect(context.Background(), orgCfg, client); err != nil {
		t.Fatalf("Collect: %v", err)
	}

	view := store.ReadAt(clk.Now())
	var wsSerialCount int
	for _, g := range view.Gauges {
		if g.Instrument == state.MetricStateSerial && g.Scope == telemetry.ScopeWorkspace {
			wsSerialCount++
			if !admission.IsAdmitted(g.WorkspaceID) {
				t.Fatalf("emitted serial gauge for unadmitted workspace %q", g.WorkspaceID)
			}
		}
	}
	if wsSerialCount != 1 {
		t.Fatalf("wsSerialCount = %d, want 1", wsSerialCount)
	}
	if g, ok := findGauge(view, state.MetricStateSize, telemetry.ScopeOrganization, "org-adm-01", "", ""); !ok || g.Value != 1536 {
		t.Fatalf("org size rollup = %+v (ok=%v), want 1536 (3 * 512)", g, ok)
	}
}

func TestNewCollectorValidationAndMissingInventory(t *testing.T) {
	cat := extendedCatalogue(t)
	clk := scheduler.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	store, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	invProvider := newStaticInventoryProvider()

	if _, err := state.NewCollector(state.Config{Inventory: invProvider}); err == nil {
		t.Fatal("expected error for nil Writer")
	}
	if _, err := state.NewCollector(state.Config{Writer: store}); err == nil {
		t.Fatal("expected error for nil Inventory")
	}
	if _, err := state.NewCollector(state.Config{
		Writer:    store,
		Inventory: invProvider,
		Catalogue: telemetry.DefaultCatalogue(),
	}); err == nil {
		t.Fatal("expected error when Catalogue lacks state extra instruments")
	}

	coll, err := state.NewCollector(state.Config{
		Writer:    store,
		Inventory: invProvider,
		Catalogue: cat,
		Clock:     clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	client := newTestClient(t, "http://127.0.0.1:18080", "missing-org", clk)
	_, err = coll.Collect(context.Background(), config.OrganizationConfig{
		Name:   "missing-org",
		APIURL: "http://127.0.0.1:18080",
	}, client)
	if err == nil || errors.Is(err, context.Canceled) {
		t.Fatalf("expected missing inventory error, got %v", err)
	}
	// A name-only organisation has no immutable ID yet, and the configured
	// name is not an ID, so nothing may be published for it.
	if view := store.ReadAt(clk.Now()); len(view.Partitions) != 0 {
		t.Fatalf("expected no partition for a name-only organisation without inventory, got %+v", view.Partitions)
	}

	// With the immutable ID configured the failure stays visible under it.
	_, err = coll.Collect(context.Background(), config.OrganizationConfig{
		Name:   "missing-org",
		ID:     "org-missing-01",
		APIURL: "http://127.0.0.1:18080",
	}, client)
	if err == nil || errors.Is(err, context.Canceled) {
		t.Fatalf("expected missing inventory error, got %v", err)
	}
	view := store.ReadAt(clk.Now())
	if len(view.Partitions) != 1 || view.Partitions[0].Coverage != snapshot.CoverageUnavailable ||
		view.Partitions[0].Key.OrganizationID != "org-missing-01" {
		t.Fatalf("expected CoverageUnavailable partition under the configured ID when inventory missing, got %+v", view.Partitions)
	}
}

func TestAmbiguous404HiddenStateCoverage(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)

	var mu sync.Mutex
	wsHandlers := map[string]func(w http.ResponseWriter){
		"ws-1": func(w http.ResponseWriter) {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"id":   "sv-1",
					"type": "state-versions",
					"attributes": map[string]any{
						"serial":             5,
						"created-at":         start.Add(-5 * time.Minute).Format(time.RFC3339),
						"size":               1024,
						"status":             "finalized",
						"billable-rum-count": 10,
					},
				},
			})
		},
		"ws-2": func(w http.ResponseWriter) {
			// Generic 404 without permission hint (MayBeHidden=true) on workspace with 25 resources.
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"errors":[{"status":"404","title":"Not Found","detail":"state-version not found"}]}`))
		},
	}

	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		const prefix = "/api/v2/workspaces/"
		const suffix = "/current-state-version"
		wsID := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, prefix), suffix)
		w.Header().Set("Content-Type", "application/vnd.api+json")
		mu.Lock()
		fn := wsHandlers[wsID]
		mu.Unlock()
		if fn == nil {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"errors":[{"status":"404","title":"Not Found"}]}`))
			return
		}
		fn(w)
	}))
	defer apiSrv.Close()

	cat := extendedCatalogue(t)
	store, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	admitter, err := telemetry.NewEntityAdmitter(100)
	if err != nil {
		t.Fatalf("NewEntityAdmitter: %v", err)
	}
	admission, err := admitter.Admit("org-amb-01", []string{"ws-1", "ws-2"})
	if err != nil {
		t.Fatalf("Admit: %v", err)
	}

	invProvider := newStaticInventoryProvider()
	invProvider.Set("amb-org", inventory.OrgInventory{
		OrganizationName: "amb-org",
		OrganizationID:   "org-amb-01",
		Host:             strings.TrimPrefix(apiSrv.URL, "http://"),
		CollectedAt:      start,
		Workspaces: map[string]inventory.WorkspaceRecord{
			"ws-1": {ID: "ws-1", ProjectID: "prj-1", ResourceCount: intPtr(10)},
			"ws-2": {ID: "ws-2", ProjectID: "prj-1", ResourceCount: intPtr(25)},
		},
		Admission: admission,
	})

	coll, err := state.NewCollector(state.Config{
		Writer:    store,
		Inventory: invProvider,
		Catalogue: cat,
		Clock:     clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	orgCfg := config.OrganizationConfig{
		Name:   "amb-org",
		ID:     "org-amb-01",
		APIURL: apiSrv.URL,
	}
	client := newTestClient(t, apiSrv.URL, orgCfg.EffectiveName(), clk)
	ctx := context.Background()

	// 1. Partial ambiguous 404: ws-1 succeeds, ws-2 (ResourceCount=25) returns generic 404.
	//    Must report CoveragePartial (never CoverageHealthy), mark ws-2 AccessUnknown,
	//    and never fabricate zero counts for ws-2.
	snap1, err := coll.Collect(ctx, orgCfg, client)
	if err != nil {
		t.Fatalf("partial ambiguous 404 Collect: %v", err)
	}
	if !snap1.Workspaces["ws-2"].AccessUnknown || snap1.Workspaces["ws-2"].HasState {
		t.Fatalf("expected ws-2 AccessUnknown=true, HasState=false; got %+v", snap1.Workspaces["ws-2"])
	}
	if snap1.Workspaces["ws-2"].ResourceCount != nil {
		t.Fatalf("expected ws-2 ResourceCount nil (no fabricated 0), got %v", *snap1.Workspaces["ws-2"].ResourceCount)
	}
	view1 := store.ReadAt(clk.Now())
	if len(view1.Partitions) != 1 || view1.Partitions[0].Coverage != snapshot.CoveragePartial {
		t.Fatalf("expected CoveragePartial, got %+v", view1.Partitions)
	}
	if _, ok := findGauge(view1, state.MetricStateSerial, telemetry.ScopeWorkspace, "org-amb-01", "prj-1", "ws-2"); ok {
		t.Fatal("did not expect serial gauge for ambiguous-404 ws-2")
	}

	// Without Explorer, the workspace list can still confirm a zero total.
	// Contradictory counts and an explicitly null RUM stay unknown.
	for _, tc := range []struct {
		name       string
		explorer   bool
		rum, total *int
		unknown    bool
	}{
		{"zero RUM with resources", true, intPtr(0), intPtr(25), true},
		{"positive RUM with zero total", true, intPtr(9), intPtr(0), true},
		{"null RUM with Explorer", true, nil, intPtr(0), true},
		{"unknown counts", false, nil, nil, true},
		{"zero total without Explorer", false, nil, intPtr(0), false},
	} {
		clk.Advance(time.Minute)
		invProvider.Set("amb-org", inventory.OrgInventory{
			OrganizationName: "amb-org", OrganizationID: "org-amb-01",
			Host: strings.TrimPrefix(apiSrv.URL, "http://"), CollectedAt: clk.Now(),
			ExplorerAvailable: tc.explorer,
			Workspaces: map[string]inventory.WorkspaceRecord{
				"ws-1": {ID: "ws-1", ProjectID: "prj-1", ResourceCount: intPtr(10)},
				"ws-2": {ID: "ws-2", ProjectID: "prj-1", ResourceCount: tc.rum, ResourceAllCount: tc.total},
			},
			Admission: admission,
		})
		mixed, err := coll.Collect(ctx, orgCfg, client)
		ws := mixed.Workspaces["ws-2"]
		if err != nil || ws.AccessUnknown != tc.unknown || ws.HasState || ws.Denied {
			t.Fatalf("%s: unexpected state %+v, err=%v", tc.name, ws, err)
		}
		want := snapshot.CoveragePartial
		if !tc.unknown {
			want = snapshot.CoverageHealthy
		}
		if got := store.ReadAt(clk.Now()).Partitions[0].Coverage; got != want {
			t.Errorf("%s: coverage %s, want %s", tc.name, got, want)
		}
		if (ws.ResourceCount == nil) != tc.unknown || (ws.ResourceCount != nil && *ws.ResourceCount != 0) {
			t.Errorf("%s: unexpected resource count %+v", tc.name, ws)
		}
	}

	// 2. All workspaces return ambiguous 404 (ws-1 previously had state serial=5, count=10).
	//    Even if inventory temporarily reports ResourceCount=0, prior state makes 404 ambiguous:
	//    must record CoverageDenied (never CoverageHealthy), classify ErrorDenied, and preserve
	//    ws-1's prior baseline!
	clk.Advance(30 * time.Minute)
	invProvider.Set("amb-org", inventory.OrgInventory{
		OrganizationName: "amb-org",
		OrganizationID:   "org-amb-01",
		Host:             strings.TrimPrefix(apiSrv.URL, "http://"),
		CollectedAt:      clk.Now(),
		Workspaces: map[string]inventory.WorkspaceRecord{
			"ws-1": {ID: "ws-1", ProjectID: "prj-1", ResourceCount: intPtr(0)},
			"ws-2": {ID: "ws-2", ProjectID: "prj-1", ResourceCount: nil},
		},
		Admission: admission,
	})
	mu.Lock()
	wsHandlers["ws-1"] = func(w http.ResponseWriter) {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"errors":[{"status":"404","title":"Not Found"}]}`))
	}
	mu.Unlock()

	_, err = coll.Collect(ctx, orgCfg, client)
	if !transport.IsDeniedOrHidden(err) {
		t.Fatalf("expected denied/hidden error for all-ambiguous 404, got %v", err)
	}
	if cls := schedule.ClassifyError(err); cls.Kind != scheduler.ErrorDenied {
		t.Fatalf("ClassifyError = %+v, want ErrorDenied", cls)
	}
	view2 := store.ReadAt(clk.Now())
	if len(view2.Partitions) != 1 || view2.Partitions[0].Coverage != snapshot.CoverageDenied {
		t.Fatalf("expected CoverageDenied when all workspaces return ambiguous 404, got %+v", view2.Partitions)
	}
	if stObs, ok := findGauge(view2, telemetry.MetricCollectionStatus, telemetry.ScopeOrganization, "org-amb-01", "", "",
		telemetry.Attribute{Key: telemetry.AttrCollector, Value: "state"},
		telemetry.Attribute{Key: telemetry.AttrCoverage, Value: "denied"},
	); !ok || stObs.Value != 1 {
		t.Fatalf("expected hcp2otel.collection.status{collector=state,coverage=denied}=1, got %+v (ok=%v)", stObs, ok)
	}

	// 3. Access recovers on ws-1 (count=14) while ws-2 is confirmed empty (ResourceCount=0, no prior state).
	//    ws-1's preserved baseline (10) produces +4 delta, and ws-2 confirmed absent yields CoverageHealthy!
	clk.Advance(30 * time.Minute)
	invProvider.Set("amb-org", inventory.OrgInventory{
		OrganizationName: "amb-org",
		OrganizationID:   "org-amb-01",
		Host:             strings.TrimPrefix(apiSrv.URL, "http://"),
		CollectedAt:      clk.Now(),
		Workspaces: map[string]inventory.WorkspaceRecord{
			"ws-1": {ID: "ws-1", ProjectID: "prj-1", ResourceCount: intPtr(14)},
			"ws-2": {ID: "ws-2", ProjectID: "prj-1", ResourceCount: intPtr(0)},
		},
		Admission: admission,
	})
	mu.Lock()
	wsHandlers["ws-1"] = func(w http.ResponseWriter) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{
				"id":   "sv-2",
				"type": "state-versions",
				"attributes": map[string]any{
					"serial":             6,
					"created-at":         clk.Now().Add(-1 * time.Minute).Format(time.RFC3339),
					"size":               1200,
					"status":             "finalized",
					"billable-rum-count": 14,
				},
			},
		})
	}
	mu.Unlock()

	snap3, err := coll.Collect(ctx, orgCfg, client)
	if err != nil {
		t.Fatalf("recovery Collect: %v", err)
	}
	if snap3.Workspaces["ws-1"].ResourceDelta != 4 {
		t.Fatalf("ws-1 delta after preserved baseline = %d, want 4 (14 - 10)", snap3.Workspaces["ws-1"].ResourceDelta)
	}
	if snap3.Workspaces["ws-2"].AccessUnknown || snap3.Workspaces["ws-2"].HasState {
		t.Fatalf("expected confirmed absent ws-2 (AccessUnknown=false, HasState=false), got %+v", snap3.Workspaces["ws-2"])
	}
	view3 := store.ReadAt(clk.Now())
	if len(view3.Partitions) != 1 || view3.Partitions[0].Coverage != snapshot.CoverageHealthy {
		t.Fatalf("expected CoverageHealthy after recovery + confirmed empty ws-2, got %+v", view3.Partitions)
	}
}

func TestStaleAndZeroTimestampInventoryRejected(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)

	var upstreamHits atomic.Int64
	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits.Add(1)
		w.Header().Set("Content-Type", "application/vnd.api+json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{
				"id":   "sv-fresh-1",
				"type": "state-versions",
				"attributes": map[string]any{
					"serial":             9,
					"created-at":         start.Add(-2 * time.Minute).Format(time.RFC3339),
					"size":               1024,
					"status":             "finalized",
					"billable-rum-count": 12,
				},
			},
		})
	}))
	defer apiSrv.Close()

	cat := extendedCatalogue(t)
	store, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	admitter, err := telemetry.NewEntityAdmitter(100)
	if err != nil {
		t.Fatalf("NewEntityAdmitter: %v", err)
	}
	admission, err := admitter.Admit("org-stale-01", []string{"ws-1"})
	if err != nil {
		t.Fatalf("Admit: %v", err)
	}

	invProvider := newStaticInventoryProvider()
	invProvider.Set("stale-org", inventory.OrgInventory{
		OrganizationName: "stale-org",
		OrganizationID:   "org-stale-01",
		Host:             strings.TrimPrefix(apiSrv.URL, "http://"),
		CollectedAt:      start,
		Workspaces: map[string]inventory.WorkspaceRecord{
			"ws-1": {ID: "ws-1", ProjectID: "prj-1", ResourceCount: intPtr(12)},
		},
		Admission: admission,
	})

	coll, err := state.NewCollector(state.Config{
		Writer:    store,
		Inventory: invProvider,
		Catalogue: cat,
		Clock:     clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	orgCfg := config.OrganizationConfig{
		Name:   "stale-org",
		ID:     "org-stale-01",
		APIURL: apiSrv.URL,
	}
	client := newTestClient(t, apiSrv.URL, orgCfg.EffectiveName(), clk)
	ctx := context.Background()

	// 1. Initial scan with fresh inventory succeeds and sets LastSuccessAt = start.
	if _, err := coll.Collect(ctx, orgCfg, client); err != nil {
		t.Fatalf("initial Collect: %v", err)
	}
	if upstreamHits.Load() != 1 {
		t.Fatalf("upstreamHits = %d, want 1", upstreamHits.Load())
	}
	view1 := store.ReadAt(clk.Now())
	if len(view1.Partitions) != 1 || view1.Partitions[0].Coverage != snapshot.CoverageHealthy || !view1.Partitions[0].LastSuccessAt.Equal(start) {
		t.Fatalf("expected healthy partition with LastSuccessAt=%v, got %+v", start, view1.Partitions)
	}

	// 2. Advance clock past DefaultInventoryMaxAge (15m) without refreshing inventory.
	//    Must fail with CoverageUnavailable, NOT publish CoverageHealthy, NOT advance
	//    LastSuccessAt, and perform 0 upstream state calls.
	clk.Advance(state.DefaultInventoryMaxAge + time.Second)
	if _, err := coll.Collect(ctx, orgCfg, client); err == nil {
		t.Fatal("expected error when inventory snapshot is stale")
	}
	if upstreamHits.Load() != 1 {
		t.Fatalf("expected 0 upstream requests on stale inventory, total hits = %d", upstreamHits.Load())
	}
	view2 := store.ReadAt(clk.Now())
	if len(view2.Partitions) != 1 {
		t.Fatalf("expected 1 partition, got %d", len(view2.Partitions))
	}
	if view2.Partitions[0].Coverage != snapshot.CoverageUnavailable {
		t.Fatalf("coverage = %q, want %q", view2.Partitions[0].Coverage, snapshot.CoverageUnavailable)
	}
	if !view2.Partitions[0].LastSuccessAt.Equal(start) {
		t.Fatalf("LastSuccessAt advanced to %v, want preserved %v", view2.Partitions[0].LastSuccessAt, start)
	}

	// 3. Stale empty inventory on a fresh store must NOT publish CoverageHealthy or advance LastSuccessAt.
	storeEmpty, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore(empty): %v", err)
	}
	emptyAdmission, err := admitter.Admit("org-empty-01", nil)
	if err != nil {
		t.Fatalf("Admit(empty): %v", err)
	}
	emptyProvider := newStaticInventoryProvider()
	emptyProvider.Set("empty-org", inventory.OrgInventory{
		OrganizationName: "empty-org",
		OrganizationID:   "org-empty-01",
		Host:             strings.TrimPrefix(apiSrv.URL, "http://"),
		CollectedAt:      clk.Now().Add(-(state.DefaultInventoryMaxAge + time.Minute)),
		Workspaces:       map[string]inventory.WorkspaceRecord{},
		Admission:        emptyAdmission,
	})
	emptyColl, err := state.NewCollector(state.Config{
		Writer:    storeEmpty,
		Inventory: emptyProvider,
		Catalogue: cat,
		Clock:     clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector(empty): %v", err)
	}
	if _, err := emptyColl.Collect(ctx, config.OrganizationConfig{
		Name:   "empty-org",
		ID:     "org-empty-01",
		APIURL: apiSrv.URL,
	}, newTestClient(t, apiSrv.URL, "empty-org", clk)); err == nil {
		t.Fatal("expected error for stale empty inventory")
	}
	viewEmpty := storeEmpty.ReadAt(clk.Now())
	if len(viewEmpty.Partitions) != 1 || viewEmpty.Partitions[0].Coverage == snapshot.CoverageHealthy || viewEmpty.Partitions[0].HasSuccess {
		t.Fatalf("stale empty inventory must not publish healthy coverage or success: %+v", viewEmpty.Partitions)
	}

	// 4. Zero CollectedAt on inventory must also be rejected as unavailable.
	emptyProvider.Set("empty-org", inventory.OrgInventory{
		OrganizationName: "empty-org",
		OrganizationID:   "org-empty-01",
		Host:             strings.TrimPrefix(apiSrv.URL, "http://"),
		CollectedAt:      time.Time{},
		Workspaces:       map[string]inventory.WorkspaceRecord{},
		Admission:        emptyAdmission,
	})
	if _, err := emptyColl.Collect(ctx, config.OrganizationConfig{
		Name:   "empty-org",
		ID:     "org-empty-01",
		APIURL: apiSrv.URL,
	}, newTestClient(t, apiSrv.URL, "empty-org", clk)); err == nil {
		t.Fatal("expected error for zero CollectedAt inventory")
	}
	viewZero := storeEmpty.ReadAt(clk.Now())
	if len(viewZero.Partitions) != 1 || viewZero.Partitions[0].Coverage != snapshot.CoverageUnavailable || viewZero.Partitions[0].HasSuccess {
		t.Fatalf("zero-timestamp inventory must report CoverageUnavailable with HasSuccess=false: %+v", viewZero.Partitions)
	}
}

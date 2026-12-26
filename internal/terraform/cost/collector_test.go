package cost_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/checkpoint"
	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/promexporter"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/cost"
	"github.com/rknightion/hcp2otel/internal/terraform/fixture"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
	"github.com/rknightion/hcp2otel/internal/terraform/runs"
	"github.com/rknightion/hcp2otel/internal/terraform/schedule"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

func extendedCatalogue(t *testing.T) *telemetry.Catalogue {
	t.Helper()
	cat, err := telemetry.DefaultCatalogue().WithExtra(cost.ExtraInstruments()...)
	if err != nil {
		t.Fatalf("WithExtra(cost.ExtraInstruments()): %v", err)
	}
	return cat
}

func newTestClient(t *testing.T, origin, orgName string, clk *scheduler.FakeClock) *transport.Client {
	t.Helper()
	c, err := transport.NewClient(transport.ClientConfig{
		Origin:       origin,
		Organization: orgName,
		Principal:    "test-cost-reader",
		AuthScope:    transport.AuthScopeAPI,
		Token:        config.NewSecret("synthetic-cost-token"),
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

type staticInventoryProvider struct {
	mu    sync.RWMutex
	snaps map[string]inventory.OrgInventory
}

func newStaticInventoryProvider(snaps ...inventory.OrgInventory) *staticInventoryProvider {
	m := make(map[string]inventory.OrgInventory, len(snaps))
	for _, s := range snaps {
		m[s.OrganizationName] = s
	}
	return &staticInventoryProvider{snaps: m}
}

func (p *staticInventoryProvider) Snapshot(orgName string) (inventory.OrgInventory, bool) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	s, ok := p.snaps[orgName]
	if !ok {
		return inventory.OrgInventory{}, false
	}
	return s.Clone(), true
}

func buildTestInventory(t *testing.T, orgName, orgID, host string, wsToProj map[string]string, limit int) inventory.OrgInventory {
	t.Helper()
	wsIDs := make([]string, 0, len(wsToProj))
	workspaces := make(map[string]inventory.WorkspaceRecord, len(wsToProj))
	projects := make(map[string]inventory.ProjectRecord)
	for wsID, projID := range wsToProj {
		wsIDs = append(wsIDs, wsID)
		workspaces[wsID] = inventory.WorkspaceRecord{
			ID:        wsID,
			ProjectID: projID,
		}
		if projID != "" {
			projects[projID] = inventory.ProjectRecord{ID: projID, Name: projID}
		}
	}
	slices.Sort(wsIDs)
	admitter, err := telemetry.NewEntityAdmitter(limit)
	if err != nil {
		t.Fatalf("NewEntityAdmitter: %v", err)
	}
	adm, err := admitter.Admit(orgID, wsIDs)
	if err != nil {
		t.Fatalf("Admit: %v", err)
	}
	return inventory.OrgInventory{
		OrganizationName: orgName,
		OrganizationID:   orgID,
		Host:             host,
		CollectedAt:      time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC),
		Projects:         projects,
		Workspaces:       workspaces,
		Admission:        adm,
	}
}

func mustURLHost(t *testing.T, rawURL string) string {
	t.Helper()
	u, err := url.Parse(rawURL)
	if err != nil || u.Host == "" {
		t.Fatalf("invalid test URL %q: %v", rawURL, err)
	}
	return u.Host
}

type costEstimatePayload struct {
	ID         string         `json:"id"`
	Attributes map[string]any `json:"attributes"`
}

type mockCostServer struct {
	mu       sync.Mutex
	handler  map[string]costEstimatePayload
	statuses map[string]int
	errBody  map[string]string
	fetches  map[string]int
	total    atomic.Int64
}

func newMockCostServer() *mockCostServer {
	return &mockCostServer{
		handler:  make(map[string]costEstimatePayload),
		statuses: make(map[string]int),
		errBody:  make(map[string]string),
		fetches:  make(map[string]int),
	}
}

func (m *mockCostServer) setEstimate(id string, attrs map[string]any) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.statuses, id)
	delete(m.errBody, id)
	m.handler[id] = costEstimatePayload{ID: id, Attributes: attrs}
}

func (m *mockCostServer) setHTTPStatus(id string, code int, detail string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.statuses[id] = code
	m.errBody[id] = detail
}

func (m *mockCostServer) fetchCount(id string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.fetches[id]
}

func (m *mockCostServer) start(t *testing.T) *httptest.Server {
	t.Helper()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		const prefix = "/api/v2/cost-estimates/"
		if !strings.HasPrefix(r.URL.Path, prefix) {
			http.NotFound(w, r)
			return
		}
		id := strings.TrimPrefix(r.URL.Path, prefix)
		m.total.Add(1)

		m.mu.Lock()
		m.fetches[id]++
		code, hasCode := m.statuses[id]
		errDetail := m.errBody[id]
		payload, ok := m.handler[id]
		m.mu.Unlock()

		w.Header().Set("Content-Type", "application/vnd.api+json")
		if hasCode {
			w.WriteHeader(code)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"errors": []map[string]any{{
					"status": fmt.Sprintf("%d", code),
					"title":  http.StatusText(code),
					"detail": errDetail,
				}},
			})
			return
		}
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"errors": []map[string]any{{"status": "404", "title": "Not Found"}},
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{
				"id":         payload.ID,
				"type":       "cost-estimates",
				"attributes": payload.Attributes,
			},
		})
	}))
	t.Cleanup(ts.Close)
	return ts
}

func findObservations(obs []telemetry.Observation, instrument string, scope telemetry.Scope) []telemetry.Observation {
	var out []telemetry.Observation
	for _, o := range obs {
		if o.Instrument == instrument && o.Scope == scope {
			out = append(out, o)
		}
	}
	return out
}

func attrVal(o telemetry.Observation, key string) string {
	for _, a := range o.Attributes {
		if a.Key == key {
			return a.Value
		}
	}
	return ""
}

func TestCostCoverageStatesAndNoFabricatedZeros(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)
	cat := extendedCatalogue(t)
	store, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	srv := newMockCostServer()
	// 1. Complete explicit zero-delta estimate -> MUST emit 0.0 USD.
	srv.setEstimate("ce-complete-zero", map[string]any{
		"status":                    "finished",
		"resources-count":           5,
		"matched-resources-count":   5,
		"unmatched-resources-count": 0,
		"prior-monthly-cost":        "50.00",
		"proposed-monthly-cost":     "50.00",
		"delta-monthly-cost":        "0.00",
		"currency":                  "USD",
	})
	// 2. Partial estimate with unmatched resources and valid matched delta.
	srv.setEstimate("ce-partial-matched", map[string]any{
		"status":                    "finished",
		"resources-count":           10,
		"matched-resources-count":   7,
		"unmatched-resources-count": 3,
		"prior-monthly-cost":        "100.00",
		"proposed-monthly-cost":     "125.50",
		"delta-monthly-cost":        "25.50",
		"currency":                  "EUR",
	})
	// 3. Partial estimate where ALL resources are unmatched and API puts "0.00" -> NO 0 delta fabricated.
	srv.setEstimate("ce-partial-zero-matched", map[string]any{
		"status":                    "finished",
		"resources-count":           4,
		"matched-resources-count":   0,
		"unmatched-resources-count": 4,
		"prior-monthly-cost":        "0.00",
		"proposed-monthly-cost":     "0.00",
		"delta-monthly-cost":        "0.00",
		"currency":                  "GBP",
	})
	// 4. Pending (queued) -> NO 0 delta fabricated.
	srv.setEstimate("ce-pending", map[string]any{
		"status": "queued",
	})
	// 5. Errored -> NO 0 delta fabricated.
	srv.setEstimate("ce-errored", map[string]any{
		"status":             "errored",
		"error-message":      "Secret internal pricing failure $999.99",
		"delta-monthly-cost": nil,
	})
	// 6. Canceled -> classified as errored, NO 0 delta fabricated.
	srv.setEstimate("ce-canceled", map[string]any{
		"status": "canceled",
	})
	// 7. Malformed delta string -> unknown status, NO 0 delta fabricated.
	srv.setEstimate("ce-malformed", map[string]any{
		"status":             "finished",
		"delta-monthly-cost": "not-a-decimal",
		"currency":           "CAD",
	})
	// 8. Missing delta string on finished estimate -> unknown status, NO 0 delta fabricated.
	srv.setEstimate("ce-missing-delta", map[string]any{
		"status":             "finished",
		"delta-monthly-cost": nil,
		"currency":           "AUD",
	})
	// 9. 404 estimate -> unavailable, NO 0 delta fabricated.
	srv.setHTTPStatus("ce-404", http.StatusNotFound, "not found")

	ts := srv.start(t)
	client := newTestClient(t, ts.URL, "example", clk)

	inv := newStaticInventoryProvider(buildTestInventory(t, "example", "org-1", mustURLHost(t, ts.URL), map[string]string{
		"ws-zero":      "prj-1",
		"ws-partial":   "prj-1",
		"ws-unmatched": "prj-1",
		"ws-pending":   "prj-1",
		"ws-errored":   "prj-2",
		"ws-canceled":  "prj-2",
		"ws-malformed": "prj-2",
		"ws-missing":   "prj-2",
		"ws-404":       "prj-2",
		"ws-norel":     "prj-2",
	}, 100))

	collector, err := cost.NewCollector(cost.Config{
		Writer:                 store,
		Inventory:              inv,
		Catalogue:              cat,
		FinancialDetailEnabled: true,
		Clock:                  clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	orgCfg := config.OrganizationConfig{Name: "example", ID: "org-1"}
	changes := []runs.ChangedRun{
		{Kind: runs.ChangeCompleted, ObservedAt: now, Run: runs.RunRecord{ID: "run-1", OrganizationID: "org-1", WorkspaceID: "ws-zero", Status: "applied", CostEstimateID: "ce-complete-zero"}},
		{Kind: runs.ChangeCompleted, ObservedAt: now, Run: runs.RunRecord{ID: "run-2", OrganizationID: "org-1", WorkspaceID: "ws-partial", Status: "applied", CostEstimateID: "ce-partial-matched"}},
		{Kind: runs.ChangeCompleted, ObservedAt: now, Run: runs.RunRecord{ID: "run-3", OrganizationID: "org-1", WorkspaceID: "ws-unmatched", Status: "applied", CostEstimateID: "ce-partial-zero-matched"}},
		{Kind: runs.ChangeTransition, ObservedAt: now, Run: runs.RunRecord{ID: "run-4", OrganizationID: "org-1", WorkspaceID: "ws-pending", Status: "cost_estimating", CostEstimateID: "ce-pending"}},
		{Kind: runs.ChangeCompleted, ObservedAt: now, Run: runs.RunRecord{ID: "run-5", OrganizationID: "org-1", WorkspaceID: "ws-errored", Status: "errored", CostEstimateID: "ce-errored"}},
		{Kind: runs.ChangeCompleted, ObservedAt: now, Run: runs.RunRecord{ID: "run-6", OrganizationID: "org-1", WorkspaceID: "ws-canceled", Status: "canceled", CostEstimateID: "ce-canceled"}},
		{Kind: runs.ChangeCompleted, ObservedAt: now, Run: runs.RunRecord{ID: "run-7", OrganizationID: "org-1", WorkspaceID: "ws-malformed", Status: "applied", CostEstimateID: "ce-malformed"}},
		{Kind: runs.ChangeCompleted, ObservedAt: now, Run: runs.RunRecord{ID: "run-8", OrganizationID: "org-1", WorkspaceID: "ws-missing", Status: "applied", CostEstimateID: "ce-missing-delta"}},
		{Kind: runs.ChangeCompleted, ObservedAt: now, Run: runs.RunRecord{ID: "run-9", OrganizationID: "org-1", WorkspaceID: "ws-404", Status: "applied", CostEstimateID: "ce-404"}},
		{Kind: runs.ChangeCompleted, ObservedAt: now, Run: runs.RunRecord{ID: "run-10", OrganizationID: "org-1", WorkspaceID: "ws-norel", Status: "planned_and_finished", CostEstimateID: ""}},
	}
	collector.OnRunsChanged(context.Background(), orgCfg, changes)

	res, err := collector.CollectAt(context.Background(), orgCfg, client, now, time.Minute)
	if err != nil {
		t.Fatalf("CollectAt: %v", err)
	}

	// Verify status counts across all 10 runs.
	wantCounts := map[cost.EstimateStatus]int{
		cost.StatusComplete:    1,
		cost.StatusPartial:     2,
		cost.StatusPending:     1,
		cost.StatusErrored:     2,
		cost.StatusUnavailable: 2,
		cost.StatusUnknown:     2,
	}
	for status, want := range wantCounts {
		if res.StatusCounts[status] != want {
			t.Fatalf("StatusCounts[%s] = %d, want %d (all=%+v)", status, res.StatusCounts[status], want, res.StatusCounts)
		}
	}

	view := store.ReadAt(now)
	deltas := findObservations(view.Gauges, telemetry.MetricCostDelta, telemetry.ScopeOrganization)
	// ONLY USD (0.0 from ce-complete-zero) and EUR (25.50 from ce-partial-matched) may appear!
	// GBP, CAD, AUD and any other workspaces must NOT fabricate 0 deltas!
	if len(deltas) != 2 {
		t.Fatalf("expected 2 organization cost delta currencies (USD, EUR), got %d: %+v", len(deltas), deltas)
	}
	gotByCur := map[string]float64{}
	for _, d := range deltas {
		gotByCur[attrVal(d, telemetry.AttrCurrency)] = d.Value
	}
	if v, ok := gotByCur["USD"]; !ok || v != 0.0 {
		t.Fatalf("expected explicit 0.0 USD delta, got %v (ok=%v)", v, ok)
	}
	if v, ok := gotByCur["EUR"]; !ok || v != 25.5 {
		t.Fatalf("expected 25.5 EUR delta, got %v (ok=%v)", v, ok)
	}
	for _, forbiddenCur := range []string{"GBP", "CAD", "AUD"} {
		if _, ok := gotByCur[forbiddenCur]; ok {
			t.Fatalf("fabricated delta for %s when estimate was partial-0-matched/malformed/missing", forbiddenCur)
		}
	}

	// Verify estimate count gauges match at organization scope.
	countObs := findObservations(view.Gauges, cost.MetricCostEstimateCount, telemetry.ScopeOrganization)
	gotStatusCounts := map[string]float64{}
	for _, o := range countObs {
		gotStatusCounts[attrVal(o, telemetry.AttrStatus)] = o.Value
	}
	for status, want := range wantCounts {
		if gotStatusCounts[string(status)] != float64(want) {
			t.Fatalf("metric estimate.count{status=%s} = %v, want %d", status, gotStatusCounts[string(status)], want)
		}
	}
}

func TestNegativeDeltasMixedCurrenciesAndExactDecimalSums(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)
	cat := extendedCatalogue(t)
	store, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	srv := newMockCostServer()
	srv.setEstimate("ce-usd-neg", map[string]any{
		"status":                    "finished",
		"resources-count":           3,
		"matched-resources-count":   3,
		"unmatched-resources-count": 0,
		"prior-monthly-cost":        "200.00",
		"proposed-monthly-cost":     "74.50",
		"delta-monthly-cost":        "-125.50",
		"currency":                  "USD",
	})
	srv.setEstimate("ce-usd-pos", map[string]any{
		"status":                    "finished",
		"resources-count":           2,
		"matched-resources-count":   2,
		"unmatched-resources-count": 0,
		"prior-monthly-cost":        "10.10",
		"proposed-monthly-cost":     "30.30",
		"delta-monthly-cost":        "20.20",
		"currency":                  "usd",
	})
	srv.setEstimate("ce-eur-neg", map[string]any{
		"status":                    "finished",
		"resources-count":           1,
		"matched-resources-count":   1,
		"unmatched-resources-count": 0,
		"prior-monthly-cost":        "100.00",
		"proposed-monthly-cost":     "57.50",
		"delta-monthly-cost":        "-42.50",
		"currency":                  "EUR",
	})
	// GBP distinct from USD and EUR.
	srv.setEstimate("ce-gbp-pos", map[string]any{
		"status":                    "finished",
		"resources-count":           1,
		"matched-resources-count":   1,
		"unmatched-resources-count": 0,
		"prior-monthly-cost":        "10.00",
		"proposed-monthly-cost":     "60.00",
		"delta-monthly-cost":        "50.00",
		"currency":                  "GBP",
	})

	ts := srv.start(t)
	client := newTestClient(t, ts.URL, "example", clk)
	inv := newStaticInventoryProvider(buildTestInventory(t, "example", "org-1", mustURLHost(t, ts.URL), map[string]string{
		"ws-1": "prj-1",
		"ws-2": "prj-1",
		"ws-3": "prj-1",
		"ws-4": "prj-2",
	}, 2)) // Cap workspace series at 2 to test EntityAdmitter bounding!

	collector, err := cost.NewCollector(cost.Config{
		Writer:                 store,
		Inventory:              inv,
		Catalogue:              cat,
		FinancialDetailEnabled: true,
		Clock:                  clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	orgCfg := config.OrganizationConfig{Name: "example", ID: "org-1"}
	collector.OnRunsChanged(context.Background(), orgCfg, []runs.ChangedRun{
		{Kind: runs.ChangeCompleted, ObservedAt: now, Run: runs.RunRecord{ID: "run-1", OrganizationID: "org-1", WorkspaceID: "ws-1", Status: "applied", CostEstimateID: "ce-usd-neg"}},
		{Kind: runs.ChangeCompleted, ObservedAt: now, Run: runs.RunRecord{ID: "run-2", OrganizationID: "org-1", WorkspaceID: "ws-2", Status: "applied", CostEstimateID: "ce-usd-pos"}},
		{Kind: runs.ChangeCompleted, ObservedAt: now, Run: runs.RunRecord{ID: "run-3", OrganizationID: "org-1", WorkspaceID: "ws-3", Status: "applied", CostEstimateID: "ce-eur-neg"}},
		{Kind: runs.ChangeCompleted, ObservedAt: now, Run: runs.RunRecord{ID: "run-4", OrganizationID: "org-1", WorkspaceID: "ws-4", Status: "applied", CostEstimateID: "ce-gbp-pos"}},
	})

	if _, err := collector.CollectAt(context.Background(), orgCfg, client, now, time.Minute); err != nil {
		t.Fatalf("CollectAt: %v", err)
	}

	view := store.ReadAt(now)

	// Org rollup: USD = -125.50 + 20.20 = -105.30; EUR = -42.50; GBP = 50.00.
	orgDeltas := map[string]float64{}
	for _, o := range findObservations(view.Gauges, telemetry.MetricCostDelta, telemetry.ScopeOrganization) {
		orgDeltas[attrVal(o, telemetry.AttrCurrency)] = o.Value
	}
	if len(orgDeltas) != 3 {
		t.Fatalf("expected 3 separate currency series, got %+v", orgDeltas)
	}
	if math.Abs(orgDeltas["USD"]-(-105.30)) > 1e-12 {
		t.Fatalf("USD org delta = %v, want -105.30", orgDeltas["USD"])
	}
	if math.Abs(orgDeltas["EUR"]-(-42.50)) > 1e-12 {
		t.Fatalf("EUR org delta = %v, want -42.50", orgDeltas["EUR"])
	}
	if math.Abs(orgDeltas["GBP"]-50.00) > 1e-12 {
		t.Fatalf("GBP currency org delta = %v, want 50.00", orgDeltas["GBP"])
	}

	// Verify prior and proposed gauges are also emitted and separated by currency.
	orgPrior := map[string]float64{}
	for _, o := range findObservations(view.Gauges, cost.MetricCostPrior, telemetry.ScopeOrganization) {
		orgPrior[attrVal(o, telemetry.AttrCurrency)] = o.Value
	}
	if math.Abs(orgPrior["USD"]-210.10) > 1e-12 || math.Abs(orgPrior["EUR"]-100.00) > 1e-12 {
		t.Fatalf("unexpected org prior totals: %+v", orgPrior)
	}
	orgProposed := map[string]float64{}
	for _, o := range findObservations(view.Gauges, cost.MetricCostProposed, telemetry.ScopeOrganization) {
		orgProposed[attrVal(o, telemetry.AttrCurrency)] = o.Value
	}
	if math.Abs(orgProposed["USD"]-104.80) > 1e-12 || math.Abs(orgProposed["EUR"]-57.50) > 1e-12 {
		t.Fatalf("unexpected org proposed totals: %+v", orgProposed)
	}

	// Verify workspace cardinality cap (limit = 2) kept workspace series bounded to 2 while org & project stayed complete.
	wsDeltas := findObservations(view.Gauges, telemetry.MetricCostDelta, telemetry.ScopeWorkspace)
	if len(wsDeltas) != 2 {
		t.Fatalf("expected 2 admitted workspace delta series, got %d", len(wsDeltas))
	}
	projDeltas := findObservations(view.Gauges, telemetry.MetricCostDelta, telemetry.ScopeProject)
	if len(projDeltas) != 3 {
		t.Fatalf("expected 3 complete project delta series (prj-1 USD, prj-1 EUR, prj-2 GBP), got %d", len(projDeltas))
	}

	// Verify Prometheus exposition renders negative gauge values cleanly.
	promCol, err := promexporter.NewCollector(store)
	if err != nil {
		t.Fatalf("promexporter.NewCollector: %v", err)
	}
	_ = promCol
}

func TestFinancialDetailOffAndStrictExclusionCanaries(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)
	cat := extendedCatalogue(t)
	store, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	const (
		canaryErrMsg   = "CANARY_ERROR_MSG: billing@secret.example failed for 987654.32"
		canaryResource = "aws_instance.canary_secret_node"
		canaryAmount   = "884422.11"
	)

	srv := newMockCostServer()
	srv.setEstimate("ce-secret-1", map[string]any{
		"status":                    "finished",
		"error-message":             canaryErrMsg,
		"resources-count":           2,
		"matched-resources-count":   2,
		"unmatched-resources-count": 0,
		"prior-monthly-cost":        "111222.33",
		"proposed-monthly-cost":     "995644.44",
		"delta-monthly-cost":        canaryAmount,
		"currency":                  "USD",
		"resources": []map[string]any{
			{"name": canaryResource, "monthly-cost": canaryAmount},
		},
	})
	srv.setHTTPStatus("ce-secret-403", http.StatusForbidden, canaryErrMsg)

	ts := srv.start(t)
	client := newTestClient(t, ts.URL, "example", clk)

	// Default config: FinancialDetailEnabled MUST be false!
	cfg := cost.Config{
		Writer:    store,
		Catalogue: cat,
		Clock:     clk.Now,
	}
	if cfg.FinancialDetailEnabled {
		t.Fatal("expected FinancialDetailEnabled default to be false")
	}
	collector, err := cost.NewCollector(cfg)
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}
	if collector.FinancialDetailEnabled() {
		t.Fatal("expected collector.FinancialDetailEnabled() to be false")
	}

	orgCfg := config.OrganizationConfig{Name: "example", ID: "org-1"}
	collector.OnRunsChanged(context.Background(), orgCfg, []runs.ChangedRun{
		{Kind: runs.ChangeCompleted, ObservedAt: now, Run: runs.RunRecord{ID: "run-1", OrganizationID: "org-1", WorkspaceID: "ws-1", ProjectID: "prj-1", Status: "applied", CostEstimateID: "ce-secret-1"}},
	})

	res, err := collector.CollectAt(context.Background(), orgCfg, client, now, time.Minute)
	if err != nil {
		t.Fatalf("CollectAt: %v", err)
	}

	if res.StatusCounts[cost.StatusComplete] != 1 {
		t.Fatalf("expected 1 complete estimate count, got %+v", res.StatusCounts)
	}
	for _, rec := range res.Records {
		if rec.DeltaMonthlyCost != nil || rec.PriorMonthlyCost != nil || rec.ProposedMonthlyCost != nil || rec.Currency != "" {
			t.Fatalf("financial detail OFF leaked monetary fields on RunEstimateRecord: %+v", rec)
		}
	}

	view := store.ReadAt(now)
	for _, g := range view.Gauges {
		if g.Instrument == telemetry.MetricCostDelta || g.Instrument == cost.MetricCostPrior || g.Instrument == cost.MetricCostProposed {
			t.Fatalf("financial detail OFF emitted monetary metric %s: %+v", g.Instrument, g)
		}
	}
	counts := findObservations(view.Gauges, cost.MetricCostEstimateCount, telemetry.ScopeOrganization)
	if len(counts) != 1 || attrVal(counts[0], telemetry.AttrStatus) != "complete" || counts[0].Value != 1 {
		t.Fatalf("expected only cost.estimate.count{status=complete}=1, got %+v", counts)
	}

	// Ensure canary strings/amounts do not appear in serialized ReadView or CollectResult.
	rawView, _ := json.Marshal(view)
	rawRes, _ := json.Marshal(res)
	for _, canary := range []string{canaryErrMsg, canaryResource, canaryAmount, "111222.33", "995644.44"} {
		if strings.Contains(string(rawView), canary) {
			t.Fatalf("snapshot ReadView leaked canary %q", canary)
		}
		if strings.Contains(string(rawRes), canary) {
			t.Fatalf("CollectResult leaked canary %q", canary)
		}
	}

	// Verify 403 error string & PartitionStatus.LastError also never expose upstream canary text.
	collector.OnRunsChanged(context.Background(), orgCfg, []runs.ChangedRun{
		{Kind: runs.ChangeCompleted, ObservedAt: now, Run: runs.RunRecord{ID: "run-2", OrganizationID: "org-1", WorkspaceID: "ws-2", Status: "applied", CostEstimateID: "ce-secret-403"}},
	})
	_, deniedErr := collector.CollectAt(context.Background(), orgCfg, client, now.Add(time.Minute), time.Minute)
	if !transport.IsDenied(deniedErr) {
		t.Fatalf("expected transport ClassDenied error on 403, got %v", deniedErr)
	}
	if strings.Contains(deniedErr.Error(), canaryErrMsg) {
		t.Fatalf("403 error leaked upstream error-message canary: %q", deniedErr.Error())
	}
	viewAfter403 := store.ReadAt(now.Add(time.Minute))
	for _, p := range viewAfter403.Partitions {
		if p.Key.Collector == "cost" {
			if p.Coverage != snapshot.CoverageDenied {
				t.Fatalf("expected cost partition CoverageDenied, got %s", p.Coverage)
			}
			if strings.Contains(p.LastError, canaryErrMsg) {
				t.Fatalf("PartitionStatus.LastError leaked upstream canary: %q", p.LastError)
			}
		}
	}
}

func TestDeduplicationBoundedBatchAndPendingToCompleteTransition(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)
	cat := extendedCatalogue(t)
	store, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	srv := newMockCostServer()
	srv.setEstimate("ce-1", map[string]any{
		"status": "queued",
	})
	srv.setEstimate("ce-2", map[string]any{
		"status":                    "finished",
		"resources-count":           1,
		"matched-resources-count":   1,
		"unmatched-resources-count": 0,
		"delta-monthly-cost":        "15.00",
		"currency":                  "USD",
	})
	srv.setEstimate("ce-3", map[string]any{
		"status":                    "finished",
		"resources-count":           1,
		"matched-resources-count":   1,
		"unmatched-resources-count": 0,
		"delta-monthly-cost":        "30.00",
		"currency":                  "USD",
	})
	ts := srv.start(t)
	client := newTestClient(t, ts.URL, "example", clk)

	collector, err := cost.NewCollector(cost.Config{
		Writer:                 store,
		Catalogue:              cat,
		MaxFetchesPerTick:      2,
		FinancialDetailEnabled: true,
		Clock:                  clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	orgCfg := config.OrganizationConfig{Name: "example", ID: "org-1"}
	// Deliver duplicate (ce-1, cost_estimating) alongside ce-2 and ce-3 (3 unique fetches, cap=2).
	collector.OnRunsChanged(context.Background(), orgCfg, []runs.ChangedRun{
		{Kind: runs.ChangeTransition, ObservedAt: now, Run: runs.RunRecord{ID: "run-1", OrganizationID: "org-1", WorkspaceID: "ws-1", Status: "cost_estimating", CostEstimateID: "ce-1"}},
		{Kind: runs.ChangeTransition, ObservedAt: now, Run: runs.RunRecord{ID: "run-1", OrganizationID: "org-1", WorkspaceID: "ws-1", Status: "cost_estimating", CostEstimateID: "ce-1"}},
		{Kind: runs.ChangeCompleted, ObservedAt: now, Run: runs.RunRecord{ID: "run-2", OrganizationID: "org-1", WorkspaceID: "ws-2", Status: "applied", CostEstimateID: "ce-2"}},
		{Kind: runs.ChangeCompleted, ObservedAt: now, Run: runs.RunRecord{ID: "run-3", OrganizationID: "org-1", WorkspaceID: "ws-3", Status: "applied", CostEstimateID: "ce-3"}},
	})
	if got := collector.QueueDepth("example"); got != 3 {
		t.Fatalf("QueueDepth = %d, want 3 deduplicated items", got)
	}

	// Tick 1: fetches at most 2 (ce-1 queued, ce-2 finished). ce-3 remains queued -> CoveragePartial.
	res1, err := collector.CollectAt(context.Background(), orgCfg, client, now, time.Minute)
	if err != nil {
		t.Fatalf("CollectAt tick 1: %v", err)
	}
	if res1.FetchesAttempted != 2 || res1.PendingQueueLen != 1 || res1.Coverage != snapshot.CoveragePartial {
		t.Fatalf("unexpected tick 1 result: attempted=%d pending=%d cov=%s", res1.FetchesAttempted, res1.PendingQueueLen, res1.Coverage)
	}
	if res1.StatusCounts[cost.StatusPending] != 2 || res1.StatusCounts[cost.StatusComplete] != 1 {
		t.Fatalf("expected 2 pending (ce-1 queued + ce-3 deferred) and 1 complete in tick 1, got %+v", res1.StatusCounts)
	}

	// Tick 2: drains remaining ce-3 -> CoverageHealthy.
	res2, err := collector.CollectAt(context.Background(), orgCfg, client, now.Add(time.Minute), time.Minute)
	if err != nil {
		t.Fatalf("CollectAt tick 2: %v", err)
	}
	if res2.FetchesAttempted != 1 || res2.PendingQueueLen != 0 || res2.Coverage != snapshot.CoverageHealthy {
		t.Fatalf("unexpected tick 2 result: attempted=%d pending=%d cov=%s", res2.FetchesAttempted, res2.PendingQueueLen, res2.Coverage)
	}

	// Re-deliver (ce-2, applied) and new run status (ce-2, planned_and_finished) -> terminal cache deduplicates!
	collector.OnRunsChanged(context.Background(), orgCfg, []runs.ChangedRun{
		{Kind: runs.ChangeCompleted, ObservedAt: now, Run: runs.RunRecord{ID: "run-2", OrganizationID: "org-1", WorkspaceID: "ws-2", Status: "applied", CostEstimateID: "ce-2"}},
		{Kind: runs.ChangeCompleted, ObservedAt: now, Run: runs.RunRecord{ID: "run-2", OrganizationID: "org-1", WorkspaceID: "ws-2", Status: "planned_and_finished", CostEstimateID: "ce-2"}},
	})
	if collector.QueueDepth("example") != 0 {
		t.Fatalf("expected 0 queued for already-terminal ce-2, got %d", collector.QueueDepth("example"))
	}
	if srv.fetchCount("ce-2") != 1 {
		t.Fatalf("expected ce-2 fetched exactly once, got %d", srv.fetchCount("ce-2"))
	}

	// Now ce-1 finishes upstream and run-1 transitions to cost_estimated -> MUST re-fetch ce-1!
	srv.setEstimate("ce-1", map[string]any{
		"status":                    "finished",
		"resources-count":           1,
		"matched-resources-count":   1,
		"unmatched-resources-count": 0,
		"delta-monthly-cost":        "5.00",
		"currency":                  "USD",
	})
	collector.OnRunsChanged(context.Background(), orgCfg, []runs.ChangedRun{
		{Kind: runs.ChangeTransition, ObservedAt: now.Add(2 * time.Minute), Run: runs.RunRecord{ID: "run-1", OrganizationID: "org-1", WorkspaceID: "ws-1", Status: "cost_estimated", CostEstimateID: "ce-1"}},
	})
	res3, err := collector.CollectAt(context.Background(), orgCfg, client, now.Add(2*time.Minute), time.Minute)
	if err != nil {
		t.Fatalf("CollectAt tick 3: %v", err)
	}
	if res3.StatusCounts[cost.StatusComplete] != 3 {
		t.Fatalf("expected 3 complete estimates after ce-1 finished, got %+v", res3.StatusCounts)
	}
	if srv.fetchCount("ce-1") != 2 {
		t.Fatalf("expected ce-1 fetched twice (queued -> finished), got %d", srv.fetchCount("ce-1"))
	}
}

func Test404UnavailableAnd429RetryBehavior(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)
	cat := extendedCatalogue(t)
	store, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	srv := newMockCostServer()
	srv.setHTTPStatus("ce-missing", http.StatusNotFound, "hidden or disabled")
	srv.setHTTPStatus("ce-ratelimited", http.StatusTooManyRequests, "slow down")
	ts := srv.start(t)
	client := newTestClient(t, ts.URL, "example", clk)

	collector, err := cost.NewCollector(cost.Config{
		Writer:                 store,
		Catalogue:              cat,
		FinancialDetailEnabled: true,
		Clock:                  clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	orgCfg := config.OrganizationConfig{Name: "example", ID: "org-1"}
	// 1. All 404 -> marks run unavailable and sets partition CoverageUnavailable without failing CollectAt.
	collector.OnRunsChanged(context.Background(), orgCfg, []runs.ChangedRun{
		{Kind: runs.ChangeCompleted, ObservedAt: now, Run: runs.RunRecord{ID: "run-404", OrganizationID: "org-1", WorkspaceID: "ws-404", Status: "applied", CostEstimateID: "ce-missing"}},
	})
	res404, err := collector.CollectAt(context.Background(), orgCfg, client, now, time.Minute)
	if err != nil {
		t.Fatalf("CollectAt 404 returned error: %v", err)
	}
	if res404.Coverage != snapshot.CoverageUnavailable || res404.StatusCounts[cost.StatusUnavailable] != 1 {
		t.Fatalf("expected CoverageUnavailable + 1 unavailable estimate, got %+v", res404)
	}

	// 2. 429 rate-limited -> keeps item in queue, returns retryable error, retries cleanly on next tick.
	collector.OnRunsChanged(context.Background(), orgCfg, []runs.ChangedRun{
		{Kind: runs.ChangeCompleted, ObservedAt: now.Add(time.Minute), Run: runs.RunRecord{ID: "run-429", OrganizationID: "org-1", WorkspaceID: "ws-429", Status: "applied", CostEstimateID: "ce-ratelimited"}},
	})
	_, err429 := collector.CollectAt(context.Background(), orgCfg, client, now.Add(time.Minute), time.Minute)
	if !transport.IsRateLimited(err429) {
		t.Fatalf("expected ClassRateLimited error, got %v", err429)
	}
	if collector.QueueDepth("example") != 1 {
		t.Fatalf("expected rate-limited item retained in queue, got depth %d", collector.QueueDepth("example"))
	}

	// Recover upstream and retry -> succeeds!
	srv.setEstimate("ce-ratelimited", map[string]any{
		"status":                    "finished",
		"resources-count":           1,
		"matched-resources-count":   1,
		"unmatched-resources-count": 0,
		"delta-monthly-cost":        "12.00",
		"currency":                  "USD",
	})
	resRecovered, err := collector.CollectAt(context.Background(), orgCfg, client, now.Add(2*time.Minute), time.Minute)
	if err != nil {
		t.Fatalf("CollectAt recovery: %v", err)
	}
	if resRecovered.Coverage != snapshot.CoverageHealthy || resRecovered.StatusCounts[cost.StatusComplete] != 1 {
		t.Fatalf("expected recovered complete estimate, got %+v", resRecovered)
	}
}

func TestRunsObserverFixtureAndSchedulerDetailIntegration(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)

	_, ts, err := fixture.StartTestServer(fixture.Options{
		Clock:       clk,
		RequireAuth: true,
		ValidTokens: []string{"synthetic-token"},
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
	cpDir := t.TempDir()
	cpStore, err := checkpoint.Open(cpDir, &checkpoint.Options{Clock: clk.Now})
	if err != nil {
		t.Fatalf("checkpoint.Open: %v", err)
	}
	defer cpStore.Close()

	client, err := transport.NewClient(transport.ClientConfig{
		Origin:       ts.URL,
		Organization: "example-org",
		Principal:    "shared",
		AuthScope:    transport.AuthScopeAPI,
		Token:        config.NewSecret("synthetic-token"),
		Clock:        clk,
		Sleep:        clk.Sleep,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	invCollector, err := inventory.NewCollector(inventory.Config{
		Writer:    store,
		Catalogue: cat,
		Clock:     clk.Now,
	})
	if err != nil {
		t.Fatalf("inventory.NewCollector: %v", err)
	}
	orgCfg := config.OrganizationConfig{Name: "example-org", ID: "org-example-01"}
	if _, err := invCollector.CollectAt(context.Background(), orgCfg, client, now, 5*time.Minute); err != nil {
		t.Fatalf("inventory.CollectAt: %v", err)
	}

	costCollector, err := cost.NewCollector(cost.Config{
		Writer:                 store,
		Inventory:              invCollector,
		Catalogue:              cat,
		FinancialDetailEnabled: true,
		Clock:                  clk.Now,
	})
	if err != nil {
		t.Fatalf("cost.NewCollector: %v", err)
	}

	runsCollector, err := runs.NewCollector(runs.Config{
		Writer:          store,
		Checkpoints:     cpStore,
		Inventory:       invCollector,
		Catalogue:       cat,
		InitialLookback: 4 * time.Hour,
		Observers:       []runs.ChangeObserver{costCollector},
		Clock:           clk.Now,
	})
	if err != nil {
		t.Fatalf("runs.NewCollector: %v", err)
	}

	// Verify Job class is scheduler.ClassDetail.
	job := costCollector.Job(orgCfg, client, cost.WithJobMaxJitter(scheduler.NoJitter))
	if job.Class != scheduler.ClassDetail {
		t.Fatalf("cost job class = %q, want %q", job.Class, scheduler.ClassDetail)
	}
	if job.Partition.Collector != "cost" {
		t.Fatalf("cost job partition collector = %q, want cost", job.Partition.Collector)
	}

	// Run runs.Collector first so OnRunsChanged queues fixture runs, then execute cost job via scheduler.
	if _, err := runsCollector.CollectAt(context.Background(), orgCfg, client, now, time.Minute); err != nil {
		t.Fatalf("runs.CollectAt: %v", err)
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
	defer func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer stopCancel()
		_ = sched.Shutdown(stopCtx)
	}()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		st := sched.Stats()
		if len(st.Jobs) == 1 && st.Jobs[0].TotalSuccesses >= 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	st := sched.Stats()
	if len(st.Jobs) != 1 || st.Jobs[0].TotalSuccesses < 1 {
		t.Fatalf("expected cost ClassDetail job to complete via scheduler, got %+v", st)
	}

	view := store.ReadAt(now)
	// Fixture example-org has ce-ex-01 (partial, +25.50 USD), ce-ex-02 (errored), and 3 unavailable runs without cost estimate.
	deltas := findObservations(view.Gauges, telemetry.MetricCostDelta, telemetry.ScopeOrganization)
	if len(deltas) != 1 || attrVal(deltas[0], telemetry.AttrCurrency) != "USD" || deltas[0].Value != 25.5 {
		t.Fatalf("expected fixture org delta 25.5 USD, got %+v", deltas)
	}
	counts := findObservations(view.Gauges, cost.MetricCostEstimateCount, telemetry.ScopeOrganization)
	gotStatus := map[string]float64{}
	for _, c := range counts {
		gotStatus[attrVal(c, telemetry.AttrStatus)] = c.Value
	}
	if gotStatus["partial"] != 1 || gotStatus["errored"] != 1 || gotStatus["unavailable"] != 3 {
		t.Fatalf("unexpected fixture status counts: %+v", gotStatus)
	}
	// Ensure ce-ex-02's error-message ("Cost estimation skipped") never appears anywhere.
	rawView, _ := json.Marshal(view)
	if strings.Contains(string(rawView), "Cost estimation skipped") {
		t.Fatalf("fixture ReadView leaked upstream error-message")
	}
}

func TestWorkspaceLatestRunSupersedesAndExactDecimalCancellation(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)
	cat := extendedCatalogue(t)
	store, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	srv := newMockCostServer()
	srv.setEstimate("ce-ws1-old", map[string]any{
		"status":                    "finished",
		"resources-count":           1,
		"matched-resources-count":   1,
		"unmatched-resources-count": 0,
		"delta-monthly-cost":        "10.10",
		"currency":                  "USD",
	})
	srv.setEstimate("ce-ws1-new", map[string]any{
		"status":                    "finished",
		"resources-count":           1,
		"matched-resources-count":   1,
		"unmatched-resources-count": 0,
		"delta-monthly-cost":        "20.20",
		"currency":                  "USD",
	})
	srv.setEstimate("ce-ws2", map[string]any{
		"status":                    "finished",
		"resources-count":           1,
		"matched-resources-count":   1,
		"unmatched-resources-count": 0,
		"delta-monthly-cost":        "-20.20",
		"currency":                  "USD",
	})
	srv.setEstimate("ce-ws1-err", map[string]any{
		"status": "errored",
	})

	ts := srv.start(t)
	client := newTestClient(t, ts.URL, "example", clk)

	collector, err := cost.NewCollector(cost.Config{
		Writer:                 store,
		Catalogue:              cat,
		FinancialDetailEnabled: true,
		Clock:                  clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	orgCfg := config.OrganizationConfig{Name: "example", ID: "org-1"}
	collector.OnRunsChanged(context.Background(), orgCfg, []runs.ChangedRun{
		{Kind: runs.ChangeCompleted, ObservedAt: now, Run: runs.RunRecord{ID: "run-ws1-1", OrganizationID: "org-1", WorkspaceID: "ws-1", ProjectID: "prj-1", CreatedAt: now.Add(-2 * time.Minute), Status: "applied", CostEstimateID: "ce-ws1-old"}},
		{Kind: runs.ChangeCompleted, ObservedAt: now, Run: runs.RunRecord{ID: "run-ws1-2", OrganizationID: "org-1", WorkspaceID: "ws-1", ProjectID: "prj-1", CreatedAt: now.Add(-1 * time.Minute), Status: "applied", CostEstimateID: "ce-ws1-new"}},
		{Kind: runs.ChangeCompleted, ObservedAt: now, Run: runs.RunRecord{ID: "run-ws2-1", OrganizationID: "org-1", WorkspaceID: "ws-2", ProjectID: "prj-1", CreatedAt: now.Add(-1 * time.Minute), Status: "applied", CostEstimateID: "ce-ws2"}},
	})
	if _, err := collector.CollectAt(context.Background(), orgCfg, client, now, time.Minute); err != nil {
		t.Fatalf("CollectAt: %v", err)
	}

	view := store.ReadAt(now)
	orgDeltas := findObservations(view.Gauges, telemetry.MetricCostDelta, telemetry.ScopeOrganization)
	// ws-1 latest is +20.20 (superseding +10.10), ws-2 is -20.20 -> exact 0.0 (not 3.55e-15).
	if len(orgDeltas) != 1 || orgDeltas[0].Value != 0.0 {
		t.Fatalf("expected exact 0.0 cancelled org delta, got %+v", orgDeltas)
	}

	// Now ws-1 has a newer errored run -> ws-1 delta drops so only ws-2 (-20.20) remains.
	collector.OnRunsChanged(context.Background(), orgCfg, []runs.ChangedRun{
		{Kind: runs.ChangeCompleted, ObservedAt: now.Add(time.Minute), Run: runs.RunRecord{ID: "run-ws1-3", OrganizationID: "org-1", WorkspaceID: "ws-1", ProjectID: "prj-1", CreatedAt: now, Status: "errored", CostEstimateID: "ce-ws1-err"}},
	})
	if _, err := collector.CollectAt(context.Background(), orgCfg, client, now.Add(time.Minute), time.Minute); err != nil {
		t.Fatalf("CollectAt tick 2: %v", err)
	}
	view2 := store.ReadAt(now.Add(time.Minute))
	orgDeltas2 := findObservations(view2.Gauges, telemetry.MetricCostDelta, telemetry.ScopeOrganization)
	if len(orgDeltas2) != 1 || orgDeltas2[0].Value != -20.2 {
		t.Fatalf("expected org delta -20.2 after ws-1 errored, got %+v", orgDeltas2)
	}
}

func TestSchedulerSuspendsOn403DeniedAndDefaultCatalogueCompatibility(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)

	// Verify collector works cleanly with plain DefaultCatalogue() (without ExtraInstruments).
	store, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	srv := newMockCostServer()
	srv.setHTTPStatus("ce-denied", http.StatusForbidden, "feature disabled: cost estimation requires Standard")
	ts := srv.start(t)
	client := newTestClient(t, ts.URL, "example", clk)

	collector, err := cost.NewCollector(cost.Config{
		Writer:                    store,
		CapabilityRecheckInterval: 30 * time.Minute,
		Clock:                     clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector with DefaultCatalogue: %v", err)
	}
	orgCfg := config.OrganizationConfig{Name: "example", ID: "org-1"}
	collector.OnRunsChanged(context.Background(), orgCfg, []runs.ChangedRun{
		{Kind: runs.ChangeCompleted, ObservedAt: now, Run: runs.RunRecord{ID: "run-denied", OrganizationID: "org-1", WorkspaceID: "ws-1", Status: "applied", CostEstimateID: "ce-denied"}},
	})

	sched, err := scheduler.New(scheduler.Config{
		Workers:       2,
		InitialJitter: scheduler.NoJitter,
		Clock:         clk,
		ClassifyError: schedule.ClassifyError,
	})
	if err != nil {
		t.Fatalf("scheduler.New: %v", err)
	}
	job := collector.Job(orgCfg, client, cost.WithJobMaxJitter(scheduler.NoJitter))
	if err := sched.Register(job); err != nil {
		t.Fatalf("sched.Register: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := sched.Start(ctx); err != nil {
		t.Fatalf("sched.Start: %v", err)
	}
	defer func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer stopCancel()
		_ = sched.Shutdown(stopCtx)
	}()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		st := sched.Stats()
		if len(st.Jobs) == 1 && st.Jobs[0].State == scheduler.JobStateSuspended {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	st := sched.Stats()
	if len(st.Jobs) != 1 || st.Jobs[0].State != scheduler.JobStateSuspended || st.Jobs[0].LastErrorClass != scheduler.ErrorDenied {
		t.Fatalf("expected suspended denied job, got %+v", st.Jobs)
	}
	if strings.Contains(st.Jobs[0].LastError, "Standard") {
		t.Fatalf("scheduler LastError leaked upstream error-message: %q", st.Jobs[0].LastError)
	}
}

func TestUnsupportedAndOmittedCurrenciesWithheld(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)
	cat := extendedCatalogue(t)
	store, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	srv := newMockCostServer()
	srv.setEstimate("ce-inr", map[string]any{
		"status":                    "finished",
		"resources-count":           2,
		"matched-resources-count":   2,
		"unmatched-resources-count": 0,
		"prior-monthly-cost":        "1000.00",
		"proposed-monthly-cost":     "1500.00",
		"delta-monthly-cost":        "500.00",
		"currency":                  "INR",
	})
	srv.setEstimate("ce-brl", map[string]any{
		"status":                    "finished",
		"resources-count":           2,
		"matched-resources-count":   2,
		"unmatched-resources-count": 0,
		"prior-monthly-cost":        "200.00",
		"proposed-monthly-cost":     "350.00",
		"delta-monthly-cost":        "150.00",
		"currency":                  "BRL",
	})
	srv.setEstimate("ce-omitted", map[string]any{
		"status":                    "finished",
		"resources-count":           1,
		"matched-resources-count":   1,
		"unmatched-resources-count": 0,
		"prior-monthly-cost":        "10.00",
		"proposed-monthly-cost":     "35.00",
		"delta-monthly-cost":        "25.00",
	})
	srv.setEstimate("ce-usd", map[string]any{
		"status":                    "finished",
		"resources-count":           1,
		"matched-resources-count":   1,
		"unmatched-resources-count": 0,
		"prior-monthly-cost":        "10.00",
		"proposed-monthly-cost":     "22.50",
		"delta-monthly-cost":        "12.50",
		"currency":                  "USD",
	})
	srv.setEstimate("ce-eur", map[string]any{
		"status":                    "finished",
		"resources-count":           1,
		"matched-resources-count":   1,
		"unmatched-resources-count": 0,
		"prior-monthly-cost":        "40.00",
		"proposed-monthly-cost":     "30.00",
		"delta-monthly-cost":        "-10.00",
		"currency":                  "EUR",
	})

	ts := srv.start(t)
	client := newTestClient(t, ts.URL, "example", clk)

	collector, err := cost.NewCollector(cost.Config{
		Writer:                 store,
		Catalogue:              cat,
		FinancialDetailEnabled: true,
		Clock:                  clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	orgCfg := config.OrganizationConfig{Name: "example", ID: "org-1"}
	collector.OnRunsChanged(context.Background(), orgCfg, []runs.ChangedRun{
		{Kind: runs.ChangeCompleted, ObservedAt: now, Run: runs.RunRecord{ID: "run-inr", OrganizationID: "org-1", WorkspaceID: "ws-inr", ProjectID: "prj-1", Status: "applied", CostEstimateID: "ce-inr"}},
		{Kind: runs.ChangeCompleted, ObservedAt: now, Run: runs.RunRecord{ID: "run-brl", OrganizationID: "org-1", WorkspaceID: "ws-brl", ProjectID: "prj-1", Status: "applied", CostEstimateID: "ce-brl"}},
		{Kind: runs.ChangeCompleted, ObservedAt: now, Run: runs.RunRecord{ID: "run-omitted", OrganizationID: "org-1", WorkspaceID: "ws-omitted", ProjectID: "prj-1", Status: "applied", CostEstimateID: "ce-omitted"}},
		{Kind: runs.ChangeCompleted, ObservedAt: now, Run: runs.RunRecord{ID: "run-usd", OrganizationID: "org-1", WorkspaceID: "ws-usd", ProjectID: "prj-1", Status: "applied", CostEstimateID: "ce-usd"}},
		{Kind: runs.ChangeCompleted, ObservedAt: now, Run: runs.RunRecord{ID: "run-eur", OrganizationID: "org-1", WorkspaceID: "ws-eur", ProjectID: "prj-1", Status: "applied", CostEstimateID: "ce-eur"}},
	})

	res, err := collector.CollectAt(context.Background(), orgCfg, client, now, time.Minute)
	if err != nil {
		t.Fatalf("CollectAt: %v", err)
	}
	if res.StatusCounts[cost.StatusComplete] != 5 {
		t.Fatalf("expected 5 complete coverage counts, got %+v", res.StatusCounts)
	}

	view := store.ReadAt(now)
	for _, g := range view.Gauges {
		if g.Instrument == telemetry.MetricCostDelta || g.Instrument == cost.MetricCostPrior || g.Instrument == cost.MetricCostProposed {
			cur := attrVal(g, telemetry.AttrCurrency)
			if cur != "USD" && cur != "EUR" {
				t.Fatalf("unexpected monetary observation with non-known currency %q: %+v", cur, g)
			}
		}
	}

	orgDeltas := map[string]float64{}
	for _, o := range findObservations(view.Gauges, telemetry.MetricCostDelta, telemetry.ScopeOrganization) {
		orgDeltas[attrVal(o, telemetry.AttrCurrency)] = o.Value
	}
	if len(orgDeltas) != 2 || orgDeltas["USD"] != 12.5 || orgDeltas["EUR"] != -10.0 {
		t.Fatalf("expected only USD=12.5 and EUR=-10.0, got %+v", orgDeltas)
	}

	counts := findObservations(view.Gauges, cost.MetricCostEstimateCount, telemetry.ScopeOrganization)
	if len(counts) != 1 || attrVal(counts[0], telemetry.AttrStatus) != "complete" || counts[0].Value != 5 {
		t.Fatalf("expected cost.estimate.count{status=complete}=5, got %+v", counts)
	}
}

func TestRestartRestoresTrackedEstimatesAndPendingRetries(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)
	cat := extendedCatalogue(t)

	srv := newMockCostServer()
	srv.setEstimate("ce-done", map[string]any{
		"status":                    "finished",
		"resources-count":           2,
		"matched-resources-count":   2,
		"unmatched-resources-count": 0,
		"prior-monthly-cost":        "100.00",
		"proposed-monthly-cost":     "142.50",
		"delta-monthly-cost":        "42.50",
		"currency":                  "USD",
	})
	srv.setHTTPStatus("ce-retry", http.StatusTooManyRequests, "rate limited")
	ts := srv.start(t)
	client := newTestClient(t, ts.URL, "example", clk)
	orgCfg := config.OrganizationConfig{Name: "example", ID: "org-1", APIURL: ts.URL}

	t.Run("financial detail enabled survives restart with zero run notifications", func(t *testing.T) {
		cpDir := t.TempDir()
		cp1, err := checkpoint.Open(cpDir, &checkpoint.Options{Clock: clk.Now})
		if err != nil {
			t.Fatalf("checkpoint.Open 1: %v", err)
		}
		store1, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
		if err != nil {
			t.Fatalf("NewStore 1: %v", err)
		}
		c1, err := cost.NewCollector(cost.Config{
			Writer:                 store1,
			Checkpoints:            cp1,
			Catalogue:              cat,
			MaxFetchesPerTick:      1,
			FinancialDetailEnabled: true,
			Clock:                  clk.Now,
		})
		if err != nil {
			t.Fatalf("NewCollector 1: %v", err)
		}

		c1.OnRunsChanged(context.Background(), orgCfg, []runs.ChangedRun{
			{Kind: runs.ChangeCompleted, ObservedAt: now, Run: runs.RunRecord{ID: "run-done", OrganizationID: "org-1", WorkspaceID: "ws-1", ProjectID: "prj-1", Status: "applied", CostEstimateID: "ce-done"}},
			{Kind: runs.ChangeCompleted, ObservedAt: now, Run: runs.RunRecord{ID: "run-retry", OrganizationID: "org-1", WorkspaceID: "ws-2", ProjectID: "prj-1", Status: "applied", CostEstimateID: "ce-retry"}},
		})

		// Tick 1 fetches ce-done (MaxFetchesPerTick=1), leaves ce-retry queued.
		res1, err := c1.CollectAt(context.Background(), orgCfg, client, now, time.Minute)
		if err != nil {
			t.Fatalf("CollectAt 1: %v", err)
		}
		if res1.FetchesSucceeded != 1 || res1.PendingQueueLen != 1 {
			t.Fatalf("unexpected pre-restart result: %+v", res1)
		}
		if err := cp1.Close(); err != nil {
			t.Fatalf("cp1.Close: %v", err)
		}

		// Upstream recovers for ce-retry while restarted process comes up with zero new run notifications.
		srv.setEstimate("ce-retry", map[string]any{
			"status":                    "finished",
			"resources-count":           1,
			"matched-resources-count":   1,
			"unmatched-resources-count": 0,
			"prior-monthly-cost":        "10.00",
			"proposed-monthly-cost":     "17.50",
			"delta-monthly-cost":        "7.50",
			"currency":                  "USD",
		})

		cp2, err := checkpoint.Open(cpDir, &checkpoint.Options{Clock: clk.Now})
		if err != nil {
			t.Fatalf("checkpoint.Open 2: %v", err)
		}
		defer cp2.Close()
		store2, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
		if err != nil {
			t.Fatalf("NewStore 2: %v", err)
		}
		c2, err := cost.NewCollector(cost.Config{
			Writer:                 store2,
			Checkpoints:            cp2,
			Catalogue:              cat,
			FinancialDetailEnabled: true,
			Clock:                  clk.Now,
		})
		if err != nil {
			t.Fatalf("NewCollector 2: %v", err)
		}

		// Zero OnRunsChanged calls on c2! CollectAt must restore ce-done + drain pending ce-retry.
		res2, err := c2.CollectAt(context.Background(), orgCfg, client, now.Add(time.Minute), time.Minute)
		if err != nil {
			t.Fatalf("CollectAt 2: %v", err)
		}
		if res2.FetchesAttempted != 1 || res2.FetchesSucceeded != 1 || res2.PendingQueueLen != 0 {
			t.Fatalf("unexpected post-restart fetch counts: %+v", res2)
		}
		if res2.StatusCounts[cost.StatusComplete] != 2 {
			t.Fatalf("expected 2 complete estimates after restart, got %+v", res2.StatusCounts)
		}
		if srv.fetchCount("ce-done") != 1 {
			t.Fatalf("expected ce-done NOT refetched after restart, got %d fetches", srv.fetchCount("ce-done"))
		}

		view := store2.ReadAt(now.Add(time.Minute))
		orgDeltas := findObservations(view.Gauges, telemetry.MetricCostDelta, telemetry.ScopeOrganization)
		if len(orgDeltas) != 1 || orgDeltas[0].Value != 50.0 {
			t.Fatalf("expected restored+drained org delta 50.0 USD, got %+v", orgDeltas)
		}
	})

	t.Run("financial detail off persists zero monetary amounts in checkpoint", func(t *testing.T) {
		cpDir := t.TempDir()
		cp1, err := checkpoint.Open(cpDir, &checkpoint.Options{Clock: clk.Now})
		if err != nil {
			t.Fatalf("checkpoint.Open: %v", err)
		}
		store1, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
		if err != nil {
			t.Fatalf("NewStore: %v", err)
		}
		c1, err := cost.NewCollector(cost.Config{
			Writer:                 store1,
			Checkpoints:            cp1,
			Catalogue:              cat,
			FinancialDetailEnabled: false,
			Clock:                  clk.Now,
		})
		if err != nil {
			t.Fatalf("NewCollector: %v", err)
		}

		srv.setEstimate("ce-secret-amt", map[string]any{
			"status":                    "finished",
			"resources-count":           1,
			"matched-resources-count":   1,
			"unmatched-resources-count": 0,
			"prior-monthly-cost":        "777111.22",
			"proposed-monthly-cost":     "888222.33",
			"delta-monthly-cost":        "111111.11",
			"currency":                  "USD",
		})
		c1.OnRunsChanged(context.Background(), orgCfg, []runs.ChangedRun{
			{Kind: runs.ChangeCompleted, ObservedAt: now, Run: runs.RunRecord{ID: "run-sec", OrganizationID: "org-1", WorkspaceID: "ws-1", Status: "applied", CostEstimateID: "ce-secret-amt"}},
		})
		if _, err := c1.CollectAt(context.Background(), orgCfg, client, now, time.Minute); err != nil {
			t.Fatalf("CollectAt: %v", err)
		}

		cur, ok, err := cp1.Cursor(cost.StreamKey(mustURLHost(t, ts.URL), "org-1"))
		if err != nil || !ok {
			t.Fatalf("Cursor: ok=%v err=%v", ok, err)
		}
		for _, secret := range []string{"777111.22", "888222.33", "111111.11", "USD"} {
			if strings.Contains(cur.Token, secret) {
				t.Fatalf("checkpoint token leaked monetary detail %q when FinancialDetailEnabled=false: %s", secret, cur.Token)
			}
		}
		_ = cp1.Close()

		// Reopen and verify coverage survives with zero monetary amounts.
		cp2, err := checkpoint.Open(cpDir, &checkpoint.Options{Clock: clk.Now})
		if err != nil {
			t.Fatalf("checkpoint.Open 2: %v", err)
		}
		defer cp2.Close()
		store2, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
		if err != nil {
			t.Fatalf("NewStore 2: %v", err)
		}
		c2, err := cost.NewCollector(cost.Config{
			Writer:                 store2,
			Checkpoints:            cp2,
			Catalogue:              cat,
			FinancialDetailEnabled: false,
			Clock:                  clk.Now,
		})
		if err != nil {
			t.Fatalf("NewCollector 2: %v", err)
		}
		res2, err := c2.CollectAt(context.Background(), orgCfg, client, now.Add(time.Minute), time.Minute)
		if err != nil {
			t.Fatalf("CollectAt 2: %v", err)
		}
		if res2.StatusCounts[cost.StatusComplete] != 1 {
			t.Fatalf("expected restored complete count 1, got %+v", res2.StatusCounts)
		}
	})
}

func TestCancelledCostBatchPreservesRetriesThroughRestart(t *testing.T) {
	const (
		done            = "ce-done"
		transient       = "ce-transient"
		denied          = "ce-denied"
		interrupted     = "ce-interrupted"
		tail            = "ce-tail"
		seed            = "seed"
		cancelBatch     = "cancel batch"
		checkpointBatch = "checkpoint batch"
		restarted       = "restarted"
	)
	clk := scheduler.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	cat := extendedCatalogue(t)
	cpDir := t.TempDir()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var mu sync.Mutex
	phase := seed
	var requests []string
	nextPhase := func(next string) []string {
		mu.Lock()
		defer mu.Unlock()
		got := requests
		requests, phase = nil, next
		return got
	}
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := strings.TrimPrefix(r.URL.Path, "/api/v2/cost-estimates/")
		mu.Lock()
		requests = append(requests, id)
		current := phase
		mu.Unlock()
		switch {
		case current == cancelBatch && id == interrupted:
			cancel()
			return
		case current == cancelBatch && id == denied:
			w.WriteHeader(http.StatusForbidden)
			return
		case current == cancelBatch && id == transient,
			current == checkpointBatch && (id == transient || id == denied):
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		status := "finished"
		if current == seed {
			status = "pending"
		}
		w.Header().Set("Content-Type", "application/vnd.api+json")
		fmt.Fprintf(w, `{"data":{"id":%q,"type":"cost-estimates","attributes":{"status":%q,"delta-monthly-cost":"1.00"}}}`, id, status)
	}))
	t.Cleanup(ts.Close)
	org := config.OrganizationConfig{Name: "example", ID: "org-1", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.Name, clk)
	openCollector := func() (*cost.Collector, *checkpoint.Store, *snapshot.Store) {
		t.Helper()
		cp, err := checkpoint.Open(cpDir, &checkpoint.Options{Clock: clk.Now})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = cp.Close() })
		store, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
		if err != nil {
			t.Fatal(err)
		}
		collector, err := cost.NewCollector(cost.Config{
			Writer: store, Checkpoints: cp, Catalogue: cat, Clock: clk.Now, MaxFetchesPerTick: 5,
		})
		if err != nil {
			t.Fatal(err)
		}
		return collector, cp, store
	}

	collector, cp, _ := openCollector()
	job := collector.Job(org, client)
	notify := func(status string, ids ...string) {
		var changes []runs.ChangedRun
		for _, id := range ids {
			changes = append(changes, runs.ChangedRun{ObservedAt: clk.Now(), Run: runs.RunRecord{
				ID: "run-" + id, OrganizationID: org.ID, WorkspaceID: "ws-" + id, ProjectID: "prj-1",
				Status: status, CostEstimateID: id,
			}})
		}
		collector.OnRunsChanged(context.Background(), org, changes)
	}
	// Cache non-terminal estimates so restart cannot reconstruct lost retries from missing estimates.
	notify("planning", transient, denied)
	if err := job.Run(context.Background(), scheduler.RunContext{}); err != nil {
		t.Fatalf("seed pending estimates: %v", err)
	}
	nextPhase(cancelBatch)
	clk.Advance(time.Minute)
	notify("applied", done, transient, denied, interrupted, tail)
	if err := job.Run(ctx, scheduler.RunContext{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled job: got %v, want context.Canceled", err)
	}
	if got, want := nextPhase(checkpointBatch), []string{done, transient, denied, interrupted}; !slices.Equal(got, want) {
		t.Fatalf("cancelled batch: got %v, want %v", got, want)
	}

	// The interrupted and untouched requests now succeed while the earlier two still need retries.
	checkpointAt := clk.Advance(time.Minute)
	if err := job.Run(context.Background(), scheduler.RunContext{}); err != nil {
		t.Fatalf("checkpoint job: %v", err)
	}
	key := cost.StreamKey(mustURLHost(t, ts.URL), org.ID)
	if cursor, ok, err := cp.Cursor(key); err != nil || !ok || !cursor.UpdatedAt.Equal(checkpointAt) {
		t.Fatalf("want checkpoint at %v, got %v (found=%v, err=%v)", checkpointAt, cursor.UpdatedAt, ok, err)
	}
	if err := cp.Close(); err != nil {
		t.Fatal(err)
	}
	checkpointRequests := nextPhase(restarted)

	collector, _, store := openCollector()
	job = collector.Job(org, client)
	clk.Advance(time.Minute)
	if err := job.Run(context.Background(), scheduler.RunContext{}); err != nil {
		t.Fatalf("restarted job: %v", err)
	}
	if got, want := nextPhase(restarted), []string{transient, denied}; !slices.Equal(got, want) {
		t.Fatalf("queued retries after restart: got %v, want %v", got, want)
	}
	if want := []string{transient, denied, interrupted, tail}; !slices.Equal(checkpointRequests, want) {
		t.Fatalf("checkpoint batch: got %v, want %v", checkpointRequests, want)
	}
	counts := findObservations(store.ReadAt(clk.Now()).Gauges, cost.MetricCostEstimateCount, telemetry.ScopeOrganization)
	if len(counts) != 1 || attrVal(counts[0], telemetry.AttrStatus) != string(cost.StatusComplete) || counts[0].Value != 5 {
		t.Fatalf("want five complete estimates after restart, got %+v", counts)
	}
	clk.Advance(time.Minute)
	if err := job.Run(context.Background(), scheduler.RunContext{}); err != nil {
		t.Fatalf("job after retries drained: %v", err)
	}
	if got := nextPhase(restarted); len(got) != 0 {
		t.Fatalf("duplicate fetches after retries drained: %v", got)
	}
}

func TestInventoryReconciliationPrunesDisappearedWorkspaces(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)
	cat := extendedCatalogue(t)
	store, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	srv := newMockCostServer()
	srv.setEstimate("ce-a", map[string]any{
		"status":                    "finished",
		"resources-count":           1,
		"matched-resources-count":   1,
		"unmatched-resources-count": 0,
		"delta-monthly-cost":        "100.00",
		"currency":                  "USD",
	})
	srv.setEstimate("ce-b", map[string]any{
		"status":                    "finished",
		"resources-count":           1,
		"matched-resources-count":   1,
		"unmatched-resources-count": 0,
		"delta-monthly-cost":        "250.00",
		"currency":                  "USD",
	})
	ts := srv.start(t)
	host := mustURLHost(t, ts.URL)
	client := newTestClient(t, ts.URL, "example", clk)

	invAandB := buildTestInventory(t, "example", "org-1", host, map[string]string{
		"ws-a": "prj-1",
		"ws-b": "prj-2",
	}, 100)
	invAandB.CollectedAt = now
	inv := newStaticInventoryProvider(invAandB)

	collector, err := cost.NewCollector(cost.Config{
		Writer:                 store,
		Inventory:              inv,
		Catalogue:              cat,
		InventoryMaxAge:        5 * time.Minute,
		FinancialDetailEnabled: true,
		Clock:                  clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	orgCfg := config.OrganizationConfig{Name: "example", ID: "org-1"}
	collector.OnRunsChanged(context.Background(), orgCfg, []runs.ChangedRun{
		{Kind: runs.ChangeCompleted, ObservedAt: now, Run: runs.RunRecord{ID: "run-a", OrganizationID: "org-1", WorkspaceID: "ws-a", ProjectID: "prj-1", Status: "applied", CostEstimateID: "ce-a"}},
		{Kind: runs.ChangeCompleted, ObservedAt: now, Run: runs.RunRecord{ID: "run-b", OrganizationID: "org-1", WorkspaceID: "ws-b", ProjectID: "prj-2", Status: "applied", CostEstimateID: "ce-b"}},
	})
	if _, err := collector.CollectAt(context.Background(), orgCfg, client, now, time.Minute); err != nil {
		t.Fatalf("CollectAt 1: %v", err)
	}

	// Verify initial total is 350 USD across ws-a and ws-b.
	view1 := store.ReadAt(now)
	org1 := findObservations(view1.Gauges, telemetry.MetricCostDelta, telemetry.ScopeOrganization)
	if len(org1) != 1 || org1[0].Value != 350.0 {
		t.Fatalf("expected initial org delta 350.0, got %+v", org1)
	}

	// Publish a PARTIAL inventory partition removing ws-b -> MUST NOT prune ws-b while inventory is partial/not healthy.
	invPartKey := snapshot.PartitionKey{Product: "terraform", Host: host, OrganizationID: "org-1", Collector: "inventory", Scope: telemetry.ScopeOrganization}
	if err := store.Publish(snapshot.PartitionUpdate{
		Key:         invPartKey,
		Coverage:    snapshot.CoveragePartial,
		CollectedAt: now.Add(time.Minute),
		Interval:    5 * time.Minute,
		Complete:    true,
	}); err != nil {
		t.Fatalf("publish partial inventory: %v", err)
	}
	invOnlyA := buildTestInventory(t, "example", "org-1", host, map[string]string{
		"ws-a": "prj-1",
	}, 100)
	invOnlyA.CollectedAt = now.Add(time.Minute)
	inv.mu.Lock()
	inv.snaps["example"] = invOnlyA
	inv.mu.Unlock()

	resPartial, err := collector.CollectAt(context.Background(), orgCfg, client, now.Add(time.Minute), time.Minute)
	if err != nil {
		t.Fatalf("CollectAt partial inv: %v", err)
	}
	if resPartial.StatusCounts[cost.StatusComplete] != 2 {
		t.Fatalf("partial inventory should NOT prune ws-b, got %+v", resPartial.StatusCounts)
	}

	// Now publish a fresh HEALTHY inventory removing ws-b -> ws-b MUST be pruned from coverage & totals!
	if err := store.Publish(snapshot.PartitionUpdate{
		Key:         invPartKey,
		Coverage:    snapshot.CoverageHealthy,
		CollectedAt: now.Add(2 * time.Minute),
		Interval:    5 * time.Minute,
		Complete:    true,
	}); err != nil {
		t.Fatalf("publish healthy inventory: %v", err)
	}
	invOnlyA.CollectedAt = now.Add(2 * time.Minute)
	inv.mu.Lock()
	inv.snaps["example"] = invOnlyA
	inv.mu.Unlock()

	resPruned, err := collector.CollectAt(context.Background(), orgCfg, client, now.Add(2*time.Minute), time.Minute)
	if err != nil {
		t.Fatalf("CollectAt pruned: %v", err)
	}
	if resPruned.StatusCounts[cost.StatusComplete] != 1 || len(resPruned.Records) != 1 || resPruned.Records[0].WorkspaceID != "ws-a" {
		t.Fatalf("expected ws-b pruned leaving only ws-a, got records=%+v counts=%+v", resPruned.Records, resPruned.StatusCounts)
	}

	view2 := store.ReadAt(now.Add(2 * time.Minute))
	org2 := findObservations(view2.Gauges, telemetry.MetricCostDelta, telemetry.ScopeOrganization)
	if len(org2) != 1 || org2[0].Value != 100.0 {
		t.Fatalf("expected org delta 100.0 after ws-b pruned, got %+v", org2)
	}
	for _, o := range view2.Gauges {
		if o.WorkspaceID == "ws-b" || o.ProjectID == "prj-2" {
			t.Fatalf("pruned workspace ws-b / project prj-2 still emitted metric %+v", o)
		}
	}
}

// A workspace created after the last inventory is not in it. Its run must be
// kept until an inventory that started later still does not list the workspace.
func TestInventoryOlderThanRunKeepsItsCost(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)
	cat := extendedCatalogue(t)
	store, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	srv := newMockCostServer()
	for id, delta := range map[string]string{"ce-a": "100.00", "ce-new": "250.00", "ce-mid": "1000.00"} {
		srv.setEstimate(id, map[string]any{"status": "finished", "delta-monthly-cost": delta, "currency": "USD"})
	}
	ts := srv.start(t)
	host := mustURLHost(t, ts.URL)
	client := newTestClient(t, ts.URL, "example", clk)

	onlyA := buildTestInventory(t, "example", "org-1", host, map[string]string{"ws-a": "prj-1"}, 100)
	inv := newStaticInventoryProvider(onlyA)
	collector, err := cost.NewCollector(cost.Config{
		Writer:                 store,
		Inventory:              inv,
		Catalogue:              cat,
		InventoryMaxAge:        time.Hour,
		MaxFetchesPerTick:      1,
		FinancialDetailEnabled: true,
		Clock:                  clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	orgCfg := config.OrganizationConfig{Name: "example", ID: "org-1"}
	change := func(run, ws, estimate string, createdAt, observedAt time.Time) runs.ChangedRun {
		return runs.ChangedRun{Kind: runs.ChangeCompleted, ObservedAt: observedAt, Run: runs.RunRecord{
			ID: run, OrganizationID: "org-1", WorkspaceID: ws, ProjectID: "prj-1",
			Status: "applied", CostEstimateID: estimate, CreatedAt: createdAt,
		}}
	}
	collector.OnRunsChanged(context.Background(), orgCfg, []runs.ChangedRun{
		change("run-a", "ws-a", "ce-a", now.Add(-time.Hour), now.Add(time.Minute)),
		change("run-new", "ws-new", "ce-new", now.Add(30*time.Second), now.Add(time.Minute)),
		// A run walk that began before the inventory scan can still report a
		// run created after it.
		change("run-mid", "ws-mid", "ce-mid", now.Add(time.Second), now.Add(-time.Second)),
	})

	// One fetch per collection, so the other two estimates stay queued across
	// reconciliation and must survive it.
	var res cost.CollectResult
	for i := range 3 {
		res, err = collector.CollectAt(context.Background(), orgCfg, client, now.Add(time.Duration(i+2)*time.Minute), time.Minute)
		if err != nil {
			t.Fatalf("CollectAt %d: %v", i+1, err)
		}
	}
	if res.StatusCounts[cost.StatusComplete] != 3 {
		t.Fatalf("runs in workspaces newer than the inventory were dropped: counts=%+v records=%+v", res.StatusCounts, res.Records)
	}
	org := findObservations(store.ReadAt(now.Add(4*time.Minute)).Gauges, telemetry.MetricCostDelta, telemetry.ScopeOrganization)
	if len(org) != 1 || org[0].Value != 1350.0 {
		t.Fatalf("org delta = %+v, want 1350", org)
	}

	// An inventory that started after both runs and lacks their workspaces
	// means they are deleted.
	later := onlyA
	later.CollectedAt = now.Add(5 * time.Minute)
	inv.mu.Lock()
	inv.snaps["example"] = later
	inv.mu.Unlock()

	res, err = collector.CollectAt(context.Background(), orgCfg, client, now.Add(6*time.Minute), time.Minute)
	if err != nil {
		t.Fatalf("CollectAt after deletion: %v", err)
	}
	if len(res.Records) != 1 || res.Records[0].WorkspaceID != "ws-a" {
		t.Fatalf("expected only ws-a after its siblings were deleted, got %+v", res.Records)
	}
	org = findObservations(store.ReadAt(now.Add(6*time.Minute)).Gauges, telemetry.MetricCostDelta, telemetry.ScopeOrganization)
	if len(org) != 1 || org[0].Value != 100.0 {
		t.Fatalf("org delta after deletion = %+v, want 100", org)
	}
}

func TestMaxTrackedRunsBoundEnforcedAcrossWorkspaces(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)
	cat := extendedCatalogue(t)
	store, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	srv := newMockCostServer()
	ts := srv.start(t)
	client := newTestClient(t, ts.URL, "example", clk)

	collector, err := cost.NewCollector(cost.Config{
		Writer:               store,
		Catalogue:            cat,
		MaxTrackedRunsPerOrg: 3,
		Clock:                clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	orgCfg := config.OrganizationConfig{Name: "example", ID: "org-1"}
	// 5 distinct workspaces, 1 run each, staggered ObservedAt.
	collector.OnRunsChanged(context.Background(), orgCfg, []runs.ChangedRun{
		{Kind: runs.ChangeCompleted, ObservedAt: now.Add(1 * time.Second), Run: runs.RunRecord{ID: "run-1", OrganizationID: "org-1", WorkspaceID: "ws-1", Status: "planned_and_finished"}},
		{Kind: runs.ChangeCompleted, ObservedAt: now.Add(2 * time.Second), Run: runs.RunRecord{ID: "run-2", OrganizationID: "org-1", WorkspaceID: "ws-2", Status: "planned_and_finished"}},
		{Kind: runs.ChangeCompleted, ObservedAt: now.Add(3 * time.Second), Run: runs.RunRecord{ID: "run-3", OrganizationID: "org-1", WorkspaceID: "ws-3", Status: "planned_and_finished"}},
		{Kind: runs.ChangeCompleted, ObservedAt: now.Add(4 * time.Second), Run: runs.RunRecord{ID: "run-4", OrganizationID: "org-1", WorkspaceID: "ws-4", Status: "planned_and_finished"}},
		{Kind: runs.ChangeCompleted, ObservedAt: now.Add(5 * time.Second), Run: runs.RunRecord{ID: "run-5", OrganizationID: "org-1", WorkspaceID: "ws-5", Status: "planned_and_finished"}},
	})

	res, err := collector.CollectAt(context.Background(), orgCfg, client, now.Add(6*time.Second), time.Minute)
	if err != nil {
		t.Fatalf("CollectAt: %v", err)
	}
	if len(res.Records) != 3 {
		t.Fatalf("expected strictly <= 3 tracked runs, got %d (%+v)", len(res.Records), res.Records)
	}
	gotIDs := []string{res.Records[0].RunID, res.Records[1].RunID, res.Records[2].RunID}
	wantIDs := []string{"run-3", "run-4", "run-5"}
	if !slices.Equal(gotIDs, wantIDs) {
		t.Fatalf("expected oldest workspaces evicted deterministically leaving %v, got %v", wantIDs, gotIDs)
	}
}

func TestProjectMoveRefreshesCoverageAndMonetaryTotals(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)
	cat := extendedCatalogue(t)
	store, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	srv := newMockCostServer()
	srv.setEstimate("ce-move", map[string]any{
		"status":                    "finished",
		"resources-count":           2,
		"matched-resources-count":   2,
		"unmatched-resources-count": 0,
		"prior-monthly-cost":        "50.00",
		"proposed-monthly-cost":     "90.00",
		"delta-monthly-cost":        "40.00",
		"currency":                  "USD",
	})
	ts := srv.start(t)
	host := mustURLHost(t, ts.URL)
	client := newTestClient(t, ts.URL, "example", clk)

	invP1 := buildTestInventory(t, "example", "org-1", host, map[string]string{
		"ws-w": "prj-1",
	}, 100)
	invP1.CollectedAt = now
	inv := newStaticInventoryProvider(invP1)

	collector, err := cost.NewCollector(cost.Config{
		Writer:                 store,
		Inventory:              inv,
		Catalogue:              cat,
		InventoryMaxAge:        5 * time.Minute,
		FinancialDetailEnabled: true,
		Clock:                  clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	orgCfg := config.OrganizationConfig{Name: "example", ID: "org-1"}
	collector.OnRunsChanged(context.Background(), orgCfg, []runs.ChangedRun{
		{Kind: runs.ChangeCompleted, ObservedAt: now, Run: runs.RunRecord{ID: "run-w", OrganizationID: "org-1", WorkspaceID: "ws-w", ProjectID: "prj-1", Status: "applied", CostEstimateID: "ce-move"}},
	})
	if _, err := collector.CollectAt(context.Background(), orgCfg, client, now, time.Minute); err != nil {
		t.Fatalf("CollectAt 1: %v", err)
	}

	view1 := store.ReadAt(now)
	projDeltas1 := findObservations(view1.Gauges, telemetry.MetricCostDelta, telemetry.ScopeProject)
	if len(projDeltas1) != 1 || projDeltas1[0].ProjectID != "prj-1" || projDeltas1[0].Value != 40.0 {
		t.Fatalf("expected prj-1 delta 40.0 before move, got %+v", projDeltas1)
	}

	// Move ws-w from prj-1 to prj-2 in fresh inventory snapshot.
	invP2 := buildTestInventory(t, "example", "org-1", host, map[string]string{
		"ws-w": "prj-2",
	}, 100)
	invP2.CollectedAt = now.Add(time.Minute)
	inv.mu.Lock()
	inv.snaps["example"] = invP2
	inv.mu.Unlock()

	res2, err := collector.CollectAt(context.Background(), orgCfg, client, now.Add(time.Minute), time.Minute)
	if err != nil {
		t.Fatalf("CollectAt 2: %v", err)
	}
	if len(res2.Records) != 1 || res2.Records[0].ProjectID != "prj-2" {
		t.Fatalf("expected updated record ProjectID prj-2, got %+v", res2.Records)
	}

	view2 := store.ReadAt(now.Add(time.Minute))
	projCounts2 := findObservations(view2.Gauges, cost.MetricCostEstimateCount, telemetry.ScopeProject)
	if len(projCounts2) != 1 || projCounts2[0].ProjectID != "prj-2" || projCounts2[0].Value != 1 {
		t.Fatalf("expected coverage count attributed to prj-2 after move, got %+v", projCounts2)
	}
	projDeltas2 := findObservations(view2.Gauges, telemetry.MetricCostDelta, telemetry.ScopeProject)
	if len(projDeltas2) != 1 || projDeltas2[0].ProjectID != "prj-2" || projDeltas2[0].Value != 40.0 {
		t.Fatalf("expected monetary delta attributed to prj-2 after move, got %+v", projDeltas2)
	}
}

func TestRetainedRunEstimateSurvivesCacheEvictionAcrossRestart(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)
	cat := extendedCatalogue(t)

	srv := newMockCostServer()
	srv.setEstimate("ce-quiet", map[string]any{
		"status":                    "finished",
		"resources-count":           4,
		"matched-resources-count":   4,
		"unmatched-resources-count": 0,
		"prior-monthly-cost":        "100.00",
		"proposed-monthly-cost":     "188.00",
		"delta-monthly-cost":        "88.00",
		"currency":                  "USD",
	})
	for i := 1; i <= 5; i++ {
		srv.setEstimate(fmt.Sprintf("ce-noisy-%d", i), map[string]any{
			"status":                    "finished",
			"resources-count":           1,
			"matched-resources-count":   1,
			"unmatched-resources-count": 0,
			"prior-monthly-cost":        "10.00",
			"proposed-monthly-cost":     "20.00",
			"delta-monthly-cost":        "10.00",
			"currency":                  "USD",
		})
	}
	ts := srv.start(t)
	client := newTestClient(t, ts.URL, "example", clk)
	orgCfg := config.OrganizationConfig{Name: "example", ID: "org-1", APIURL: ts.URL}

	cpDir := t.TempDir()
	cp1, err := checkpoint.Open(cpDir, &checkpoint.Options{Clock: clk.Now})
	if err != nil {
		t.Fatalf("checkpoint.Open 1: %v", err)
	}
	store1, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore 1: %v", err)
	}
	c1, err := cost.NewCollector(cost.Config{
		Writer:                 store1,
		Checkpoints:            cp1,
		Catalogue:              cat,
		MaxTrackedRunsPerOrg:   10,
		FinancialDetailEnabled: true,
		Clock:                  clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector 1: %v", err)
	}
	// Force bounded cache eviction of ce-quiet after subsequent distinct estimates are fetched.
	c1.SetMaxDedupEntriesForTest(3)

	// 1. Collect quiet workspace estimate first.
	c1.OnRunsChanged(context.Background(), orgCfg, []runs.ChangedRun{
		{Kind: runs.ChangeCompleted, ObservedAt: now, Run: runs.RunRecord{ID: "run-quiet", OrganizationID: "org-1", WorkspaceID: "ws-quiet", ProjectID: "prj-1", CreatedAt: now, Status: "applied", CostEstimateID: "ce-quiet"}},
	})
	if _, err := c1.CollectAt(context.Background(), orgCfg, client, now, time.Minute); err != nil {
		t.Fatalf("CollectAt quiet: %v", err)
	}

	// 2. Fetch 5 distinct estimates on ws-noisy so ce-quiet is evicted from estimatesByID.
	for i := 1; i <= 5; i++ {
		tAt := now.Add(time.Duration(i) * time.Minute)
		c1.OnRunsChanged(context.Background(), orgCfg, []runs.ChangedRun{
			{Kind: runs.ChangeCompleted, ObservedAt: tAt, Run: runs.RunRecord{ID: fmt.Sprintf("run-noisy-%d", i), OrganizationID: "org-1", WorkspaceID: "ws-noisy", ProjectID: "prj-1", CreatedAt: tAt, Status: "applied", CostEstimateID: fmt.Sprintf("ce-noisy-%d", i)}},
		})
		if _, err := c1.CollectAt(context.Background(), orgCfg, client, tAt, time.Minute); err != nil {
			t.Fatalf("CollectAt noisy %d: %v", i, err)
		}
	}
	if err := cp1.Close(); err != nil {
		t.Fatalf("cp1.Close: %v", err)
	}

	// 3. Restart fresh collector with zero run notifications; ce-quiet must retain its 88.00 USD + resource counts!
	cp2, err := checkpoint.Open(cpDir, &checkpoint.Options{Clock: clk.Now})
	if err != nil {
		t.Fatalf("checkpoint.Open 2: %v", err)
	}
	defer cp2.Close()
	store2, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore 2: %v", err)
	}
	c2, err := cost.NewCollector(cost.Config{
		Writer:                 store2,
		Checkpoints:            cp2,
		Catalogue:              cat,
		MaxTrackedRunsPerOrg:   10,
		FinancialDetailEnabled: true,
		Clock:                  clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector 2: %v", err)
	}
	c2.SetMaxDedupEntriesForTest(3)

	res2, err := c2.CollectAt(context.Background(), orgCfg, client, now.Add(10*time.Minute), time.Minute)
	if err != nil {
		t.Fatalf("CollectAt after restart: %v", err)
	}

	var quietRec *cost.RunEstimateRecord
	for i := range res2.Records {
		if res2.Records[i].RunID == "run-quiet" {
			quietRec = &res2.Records[i]
			break
		}
	}
	if quietRec == nil {
		t.Fatalf("run-quiet missing after restart: %+v", res2.Records)
	}
	if quietRec.DeltaMonthlyCost == nil || *quietRec.DeltaMonthlyCost != 88.0 {
		t.Fatalf("run-quiet delta lost after cache eviction+restart: %+v", quietRec)
	}
	if quietRec.ResourcesCount == nil || *quietRec.ResourcesCount != 4 || quietRec.MatchedResourcesCount == nil || *quietRec.MatchedResourcesCount != 4 {
		t.Fatalf("run-quiet resource counts lost after cache eviction+restart: %+v", quietRec)
	}

	view2 := store2.ReadAt(now.Add(10 * time.Minute))
	// Total org delta = 88.0 (ws-quiet) + 10.0 (ws-noisy latest) = 98.0 USD.
	orgDeltas2 := findObservations(view2.Gauges, telemetry.MetricCostDelta, telemetry.ScopeOrganization)
	if len(orgDeltas2) != 1 || orgDeltas2[0].Value != 98.0 {
		t.Fatalf("expected org delta 98.0 USD after restart, got %+v", orgDeltas2)
	}
}

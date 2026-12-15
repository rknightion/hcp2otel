package runs_test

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
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/checkpoint"
	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/fixture"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
	"github.com/rknightion/hcp2otel/internal/terraform/runs"
	"github.com/rknightion/hcp2otel/internal/terraform/schedule"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

func newTestClient(t *testing.T, origin, orgName string, clk *scheduler.FakeClock) *transport.Client {
	t.Helper()
	c, err := transport.NewClient(transport.ClientConfig{
		Origin:       origin,
		Organization: orgName,
		Principal:    "test-runs-reader",
		AuthScope:    transport.AuthScopeAPI,
		Token:        config.NewSecret("synthetic-runs-token"),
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

func openTestCheckpointStore(t *testing.T, dir string, clk *scheduler.FakeClock, opts *checkpoint.Options) *checkpoint.Store {
	t.Helper()
	var cfg checkpoint.Options
	if opts != nil {
		cfg = *opts
	}
	if cfg.Clock == nil {
		cfg.Clock = clk.Now
	}
	st, err := checkpoint.Open(dir, &cfg)
	if err != nil {
		t.Fatalf("checkpoint.Open(%s): %v", dir, err)
	}
	return st
}

func mustURLHost(t *testing.T, rawURL string) string {
	t.Helper()
	u, err := url.Parse(rawURL)
	if err != nil || u.Host == "" {
		t.Fatalf("invalid test URL %q: %v", rawURL, err)
	}
	return u.Host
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
		Projects:         projects,
		Workspaces:       workspaces,
		Admission:        adm,
	}
}

type syntheticRunSpec struct {
	ID                     string
	WorkspaceID            string
	Status                 string
	Source                 string
	TriggerReason          string
	IsDestroy              bool
	PlanOnly               bool
	RefreshOnly            bool
	SavePlan               bool
	AutoApply              bool
	HasChanges             bool
	TerraformVersion       string
	CreatedAt              string
	UpdatedAt              string
	CanceledAt             string
	StatusTimestamps       map[string]string
	PlanID                 string
	ApplyID                string
	ConfigurationVersionID string
	CostEstimateID         string
	PolicyCheckIDs         []string
	TFPolicyEvaluationIDs  []string
	TaskStageIDs           []string
	OmitStatusTimestamps   bool
}

func (s syntheticRunSpec) toJSONAPI() map[string]any {
	attrs := map[string]any{
		"status":            s.Status,
		"source":            s.Source,
		"trigger-reason":    s.TriggerReason,
		"is-destroy":        s.IsDestroy,
		"plan-only":         s.PlanOnly,
		"refresh-only":      s.RefreshOnly,
		"save-plan":         s.SavePlan,
		"auto-apply":        s.AutoApply,
		"has-changes":       s.HasChanges,
		"terraform-version": s.TerraformVersion,
	}
	if s.CreatedAt != "" {
		attrs["created-at"] = s.CreatedAt
	}
	if s.UpdatedAt != "" {
		attrs["updated-at"] = s.UpdatedAt
	}
	if s.CanceledAt != "" {
		attrs["canceled-at"] = s.CanceledAt
	}
	if !s.OmitStatusTimestamps && len(s.StatusTimestamps) > 0 {
		attrs["status-timestamps"] = s.StatusTimestamps
	}

	rels := map[string]any{}
	if s.WorkspaceID != "" {
		rels["workspace"] = map[string]any{"data": map[string]any{"id": s.WorkspaceID, "type": "workspaces"}}
	}
	if s.PlanID != "" {
		rels["plan"] = map[string]any{"data": map[string]any{"id": s.PlanID, "type": "plans"}}
	}
	if s.ApplyID != "" {
		rels["apply"] = map[string]any{"data": map[string]any{"id": s.ApplyID, "type": "applies"}}
	}
	if s.ConfigurationVersionID != "" {
		rels["configuration-version"] = map[string]any{"data": map[string]any{"id": s.ConfigurationVersionID, "type": "configuration-versions"}}
	}
	if s.CostEstimateID != "" {
		rels["cost-estimate"] = map[string]any{"data": map[string]any{"id": s.CostEstimateID, "type": "cost-estimates"}}
	}
	if len(s.PolicyCheckIDs) > 0 {
		data := make([]map[string]any, 0, len(s.PolicyCheckIDs))
		for _, id := range s.PolicyCheckIDs {
			data = append(data, map[string]any{"id": id, "type": "policy-checks"})
		}
		rels["policy-checks"] = map[string]any{"data": data}
	}
	if len(s.TFPolicyEvaluationIDs) > 0 {
		data := make([]map[string]any, 0, len(s.TFPolicyEvaluationIDs))
		for _, id := range s.TFPolicyEvaluationIDs {
			data = append(data, map[string]any{"id": id, "type": "tf-policy-evaluations"})
		}
		rels["tf-policy-evaluations"] = map[string]any{"data": data}
	}
	if len(s.TaskStageIDs) > 0 {
		data := make([]map[string]any, 0, len(s.TaskStageIDs))
		for _, id := range s.TaskStageIDs {
			data = append(data, map[string]any{"id": id, "type": "task-stages"})
		}
		rels["task-stages"] = map[string]any{"data": data}
	}

	return map[string]any{
		"id":            s.ID,
		"type":          "runs",
		"attributes":    attrs,
		"relationships": rels,
	}
}

type dynamicRunServer struct {
	mu                sync.Mutex
	orgRuns           []syntheticRunSpec
	byID              map[string]syntheticRunSpec
	wsRuns            map[string][]syntheticRunSpec
	absentIDs         map[string]bool
	runDetailStatus   map[string]int
	orgRunsStatusCode int
	defaultPageSize   int
	onOrgPage         func(page int, reqCount int)
	orgPageCalls      int
	runDetailCalls    map[string]int
	wsListCalls       map[string]int
}

func newDynamicRunServer() *dynamicRunServer {
	return &dynamicRunServer{
		byID:            make(map[string]syntheticRunSpec),
		wsRuns:          make(map[string][]syntheticRunSpec),
		absentIDs:       make(map[string]bool),
		runDetailStatus: make(map[string]int),
		defaultPageSize: 20,
		runDetailCalls:  make(map[string]int),
		wsListCalls:     make(map[string]int),
	}
}

func (d *dynamicRunServer) setOrgRuns(list []syntheticRunSpec) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.orgRuns = slices.Clone(list)
	for _, r := range list {
		d.byID[r.ID] = r
		delete(d.absentIDs, r.ID)
	}
}

func (d *dynamicRunServer) putRunDetail(r syntheticRunSpec) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.byID[r.ID] = r
	delete(d.absentIDs, r.ID)
}

func (d *dynamicRunServer) setRunDetailStatus(id string, code int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if code == 0 {
		delete(d.runDetailStatus, id)
	} else {
		d.runDetailStatus[id] = code
	}
}

func (d *dynamicRunServer) markRunAbsent(id string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.absentIDs[id] = true
	delete(d.byID, id)
}

func (d *dynamicRunServer) setWorkspaceRuns(wsID string, list []syntheticRunSpec) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.wsRuns[wsID] = slices.Clone(list)
	for _, r := range list {
		d.byID[r.ID] = r
	}
}

func (d *dynamicRunServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/vnd.api+json")
	path := r.URL.Path

	if strings.HasPrefix(path, "/api/v2/organizations/") && strings.HasSuffix(path, "/runs") {
		page := parsePageParam(r, "page[number]", 1)
		d.mu.Lock()
		d.orgPageCalls++
		callNum := d.orgPageCalls
		hook := d.onOrgPage
		statusOverride := d.orgRunsStatusCode
		d.mu.Unlock()

		if hook != nil {
			hook(page, callNum)
		}
		if statusOverride != 0 {
			w.WriteHeader(statusOverride)
			_, _ = w.Write([]byte(`{"errors":[{"status":"` + strconv.Itoa(statusOverride) + `","title":"Injected"}]}`))
			return
		}

		d.mu.Lock()
		items := slices.Clone(d.orgRuns)
		size := parsePageParam(r, "page[size]", d.defaultPageSize)
		d.mu.Unlock()
		writeDynamicPage(w, r, items, page, size, false)
		return
	}

	if strings.HasPrefix(path, "/api/v2/workspaces/") && strings.HasSuffix(path, "/runs") {
		trimmed := strings.TrimPrefix(path, "/api/v2/workspaces/")
		wsID := strings.TrimSuffix(trimmed, "/runs")
		page := parsePageParam(r, "page[number]", 1)
		d.mu.Lock()
		d.wsListCalls[wsID]++
		items := slices.Clone(d.wsRuns[wsID])
		size := parsePageParam(r, "page[size]", d.defaultPageSize)
		d.mu.Unlock()
		writeDynamicPage(w, r, items, page, size, true)
		return
	}

	if strings.HasPrefix(path, "/api/v2/runs/") {
		runID := strings.TrimPrefix(path, "/api/v2/runs/")
		d.mu.Lock()
		d.runDetailCalls[runID]++
		statusCode := d.runDetailStatus[runID]
		absent := d.absentIDs[runID]
		spec, ok := d.byID[runID]
		d.mu.Unlock()
		if statusCode != 0 {
			w.WriteHeader(statusCode)
			_, _ = w.Write([]byte(`{"errors":[{"status":"` + strconv.Itoa(statusCode) + `","title":"Injected Detail Error"}]}`))
			return
		}
		if absent || !ok {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"errors":[{"status":"404","title":"Not Found","detail":"run not found"}]}`))
			return
		}
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]any{"data": spec.toJSONAPI()})
		return
	}

	w.WriteHeader(http.StatusNotFound)
	_, _ = w.Write([]byte(`{"errors":[{"status":"404","title":"Not Found"}]}`))
}

func parsePageParam(r *http.Request, name string, fallback int) int {
	raw := r.URL.Query().Get(name)
	if raw == "" {
		return fallback
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 {
		return fallback
	}
	return n
}

func writeDynamicPage(w http.ResponseWriter, r *http.Request, items []syntheticRunSpec, page, size int, includeTotals bool) {
	total := len(items)
	totalPages := 0
	if total > 0 {
		totalPages = (total + size - 1) / size
	}
	start := (page - 1) * size
	var sliceItems []syntheticRunSpec
	if start < total {
		end := min(start+size, total)
		sliceItems = items[start:end]
	}
	data := make([]map[string]any, 0, len(sliceItems))
	for _, it := range sliceItems {
		data = append(data, it.toJSONAPI())
	}
	var nextPage any
	var prevPage any
	if page > 1 && totalPages > 0 {
		prevPage = min(page-1, totalPages)
	}
	if page < totalPages {
		nextPage = page + 1
	}
	pag := map[string]any{
		"current-page": page,
		"page-size":    size,
		"prev-page":    prevPage,
		"next-page":    nextPage,
	}
	if includeTotals {
		pag["total-pages"] = totalPages
		pag["total-count"] = total
	}
	links := map[string]any{}
	if nextPage != nil {
		links["next"] = fmt.Sprintf("http://%s%s?page%%5Bnumber%%5D=%d&page%%5Bsize%%5D=%d", r.Host, r.URL.Path, page+1, size)
	}
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"data":  data,
		"meta":  map[string]any{"pagination": pag},
		"links": links,
	})
}

func findCounter(points []snapshot.CounterPoint, instrument string, scope telemetry.Scope, orgID, projID, wsID string, wantAttrs map[string]string) (snapshot.CounterPoint, bool) {
	for _, cp := range points {
		obs := cp.Observation
		if obs.Instrument != instrument || obs.Scope != scope || obs.OrganizationID != orgID || obs.ProjectID != projID || obs.WorkspaceID != wsID {
			continue
		}
		if attrsMatch(obs.Attributes, wantAttrs) {
			return cp, true
		}
	}
	return snapshot.CounterPoint{}, false
}

func findGauge(observations []telemetry.Observation, instrument string, scope telemetry.Scope, orgID, projID, wsID string, wantAttrs map[string]string) (telemetry.Observation, bool) {
	for _, obs := range observations {
		if obs.Instrument != instrument || obs.Scope != scope || obs.OrganizationID != orgID || obs.ProjectID != projID || obs.WorkspaceID != wsID {
			continue
		}
		if attrsMatch(obs.Attributes, wantAttrs) {
			return obs, true
		}
	}
	return telemetry.Observation{}, false
}

func findHistogram(points []snapshot.HistogramPoint, instrument string, orgID, phase, outcome string) (snapshot.HistogramPoint, bool) {
	want := map[string]string{
		telemetry.AttrPhase:   phase,
		telemetry.AttrOutcome: outcome,
	}
	for _, hp := range points {
		obs := hp.Observation
		if obs.Instrument != instrument || obs.Scope != telemetry.ScopeOrganization || obs.OrganizationID != orgID {
			continue
		}
		if attrsMatch(obs.Attributes, want) {
			return hp, true
		}
	}
	return snapshot.HistogramPoint{}, false
}

func attrsMatch(got []telemetry.Attribute, want map[string]string) bool {
	if len(got) != len(want) {
		return false
	}
	for _, a := range got {
		if v, ok := want[a.Key]; !ok || v != a.Value {
			return false
		}
	}
	return true
}

func assertFloatNear(t *testing.T, label string, got, want float64) {
	t.Helper()
	if math.Abs(got-want) > 1e-6 {
		t.Fatalf("%s = %v, want %v", label, got, want)
	}
}

func assertPartitionCoverage(t *testing.T, rv *snapshot.ReadView, orgID string, want snapshot.Coverage) {
	t.Helper()
	for _, p := range rv.Partitions {
		if p.Key.Collector == "runs" && p.Key.OrganizationID == orgID {
			if p.Coverage != want {
				t.Fatalf("partition coverage for %s = %q (reported=%q), want %q", orgID, p.Coverage, p.ReportedCoverage, want)
			}
			return
		}
	}
	t.Fatalf("runs partition not found for org %q in %+v", orgID, rv.Partitions)
}

// Test 1: End-to-end against embedded fixture server with inventory join,
// distinct canceled vs discarded outcomes, durations, relation IDs, outbox,
// observer callbacks, and idempotent re-poll.
func TestFixtureEndToEndDistinctOutcomesDurationsAndIdempotency(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)

	_, ts, err := fixture.StartTestServer(fixture.Options{
		Clock:       clk,
		ValidTokens: []string{"synthetic-runs-token"},
	})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	defer ts.Close()

	snapStore, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("snapshot.NewStore: %v", err)
	}
	cpStore := openTestCheckpointStore(t, t.TempDir(), clk, nil)
	defer func() { _ = cpStore.Close() }()

	invColl, err := inventory.NewCollector(inventory.Config{
		Writer: snapStore,
		Clock:  clk.Now,
	})
	if err != nil {
		t.Fatalf("inventory.NewCollector: %v", err)
	}

	org := config.OrganizationConfig{
		Name:   "example-org",
		APIURL: ts.URL,
	}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk)
	ctx := context.Background()

	if _, err := invColl.Collect(ctx, org, client); err != nil {
		t.Fatalf("inventory.Collect: %v", err)
	}

	var observedChanges []runs.ChangedRun
	runsColl, err := runs.NewCollector(runs.Config{
		Writer:          snapStore,
		Checkpoints:     cpStore,
		Inventory:       invColl,
		InitialLookback: 3 * time.Hour, // includes all 5 example-org fixture runs (09:40..11:52)
		Clock:           clk.Now,
		Observers: []runs.ChangeObserver{
			runs.ChangeObserverFunc(func(_ context.Context, _ config.OrganizationConfig, changes []runs.ChangedRun) {
				observedChanges = append(observedChanges, changes...)
			}),
		},
	})
	if err != nil {
		t.Fatalf("runs.NewCollector: %v", err)
	}

	res1, err := runsColl.Collect(ctx, org, client)
	if err != nil {
		t.Fatalf("runs.Collect tick 1: %v", err)
	}
	if res1.OrganizationID != "org-example-01" {
		t.Fatalf("OrganizationID = %q, want org-example-01", res1.OrganizationID)
	}
	if res1.Coverage != snapshot.CoverageHealthy {
		t.Fatalf("Coverage = %q, want healthy", res1.Coverage)
	}
	if len(res1.ActiveRuns) != 1 || res1.ActiveRuns[0].ID != "run-ex-02" || res1.ActiveRuns[0].ActivePhase != "planning" {
		t.Fatalf("unexpected ActiveRuns: %+v", res1.ActiveRuns)
	}
	if len(res1.CompletedEvents) != 4 {
		t.Fatalf("len(CompletedEvents) = %d, want 4 (applied, errored, canceled, discarded)", len(res1.CompletedEvents))
	}

	// Verify RunRecord relations for Wave 6 consumers (#15, #16, #17).
	byRunID := make(map[string]runs.RunRecord, len(observedChanges))
	for _, ch := range observedChanges {
		byRunID[ch.Run.ID] = ch.Run
	}
	r1 := byRunID["run-ex-01"]
	if r1.PlanID != "plan-ex-01" || r1.ApplyID != "apply-ex-01" || r1.ConfigurationVersionID != "cv-ex-01" ||
		r1.CostEstimateID != "ce-ex-01" || !slices.Equal(r1.PolicyCheckIDs, []string{"pchk-ex-01"}) ||
		!slices.Equal(r1.TFPolicyEvaluationIDs, []string{"tpe-ex-01"}) || !slices.Equal(r1.TaskStageIDs, []string{"ts-ex-01"}) {
		t.Fatalf("run-ex-01 relation IDs incomplete: %+v", r1)
	}
	if r1.Source != "tfe-ui" || r1.Operation != "plan_apply" || r1.ProjectID != "prj-platform-01" {
		t.Fatalf("run-ex-01 metadata mismatch: %+v", r1)
	}

	// Verify active gauge separated from completed counters.
	rv := snapStore.ReadAt(start)
	assertPartitionCoverage(t, rv, "org-example-01", snapshot.CoverageHealthy)

	gOrg, ok := findGauge(rv.Gauges, telemetry.MetricRunActive, telemetry.ScopeOrganization, "org-example-01", "", "", map[string]string{telemetry.AttrPhase: "planning"})
	if !ok || gOrg.Value != 1 {
		t.Fatalf("expected org active planning gauge = 1, got ok=%v obs=%+v", ok, gOrg)
	}
	gProj, ok := findGauge(rv.Gauges, telemetry.MetricRunActive, telemetry.ScopeProject, "org-example-01", "prj-app-02", "", map[string]string{telemetry.AttrPhase: "planning"})
	if !ok || gProj.Value != 1 {
		t.Fatalf("expected project active planning gauge = 1, got ok=%v obs=%+v", ok, gProj)
	}
	gWS, ok := findGauge(rv.Gauges, telemetry.MetricRunActive, telemetry.ScopeWorkspace, "org-example-01", "prj-app-02", "ws-ex-02", map[string]string{telemetry.AttrPhase: "planning"})
	if !ok || gWS.Value != 1 {
		t.Fatalf("expected workspace active planning gauge = 1, got ok=%v obs=%+v", ok, gWS)
	}

	// Verify distinct terminal outcomes: applied, errored, canceled, discarded.
	for _, tc := range []struct {
		outcome string
		wsID    string
		projID  string
	}{
		{"applied", "ws-ex-01", "prj-platform-01"},
		{"errored", "ws-ex-03", "prj-app-02"},
		{"canceled", "ws-ex-04", "prj-platform-01"},
		{"discarded", "ws-ex-05", "prj-platform-01"},
	} {
		cpOrg, ok := findCounter(rv.Counters, telemetry.MetricRunCompleted, telemetry.ScopeOrganization, "org-example-01", "", "", map[string]string{
			telemetry.AttrOutcome:   tc.outcome,
			telemetry.AttrOperation: "plan_apply",
		})
		if !ok || cpOrg.Observation.Value != 1 {
			t.Fatalf("org completed counter (%s) = ok:%v val:%v, want 1", tc.outcome, ok, cpOrg.Observation.Value)
		}
		cpWS, ok := findCounter(rv.Counters, telemetry.MetricRunCompleted, telemetry.ScopeWorkspace, "org-example-01", tc.projID, tc.wsID, map[string]string{
			telemetry.AttrOutcome:   tc.outcome,
			telemetry.AttrOperation: "plan_apply",
		})
		if !ok || cpWS.Observation.Value != 1 {
			t.Fatalf("ws completed counter (%s, %s) = ok:%v val:%v, want 1", tc.outcome, tc.wsID, ok, cpWS.Observation.Value)
		}
	}

	// Verify exact source-timestamp durations for run-ex-01 (applied):
	// queue = 15s (plan) + 15s (apply) = 30s, plan = 50s, apply = 340s, total = 600s.
	for _, tc := range []struct {
		phase   string
		outcome string
		wantSum float64
	}{
		{"queue", "applied", 30},
		{"plan", "applied", 50},
		{"apply", "applied", 340},
		{"total", "applied", 600},
		{"queue", "errored", 16},
		{"plan", "errored", 50},
		{"total", "errored", 300},
		{"queue", "canceled", 15},
		{"plan", "canceled", 40},
		{"total", "canceled", 300},
		{"queue", "discarded", 10},
		{"plan", "discarded", 55},
		{"total", "discarded", 600},
	} {
		hp, ok := findHistogram(rv.Histograms, telemetry.MetricRunDuration, "org-example-01", tc.phase, tc.outcome)
		if !ok {
			t.Fatalf("missing duration histogram phase=%s outcome=%s", tc.phase, tc.outcome)
		}
		if hp.Observation.Histogram.Count != 1 {
			t.Fatalf("duration (%s, %s) count = %d, want 1", tc.phase, tc.outcome, hp.Observation.Histogram.Count)
		}
		assertFloatNear(t, fmt.Sprintf("duration(%s,%s).sum", tc.phase, tc.outcome), hp.Observation.Histogram.Sum, tc.wantSum)
	}

	// Verify transition logs enqueued in checkpoint outbox without forbidden fields.
	streamKey := runs.StreamKey(mustURLHost(t, ts.URL), "org-example-01")
	outbox, err := cpStore.PeekOutbox(streamKey, 20)
	if err != nil {
		t.Fatalf("PeekOutbox: %v", err)
	}
	if len(outbox) != 5 {
		t.Fatalf("len(outbox) = %d, want 5 (1 active + 4 terminal transitions)", len(outbox))
	}
	for _, rec := range outbox {
		if rec.Payload.Kind != runs.OutboxKindRunTransition {
			t.Fatalf("outbox kind = %q, want %q", rec.Payload.Kind, runs.OutboxKindRunTransition)
		}
		if _, hasMsg := rec.Payload.Attributes["message"]; hasMsg {
			t.Fatalf("free-text message must never appear in outbox attributes: %+v", rec.Payload.Attributes)
		}
	}

	// Tick 2 (1 minute later): overlap window re-reads the same runs -> ZERO duplicate counts/durations/changes!
	clk.Advance(1 * time.Minute)
	observedChanges = nil
	res2, err := runsColl.Collect(ctx, org, client)
	if err != nil {
		t.Fatalf("runs.Collect tick 2: %v", err)
	}
	if len(res2.CompletedEvents) != 0 || len(res2.ChangedRuns) != 0 || len(observedChanges) != 0 {
		t.Fatalf("tick 2 produced duplicate events: completed=%d changed=%d obs=%d", len(res2.CompletedEvents), len(res2.ChangedRuns), len(observedChanges))
	}

	rv2 := snapStore.ReadAt(clk.Now())
	cpApplied, _ := findCounter(rv2.Counters, telemetry.MetricRunCompleted, telemetry.ScopeOrganization, "org-example-01", "", "", map[string]string{
		telemetry.AttrOutcome:   "applied",
		telemetry.AttrOperation: "plan_apply",
	})
	if cpApplied.Observation.Value != 1 {
		t.Fatalf("applied counter double-counted on tick 2: got %v, want 1", cpApplied.Observation.Value)
	}
	hpTotal, _ := findHistogram(rv2.Histograms, telemetry.MetricRunDuration, "org-example-01", "total", "applied")
	if hpTotal.Observation.Histogram.Count != 1 {
		t.Fatalf("total duration histogram double-counted on tick 2: got count %d, want 1", hpTotal.Observation.Histogram.Count)
	}

	// Verify sandbox-org speculative plan_only run (planned_and_finished).
	orgSbx := config.OrganizationConfig{Name: "sandbox-org", APIURL: ts.URL}
	clientSbx := newTestClient(t, ts.URL, orgSbx.EffectiveName(), clk)
	if _, err := invColl.Collect(ctx, orgSbx, clientSbx); err != nil {
		t.Fatalf("inventory.Collect(sandbox): %v", err)
	}
	resSbx, err := runsColl.Collect(ctx, orgSbx, clientSbx)
	if err != nil {
		t.Fatalf("runs.Collect(sandbox): %v", err)
	}
	if len(resSbx.CompletedEvents) != 1 || resSbx.CompletedEvents[0].Operation != "plan_only" ||
		resSbx.CompletedEvents[0].Outcome != "planned_and_finished" || !resSbx.CompletedEvents[0].Run.Speculative {
		t.Fatalf("unexpected sandbox completed event: %+v", resSbx.CompletedEvents)
	}
	// Sandbox has 0 active runs -> valid empty active set publishes zero!
	rvSbx := snapStore.ReadAt(clk.Now())
	gSbxZero, ok := findGauge(rvSbx.Gauges, telemetry.MetricRunActive, telemetry.ScopeOrganization, "org-sandbox-02", "", "", map[string]string{telemetry.AttrPhase: telemetry.ValueUnknown})
	if !ok || gSbxZero.Value != 0 {
		t.Fatalf("expected explicit 0 active runs gauge for quiet sandbox org, got ok=%v obs=%+v", ok, gSbxZero)
	}
}

// Test 2: Page movement (FaultOverlapPage, dynamic mid-scan insertion, unordered
// pages, and FaultRepeatPage anomaly).
func TestPageMovementOverlapUnorderedAndRepeatPage(t *testing.T) {
	t.Run("fixture_FaultOverlapPage_no_skips_no_double_count", func(t *testing.T) {
		start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
		clk := scheduler.NewFakeClock(start)

		srv, ts, err := fixture.StartTestServer(fixture.Options{
			Clock:       clk,
			ValidTokens: []string{"synthetic-runs-token"},
		})
		if err != nil {
			t.Fatalf("StartTestServer: %v", err)
		}
		defer ts.Close()

		// Inject boundary overlap on page 2 and page 3 of org runs.
		srv.AddFault(fixture.FaultRule{
			Route: "/api/v2/organizations/{organization_name}/runs",
			Page:  2,
			Kind:  fixture.FaultOverlapPage,
		})
		srv.AddFault(fixture.FaultRule{
			Route: "/api/v2/organizations/{organization_name}/runs",
			Page:  3,
			Kind:  fixture.FaultOverlapPage,
		})

		snapStore, _ := snapshot.NewStore(snapshot.WithClock(clk.Now))
		cpStore := openTestCheckpointStore(t, t.TempDir(), clk, nil)
		defer func() { _ = cpStore.Close() }()

		inv := buildTestInventory(t, "example-org", "org-example-01", mustURLHost(t, ts.URL), map[string]string{
			"ws-ex-01": "prj-platform-01",
			"ws-ex-02": "prj-app-02",
			"ws-ex-03": "prj-app-02",
			"ws-ex-04": "prj-app-02",
			"ws-ex-05": "prj-platform-01",
		}, 100)

		coll, err := runs.NewCollector(runs.Config{
			Writer:          snapStore,
			Checkpoints:     cpStore,
			Inventory:       newStaticInventoryProvider(inv),
			InitialLookback: 3 * time.Hour,
			PageSize:        2,
			Clock:           clk.Now,
		})
		if err != nil {
			t.Fatalf("NewCollector: %v", err)
		}

		org := config.OrganizationConfig{Name: "example-org", ID: "org-example-01", APIURL: ts.URL}
		client := newTestClient(t, ts.URL, org.EffectiveName(), clk)

		res, err := coll.Collect(context.Background(), org, client)
		if err != nil {
			t.Fatalf("Collect with FaultOverlapPage: %v", err)
		}
		if len(res.CompletedEvents) != 4 || len(res.ActiveRuns) != 1 {
			t.Fatalf("expected 4 completed + 1 active under FaultOverlapPage, got completed=%d active=%d", len(res.CompletedEvents), len(res.ActiveRuns))
		}
		rv := snapStore.ReadAt(start)
		var totalCompleted float64
		for _, cp := range rv.Counters {
			if cp.Observation.Instrument == telemetry.MetricRunCompleted && cp.Observation.Scope == telemetry.ScopeOrganization {
				totalCompleted += cp.Observation.Value
			}
		}
		if totalCompleted != 4 {
			t.Fatalf("total org completed count = %v, want 4", totalCompleted)
		}
	})

	t.Run("dynamic_mid_scan_insertion_rescans_boundary_without_skip", func(t *testing.T) {
		start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
		clk := scheduler.NewFakeClock(start)
		dyn := newDynamicRunServer()
		dyn.defaultPageSize = 2

		makeApplied := func(id, ws, created string) syntheticRunSpec {
			t0, _ := time.Parse(time.RFC3339, created)
			return syntheticRunSpec{
				ID:          id,
				WorkspaceID: ws,
				Status:      "applied",
				Source:      "tfe-api",
				CreatedAt:   t0.Format(time.RFC3339),
				UpdatedAt:   t0.Add(60 * time.Second).Format(time.RFC3339),
				StatusTimestamps: map[string]string{
					"plan-queued-at": t0.Add(5 * time.Second).Format(time.RFC3339),
					"planning-at":    t0.Add(15 * time.Second).Format(time.RFC3339),
					"planned-at":     t0.Add(35 * time.Second).Format(time.RFC3339),
					"applying-at":    t0.Add(40 * time.Second).Format(time.RFC3339),
					"applied-at":     t0.Add(60 * time.Second).Format(time.RFC3339),
				},
			}
		}

		initial := []syntheticRunSpec{
			makeApplied("run-04", "ws-1", "2026-12-12T11:50:00Z"),
			makeApplied("run-03", "ws-1", "2026-12-12T11:40:00Z"),
			makeApplied("run-02", "ws-1", "2026-12-12T11:30:00Z"),
			makeApplied("run-01", "ws-1", "2026-12-12T11:20:00Z"),
		}
		dyn.setOrgRuns(initial)

		// When collector requests page 2, insert run-05 at the top of page 1!
		// Page 2 will now contain [run-03, run-02] (overlap on run-03!), and
		// the collector's bounded page-1 boundary re-scan must catch run-05!
		inserted := false
		dyn.onOrgPage = func(page int, _ int) {
			if page == 2 && !inserted {
				inserted = true
				dyn.setOrgRuns(append([]syntheticRunSpec{
					makeApplied("run-05", "ws-1", "2026-12-12T11:55:00Z"),
				}, initial...))
			}
		}

		ts := httptest.NewServer(dyn)
		defer ts.Close()

		snapStore, _ := snapshot.NewStore(snapshot.WithClock(clk.Now))
		cpStore := openTestCheckpointStore(t, t.TempDir(), clk, nil)
		defer func() { _ = cpStore.Close() }()

		coll, err := runs.NewCollector(runs.Config{
			Writer:      snapStore,
			Checkpoints: cpStore,
			PageSize:    2,
			Clock:       clk.Now,
		})
		if err != nil {
			t.Fatalf("NewCollector: %v", err)
		}

		org := config.OrganizationConfig{Name: "example-org", ID: "org-example-01", APIURL: ts.URL}
		client := newTestClient(t, ts.URL, org.EffectiveName(), clk)

		res, err := coll.Collect(context.Background(), org, client)
		if err != nil {
			t.Fatalf("Collect: %v", err)
		}
		if len(res.CompletedEvents) != 5 {
			t.Fatalf("expected all 5 runs including mid-scan inserted run-05, got %d: %+v", len(res.CompletedEvents), res.CompletedEvents)
		}
		rv := snapStore.ReadAt(start)
		cp, ok := findCounter(rv.Counters, telemetry.MetricRunCompleted, telemetry.ScopeOrganization, "org-example-01", "", "", map[string]string{
			telemetry.AttrOutcome:   "applied",
			telemetry.AttrOperation: "plan_apply",
		})
		if !ok || cp.Observation.Value != 5 {
			t.Fatalf("completed counter = ok:%v val:%v, want 5", ok, cp.Observation.Value)
		}
		hp, ok := findHistogram(rv.Histograms, telemetry.MetricRunDuration, "org-example-01", "total", "applied")
		if !ok || hp.Observation.Histogram.Count != 5 {
			t.Fatalf("duration count = ok:%v count:%d, want 5", ok, hp.Observation.Histogram.Count)
		}
	})

	t.Run("unordered_page_blocks_early_termination", func(t *testing.T) {
		start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
		clk := scheduler.NewFakeClock(start)
		dyn := newDynamicRunServer()
		dyn.defaultPageSize = 2

		// Page 1 has ASCENDING timestamps (oldest first, both < 11:00 cutoff!),
		// while Page 2 has a recent run (11:50 >= 11:00 cutoff!). A naive
		// collector that stops whenever last item < cutoff would miss run-new!
		dyn.setOrgRuns([]syntheticRunSpec{
			{ID: "run-old-1", WorkspaceID: "ws-1", Status: "applied", CreatedAt: "2026-12-12T10:10:00Z"},
			{ID: "run-old-2", WorkspaceID: "ws-1", Status: "applied", CreatedAt: "2026-12-12T10:20:00Z"}, // > 10:10 => unordered!
			{ID: "run-new-1", WorkspaceID: "ws-1", Status: "applied", CreatedAt: "2026-12-12T11:50:00Z"},
		})

		ts := httptest.NewServer(dyn)
		defer ts.Close()

		snapStore, _ := snapshot.NewStore(snapshot.WithClock(clk.Now))
		cpStore := openTestCheckpointStore(t, t.TempDir(), clk, nil)
		defer func() { _ = cpStore.Close() }()

		coll, err := runs.NewCollector(runs.Config{
			Writer:          snapStore,
			Checkpoints:     cpStore,
			InitialLookback: 1 * time.Hour,
			PageSize:        2,
			Clock:           clk.Now,
		})
		if err != nil {
			t.Fatalf("NewCollector: %v", err)
		}

		org := config.OrganizationConfig{Name: "example-org", ID: "org-example-01", APIURL: ts.URL}
		client := newTestClient(t, ts.URL, org.EffectiveName(), clk)

		res, err := coll.Collect(context.Background(), org, client)
		if err != nil {
			t.Fatalf("Collect: %v", err)
		}
		if len(res.CompletedEvents) != 1 || res.CompletedEvents[0].Run.ID != "run-new-1" {
			t.Fatalf("expected unordered page to continue and discover run-new-1, got %+v", res.CompletedEvents)
		}
	})

	t.Run("fixture_FaultRepeatPage_holds_hwm_and_marks_partial", func(t *testing.T) {
		start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
		clk := scheduler.NewFakeClock(start)

		srv, ts, err := fixture.StartTestServer(fixture.Options{
			Clock:       clk,
			ValidTokens: []string{"synthetic-runs-token"},
		})
		if err != nil {
			t.Fatalf("StartTestServer: %v", err)
		}
		defer ts.Close()

		// Replay page 1 instead of page 2 once (simulating a broken page 2).
		srv.AddFault(fixture.FaultRule{
			Route:      "/api/v2/organizations/{organization_name}/runs",
			Page:       2,
			Remaining:  1,
			Kind:       fixture.FaultRepeatPage,
			SourcePage: 1,
		})

		snapStore, _ := snapshot.NewStore(snapshot.WithClock(clk.Now))
		cpStore := openTestCheckpointStore(t, t.TempDir(), clk, nil)
		defer func() { _ = cpStore.Close() }()

		coll, err := runs.NewCollector(runs.Config{
			Writer:          snapStore,
			Checkpoints:     cpStore,
			InitialLookback: 3 * time.Hour,
			PageSize:        2,
			Clock:           clk.Now,
		})
		if err != nil {
			t.Fatalf("NewCollector: %v", err)
		}

		org := config.OrganizationConfig{Name: "example-org", ID: "org-example-01", APIURL: ts.URL}
		client := newTestClient(t, ts.URL, org.EffectiveName(), clk)

		res1, err := coll.Collect(context.Background(), org, client)
		if err != nil {
			t.Fatalf("Collect tick 1: %v", err)
		}
		if res1.Coverage != snapshot.CoveragePartial {
			t.Fatalf("expected CoveragePartial on FaultRepeatPage, got %q", res1.Coverage)
		}
		// High-water mark must NOT advance on an incomplete/repeated-page scan.
		streamKey := runs.StreamKey(mustURLHost(t, ts.URL), "org-example-01")
		if _, hasCur, err := cpStore.Cursor(streamKey); err != nil || hasCur {
			t.Fatalf("expected cursor NOT to advance on FaultRepeatPage, hasCur=%v err=%v", hasCur, err)
		}

		// Tick 2 (fault expired): recovers missed runs from page 2 without double-counting page 1/3 runs!
		clk.Advance(1 * time.Minute)
		res2, err := coll.Collect(context.Background(), org, client)
		if err != nil {
			t.Fatalf("Collect tick 2: %v", err)
		}
		if res2.Coverage != snapshot.CoverageHealthy {
			t.Fatalf("expected CoverageHealthy after recovery, got %q", res2.Coverage)
		}
		rv := snapStore.ReadAt(clk.Now())
		var totalCompleted float64
		for _, cp := range rv.Counters {
			if cp.Observation.Instrument == telemetry.MetricRunCompleted && cp.Observation.Scope == telemetry.ScopeOrganization {
				totalCompleted += cp.Observation.Value
			}
		}
		if totalCompleted != 4 {
			t.Fatalf("total completed after FaultRepeatPage recovery = %v, want 4", totalCompleted)
		}
	})
}

// Test 3: Late completion of an active run that drops completely off org-runs
// pages and is reconciled directly via GET /api/v2/runs/{run_id}, plus 404
// absent grace retirement.
func TestLateCompletionDirectReconciliationAndAbsentGrace(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)
	dyn := newDynamicRunServer()

	// Tick 1: run-late-01 is planning, run-ghost-01 is queued.
	dyn.setOrgRuns([]syntheticRunSpec{
		{
			ID:          "run-late-01",
			WorkspaceID: "ws-1",
			Status:      "planning",
			Source:      "tfe-api",
			CreatedAt:   "2026-12-12T11:50:00Z",
			UpdatedAt:   "2026-12-12T11:51:00Z",
			StatusTimestamps: map[string]string{
				"plan-queued-at": "2026-12-12T11:50:05Z",
				"planning-at":    "2026-12-12T11:50:20Z",
			},
		},
		{
			ID:          "run-ghost-01",
			WorkspaceID: "ws-1",
			Status:      "plan_queued",
			Source:      "tfe-ui",
			CreatedAt:   "2026-12-12T11:49:00Z",
			UpdatedAt:   "2026-12-12T11:49:05Z",
		},
	})

	ts := httptest.NewServer(dyn)
	defer ts.Close()

	snapStore, _ := snapshot.NewStore(snapshot.WithClock(clk.Now))
	cpStore := openTestCheckpointStore(t, t.TempDir(), clk, nil)
	defer func() { _ = cpStore.Close() }()

	coll, err := runs.NewCollector(runs.Config{
		Writer:           snapStore,
		Checkpoints:      cpStore,
		AbsentGraceCount: 2,
		Clock:            clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "example-org", ID: "org-example-01", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk)
	ctx := context.Background()

	res1, err := coll.Collect(ctx, org, client)
	if err != nil {
		t.Fatalf("Collect tick 1: %v", err)
	}
	if len(res1.ActiveRuns) != 2 {
		t.Fatalf("tick 1 active runs = %d, want 2", len(res1.ActiveRuns))
	}

	// Tick 2: org-runs list no longer returns run-late-01 or run-ghost-01 (dropped off recent pages).
	// run-late-01 transitions to applying at /api/v2/runs/run-late-01; run-ghost-01 returns 404 (1st time).
	clk.Advance(2 * time.Minute)
	dyn.setOrgRuns([]syntheticRunSpec{})
	dyn.putRunDetail(syntheticRunSpec{
		ID:          "run-late-01",
		WorkspaceID: "ws-1",
		Status:      "applying",
		Source:      "tfe-api",
		CreatedAt:   "2026-12-12T11:50:00Z",
		UpdatedAt:   "2026-12-12T12:01:30Z",
		StatusTimestamps: map[string]string{
			"plan-queued-at":  "2026-12-12T11:50:05Z",
			"planning-at":     "2026-12-12T11:50:20Z",
			"planned-at":      "2026-12-12T11:52:20Z",
			"apply-queued-at": "2026-12-12T12:01:00Z",
			"applying-at":     "2026-12-12T12:01:30Z",
		},
	})
	dyn.markRunAbsent("run-ghost-01")

	res2, err := coll.Collect(ctx, org, client)
	if err != nil {
		t.Fatalf("Collect tick 2: %v", err)
	}
	if res2.Coverage != snapshot.CoveragePartial {
		t.Fatalf("tick 2 expected CoveragePartial during 404 grace, got %q", res2.Coverage)
	}
	if len(res2.ActiveRuns) != 2 {
		t.Fatalf("tick 2 expected 2 active runs (applying + 1st-404 grace), got %+v", res2.ActiveRuns)
	}
	rv2 := snapStore.ReadAt(clk.Now())
	if g, ok := findGauge(rv2.Gauges, telemetry.MetricRunActive, telemetry.ScopeOrganization, "org-example-01", "", "", map[string]string{telemetry.AttrPhase: "applying"}); !ok || g.Value != 1 {
		t.Fatalf("expected applying gauge = 1, got ok=%v obs=%+v", ok, g)
	}
	if _, ok := findGauge(rv2.Gauges, telemetry.MetricRunActive, telemetry.ScopeOrganization, "org-example-01", "", "", map[string]string{telemetry.AttrPhase: "planning"}); ok {
		t.Fatal("stale planning gauge should have been replaced by applying")
	}

	// Tick 3: run-late-01 completes (applied) via direct /api/v2/runs/run-late-01;
	// run-ghost-01 returns 404 a 2nd time -> retired from active set without counting as terminal!
	clk.Advance(2 * time.Minute)
	dyn.putRunDetail(syntheticRunSpec{
		ID:          "run-late-01",
		WorkspaceID: "ws-1",
		Status:      "applied",
		Source:      "tfe-api",
		CreatedAt:   "2026-12-12T11:50:00Z",
		UpdatedAt:   "2026-12-12T12:03:00Z",
		StatusTimestamps: map[string]string{
			"plan-queued-at":  "2026-12-12T11:50:05Z",
			"planning-at":     "2026-12-12T11:50:20Z",
			"planned-at":      "2026-12-12T11:52:20Z",
			"apply-queued-at": "2026-12-12T12:01:00Z",
			"applying-at":     "2026-12-12T12:01:30Z",
			"applied-at":      "2026-12-12T12:03:00Z",
		},
	})

	res3, err := coll.Collect(ctx, org, client)
	if err != nil {
		t.Fatalf("Collect tick 3: %v", err)
	}
	if len(res3.ActiveRuns) != 0 {
		t.Fatalf("tick 3 expected 0 active runs after completion + absent grace expiry, got %+v", res3.ActiveRuns)
	}
	if len(res3.CompletedEvents) != 1 || res3.CompletedEvents[0].Run.ID != "run-late-01" {
		t.Fatalf("tick 3 expected exactly 1 completed event for run-late-01, got %+v", res3.CompletedEvents)
	}

	streamKey := runs.StreamKey(mustURLHost(t, ts.URL), "org-example-01")
	activeLeft, err := cpStore.ActiveEntities(streamKey)
	if err != nil {
		t.Fatalf("ActiveEntities: %v", err)
	}
	if len(activeLeft) != 0 {
		t.Fatalf("expected 0 persisted active entities left, got %+v", activeLeft)
	}

	rv3 := snapStore.ReadAt(clk.Now())
	cp, ok := findCounter(rv3.Counters, telemetry.MetricRunCompleted, telemetry.ScopeOrganization, "org-example-01", "", "", map[string]string{
		telemetry.AttrOutcome:   "applied",
		telemetry.AttrOperation: "plan_apply",
	})
	if !ok || cp.Observation.Value != 1 {
		t.Fatalf("expected exactly 1 applied counter, got ok=%v val=%v", ok, cp.Observation.Value)
	}
	// Verify queue (15+30=45s), plan (120s), apply (90s), total (780s).
	for phase, want := range map[string]float64{"queue": 45, "plan": 120, "apply": 90, "total": 780} {
		hp, ok := findHistogram(rv3.Histograms, telemetry.MetricRunDuration, "org-example-01", phase, "applied")
		if !ok || hp.Observation.Histogram.Count != 1 {
			t.Fatalf("duration %s missing or count != 1: ok=%v hp=%+v", phase, ok, hp)
		}
		assertFloatNear(t, phase, hp.Observation.Histogram.Sum, want)
	}

	// Tick 4: verify run-late-01 is NEVER fetched again and never double-counted.
	clk.Advance(1 * time.Minute)
	beforeCalls := dyn.runDetailCalls["run-late-01"]
	res4, err := coll.Collect(ctx, org, client)
	if err != nil {
		t.Fatalf("Collect tick 4: %v", err)
	}
	if dyn.runDetailCalls["run-late-01"] != beforeCalls {
		t.Fatalf("completed run-late-01 should not be re-fetched on tick 4")
	}
	if res4.Coverage != snapshot.CoverageHealthy {
		t.Fatalf("tick 4 expected CoverageHealthy after ghost retired, got %q", res4.Coverage)
	}
}

// Test 4: Distinct canceled vs discarded, force_canceled, policy_soft_failed,
// planned_and_saved, and all operation classifications.
func TestCanceledDiscardedAndOperationClassifications(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)
	dyn := newDynamicRunServer()

	dyn.setOrgRuns([]syntheticRunSpec{
		{
			ID: "run-cancel", WorkspaceID: "ws-1", Status: "canceled", Source: "tfe-ui",
			CreatedAt: "2026-12-12T11:55:00Z",
			StatusTimestamps: map[string]string{
				"plan-queued-at": "2026-12-12T11:55:01Z",
				"planning-at":    "2026-12-12T11:55:06Z",
				"canceled-at":    "2026-12-12T11:55:30Z",
			},
		},
		{
			ID: "run-force-cancel", WorkspaceID: "ws-1", Status: "force_canceled", Source: "tfe-api",
			IsDestroy: true,
			CreatedAt: "2026-12-12T11:54:00Z",
			StatusTimestamps: map[string]string{
				"plan-queued-at":    "2026-12-12T11:54:00Z",
				"planning-at":       "2026-12-12T11:54:10Z",
				"force-canceled-at": "2026-12-12T11:54:40Z",
			},
		},
		{
			ID: "run-discard", WorkspaceID: "ws-1", Status: "discarded", Source: "tfe-ui",
			RefreshOnly: true,
			CreatedAt:   "2026-12-12T11:53:00Z",
			StatusTimestamps: map[string]string{
				"plan-queued-at": "2026-12-12T11:53:00Z",
				"planning-at":    "2026-12-12T11:53:05Z",
				"planned-at":     "2026-12-12T11:53:25Z",
				"discarded-at":   "2026-12-12T11:53:50Z",
			},
		},
		{
			ID: "run-saved", WorkspaceID: "ws-1", Status: "planned_and_saved", Source: "tfe-api",
			SavePlan:  true,
			CreatedAt: "2026-12-12T11:52:00Z",
			StatusTimestamps: map[string]string{
				"plan-queued-at":       "2026-12-12T11:52:00Z",
				"planning-at":          "2026-12-12T11:52:04Z",
				"planned-at":           "2026-12-12T11:52:24Z",
				"planned-and-saved-at": "2026-12-12T11:52:30Z",
			},
		},
		{
			ID: "run-policy-soft", WorkspaceID: "ws-1", Status: "policy_soft_failed", Source: "tfe-api",
			PlanOnly:  true,
			CreatedAt: "2026-12-12T11:51:00Z",
			StatusTimestamps: map[string]string{
				"plan-queued-at":        "2026-12-12T11:51:00Z",
				"planning-at":           "2026-12-12T11:51:02Z",
				"planned-at":            "2026-12-12T11:51:12Z",
				"policy-soft-failed-at": "2026-12-12T11:51:20Z",
			},
		},
	})

	ts := httptest.NewServer(dyn)
	defer ts.Close()

	snapStore, _ := snapshot.NewStore(snapshot.WithClock(clk.Now))
	cpStore := openTestCheckpointStore(t, t.TempDir(), clk, nil)
	defer func() { _ = cpStore.Close() }()

	coll, err := runs.NewCollector(runs.Config{
		Writer:      snapStore,
		Checkpoints: cpStore,
		Clock:       clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "example-org", ID: "org-example-01", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk)

	res, err := coll.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if len(res.CompletedEvents) != 5 {
		t.Fatalf("len(CompletedEvents) = %d, want 5", len(res.CompletedEvents))
	}

	rv := snapStore.ReadAt(start)
	expectedCounters := []struct {
		outcome   string
		operation string
	}{
		{"canceled", "plan_apply"},
		{"canceled", "destroy"},
		{"discarded", "refresh_only"},
		{"planned_and_saved", "save_plan"},
		{"policy_soft_failed", "plan_only"},
	}
	for _, want := range expectedCounters {
		cp, ok := findCounter(rv.Counters, telemetry.MetricRunCompleted, telemetry.ScopeOrganization, "org-example-01", "", "", map[string]string{
			telemetry.AttrOutcome:   want.outcome,
			telemetry.AttrOperation: want.operation,
		})
		if !ok || cp.Observation.Value != 1 {
			t.Fatalf("missing/wrong counter outcome=%s op=%s: ok=%v val=%v", want.outcome, want.operation, ok, cp.Observation.Value)
		}
	}

	// Verify canceled and discarded have separate duration histogram series.
	hpCancel, ok := findHistogram(rv.Histograms, telemetry.MetricRunDuration, "org-example-01", "total", "canceled")
	if !ok || hpCancel.Observation.Histogram.Count != 2 {
		t.Fatalf("expected 2 canceled total durations (canceled 30s + force_canceled 40s), got ok=%v hp=%+v", ok, hpCancel)
	}
	assertFloatNear(t, "canceled total sum", hpCancel.Observation.Histogram.Sum, 70)

	hpDiscard, ok := findHistogram(rv.Histograms, telemetry.MetricRunDuration, "org-example-01", "total", "discarded")
	if !ok || hpDiscard.Observation.Histogram.Count != 1 {
		t.Fatalf("expected 1 discarded total duration (50s), got ok=%v hp=%+v", ok, hpDiscard)
	}
	assertFloatNear(t, "discarded total sum", hpDiscard.Observation.Histogram.Sum, 50)

	// policy_soft_failed normalizes to DurationOutcomes="unknown" per catalogue.
	hpPolicy, ok := findHistogram(rv.Histograms, telemetry.MetricRunDuration, "org-example-01", "total", telemetry.ValueUnknown)
	if !ok || hpPolicy.Observation.Histogram.Count != 1 {
		t.Fatalf("expected policy_soft_failed total duration under outcome=unknown, got ok=%v hp=%+v", ok, hpPolicy)
	}
	assertFloatNear(t, "policy_soft_failed total sum", hpPolicy.Observation.Histogram.Sum, 20)
}

// Test 5: Missing and reversed/unordered status-timestamps never fabricate
// durations from discovery time (now) or updated-at, while still counting
// terminal outcomes once.
func TestMissingAndReversedTimestampsOmitInvalidDurations(t *testing.T) {
	t.Run("fixture_FaultMissingOptionalFields_omits_all_durations", func(t *testing.T) {
		start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
		clk := scheduler.NewFakeClock(start)

		srv, ts, err := fixture.StartTestServer(fixture.Options{
			Clock:       clk,
			ValidTokens: []string{"synthetic-runs-token"},
		})
		if err != nil {
			t.Fatalf("StartTestServer: %v", err)
		}
		defer ts.Close()
		srv.SetMissingOptionalFields(true)

		snapStore, _ := snapshot.NewStore(snapshot.WithClock(clk.Now))
		cpStore := openTestCheckpointStore(t, t.TempDir(), clk, nil)
		defer func() { _ = cpStore.Close() }()

		coll, err := runs.NewCollector(runs.Config{
			Writer:          snapStore,
			Checkpoints:     cpStore,
			InitialLookback: 3 * time.Hour,
			Clock:           clk.Now,
		})
		if err != nil {
			t.Fatalf("NewCollector: %v", err)
		}

		org := config.OrganizationConfig{Name: "example-org", ID: "org-example-01", APIURL: ts.URL}
		client := newTestClient(t, ts.URL, org.EffectiveName(), clk)

		res, err := coll.Collect(context.Background(), org, client)
		if err != nil {
			t.Fatalf("Collect: %v", err)
		}
		if len(res.CompletedEvents) != 4 {
			t.Fatalf("expected 4 completed runs even with missing status-timestamps, got %d", len(res.CompletedEvents))
		}
		rv := snapStore.ReadAt(start)
		if len(rv.Histograms) != 0 {
			t.Fatalf("expected ZERO duration histograms when status-timestamps are missing (never use discovery time or updated-at!), got %+v", rv.Histograms)
		}
	})

	t.Run("reversed_timestamps_omitted_valid_segments_preserved", func(t *testing.T) {
		start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
		clk := scheduler.NewFakeClock(start)
		dyn := newDynamicRunServer()

		dyn.setOrgRuns([]syntheticRunSpec{
			{
				ID:          "run-reversed-01",
				WorkspaceID: "ws-1",
				Status:      "applied",
				CreatedAt:   "2026-12-12T11:40:00Z",
				UpdatedAt:   "2026-12-12T11:55:00Z",
				StatusTimestamps: map[string]string{
					// Reversed queue (planning-at BEFORE plan-queued-at) -> omit queue!
					"plan-queued-at": "2026-12-12T11:40:30Z",
					"planning-at":    "2026-12-12T11:40:10Z",
					// Valid plan (11:41:00 - 11:40:10 = 50s) -> keep plan!
					"planned-at": "2026-12-12T11:41:00Z",
					// Reversed apply (applied-at BEFORE applying-at) -> omit apply AND total!
					"applying-at": "2026-12-12T11:45:00Z",
					"applied-at":  "2026-12-12T11:44:00Z",
				},
			},
			{
				ID:          "run-missing-ts-02",
				WorkspaceID: "ws-1",
				Status:      "errored",
				CreatedAt:   "2026-12-12T11:45:00Z",
				UpdatedAt:   "2026-12-12T11:50:00Z",
				// Only plan-queued-at, missing planning-at and errored-at -> omit all!
				StatusTimestamps: map[string]string{
					"plan-queued-at": "2026-12-12T11:45:05Z",
				},
			},
		})

		ts := httptest.NewServer(dyn)
		defer ts.Close()

		snapStore, _ := snapshot.NewStore(snapshot.WithClock(clk.Now))
		cpStore := openTestCheckpointStore(t, t.TempDir(), clk, nil)
		defer func() { _ = cpStore.Close() }()

		coll, err := runs.NewCollector(runs.Config{
			Writer:      snapStore,
			Checkpoints: cpStore,
			Clock:       clk.Now,
		})
		if err != nil {
			t.Fatalf("NewCollector: %v", err)
		}

		org := config.OrganizationConfig{Name: "example-org", ID: "org-example-01", APIURL: ts.URL}
		client := newTestClient(t, ts.URL, org.EffectiveName(), clk)

		res, err := coll.Collect(context.Background(), org, client)
		if err != nil {
			t.Fatalf("Collect: %v", err)
		}
		if len(res.CompletedEvents) != 2 {
			t.Fatalf("expected 2 completed events, got %d", len(res.CompletedEvents))
		}

		rv := snapStore.ReadAt(start)
		// Both terminal counters must still be counted once.
		if cp, ok := findCounter(rv.Counters, telemetry.MetricRunCompleted, telemetry.ScopeOrganization, "org-example-01", "", "", map[string]string{
			telemetry.AttrOutcome: "applied", telemetry.AttrOperation: "plan_apply",
		}); !ok || cp.Observation.Value != 1 {
			t.Fatalf("applied counter missing: ok=%v cp=%+v", ok, cp)
		}
		if cp, ok := findCounter(rv.Counters, telemetry.MetricRunCompleted, telemetry.ScopeOrganization, "org-example-01", "", "", map[string]string{
			telemetry.AttrOutcome: "errored", telemetry.AttrOperation: "plan_apply",
		}); !ok || cp.Observation.Value != 1 {
			t.Fatalf("errored counter missing: ok=%v cp=%+v", ok, cp)
		}

		// ONLY plan (50s) for applied should exist; queue, apply, total, and errored durations must be omitted.
		if len(rv.Histograms) != 1 {
			t.Fatalf("expected exactly 1 valid duration histogram (plan=50s), got %d: %+v", len(rv.Histograms), rv.Histograms)
		}
		hp, ok := findHistogram(rv.Histograms, telemetry.MetricRunDuration, "org-example-01", "plan", "applied")
		if !ok || hp.Observation.Histogram.Count != 1 {
			t.Fatalf("expected plan/applied histogram with count 1, got ok=%v hp=%+v", ok, hp)
		}
		assertFloatNear(t, "plan duration", hp.Observation.Histogram.Sum, 50)
	})
}

// Test 6: Restart safety (close & reopen checkpoint.Store, restore snapshot.Store,
// new Collector) + BeforeCommit crash rollback + ErrOutboxFull safety.
func TestRestartSafetyAndCrashRecovery(t *testing.T) {
	t.Run("restart_reconciles_active_and_never_double_counts_completed", func(t *testing.T) {
		start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
		clk := scheduler.NewFakeClock(start)
		cpDir := t.TempDir()
		dyn := newDynamicRunServer()

		completedRun := syntheticRunSpec{
			ID:          "run-done-before-restart",
			WorkspaceID: "ws-1",
			Status:      "applied",
			Source:      "tfe-api",
			CreatedAt:   "2026-12-12T11:50:00Z",
			UpdatedAt:   "2026-12-12T11:52:00Z",
			StatusTimestamps: map[string]string{
				"plan-queued-at": "2026-12-12T11:50:05Z",
				"planning-at":    "2026-12-12T11:50:15Z",
				"planned-at":     "2026-12-12T11:50:45Z",
				"applying-at":    "2026-12-12T11:51:00Z",
				"applied-at":     "2026-12-12T11:52:00Z",
			},
		}
		activeRun := syntheticRunSpec{
			ID:          "run-active-across-restart",
			WorkspaceID: "ws-2",
			Status:      "planning",
			Source:      "tfe-ui",
			CreatedAt:   "2026-12-12T11:55:00Z",
			UpdatedAt:   "2026-12-12T11:56:00Z",
			StatusTimestamps: map[string]string{
				"plan-queued-at": "2026-12-12T11:55:02Z",
				"planning-at":    "2026-12-12T11:55:12Z",
			},
		}
		dyn.setOrgRuns([]syntheticRunSpec{activeRun, completedRun})

		ts := httptest.NewServer(dyn)
		defer ts.Close()
		org := config.OrganizationConfig{Name: "example-org", ID: "org-example-01", APIURL: ts.URL}
		client := newTestClient(t, ts.URL, org.EffectiveName(), clk)
		ctx := context.Background()

		// Process 1: collect tick 1, export snapshot cumulative state, close checkpoint store.
		snap1, _ := snapshot.NewStore(snapshot.WithClock(clk.Now))
		cp1 := openTestCheckpointStore(t, cpDir, clk, nil)
		coll1, err := runs.NewCollector(runs.Config{
			Writer:      snap1,
			Checkpoints: cp1,
			Clock:       clk.Now,
		})
		if err != nil {
			t.Fatalf("NewCollector 1: %v", err)
		}
		if _, err := coll1.Collect(ctx, org, client); err != nil {
			t.Fatalf("Collect 1: %v", err)
		}
		exportedState := snap1.ExportState()
		if err := cp1.Close(); err != nil {
			t.Fatalf("cp1.Close: %v", err)
		}

		// Simulate time passing while down: activeRun completes and drops off org-runs page 1,
		// while completedRun is STILL returned on org-runs page 1 (overlap replay!).
		clk.Advance(3 * time.Minute)
		dyn.setOrgRuns([]syntheticRunSpec{completedRun})
		dyn.putRunDetail(syntheticRunSpec{
			ID:          "run-active-across-restart",
			WorkspaceID: "ws-2",
			Status:      "applied",
			Source:      "tfe-ui",
			CreatedAt:   "2026-12-12T11:55:00Z",
			UpdatedAt:   "2026-12-12T12:02:00Z",
			StatusTimestamps: map[string]string{
				"plan-queued-at":  "2026-12-12T11:55:02Z",
				"planning-at":     "2026-12-12T11:55:12Z",
				"planned-at":      "2026-12-12T11:57:12Z",
				"apply-queued-at": "2026-12-12T11:59:00Z",
				"applying-at":     "2026-12-12T11:59:10Z",
				"applied-at":      "2026-12-12T12:02:00Z",
			},
		})

		// Process 2: reopen checkpoint store, restore snapshot cumulative state, create new Collector.
		cp2 := openTestCheckpointStore(t, cpDir, clk, nil)
		defer func() { _ = cp2.Close() }()
		snap2, _ := snapshot.NewStore(snapshot.WithClock(clk.Now))
		if err := snap2.RestoreState(exportedState); err != nil {
			t.Fatalf("RestoreState: %v", err)
		}
		coll2, err := runs.NewCollector(runs.Config{
			Writer:      snap2,
			Checkpoints: cp2,
			Clock:       clk.Now,
		})
		if err != nil {
			t.Fatalf("NewCollector 2: %v", err)
		}

		res2, err := coll2.Collect(ctx, org, client)
		if err != nil {
			t.Fatalf("Collect after restart: %v", err)
		}
		if len(res2.CompletedEvents) != 1 || res2.CompletedEvents[0].Run.ID != "run-active-across-restart" {
			t.Fatalf("expected ONLY run-active-across-restart completed after restart, got %+v", res2.CompletedEvents)
		}
		if len(res2.ActiveRuns) != 0 {
			t.Fatalf("expected 0 active runs after restart reconciliation, got %+v", res2.ActiveRuns)
		}

		// Verify exact total = 2 (NOT 3!) in both snapshot.Store and checkpoint.Store.
		rv := snap2.ReadAt(clk.Now())
		cpOrg, ok := findCounter(rv.Counters, telemetry.MetricRunCompleted, telemetry.ScopeOrganization, "org-example-01", "", "", map[string]string{
			telemetry.AttrOutcome: "applied", telemetry.AttrOperation: "plan_apply",
		})
		if !ok || cpOrg.Observation.Value != 2 {
			t.Fatalf("post-restart org applied counter = ok:%v val:%v, want 2", ok, cpOrg.Observation.Value)
		}
		hpTotal, ok := findHistogram(rv.Histograms, telemetry.MetricRunDuration, "org-example-01", "total", "applied")
		if !ok || hpTotal.Observation.Histogram.Count != 2 {
			t.Fatalf("post-restart total duration count = ok:%v count:%d, want 2", ok, hpTotal.Observation.Histogram.Count)
		}

		streamKey := runs.StreamKey(mustURLHost(t, ts.URL), "org-example-01")
		durableCounters, err := cp2.Counters(streamKey)
		if err != nil {
			t.Fatalf("cp2.Counters: %v", err)
		}
		if got := durableCounters[runs.CompletedCounterKey("applied", "plan_apply")]; got != 2 {
			t.Fatalf("durable checkpoint counter = %d, want 2", got)
		}
	})

	t.Run("before_commit_crash_and_outbox_full_do_not_corrupt_counts", func(t *testing.T) {
		start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
		clk := scheduler.NewFakeClock(start)
		dyn := newDynamicRunServer()
		dyn.setOrgRuns([]syntheticRunSpec{
			{
				ID:          "run-crash-01",
				WorkspaceID: "ws-1",
				Status:      "applied",
				CreatedAt:   "2026-12-12T11:55:00Z",
				StatusTimestamps: map[string]string{
					"applied-at": "2026-12-12T11:56:00Z",
				},
			},
		})
		ts := httptest.NewServer(dyn)
		defer ts.Close()

		var failCommit atomic.Bool
		failCommit.Store(true)
		cpStore := openTestCheckpointStore(t, t.TempDir(), clk, &checkpoint.Options{
			FaultHooks: &checkpoint.FaultHooks{
				BeforeCommit: func() error {
					if failCommit.Load() {
						return errors.New("injected crash before commit")
					}
					return nil
				},
			},
		})
		defer func() { _ = cpStore.Close() }()

		snapStore, _ := snapshot.NewStore(snapshot.WithClock(clk.Now))
		coll, err := runs.NewCollector(runs.Config{
			Writer:      snapStore,
			Checkpoints: cpStore,
			Clock:       clk.Now,
		})
		if err != nil {
			t.Fatalf("NewCollector: %v", err)
		}
		org := config.OrganizationConfig{Name: "example-org", ID: "org-example-01", APIURL: ts.URL}
		client := newTestClient(t, ts.URL, org.EffectiveName(), clk)

		// Attempt 1 fails inside CommitPage -> zero counter deltas applied!
		if _, err := coll.Collect(context.Background(), org, client); err == nil {
			t.Fatal("expected Collect to fail when BeforeCommit returns error")
		}
		if rv := snapStore.ReadAt(start); len(rv.Counters) != 0 || len(rv.Histograms) != 0 {
			t.Fatalf("failed commit must not emit counters or histograms: counters=%+v hist=%+v", rv.Counters, rv.Histograms)
		}

		// Attempt 2 succeeds -> exact once-only count!
		failCommit.Store(false)
		if _, err := coll.Collect(context.Background(), org, client); err != nil {
			t.Fatalf("Collect retry after rollback: %v", err)
		}
		rv := snapStore.ReadAt(start)
		cp, ok := findCounter(rv.Counters, telemetry.MetricRunCompleted, telemetry.ScopeOrganization, "org-example-01", "", "", map[string]string{
			telemetry.AttrOutcome: "applied", telemetry.AttrOperation: "plan_apply",
		})
		if !ok || cp.Observation.Value != 1 {
			t.Fatalf("counter after retry = ok:%v val:%v, want 1", ok, cp.Observation.Value)
		}
	})

	t.Run("outbox_full_pauses_stream_without_losing_or_duplicating_counts", func(t *testing.T) {
		start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
		clk := scheduler.NewFakeClock(start)
		dyn := newDynamicRunServer()
		dyn.setOrgRuns([]syntheticRunSpec{
			{ID: "run-ob-01", WorkspaceID: "ws-1", Status: "applied", CreatedAt: "2026-12-12T11:55:00Z"},
		})
		ts := httptest.NewServer(dyn)
		defer ts.Close()

		// Tiny outbox limit triggers checkpoint.ErrOutboxFull.
		cpStore := openTestCheckpointStore(t, t.TempDir(), clk, &checkpoint.Options{
			MaxOutboxBytes: 32,
		})
		defer func() { _ = cpStore.Close() }()

		snapStore, _ := snapshot.NewStore(snapshot.WithClock(clk.Now))
		coll, err := runs.NewCollector(runs.Config{
			Writer:      snapStore,
			Checkpoints: cpStore,
			Clock:       clk.Now,
		})
		if err != nil {
			t.Fatalf("NewCollector: %v", err)
		}
		org := config.OrganizationConfig{Name: "example-org", ID: "org-example-01", APIURL: ts.URL}
		client := newTestClient(t, ts.URL, org.EffectiveName(), clk)

		_, err = coll.Collect(context.Background(), org, client)
		if !errors.Is(err, checkpoint.ErrOutboxFull) {
			t.Fatalf("expected checkpoint.ErrOutboxFull, got %v", err)
		}
		if rv := snapStore.ReadAt(start); len(rv.Counters) != 0 {
			t.Fatalf("outbox full must roll back without emitting counter deltas: %+v", rv.Counters)
		}
	})
}

// Test 7: Org-runs 403 triggers bounded workspace fallback with CoveragePartial,
// round-robin progress, capability suspension, and recovery after recheck;
// 503 does NOT trigger workspace fallback and records CoverageUnavailable.
func TestOrgRunsDeniedBoundedWorkspaceFallbackAndUnavailable(t *testing.T) {
	t.Run("403_bounded_fallback_rotation_and_recovery", func(t *testing.T) {
		start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
		clk := scheduler.NewFakeClock(start)

		srv, ts, err := fixture.StartTestServer(fixture.Options{
			Clock:       clk,
			ValidTokens: []string{"synthetic-runs-token"},
		})
		if err != nil {
			t.Fatalf("StartTestServer: %v", err)
		}
		defer ts.Close()

		snapStore, _ := snapshot.NewStore(snapshot.WithClock(clk.Now))
		cpStore := openTestCheckpointStore(t, t.TempDir(), clk, nil)
		defer func() { _ = cpStore.Close() }()

		invColl, err := inventory.NewCollector(inventory.Config{
			Writer: snapStore,
			Clock:  clk.Now,
		})
		if err != nil {
			t.Fatalf("inventory.NewCollector: %v", err)
		}

		org := config.OrganizationConfig{Name: "example-org", APIURL: ts.URL}
		client := newTestClient(t, ts.URL, org.EffectiveName(), clk)
		ctx := context.Background()

		if _, err := invColl.Collect(ctx, org, client); err != nil {
			t.Fatalf("inventory.Collect: %v", err)
		}

		// Deny /api/v2/organizations/{org}/runs.
		srv.AddFault(fixture.FaultRule{
			Route: "/api/v2/organizations/{organization_name}/runs",
			Kind:  fixture.FaultForbidden,
		})

		coll, err := runs.NewCollector(runs.Config{
			Writer:                       snapStore,
			Checkpoints:                  cpStore,
			Inventory:                    invColl,
			InitialLookback:              3 * time.Hour,
			MaxFallbackWorkspacesPerTick: 2, // 5 visible workspaces -> capped at 2/tick!
			CapabilityRecheckInterval:    10 * time.Minute,
			Clock:                        clk.Now,
		})
		if err != nil {
			t.Fatalf("runs.NewCollector: %v", err)
		}

		// Tick 1: hits 403 on org-runs, falls back to first 2 workspaces (ws-ex-01, ws-ex-02).
		res1, err := coll.Collect(ctx, org, client)
		if err != nil {
			t.Fatalf("Collect fallback tick 1: %v", err)
		}
		if !res1.UsedFallback || res1.Coverage != snapshot.CoveragePartial {
			t.Fatalf("tick 1 expected UsedFallback=true CoveragePartial, got fallback=%v cov=%q", res1.UsedFallback, res1.Coverage)
		}
		assertPartitionCoverage(t, snapStore.ReadAt(clk.Now()), "org-example-01", snapshot.CoveragePartial)

		orgRunReqsAfter1 := srv.Accounting().RouteCount("/api/v2/organizations/{organization_name}/runs")
		wsRunReqsAfter1 := srv.Accounting().RouteCount("/api/v2/workspaces/{workspace_id}/runs")
		if orgRunReqsAfter1 != 1 {
			t.Fatalf("expected 1 org-runs probe on tick 1, got %d", orgRunReqsAfter1)
		}
		if wsRunReqsAfter1 != 2 {
			t.Fatalf("expected bounded 2 workspace run calls on tick 1, got %d", wsRunReqsAfter1)
		}

		// Tick 2 (1 minute later, within 10m suspension): must NOT re-probe org-runs; rotates to ws-ex-03, ws-ex-04!
		clk.Advance(1 * time.Minute)
		res2, err := coll.Collect(ctx, org, client)
		if err != nil {
			t.Fatalf("Collect fallback tick 2: %v", err)
		}
		if !res2.UsedFallback || res2.Coverage != snapshot.CoveragePartial {
			t.Fatalf("tick 2 expected UsedFallback=true CoveragePartial, got fallback=%v cov=%q", res2.UsedFallback, res2.Coverage)
		}
		if got := srv.Accounting().RouteCount("/api/v2/organizations/{organization_name}/runs"); got != 1 {
			t.Fatalf("org-runs should remain suspended during capability recheck window, got %d requests", got)
		}
		if got := srv.Accounting().RouteCount("/api/v2/workspaces/{workspace_id}/runs"); got != 4 {
			t.Fatalf("expected 2 more bounded workspace calls (total 4), got %d", got)
		}

		// Tick 3 (1 minute later): rotates to ws-ex-05 + wraps to ws-ex-01 -> all 4 terminal runs observed across 3 ticks!
		clk.Advance(1 * time.Minute)
		if _, err := coll.Collect(ctx, org, client); err != nil {
			t.Fatalf("Collect fallback tick 3: %v", err)
		}
		rv3 := snapStore.ReadAt(clk.Now())
		var totalCompleted float64
		for _, cp := range rv3.Counters {
			if cp.Observation.Instrument == telemetry.MetricRunCompleted && cp.Observation.Scope == telemetry.ScopeOrganization {
				totalCompleted += cp.Observation.Value
			}
		}
		if totalCompleted != 4 {
			t.Fatalf("expected all 4 org runs observed across bounded fallback rotation without double-count, got %v", totalCompleted)
		}

		// Clear 403 and advance past 10m capability recheck interval -> recovers to healthy org-runs scan!
		srv.ClearFaults()
		clk.Advance(10 * time.Minute)
		res4, err := coll.Collect(ctx, org, client)
		if err != nil {
			t.Fatalf("Collect recovery tick 4: %v", err)
		}
		if res4.UsedFallback || res4.Coverage != snapshot.CoverageHealthy {
			t.Fatalf("expected recovery to UsedFallback=false CoverageHealthy, got fallback=%v cov=%q", res4.UsedFallback, res4.Coverage)
		}
	})

	t.Run("503_does_not_fallback_and_preserves_prior_partition", func(t *testing.T) {
		start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
		clk := scheduler.NewFakeClock(start)
		dyn := newDynamicRunServer()
		dyn.setOrgRuns([]syntheticRunSpec{
			{ID: "run-act-1", WorkspaceID: "ws-1", Status: "planning", CreatedAt: "2026-12-12T11:55:00Z"},
		})
		ts := httptest.NewServer(dyn)
		defer ts.Close()

		snapStore, _ := snapshot.NewStore(snapshot.WithClock(clk.Now))
		cpStore := openTestCheckpointStore(t, t.TempDir(), clk, nil)
		defer func() { _ = cpStore.Close() }()

		inv := buildTestInventory(t, "example-org", "org-example-01", mustURLHost(t, ts.URL), map[string]string{"ws-1": "prj-1"}, 100)
		coll, err := runs.NewCollector(runs.Config{
			Writer:      snapStore,
			Checkpoints: cpStore,
			Inventory:   newStaticInventoryProvider(inv),
			Clock:       clk.Now,
		})
		if err != nil {
			t.Fatalf("NewCollector: %v", err)
		}

		org := config.OrganizationConfig{Name: "example-org", ID: "org-example-01", APIURL: ts.URL}
		client := newTestClient(t, ts.URL, org.EffectiveName(), clk)
		ctx := context.Background()

		if _, err := coll.Collect(ctx, org, client); err != nil {
			t.Fatalf("Collect tick 1: %v", err)
		}

		// Inject 503 on org-runs.
		clk.Advance(1 * time.Minute)
		dyn.mu.Lock()
		dyn.orgRunsStatusCode = http.StatusServiceUnavailable
		dyn.mu.Unlock()

		if _, err := coll.Collect(ctx, org, client); err == nil {
			t.Fatal("expected 503 error from Collect")
		}
		if len(dyn.wsListCalls) != 0 {
			t.Fatalf("503 must NOT trigger workspace fallback calls, got %+v", dyn.wsListCalls)
		}
		rv := snapStore.ReadAt(clk.Now())
		assertPartitionCoverage(t, rv, "org-example-01", snapshot.CoverageUnavailable)
		// Prior active gauge generation must remain intact.
		if g, ok := findGauge(rv.Gauges, telemetry.MetricRunActive, telemetry.ScopeOrganization, "org-example-01", "", "", map[string]string{telemetry.AttrPhase: "planning"}); !ok || g.Value != 1 {
			t.Fatalf("prior active gauge should be preserved on transient outage, got ok=%v obs=%+v", ok, g)
		}
	})
}

// Test 8: Webhook hint helpers (ReconcileRun and ReconcileWorkspace) and
// scheduler.Job integration with FakeClock.
func TestWebhookReconcileHelpersAndSchedulerJob(t *testing.T) {
	t.Run("ReconcileRun_and_ReconcileWorkspace_bounded_hints", func(t *testing.T) {
		start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
		clk := scheduler.NewFakeClock(start)
		dyn := newDynamicRunServer()

		// Org has one active run in ws-2.
		dyn.setOrgRuns([]syntheticRunSpec{
			{ID: "run-other-active", WorkspaceID: "ws-2", Status: "planning", CreatedAt: "2026-12-12T11:55:00Z"},
		})
		ts := httptest.NewServer(dyn)
		defer ts.Close()

		snapStore, _ := snapshot.NewStore(snapshot.WithClock(clk.Now))
		cpStore := openTestCheckpointStore(t, t.TempDir(), clk, nil)
		defer func() { _ = cpStore.Close() }()

		var observerEvents []runs.ChangedRun
		coll, err := runs.NewCollector(runs.Config{
			Writer:      snapStore,
			Checkpoints: cpStore,
			Clock:       clk.Now,
		})
		if err != nil {
			t.Fatalf("NewCollector: %v", err)
		}
		coll.RegisterObserver(runs.ChangeObserverFunc(func(_ context.Context, _ config.OrganizationConfig, changes []runs.ChangedRun) {
			observerEvents = append(observerEvents, changes...)
		}))

		org := config.OrganizationConfig{Name: "example-org", ID: "org-example-01", APIURL: ts.URL}
		client := newTestClient(t, ts.URL, org.EffectiveName(), clk)
		ctx := context.Background()

		// Full scan seeds active run and HWM = 11:55:00Z.
		resFull, err := coll.Collect(ctx, org, client)
		if err != nil {
			t.Fatalf("Collect: %v", err)
		}
		hwmBefore := resFull.HighWaterMark
		observerEvents = nil

		// Webhook arrives for run-wh-01 (already applied) at 12:01:00Z.
		clk.Advance(1 * time.Minute)
		whRun := syntheticRunSpec{
			ID:          "run-wh-01",
			WorkspaceID: "ws-1",
			Status:      "applied",
			Source:      "tfe-api",
			CreatedAt:   "2026-12-12T12:00:10Z",
			StatusTimestamps: map[string]string{
				"plan-queued-at": "2026-12-12T12:00:12Z",
				"planning-at":    "2026-12-12T12:00:18Z",
				"planned-at":     "2026-12-12T12:00:30Z",
				"applying-at":    "2026-12-12T12:00:35Z",
				"applied-at":     "2026-12-12T12:00:55Z",
			},
		}
		dyn.putRunDetail(whRun)

		resHint, err := coll.ReconcileRun(ctx, org, client, "run-wh-01")
		if err != nil {
			t.Fatalf("ReconcileRun: %v", err)
		}
		if len(resHint.CompletedEvents) != 1 || resHint.CompletedEvents[0].Run.ID != "run-wh-01" {
			t.Fatalf("unexpected ReconcileRun completed events: %+v", resHint.CompletedEvents)
		}
		if len(observerEvents) != 1 || observerEvents[0].Run.ID != "run-wh-01" {
			t.Fatalf("expected observer to fire for ReconcileRun, got %+v", observerEvents)
		}
		// Other active run (run-other-active) MUST still be present in active gauges!
		rv := snapStore.ReadAt(clk.Now())
		if g, ok := findGauge(rv.Gauges, telemetry.MetricRunActive, telemetry.ScopeOrganization, "org-example-01", "", "", map[string]string{telemetry.AttrPhase: "planning"}); !ok || g.Value != 1 {
			t.Fatalf("ReconcileRun must preserve other active runs in gauge, got ok=%v obs=%+v", ok, g)
		}
		// High-water mark MUST NOT advance on targeted hint.
		streamKey := runs.StreamKey(mustURLHost(t, ts.URL), "org-example-01")
		cur, _, err := cpStore.Cursor(streamKey)
		if err != nil || !cur.HighWaterMark.Equal(hwmBefore) {
			t.Fatalf("ReconcileRun must not advance HighWaterMark: got %v, want %v (err=%v)", cur.HighWaterMark, hwmBefore, err)
		}

		// ReconcileWorkspace picks up a new errored run in ws-3 and does NOT double-count run-wh-01.
		dyn.setWorkspaceRuns("ws-3", []syntheticRunSpec{
			{ID: "run-ws3-01", WorkspaceID: "ws-3", Status: "errored", CreatedAt: "2026-12-12T12:00:20Z"},
		})
		resWS, err := coll.ReconcileWorkspace(ctx, org, client, "ws-3")
		if err != nil {
			t.Fatalf("ReconcileWorkspace: %v", err)
		}
		if len(resWS.CompletedEvents) != 1 || resWS.CompletedEvents[0].Run.ID != "run-ws3-01" {
			t.Fatalf("unexpected ReconcileWorkspace completed: %+v", resWS.CompletedEvents)
		}

		// Subsequent full scan that includes run-wh-01 MUST NOT double-count it!
		dyn.setOrgRuns([]syntheticRunSpec{
			whRun,
			{ID: "run-other-active", WorkspaceID: "ws-2", Status: "planning", CreatedAt: "2026-12-12T11:55:00Z"},
		})
		resAfter, err := coll.Collect(ctx, org, client)
		if err != nil {
			t.Fatalf("Collect after webhook hints: %v", err)
		}
		if len(resAfter.CompletedEvents) != 0 {
			t.Fatalf("expected 0 duplicate completions on full scan after ReconcileRun, got %+v", resAfter.CompletedEvents)
		}
	})

	t.Run("scheduler_ClassEvent_job_and_zero_overlap", func(t *testing.T) {
		start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
		clk := scheduler.NewFakeClock(start)

		_, ts, err := fixture.StartTestServer(fixture.Options{
			Clock:       clk,
			ValidTokens: []string{"synthetic-runs-token"},
		})
		if err != nil {
			t.Fatalf("StartTestServer: %v", err)
		}
		defer ts.Close()

		snapStore, _ := snapshot.NewStore(snapshot.WithClock(clk.Now))
		cpStore := openTestCheckpointStore(t, t.TempDir(), clk, nil)
		defer func() { _ = cpStore.Close() }()

		zeroOverlap := time.Duration(0)
		coll, err := runs.NewCollector(runs.Config{
			Writer:      snapStore,
			Checkpoints: cpStore,
			Overlap:     &zeroOverlap,
			Clock:       clk.Now,
		})
		if err != nil {
			t.Fatalf("NewCollector: %v", err)
		}

		org := config.OrganizationConfig{Name: "example-org", ID: "org-example-01", APIURL: ts.URL}
		client := newTestClient(t, ts.URL, org.EffectiveName(), clk)

		job := coll.Job(org, client,
			runs.WithJobInterval(1*time.Minute),
			runs.WithJobMaxJitter(scheduler.NoJitter),
		)
		if job.Class != scheduler.ClassEvent {
			t.Fatalf("job.Class = %q, want %q", job.Class, scheduler.ClassEvent)
		}

		sched, err := scheduler.New(scheduler.Config{
			Workers:       2,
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

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		if err := sched.Start(ctx); err != nil {
			t.Fatalf("sched.Start: %v", err)
		}
		defer sched.Stop()

		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			stats := sched.Stats()
			if len(stats.Jobs) == 1 && stats.Jobs[0].TotalSuccesses >= 1 {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		stats := sched.Stats()
		if len(stats.Jobs) != 1 || stats.Jobs[0].TotalSuccesses < 1 {
			t.Fatalf("expected scheduled runs job to succeed at least once, got %+v", stats.Jobs)
		}

		// With 1h default initial lookback at 12:00Z, only run-ex-01 (11:20) and run-ex-03 (11:35)
		// are within lookback (run-ex-04 10:40 and run-ex-05 09:40 are excluded).
		rv := snapStore.ReadAt(clk.Now())
		var orgCompleted float64
		for _, cp := range rv.Counters {
			if cp.Observation.Instrument == telemetry.MetricRunCompleted && cp.Observation.Scope == telemetry.ScopeOrganization {
				orgCompleted += cp.Observation.Value
			}
		}
		if orgCompleted != 2 {
			t.Fatalf("expected 2 completed runs within 1h initial lookback, got %v", orgCompleted)
		}
	})
}

// Test 9: Workspace cardinality admission limit, quiet-org initial lookback
// floor (cutoff never drifts backward), and Prometheus-only mode (outbox disabled).
func TestAdmissionLimitLookbackFloorAndOutboxDisabled(t *testing.T) {
	t.Run("workspace_limit_preserves_org_and_project_rollups", func(t *testing.T) {
		start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
		clk := scheduler.NewFakeClock(start)
		dyn := newDynamicRunServer()

		dyn.setOrgRuns([]syntheticRunSpec{
			{ID: "run-a1", WorkspaceID: "ws-1", Status: "planning", CreatedAt: "2026-12-12T11:55:00Z"},
			{ID: "run-a2", WorkspaceID: "ws-2", Status: "planning", CreatedAt: "2026-12-12T11:54:00Z"},
			{ID: "run-c1", WorkspaceID: "ws-1", Status: "applied", CreatedAt: "2026-12-12T11:50:00Z"},
			{ID: "run-c2", WorkspaceID: "ws-2", Status: "applied", CreatedAt: "2026-12-12T11:49:00Z"},
		})
		ts := httptest.NewServer(dyn)
		defer ts.Close()

		inv := buildTestInventory(t, "example-org", "org-example-01", mustURLHost(t, ts.URL), map[string]string{
			"ws-1": "prj-1",
			"ws-2": "prj-1",
		}, 1) // Admit ONLY 1 workspace!

		snapStore, _ := snapshot.NewStore(snapshot.WithClock(clk.Now))
		cpStore := openTestCheckpointStore(t, t.TempDir(), clk, nil)
		defer func() { _ = cpStore.Close() }()

		emitLogs := false
		coll, err := runs.NewCollector(runs.Config{
			Writer:             snapStore,
			Checkpoints:        cpStore,
			Inventory:          newStaticInventoryProvider(inv),
			EmitTransitionLogs: &emitLogs,
			Clock:              clk.Now,
		})
		if err != nil {
			t.Fatalf("NewCollector: %v", err)
		}

		org := config.OrganizationConfig{Name: "example-org", ID: "org-example-01", APIURL: ts.URL}
		client := newTestClient(t, ts.URL, org.EffectiveName(), clk)
		if _, err := coll.Collect(context.Background(), org, client); err != nil {
			t.Fatalf("Collect: %v", err)
		}

		rv := snapStore.ReadAt(start)
		// Complete org & project rollups must still equal 2!
		if g, ok := findGauge(rv.Gauges, telemetry.MetricRunActive, telemetry.ScopeOrganization, "org-example-01", "", "", map[string]string{telemetry.AttrPhase: "planning"}); !ok || g.Value != 2 {
			t.Fatalf("org active planning = ok:%v val:%v, want 2", ok, g.Value)
		}
		if g, ok := findGauge(rv.Gauges, telemetry.MetricRunActive, telemetry.ScopeProject, "org-example-01", "prj-1", "", map[string]string{telemetry.AttrPhase: "planning"}); !ok || g.Value != 2 {
			t.Fatalf("project active planning = ok:%v val:%v, want 2", ok, g.Value)
		}
		if cp, ok := findCounter(rv.Counters, telemetry.MetricRunCompleted, telemetry.ScopeOrganization, "org-example-01", "", "", map[string]string{telemetry.AttrOutcome: "applied", telemetry.AttrOperation: "plan_apply"}); !ok || cp.Observation.Value != 2 {
			t.Fatalf("org completed applied = ok:%v val:%v, want 2", ok, cp.Observation.Value)
		}
		// Exactly 1 workspace-scoped active series and 1 workspace-scoped completed series.
		wsActiveCount := 0
		for _, g := range rv.Gauges {
			if g.Instrument == telemetry.MetricRunActive && g.Scope == telemetry.ScopeWorkspace {
				wsActiveCount++
			}
			if g.Instrument == telemetry.MetricCardinalityExcluded {
				t.Fatal("runs collector must not emit hcp2otel.cardinality.excluded (owned by inventory)")
			}
		}
		if wsActiveCount != 1 {
			t.Fatalf("workspace-scoped active series = %d, want 1", wsActiveCount)
		}
		wsCompletedCount := 0
		for _, cp := range rv.Counters {
			if cp.Observation.Instrument == telemetry.MetricRunCompleted && cp.Observation.Scope == telemetry.ScopeWorkspace {
				wsCompletedCount++
			}
		}
		if wsCompletedCount != 1 {
			t.Fatalf("workspace-scoped completed series = %d, want 1", wsCompletedCount)
		}

		// Prometheus-only mode (EmitTransitionLogs=false): 0 outbox entries written.
		streamKey := runs.StreamKey(mustURLHost(t, ts.URL), "org-example-01")
		outbox, err := cpStore.PeekOutbox(streamKey, 10)
		if err != nil {
			t.Fatalf("PeekOutbox: %v", err)
		}
		if len(outbox) != 0 {
			t.Fatalf("expected 0 outbox entries when EmitTransitionLogs=false, got %d", len(outbox))
		}
	})

	t.Run("quiet_org_never_drifts_cutoff_backward_before_initial_lookback", func(t *testing.T) {
		start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
		clk := scheduler.NewFakeClock(start)
		dyn := newDynamicRunServer()

		// Run at 10:58Z is 2m BEFORE the 11:00Z initial lookback cutoff.
		// Run at 11:02Z is 2m AFTER the 11:00Z cutoff (within 5m of cutoff!).
		// Tick 2 MUST NOT pull cutoff back to 10:57Z and count run-before-cutoff!
		dyn.setOrgRuns([]syntheticRunSpec{
			{ID: "run-in-window", WorkspaceID: "ws-1", Status: "applied", CreatedAt: "2026-12-12T11:02:00Z"},
			{ID: "run-before-cutoff", WorkspaceID: "ws-1", Status: "applied", CreatedAt: "2026-12-12T10:58:00Z"},
		})
		ts := httptest.NewServer(dyn)
		defer ts.Close()

		snapStore, _ := snapshot.NewStore(snapshot.WithClock(clk.Now))
		cpStore := openTestCheckpointStore(t, t.TempDir(), clk, nil)
		defer func() { _ = cpStore.Close() }()

		coll, err := runs.NewCollector(runs.Config{
			Writer:          snapStore,
			Checkpoints:     cpStore,
			InitialLookback: 1 * time.Hour,
			Clock:           clk.Now,
		})
		if err != nil {
			t.Fatalf("NewCollector: %v", err)
		}

		org := config.OrganizationConfig{Name: "example-org", ID: "org-example-01", APIURL: ts.URL}
		client := newTestClient(t, ts.URL, org.EffectiveName(), clk)
		ctx := context.Background()

		res1, err := coll.Collect(ctx, org, client)
		if err != nil {
			t.Fatalf("Collect tick 1: %v", err)
		}
		if len(res1.CompletedEvents) != 1 || res1.CompletedEvents[0].Run.ID != "run-in-window" {
			t.Fatalf("tick 1 expected only run-in-window, got %+v", res1.CompletedEvents)
		}

		clk.Advance(1 * time.Minute)
		res2, err := coll.Collect(ctx, org, client)
		if err != nil {
			t.Fatalf("Collect tick 2: %v", err)
		}
		if len(res2.CompletedEvents) != 0 {
			t.Fatalf("tick 2 drifted cutoff backward and counted pre-lookback run: %+v", res2.CompletedEvents)
		}
	})
}

// Test 10 (Repair Finding 1): Deep-scan continuation across ticks when
// MaxOrgRunPages caps a 5-page cold-start backlog, preserving fixed lookback
// cutoff as the clock advances, reserving page 1 for fresh runs, clearing the
// continuation token on completion, and sweeping mid-backfill arrivals on the
// next tick without skips or double counts.
func TestDeepScanContinuationAcrossTicksAndMidBackfillArrivals(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)
	dyn := newDynamicRunServer()
	dyn.defaultPageSize = 2

	makeApplied := func(id string, created time.Time) syntheticRunSpec {
		return syntheticRunSpec{
			ID:          id,
			WorkspaceID: "ws-1",
			Status:      "applied",
			Source:      "tfe-api",
			CreatedAt:   created.Format(time.RFC3339),
			UpdatedAt:   created.Add(30 * time.Second).Format(time.RFC3339),
			StatusTimestamps: map[string]string{
				"plan-queued-at": created.Add(5 * time.Second).Format(time.RFC3339),
				"planning-at":    created.Add(10 * time.Second).Format(time.RFC3339),
				"planned-at":     created.Add(20 * time.Second).Format(time.RFC3339),
				"applying-at":    created.Add(22 * time.Second).Format(time.RFC3339),
				"applied-at":     created.Add(30 * time.Second).Format(time.RFC3339),
			},
		}
	}

	// Build 5 pages (10 runs) spanning 11:10Z..11:55Z inside the 1h cold-start window (11:00Z..12:00Z).
	var backlog []syntheticRunSpec
	for i := 10; i >= 1; i-- {
		ts := start.Add(-time.Duration(11-i) * 5 * time.Minute) // run-10=11:55Z .. run-01=11:10Z
		backlog = append(backlog, makeApplied(fmt.Sprintf("run-%02d", i), ts))
	}
	dyn.setOrgRuns(backlog)

	ts := httptest.NewServer(dyn)
	defer ts.Close()

	snapStore, _ := snapshot.NewStore(snapshot.WithClock(clk.Now))
	cpStore := openTestCheckpointStore(t, t.TempDir(), clk, nil)
	defer func() { _ = cpStore.Close() }()

	coll, err := runs.NewCollector(runs.Config{
		Writer:          snapStore,
		Checkpoints:     cpStore,
		InitialLookback: 1 * time.Hour,
		PageSize:        2,
		MaxOrgRunPages:  2,
		Clock:           clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "example-org", ID: "org-example-01", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk)
	streamKey := runs.StreamKey(mustURLHost(t, ts.URL), "org-example-01")
	ctx := context.Background()

	// Tick 1 (12:00Z): reads 2 pages (pages 1 & 2 -> run-10..run-07), saves continuation token.
	res1, err := coll.Collect(ctx, org, client)
	if err != nil {
		t.Fatalf("Collect tick 1: %v", err)
	}
	if res1.Coverage != snapshot.CoveragePartial {
		t.Fatalf("tick 1 coverage = %q, want partial", res1.Coverage)
	}
	if len(res1.CompletedEvents) != 4 {
		t.Fatalf("tick 1 completed = %d, want 4", len(res1.CompletedEvents))
	}
	if dyn.orgPageCalls != 2 {
		t.Fatalf("tick 1 org page calls = %d, want exactly MaxOrgRunPages (2)", dyn.orgPageCalls)
	}
	cur1, hasCur1, err := cpStore.Cursor(streamKey)
	if err != nil || !hasCur1 || cur1.Token == "" || !cur1.HighWaterMark.IsZero() {
		t.Fatalf("tick 1 expected persisted continuation token with pinned zero HWM, got cur=%+v hasCur=%v err=%v", cur1, hasCur1, err)
	}

	// Advance clock 25m (12:25Z: naive cold-start lookback would become 11:25Z and drop run-01..run-03!),
	// and insert 3 fresh runs at the top of page 1 (run-13, run-12 on page 1; run-11 spills onto page 2).
	clk.Advance(25 * time.Minute)
	newRuns := []syntheticRunSpec{
		makeApplied("run-13", start.Add(24*time.Minute)),
		makeApplied("run-12", start.Add(23*time.Minute)),
		makeApplied("run-11", start.Add(22*time.Minute)),
	}
	dyn.setOrgRuns(append(newRuns, backlog...))

	// Run ticks until backfill finishes and clears Cursor.Token, advancing clock 20m per tick.
	completedBackfill := false
	for tick := 2; tick <= 10; tick++ {
		beforeCalls := dyn.orgPageCalls
		res, err := coll.Collect(ctx, org, client)
		if err != nil {
			t.Fatalf("Collect tick %d: %v", tick, err)
		}
		deltaCalls := dyn.orgPageCalls - beforeCalls
		if deltaCalls > 2 {
			t.Fatalf("tick %d made %d org page requests, exceeding MaxOrgRunPages (2)", tick, deltaCalls)
		}
		// On tick 2, reserved page 1 must immediately observe newly arrived run-13 and run-12!
		if tick == 2 {
			seen13, seen12 := false, false
			for _, ev := range res.CompletedEvents {
				if ev.Run.ID == "run-13" {
					seen13 = true
				}
				if ev.Run.ID == "run-12" {
					seen12 = true
				}
			}
			if !seen13 || !seen12 {
				t.Fatalf("tick 2 reserved page 1 must discover run-13 and run-12 immediately, got %+v", res.CompletedEvents)
			}
		}

		cur, _, err := cpStore.Cursor(streamKey)
		if err != nil {
			t.Fatalf("Cursor tick %d: %v", tick, err)
		}
		if cur.Token == "" {
			if res.Coverage != snapshot.CoverageHealthy {
				t.Fatalf("backfill completion tick %d coverage = %q, want healthy", tick, res.Coverage)
			}
			wantTargetHWM := start // tick 1 scan horizon (12:00Z)
			if !cur.HighWaterMark.Equal(wantTargetHWM) {
				t.Fatalf("backfill completion HWM = %v, want fixed TargetHighWater %v", cur.HighWaterMark, wantTargetHWM)
			}
			completedBackfill = true
			break
		}
		clk.Advance(20 * time.Minute)
	}
	if !completedBackfill {
		t.Fatal("deep-scan continuation did not complete within 10 ticks")
	}

	// Follow-up sweep from HWM 12:00Z (cutoff 11:55Z): page 1+2 holds [run-13, run-12, run-11, run-10(11:55Z)],
	// so tick A discovers run-11 and saves resume_page=3 with TargetHighWater=tickA; tick B reads page 3
	// ([run-09(11:50Z)<11:55Z, run-08(11:45Z)]), early-terminates, clears Token, and advances HWM to tickA!
	clk.Advance(1 * time.Minute)
	follow1At := clk.Now()
	resFollow1, err := coll.Collect(ctx, org, client)
	if err != nil {
		t.Fatalf("Collect follow-up tick 1: %v", err)
	}
	if len(resFollow1.CompletedEvents) != 1 || resFollow1.CompletedEvents[0].Run.ID != "run-11" {
		t.Fatalf("expected follow-up tick 1 to sweep only run-11, got %+v", resFollow1.CompletedEvents)
	}
	clk.Advance(1 * time.Minute)
	resFollow2, err := coll.Collect(ctx, org, client)
	if err != nil {
		t.Fatalf("Collect follow-up tick 2: %v", err)
	}
	if len(resFollow2.CompletedEvents) != 0 || resFollow2.Coverage != snapshot.CoverageHealthy {
		t.Fatalf("expected follow-up tick 2 to complete cleanly with 0 duplicates and healthy coverage, got completed=%d cov=%q", len(resFollow2.CompletedEvents), resFollow2.Coverage)
	}
	curFinal, _, err := cpStore.Cursor(streamKey)
	if err != nil {
		t.Fatalf("Cursor final: %v", err)
	}
	if curFinal.Token != "" || !curFinal.HighWaterMark.Equal(follow1At) {
		t.Fatalf("unexpected final cursor after follow-up: %+v (want HWM=%v)", curFinal, follow1At)
	}

	// Verify ALL 13 runs (run-01..run-13) were counted ONCE and duration count == 13.
	rv := snapStore.ReadAt(clk.Now())
	cpOrg, ok := findCounter(rv.Counters, telemetry.MetricRunCompleted, telemetry.ScopeOrganization, "org-example-01", "", "", map[string]string{
		telemetry.AttrOutcome: "applied", telemetry.AttrOperation: "plan_apply",
	})
	if !ok || cpOrg.Observation.Value != 13 {
		t.Fatalf("total completed org count = ok:%v val:%v, want 13", ok, cpOrg.Observation.Value)
	}
	hpTotal, ok := findHistogram(rv.Histograms, telemetry.MetricRunDuration, "org-example-01", "total", "applied")
	if !ok || hpTotal.Observation.Histogram.Count != 13 {
		t.Fatalf("total duration count = ok:%v count:%d, want 13", ok, hpTotal.Observation.Histogram.Count)
	}
}

type failingApplyDeltasWriter struct {
	snapshot.Writer
	failApply atomic.Bool
	applyErr  error
}

func (w *failingApplyDeltasWriter) ApplyDeltas(deltas ...telemetry.Observation) error {
	if w.failApply.Load() {
		return w.applyErr
	}
	return w.Writer.ApplyDeltas(deltas...)
}

// Test 11 (Repair Finding 2): Simulates a crash strictly after CommitPage
// succeeds and before snapshot.Writer.ApplyDeltas succeeds, then restarts with
// a brand-new snapshot.Store (WITHOUT carrying ExportState) and reopened
// checkpoint.Store, proving scoped counters (org/project/workspace) AND
// duration histograms are recovered exactly once without touching transition logs.
func TestCrashBetweenCommitPageAndApplyDeltasRecoversAllObservations(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)
	cpDir := t.TempDir()
	dyn := newDynamicRunServer()

	completed := syntheticRunSpec{
		ID:          "run-crash-delta-01",
		WorkspaceID: "ws-1",
		Status:      "applied",
		Source:      "tfe-api",
		CreatedAt:   "2026-12-12T11:50:00Z",
		UpdatedAt:   "2026-12-12T11:54:00Z",
		StatusTimestamps: map[string]string{
			"plan-queued-at": "2026-12-12T11:50:05Z",
			"planning-at":    "2026-12-12T11:50:20Z", // queue = 15s
			"planned-at":     "2026-12-12T11:51:10Z", // plan = 50s
			"applying-at":    "2026-12-12T11:52:00Z",
			"applied-at":     "2026-12-12T11:54:00Z", // apply = 120s, total = 240s
		},
	}
	dyn.setOrgRuns([]syntheticRunSpec{completed})

	ts := httptest.NewServer(dyn)
	defer ts.Close()

	inv := buildTestInventory(t, "example-org", "org-example-01", mustURLHost(t, ts.URL), map[string]string{
		"ws-1": "prj-alpha",
	}, 100)
	org := config.OrganizationConfig{Name: "example-org", ID: "org-example-01", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk)
	streamKey := runs.StreamKey(mustURLHost(t, ts.URL), "org-example-01")
	ctx := context.Background()

	// Process 1: CommitPage succeeds, then ApplyDeltas fails (simulated crash before writer update).
	snap1, _ := snapshot.NewStore(snapshot.WithClock(clk.Now))
	failWriter := &failingApplyDeltasWriter{
		Writer:   snap1,
		applyErr: errors.New("simulated crash between CommitPage and ApplyDeltas"),
	}
	failWriter.failApply.Store(true)

	cp1 := openTestCheckpointStore(t, cpDir, clk, nil)
	coll1, err := runs.NewCollector(runs.Config{
		Writer:      failWriter,
		Checkpoints: cp1,
		Inventory:   newStaticInventoryProvider(inv),
		Clock:       clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector 1: %v", err)
	}

	if _, err := coll1.Collect(ctx, org, client); err == nil {
		t.Fatal("expected Collect 1 to fail when ApplyDeltas fails")
	}

	// Verify dedup key is durable in checkpoint.Store, metric delta is pending in outbox,
	// and snap1 received zero counters/histograms.
	hasDedup, err := cp1.HasDedup(streamKey, "run:run-crash-delta-01:terminal")
	if err != nil || !hasDedup {
		t.Fatalf("expected terminal dedup key to be durably committed, hasDedup=%v err=%v", hasDedup, err)
	}
	pendingOutbox, err := cp1.PeekOutbox(streamKey, 0)
	if err != nil {
		t.Fatalf("PeekOutbox after crash: %v", err)
	}
	metricDeltaCount, transitionCount := 0, 0
	for _, rec := range pendingOutbox {
		switch rec.Payload.Kind {
		case runs.OutboxKindRunMetricDelta:
			metricDeltaCount++
		case runs.OutboxKindRunTransition:
			transitionCount++
		}
	}
	// One delta for the run's first observation (created) and one for its completion.
	if metricDeltaCount != 2 || transitionCount != 1 {
		t.Fatalf("expected 2 pending metric_delta (created, completed) and 1 transition in outbox after crash, got metric_delta=%d transition=%d", metricDeltaCount, transitionCount)
	}
	if rv1 := snap1.ReadAt(start); len(rv1.Counters) != 0 || len(rv1.Histograms) != 0 {
		t.Fatalf("snap1 should have 0 counters/histograms after ApplyDeltas failure, got %+v / %+v", rv1.Counters, rv1.Histograms)
	}
	if err := cp1.Close(); err != nil {
		t.Fatalf("cp1.Close: %v", err)
	}

	// Process 2: Reopen checkpoint store with a BRAND NEW snapshot.Store (NO ExportState/RestoreState!).
	clk.Advance(1 * time.Minute)
	cp2 := openTestCheckpointStore(t, cpDir, clk, nil)
	defer func() { _ = cp2.Close() }()
	snap2, _ := snapshot.NewStore(snapshot.WithClock(clk.Now))
	coll2, err := runs.NewCollector(runs.Config{
		Writer:      snap2,
		Checkpoints: cp2,
		Inventory:   newStaticInventoryProvider(inv),
		Clock:       clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector 2: %v", err)
	}

	if _, err := coll2.Collect(ctx, org, client); err != nil {
		t.Fatalf("Collect after restart: %v", err)
	}

	// Verify exact recovery of org, project, and workspace counters AND all 4 duration histograms!
	rv2 := snap2.ReadAt(clk.Now())
	attrs := map[string]string{telemetry.AttrOutcome: "applied", telemetry.AttrOperation: "plan_apply"}
	if cp, ok := findCounter(rv2.Counters, telemetry.MetricRunCompleted, telemetry.ScopeOrganization, "org-example-01", "", "", attrs); !ok || cp.Observation.Value != 1 {
		t.Fatalf("recovered org counter = ok:%v val:%v, want 1", ok, cp.Observation.Value)
	}
	if cp, ok := findCounter(rv2.Counters, telemetry.MetricRunCompleted, telemetry.ScopeProject, "org-example-01", "prj-alpha", "", attrs); !ok || cp.Observation.Value != 1 {
		t.Fatalf("recovered project counter = ok:%v val:%v, want 1", ok, cp.Observation.Value)
	}
	if cp, ok := findCounter(rv2.Counters, telemetry.MetricRunCompleted, telemetry.ScopeWorkspace, "org-example-01", "prj-alpha", "ws-1", attrs); !ok || cp.Observation.Value != 1 {
		t.Fatalf("recovered workspace counter = ok:%v val:%v, want 1", ok, cp.Observation.Value)
	}
	for phase, want := range map[string]float64{"queue": 15, "plan": 50, "apply": 120, "total": 240} {
		hp, ok := findHistogram(rv2.Histograms, telemetry.MetricRunDuration, "org-example-01", phase, "applied")
		if !ok || hp.Observation.Histogram.Count != 1 {
			t.Fatalf("recovered duration %s missing or count != 1: ok=%v hp=%+v", phase, ok, hp)
		}
		assertFloatNear(t, "recovered "+phase, hp.Observation.Histogram.Sum, want)
	}

	// Verify OutboxKindRunMetricDelta was acknowledged while OutboxKindRunTransition remains intact!
	afterOutbox, err := cp2.PeekOutbox(streamKey, 0)
	if err != nil {
		t.Fatalf("PeekOutbox after recovery: %v", err)
	}
	if len(afterOutbox) != 1 || afterOutbox[0].Payload.Kind != runs.OutboxKindRunTransition {
		t.Fatalf("expected only 1 untouched transition log left in outbox, got %+v", afterOutbox)
	}

	// Tick 3: verify zero double-counting on subsequent poll.
	clk.Advance(1 * time.Minute)
	if _, err := coll2.Collect(ctx, org, client); err != nil {
		t.Fatalf("Collect tick 3: %v", err)
	}
	rv3 := snap2.ReadAt(clk.Now())
	cpOrg3, _ := findCounter(rv3.Counters, telemetry.MetricRunCompleted, telemetry.ScopeOrganization, "org-example-01", "", "", attrs)
	if cpOrg3.Observation.Value != 1 {
		t.Fatalf("counter double-counted after recovery: got %v, want 1", cpOrg3.Observation.Value)
	}
	hpTotal3, _ := findHistogram(rv3.Histograms, telemetry.MetricRunDuration, "org-example-01", "total", "applied")
	if hpTotal3.Observation.Histogram.Count != 1 {
		t.Fatalf("histogram double-counted after recovery: got count %d, want 1", hpTotal3.Observation.Histogram.Count)
	}
}

// Test 12 (Repair Finding 3): When org.ID is omitted and inventory has not yet
// published a snapshot, Collector resolves the immutable organization ID via
// GET /api/v2/organizations/{name} BEFORE creating any checkpoint stream or
// snapshot partition, so later inventory arrival continues seamlessly on the
// exact same stream without double-counting or stranding active runs.
func TestResolveImmutableOrgIDBeforeCheckpointing(t *testing.T) {
	t.Run("resolves_immutable_id_before_inventory_and_avoids_stream_split", func(t *testing.T) {
		start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
		clk := scheduler.NewFakeClock(start)

		srv, ts, err := fixture.StartTestServer(fixture.Options{
			Clock:       clk,
			ValidTokens: []string{"synthetic-runs-token"},
		})
		if err != nil {
			t.Fatalf("StartTestServer: %v", err)
		}
		defer ts.Close()

		snapStore, _ := snapshot.NewStore(snapshot.WithClock(clk.Now))
		cpStore := openTestCheckpointStore(t, t.TempDir(), clk, nil)
		defer func() { _ = cpStore.Close() }()

		invColl, err := inventory.NewCollector(inventory.Config{
			Writer: snapStore,
			Clock:  clk.Now,
		})
		if err != nil {
			t.Fatalf("inventory.NewCollector: %v", err)
		}

		runsColl, err := runs.NewCollector(runs.Config{
			Writer:          snapStore,
			Checkpoints:     cpStore,
			Inventory:       invColl, // initially empty!
			InitialLookback: 3 * time.Hour,
			Clock:           clk.Now,
		})
		if err != nil {
			t.Fatalf("runs.NewCollector: %v", err)
		}

		// org.ID is intentionally omitted!
		org := config.OrganizationConfig{Name: "example-org", APIURL: ts.URL}
		client := newTestClient(t, ts.URL, org.EffectiveName(), clk)
		ctx := context.Background()

		// Tick 1: inventory has NOT run yet; runs collector resolves org-example-01 via /api/v2/organizations/example-org.
		res1, err := runsColl.Collect(ctx, org, client)
		if err != nil {
			t.Fatalf("runs.Collect before inventory: %v", err)
		}
		if res1.OrganizationID != "org-example-01" {
			t.Fatalf("resolved OrganizationID = %q, want org-example-01", res1.OrganizationID)
		}
		if got := srv.Accounting().RouteCount("/api/v2/organizations/{organization_name}"); got != 1 {
			t.Fatalf("expected 1 organization metadata lookup, got %d", got)
		}

		streams1, err := cpStore.ListStreams()
		if err != nil {
			t.Fatalf("ListStreams: %v", err)
		}
		if len(streams1) != 1 || streams1[0].Organization != "org-example-01" {
			t.Fatalf("expected single immutable-ID stream org-example-01, got %+v", streams1)
		}

		// Now inventory runs and populates OrgInventory{OrganizationID: "org-example-01", ...}.
		if _, err := invColl.Collect(ctx, org, client); err != nil {
			t.Fatalf("inventory.Collect: %v", err)
		}
		orgLookupsAfterInv := srv.Accounting().RouteCount("/api/v2/organizations/{organization_name}")

		// Tick 2: runs collector continues on the EXACT same org-example-01 stream with zero extra org lookups and zero double counts!
		clk.Advance(1 * time.Minute)
		res2, err := runsColl.Collect(ctx, org, client)
		if err != nil {
			t.Fatalf("runs.Collect after inventory: %v", err)
		}
		if len(res2.CompletedEvents) != 0 {
			t.Fatalf("inventory arrival caused duplicate completed counts: %+v", res2.CompletedEvents)
		}
		if got := srv.Accounting().RouteCount("/api/v2/organizations/{organization_name}"); got != orgLookupsAfterInv {
			t.Fatalf("runs collector should not re-fetch org metadata once resolved, calls=%d want=%d", got, orgLookupsAfterInv)
		}
		streams2, err := cpStore.ListStreams()
		if err != nil {
			t.Fatalf("ListStreams 2: %v", err)
		}
		if len(streams2) != 1 || streams2[0].Organization != "org-example-01" {
			t.Fatalf("expected still only 1 stream (org-example-01), got %+v", streams2)
		}

		rv := snapStore.ReadAt(clk.Now())
		var totalCompleted float64
		for _, cp := range rv.Counters {
			if cp.Observation.Instrument == telemetry.MetricRunCompleted && cp.Observation.Scope == telemetry.ScopeOrganization {
				totalCompleted += cp.Observation.Value
			}
		}
		if totalCompleted != 4 {
			t.Fatalf("total completed org count = %v, want 4 (no double-counting)", totalCompleted)
		}
	})

	t.Run("failed_org_id_lookup_creates_no_name_keyed_stream_and_clears_fallback_partition_on_recovery", func(t *testing.T) {
		start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
		clk := scheduler.NewFakeClock(start)

		srv, ts, err := fixture.StartTestServer(fixture.Options{
			Clock:       clk,
			ValidTokens: []string{"synthetic-runs-token"},
		})
		if err != nil {
			t.Fatalf("StartTestServer: %v", err)
		}
		defer ts.Close()

		srv.AddFault(fixture.FaultRule{
			Route: "/api/v2/organizations/{organization_name}",
			Kind:  fixture.FaultForbidden,
		})

		snapStore, _ := snapshot.NewStore(snapshot.WithClock(clk.Now))
		cpStore := openTestCheckpointStore(t, t.TempDir(), clk, nil)
		defer func() { _ = cpStore.Close() }()

		runsColl, err := runs.NewCollector(runs.Config{
			Writer:          snapStore,
			Checkpoints:     cpStore,
			InitialLookback: 3 * time.Hour,
			Clock:           clk.Now,
		})
		if err != nil {
			t.Fatalf("runs.NewCollector: %v", err)
		}

		org := config.OrganizationConfig{Name: "example-org", APIURL: ts.URL}
		client := newTestClient(t, ts.URL, org.EffectiveName(), clk)
		ctx := context.Background()

		if _, err := runsColl.Collect(ctx, org, client); !transport.IsDeniedOrHidden(err) {
			t.Fatalf("expected denied error when org metadata lookup returns 403, got %v", err)
		}

		// Zero checkpoint streams must exist (no throwaway name-keyed stream!).
		streams, err := cpStore.ListStreams()
		if err != nil {
			t.Fatalf("ListStreams: %v", err)
		}
		if len(streams) != 0 {
			t.Fatalf("failed org ID lookup must not create a checkpoint stream, got %+v", streams)
		}

		// Clear fault and retry: canonical org-example-01 publishes and temporary example-org failure partition is removed.
		srv.ClearFaults()
		clk.Advance(1 * time.Minute)
		res, err := runsColl.Collect(ctx, org, client)
		if err != nil {
			t.Fatalf("Collect after clearing org metadata fault: %v", err)
		}
		if res.OrganizationID != "org-example-01" {
			t.Fatalf("OrganizationID = %q, want org-example-01", res.OrganizationID)
		}
		rv := snapStore.ReadAt(clk.Now())
		for _, p := range rv.Partitions {
			if p.Key.Collector == "runs" && p.Key.OrganizationID == "example-org" {
				t.Fatalf("stale name-keyed fallback failure partition should have been removed: %+v", p)
			}
		}
	})
}

// Test 13 (Repair Round 2 Finding 1): If ApplyDeltas succeeds but AckOutbox
// fails before committing, the subsequent retry skips re-applying already-
// applied metric deltas and retries only AckOutbox so counters and histograms
// are never double-counted.
func TestMetricDeltaReplayIdempotentAcrossAckOutboxFailure(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)
	dyn := newDynamicRunServer()

	dyn.setOrgRuns([]syntheticRunSpec{
		{
			ID:          "run-ack-fail-01",
			WorkspaceID: "ws-1",
			Status:      "applied",
			Source:      "tfe-api",
			CreatedAt:   "2026-12-12T11:50:00Z",
			UpdatedAt:   "2026-12-12T11:52:00Z",
			StatusTimestamps: map[string]string{
				"plan-queued-at": "2026-12-12T11:50:05Z",
				"planning-at":    "2026-12-12T11:50:20Z", // queue = 15s
				"planned-at":     "2026-12-12T11:51:00Z", // plan = 40s
				"applying-at":    "2026-12-12T11:51:10Z",
				"applied-at":     "2026-12-12T11:52:00Z", // apply = 50s, total = 120s
			},
		},
	})
	ts := httptest.NewServer(dyn)
	defer ts.Close()

	// Fault hook: allow CommitPage (call #1), fail AckOutbox (call #2), then allow subsequent commits.
	var commitCount atomic.Int32
	cpStore := openTestCheckpointStore(t, t.TempDir(), clk, &checkpoint.Options{
		FaultHooks: &checkpoint.FaultHooks{
			BeforeCommit: func() error {
				if commitCount.Add(1) == 2 {
					return errors.New("injected AckOutbox commit failure")
				}
				return nil
			},
		},
	})
	defer func() { _ = cpStore.Close() }()

	snapStore, _ := snapshot.NewStore(snapshot.WithClock(clk.Now))
	inv := buildTestInventory(t, "example-org", "org-example-01", mustURLHost(t, ts.URL), map[string]string{
		"ws-1": "prj-alpha",
	}, 100)

	coll, err := runs.NewCollector(runs.Config{
		Writer:      snapStore,
		Checkpoints: cpStore,
		Inventory:   newStaticInventoryProvider(inv),
		Clock:       clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "example-org", ID: "org-example-01", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk)
	streamKey := runs.StreamKey(mustURLHost(t, ts.URL), "org-example-01")
	ctx := context.Background()

	// Tick 1: CommitPage succeeds, ApplyDeltas succeeds, then AckOutbox fails!
	if _, err := coll.Collect(ctx, org, client); err == nil {
		t.Fatal("expected Collect tick 1 to fail on injected AckOutbox error")
	}

	// Verify observations are ALREADY in snapStore and the metric delta is STILL pending in outbox.
	rv1 := snapStore.ReadAt(start)
	attrs := map[string]string{telemetry.AttrOutcome: "applied", telemetry.AttrOperation: "plan_apply"}
	if cp, ok := findCounter(rv1.Counters, telemetry.MetricRunCompleted, telemetry.ScopeOrganization, "org-example-01", "", "", attrs); !ok || cp.Observation.Value != 1 {
		t.Fatalf("after ApplyDeltas+AckFail, expected org counter = 1, got ok=%v val=%v", ok, cp.Observation.Value)
	}
	outbox1, err := cpStore.PeekOutbox(streamKey, 0)
	if err != nil {
		t.Fatalf("PeekOutbox after ack failure: %v", err)
	}
	pendingDeltas := 0
	for _, rec := range outbox1 {
		if rec.Payload.Kind == runs.OutboxKindRunMetricDelta {
			pendingDeltas++
		}
	}
	// One delta for the run's first observation (created) and one for its completion.
	if pendingDeltas != 2 {
		t.Fatalf("expected 2 unacked OutboxKindRunMetricDelta (created, completed) remaining after ack failure, got %d", pendingDeltas)
	}

	// Tick 2: retries ONLY AckOutbox without re-applying deltas -> counts stay EXACTLY 1!
	clk.Advance(1 * time.Minute)
	if _, err := coll.Collect(ctx, org, client); err != nil {
		t.Fatalf("Collect tick 2 retry: %v", err)
	}

	rv2 := snapStore.ReadAt(clk.Now())
	if cp, ok := findCounter(rv2.Counters, telemetry.MetricRunCompleted, telemetry.ScopeOrganization, "org-example-01", "", "", attrs); !ok || cp.Observation.Value != 1 {
		t.Fatalf("org counter double-counted after AckOutbox retry: ok=%v val=%v, want 1", ok, cp.Observation.Value)
	}
	if cp, ok := findCounter(rv2.Counters, telemetry.MetricRunCompleted, telemetry.ScopeWorkspace, "org-example-01", "prj-alpha", "ws-1", attrs); !ok || cp.Observation.Value != 1 {
		t.Fatalf("workspace counter double-counted after AckOutbox retry: ok=%v val=%v, want 1", ok, cp.Observation.Value)
	}
	for phase, want := range map[string]float64{"queue": 15, "plan": 40, "apply": 50, "total": 120} {
		hp, ok := findHistogram(rv2.Histograms, telemetry.MetricRunDuration, "org-example-01", phase, "applied")
		if !ok || hp.Observation.Histogram.Count != 1 {
			t.Fatalf("duration %s double-counted after AckOutbox retry: ok=%v hp=%+v", phase, ok, hp)
		}
		assertFloatNear(t, phase, hp.Observation.Histogram.Sum, want)
	}

	// Verify metric delta is now acknowledged and transition log remains untouched.
	outbox2, err := cpStore.PeekOutbox(streamKey, 0)
	if err != nil {
		t.Fatalf("PeekOutbox after retry: %v", err)
	}
	if len(outbox2) != 1 || outbox2[0].Payload.Kind != runs.OutboxKindRunTransition {
		t.Fatalf("expected only untouched transition log remaining after AckOutbox retry, got %+v", outbox2)
	}
}

// Test 14 (Repair Round 2 Finding 2): On a quiet organization with no new runs,
// completed scans advance HighWaterMark through collectedAt so old terminal
// runs leave the scan window long before 24-hour deduplication retention
// prunes their keys.
func TestQuietOrgAdvancesHighWaterMarkPastDedupRetention(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)
	dyn := newDynamicRunServer()

	oldRun := syntheticRunSpec{
		ID:          "run-quiet-01",
		WorkspaceID: "ws-1",
		Status:      "applied",
		Source:      "tfe-api",
		CreatedAt:   "2026-12-12T11:55:00Z",
		UpdatedAt:   "2026-12-12T11:56:00Z",
		StatusTimestamps: map[string]string{
			"plan-queued-at": "2026-12-12T11:55:05Z",
			"planning-at":    "2026-12-12T11:55:15Z",
			"planned-at":     "2026-12-12T11:55:35Z",
			"applying-at":    "2026-12-12T11:55:40Z",
			"applied-at":     "2026-12-12T11:56:00Z",
		},
	}
	dyn.setOrgRuns([]syntheticRunSpec{oldRun})

	ts := httptest.NewServer(dyn)
	defer ts.Close()

	snapStore, _ := snapshot.NewStore(snapshot.WithClock(clk.Now))
	cpStore := openTestCheckpointStore(t, t.TempDir(), clk, nil) // default 24h dedup retention
	defer func() { _ = cpStore.Close() }()

	coll, err := runs.NewCollector(runs.Config{
		Writer:      snapStore,
		Checkpoints: cpStore,
		Clock:       clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "example-org", ID: "org-example-01", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk)
	streamKey := runs.StreamKey(mustURLHost(t, ts.URL), "org-example-01")
	ctx := context.Background()

	// Tick 1 at T0 (12:00Z): counts run-quiet-01 once and advances HWM to 12:00Z.
	if _, err := coll.Collect(ctx, org, client); err != nil {
		t.Fatalf("Collect T0: %v", err)
	}

	// Quiet polls over 26 hours (> 24h DefaultDedupRetention) with no new runs:
	// HWM must keep advancing and pruning must eventually expire the old dedup key
	// WITHOUT causing run-quiet-01 to be re-counted!
	for _, step := range []time.Duration{6 * time.Hour, 10 * time.Hour, 10 * time.Hour} {
		clk.Advance(step)
		if _, err := coll.Collect(ctx, org, client); err != nil {
			t.Fatalf("Collect quiet step +%v: %v", step, err)
		}
	}

	// Confirm the 24h dedup key for run-quiet-01 HAS actually been pruned by checkpoint.Store!
	hasOldDedup, err := cpStore.HasDedup(streamKey, "run:run-quiet-01:terminal")
	if err != nil {
		t.Fatalf("HasDedup: %v", err)
	}
	if hasOldDedup {
		t.Fatal("expected run-quiet-01 terminal dedup key to have been pruned after >24h")
	}

	// Poll again after dedup pruning while the upstream still returns run-quiet-01 on page 1.
	clk.Advance(1 * time.Minute)
	resAfterPrune, err := coll.Collect(ctx, org, client)
	if err != nil {
		t.Fatalf("Collect after dedup prune: %v", err)
	}
	if len(resAfterPrune.CompletedEvents) != 0 {
		t.Fatalf("old run-quiet-01 was re-counted after 24h dedup pruning: %+v", resAfterPrune.CompletedEvents)
	}

	rv := snapStore.ReadAt(clk.Now())
	cp, ok := findCounter(rv.Counters, telemetry.MetricRunCompleted, telemetry.ScopeOrganization, "org-example-01", "", "", map[string]string{
		telemetry.AttrOutcome: "applied", telemetry.AttrOperation: "plan_apply",
	})
	if !ok || cp.Observation.Value != 1 {
		t.Fatalf("expected run-quiet-01 counter = 1 after >26h quiet polling, got ok=%v val=%v", ok, cp.Observation.Value)
	}
	hp, ok := findHistogram(rv.Histograms, telemetry.MetricRunDuration, "org-example-01", "total", "applied")
	if !ok || hp.Observation.Histogram.Count != 1 {
		t.Fatalf("expected run-quiet-01 duration count = 1 after >26h quiet polling, got ok=%v hp=%+v", ok, hp)
	}
}

// Test 15 (Repair Round 2 Finding 3): Consistently failing active-run detail
// reads update last_reconcile_attempt_at and rotate behind other active runs
// under MaxActiveReconcilePerTick while preserving LastSeen.
func TestActiveRunReconciliationRotatesPastFailingDetailReads(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)
	dyn := newDynamicRunServer()

	// Tick 0: two active runs discovered on org list.
	dyn.setOrgRuns([]syntheticRunSpec{
		{ID: "run-fail-a", WorkspaceID: "ws-1", Status: "planning", CreatedAt: "2026-12-12T11:55:00Z"},
		{ID: "run-ok-b", WorkspaceID: "ws-2", Status: "planning", CreatedAt: "2026-12-12T11:54:00Z"},
	})
	ts := httptest.NewServer(dyn)
	defer ts.Close()

	snapStore, _ := snapshot.NewStore(snapshot.WithClock(clk.Now))
	cpStore := openTestCheckpointStore(t, t.TempDir(), clk, nil)
	defer func() { _ = cpStore.Close() }()

	coll, err := runs.NewCollector(runs.Config{
		Writer:                    snapStore,
		Checkpoints:               cpStore,
		MaxActiveReconcilePerTick: 1, // strictly 1 direct reconciliation per tick!
		Clock:                     clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "example-org", ID: "org-example-01", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk)
	streamKey := runs.StreamKey(mustURLHost(t, ts.URL), "org-example-01")
	ctx := context.Background()

	if _, err := coll.Collect(ctx, org, client); err != nil {
		t.Fatalf("Collect tick 0: %v", err)
	}

	// Both runs drop off org list. run-fail-a consistently returns 500; run-ok-b transitions to applied.
	dyn.setOrgRuns([]syntheticRunSpec{})
	dyn.setRunDetailStatus("run-fail-a", http.StatusInternalServerError)
	dyn.putRunDetail(syntheticRunSpec{
		ID:          "run-ok-b",
		WorkspaceID: "ws-2",
		Status:      "applied",
		Source:      "tfe-api",
		CreatedAt:   "2026-12-12T11:54:00Z",
		UpdatedAt:   "2026-12-12T12:00:30Z",
		StatusTimestamps: map[string]string{
			"plan-queued-at": "2026-12-12T11:54:05Z",
			"planning-at":    "2026-12-12T11:54:15Z",
			"planned-at":     "2026-12-12T11:55:00Z",
			"applying-at":    "2026-12-12T11:59:30Z",
			"applied-at":     "2026-12-12T12:00:30Z",
		},
	})

	// Tick 1: tries run-fail-a (500) and records its attempt timestamp without mutating LastSeen.
	clk.Advance(1 * time.Minute)
	res1, err := coll.Collect(ctx, org, client)
	if err != nil {
		t.Fatalf("Collect tick 1: %v", err)
	}
	if res1.Coverage != snapshot.CoveragePartial {
		t.Fatalf("tick 1 coverage = %q, want partial", res1.Coverage)
	}
	if dyn.runDetailCalls["run-fail-a"] != 1 || dyn.runDetailCalls["run-ok-b"] != 0 {
		t.Fatalf("tick 1 expected 1 call to run-fail-a and 0 to run-ok-b, got %+v", dyn.runDetailCalls)
	}
	activeAfter1, err := cpStore.ActiveEntities(streamKey)
	if err != nil {
		t.Fatalf("ActiveEntities after tick 1: %v", err)
	}
	for _, ent := range activeAfter1 {
		if ent.ID == "run-fail-a" && !ent.LastSeen.Equal(start) {
			t.Fatalf("failed reconcile must preserve LastSeen=%v, got %v", start, ent.LastSeen)
		}
	}

	// Tick 2: run-fail-a rotates behind run-ok-b -> run-ok-b is reconciled and completed!
	clk.Advance(1 * time.Minute)
	res2, err := coll.Collect(ctx, org, client)
	if err != nil {
		t.Fatalf("Collect tick 2: %v", err)
	}
	if dyn.runDetailCalls["run-ok-b"] != 1 {
		t.Fatalf("tick 2 failed to rotate to run-ok-b: detail calls = %+v", dyn.runDetailCalls)
	}
	if len(res2.CompletedEvents) != 1 || res2.CompletedEvents[0].Run.ID != "run-ok-b" {
		t.Fatalf("tick 2 expected run-ok-b completion, got %+v", res2.CompletedEvents)
	}
	if len(res2.ActiveRuns) != 1 || res2.ActiveRuns[0].ID != "run-fail-a" {
		t.Fatalf("tick 2 expected only run-fail-a still active, got %+v", res2.ActiveRuns)
	}

	rv2 := snapStore.ReadAt(clk.Now())
	if cp, ok := findCounter(rv2.Counters, telemetry.MetricRunCompleted, telemetry.ScopeOrganization, "org-example-01", "", "", map[string]string{
		telemetry.AttrOutcome: "applied", telemetry.AttrOperation: "plan_apply",
	}); !ok || cp.Observation.Value != 1 {
		t.Fatalf("expected run-ok-b applied counter = 1, got ok=%v val=%v", ok, cp.Observation.Value)
	}
}

func TestRunsPrunesFallbackWorkspaceCountersOnceInventoryAdmissionArrives(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)
	dyn := newDynamicRunServer()

	dyn.setOrgRuns([]syntheticRunSpec{
		{ID: "run-pre-a", WorkspaceID: "ws-a", Status: "applied", CreatedAt: "2026-12-12T11:55:00Z"},
		{ID: "run-pre-b", WorkspaceID: "ws-b", Status: "applied", CreatedAt: "2026-12-12T11:54:00Z"},
	})
	ts := httptest.NewServer(dyn)
	defer ts.Close()

	snapStore, _ := snapshot.NewStore(snapshot.WithClock(clk.Now))
	cpStore := openTestCheckpointStore(t, t.TempDir(), clk, nil)
	defer func() { _ = cpStore.Close() }()

	invProv := newStaticInventoryProvider()
	limit := 1
	coll, err := runs.NewCollector(runs.Config{
		Writer:         snapStore,
		Checkpoints:    cpStore,
		Inventory:      invProv,
		WorkspaceLimit: &limit,
		Clock:          clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "example-org", ID: "org-example-01", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, "example-org", clk)
	ctx := context.Background()

	// Tick 1 (pre-inventory): runs sees ws-a and ws-b, admits one of them.
	if _, err := coll.Collect(ctx, org, client); err != nil {
		t.Fatalf("Collect tick 1: %v", err)
	}

	// Now authoritative inventory arrives admitting ONLY ws-c (capacity 1, excluding both ws-a and ws-b).
	inv := buildTestInventory(t, "example-org", "org-example-01", mustURLHost(t, ts.URL), map[string]string{
		"ws-c": "prj-1",
	}, 1)
	invProv.mu.Lock()
	invProv.snaps["example-org"] = inv
	invProv.mu.Unlock()

	clk.Advance(1 * time.Minute)
	if _, err := coll.Collect(ctx, org, client); err != nil {
		t.Fatalf("Collect tick 2: %v", err)
	}

	rv := snapStore.ReadAt(clk.Now())
	for _, cp := range rv.Counters {
		if cp.Observation.Instrument == telemetry.MetricRunCompleted && cp.Observation.Scope == telemetry.ScopeWorkspace {
			t.Fatalf("expected evicted fallback workspace counter %q to be pruned, got %+v", cp.Observation.WorkspaceID, cp.Observation)
		}
	}
	if cp, ok := findCounter(rv.Counters, telemetry.MetricRunCompleted, telemetry.ScopeOrganization, "org-example-01", "", "", map[string]string{
		telemetry.AttrOutcome: "applied", telemetry.AttrOperation: "plan_apply",
	}); !ok || cp.Observation.Value != 2 {
		t.Fatalf("expected org rollup preserved = 2, got ok=%v val=%v", ok, cp.Observation.Value)
	}
}

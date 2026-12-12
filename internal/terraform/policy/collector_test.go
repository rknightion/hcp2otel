package policy_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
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
	"github.com/rknightion/hcp2otel/internal/terraform/policy"
	"github.com/rknightion/hcp2otel/internal/terraform/runs"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

type fakeInventory struct {
	mu    sync.RWMutex
	snaps map[string]inventory.OrgInventory
}

func (f *fakeInventory) Snapshot(orgName string) (inventory.OrgInventory, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	s, ok := f.snaps[orgName]
	if !ok {
		return inventory.OrgInventory{}, false
	}
	return s.Clone(), true
}

func (f *fakeInventory) set(orgName string, inv inventory.OrgInventory) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.snaps == nil {
		f.snaps = make(map[string]inventory.OrgInventory)
	}
	f.snaps[orgName] = inv
}

func openTestCheckpoints(t *testing.T, clk func() time.Time) *checkpoint.Store {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "cp")
	cp, err := checkpoint.Open(dir, &checkpoint.Options{Clock: clk})
	if err != nil {
		t.Fatalf("checkpoint.Open: %v", err)
	}
	t.Cleanup(func() { _ = cp.Close() })
	return cp
}

func newExtendedStore(t *testing.T, clk func() time.Time) (*telemetry.Catalogue, *snapshot.Store) {
	t.Helper()
	cat, err := policy.ExtendCatalogue(telemetry.DefaultCatalogue())
	if err != nil {
		t.Fatalf("ExtendCatalogue: %v", err)
	}
	store, err := snapshot.NewStore(
		snapshot.WithCatalogue(cat),
		snapshot.WithClock(clk),
	)
	if err != nil {
		t.Fatalf("snapshot.NewStore: %v", err)
	}
	return cat, store
}

type mockPolicyServer struct {
	mu                  sync.Mutex
	policySets          []fixture.Resource
	policySetsStatus    int
	policySetsErrDetail string

	policyChecks          map[string]fixture.Resource
	policyCheckStatusCode map[string]int
	tfEvaluations         map[string]fixture.Resource
	policyEvaluations     map[string]fixture.Resource
	evalStatusCode        map[string]int
	policySetOutcomes     map[string][]fixture.Resource
	tfPolicySetOutcomes   map[string][]fixture.Resource
	setOutcomeStatusCode  map[string]int
	taskStages            map[string]fixture.Resource
	taskStageStatusCode   map[string]int
	taskResults           map[string]fixture.Resource
	taskResultStatusCode  map[string]int
	taskResultOutcomes    map[string][]fixture.Resource
	trOutcomeStatusCode   map[string]int

	requestCounts map[string]int
}

func newMockPolicyServer() *mockPolicyServer {
	return &mockPolicyServer{
		policySetsStatus:      http.StatusOK,
		policyChecks:          make(map[string]fixture.Resource),
		policyCheckStatusCode: make(map[string]int),
		tfEvaluations:         make(map[string]fixture.Resource),
		policyEvaluations:     make(map[string]fixture.Resource),
		evalStatusCode:        make(map[string]int),
		policySetOutcomes:     make(map[string][]fixture.Resource),
		tfPolicySetOutcomes:   make(map[string][]fixture.Resource),
		setOutcomeStatusCode:  make(map[string]int),
		taskStages:            make(map[string]fixture.Resource),
		taskStageStatusCode:   make(map[string]int),
		taskResults:           make(map[string]fixture.Resource),
		taskResultStatusCode:  make(map[string]int),
		taskResultOutcomes:    make(map[string][]fixture.Resource),
		trOutcomeStatusCode:   make(map[string]int),
		requestCounts:         make(map[string]int),
	}
}

func (m *mockPolicyServer) count(path string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.requestCounts[path]
}

func (m *mockPolicyServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.requestCounts[r.URL.Path]++

	writeRes := func(status int, body any) {
		w.Header().Set("Content-Type", "application/vnd.api+json")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(body)
	}
	writeErr := func(status int, title, detail string) {
		writeRes(status, map[string]any{
			"errors": []map[string]any{{
				"status": fmt.Sprintf("%d", status),
				"title":  title,
				"detail": detail,
			}},
		})
	}

	p := strings.Trim(r.URL.Path, "/")
	segs := strings.Split(p, "/")
	if len(segs) < 3 || segs[0] != "api" || segs[1] != "v2" {
		writeErr(http.StatusNotFound, "Not Found", "unknown path")
		return
	}

	switch {
	// /api/v2/organizations/{org}/policy-sets
	case len(segs) == 5 && segs[2] == "organizations" && segs[4] == "policy-sets":
		if m.policySetsStatus != http.StatusOK {
			detail := m.policySetsErrDetail
			if detail == "" {
				detail = "policy sets access denied"
			}
			writeErr(m.policySetsStatus, http.StatusText(m.policySetsStatus), detail)
			return
		}
		items := m.policySets
		if items == nil {
			items = []fixture.Resource{}
		}
		writeRes(http.StatusOK, map[string]any{
			"data": items,
			"meta": map[string]any{"pagination": map[string]any{"current-page": 1, "page-size": 20, "next-page": nil}},
		})

	// /api/v2/policy-checks/{id}
	case len(segs) == 4 && segs[2] == "policy-checks":
		id := segs[3]
		if code := m.policyCheckStatusCode[id]; code != 0 && code != http.StatusOK {
			writeErr(code, http.StatusText(code), "denied or missing policy check")
			return
		}
		res, ok := m.policyChecks[id]
		if !ok {
			writeErr(http.StatusNotFound, "Not Found", "policy check not found")
			return
		}
		writeRes(http.StatusOK, map[string]any{"data": res})

	// /api/v2/runs/{run_id}/policy-checks
	case len(segs) == 5 && segs[2] == "runs" && segs[4] == "policy-checks":
		runID := segs[3]
		items := []fixture.Resource{}
		for _, res := range m.policyChecks {
			if relSingleID(res, "run") == runID {
				items = append(items, res)
			}
		}
		writeRes(http.StatusOK, map[string]any{
			"data": items,
			"meta": map[string]any{"pagination": map[string]any{"current-page": 1, "page-size": 20, "next-page": nil}},
		})

	// /api/v2/tf-policy-evaluations/{id}/tf-policy-set-outcomes
	case len(segs) == 5 && segs[2] == "tf-policy-evaluations" && segs[4] == "tf-policy-set-outcomes":
		id := segs[3]
		if code := m.setOutcomeStatusCode["tfeval:"+id]; code != 0 && code != http.StatusOK {
			writeErr(code, http.StatusText(code), "denied tf policy set outcomes")
			return
		}
		writePaginated(w, r, m.tfPolicySetOutcomes[id])

	// /api/v2/tf-policy-evaluations/{id}
	case len(segs) == 4 && segs[2] == "tf-policy-evaluations":
		id := segs[3]
		if code := m.evalStatusCode[id]; code != 0 && code != http.StatusOK {
			writeErr(code, http.StatusText(code), "denied tf eval")
			return
		}
		res, ok := m.tfEvaluations[id]
		if !ok {
			writeErr(http.StatusNotFound, "Not Found", "tf evaluation not found")
			return
		}
		writeRes(http.StatusOK, map[string]any{"data": res})

	// /api/v2/runs/{run_id}/tf-policy-evaluations
	case len(segs) == 5 && segs[2] == "runs" && segs[4] == "tf-policy-evaluations":
		runID := segs[3]
		items := []fixture.Resource{}
		for _, res := range m.tfEvaluations {
			if relSingleID(res, "run") == runID {
				items = append(items, res)
			}
		}
		writeRes(http.StatusOK, map[string]any{
			"data": items,
			"meta": map[string]any{"pagination": map[string]any{"current-page": 1, "page-size": 20, "next-page": nil}},
		})

	// /api/v2/task-stages/{id}
	case len(segs) == 4 && segs[2] == "task-stages":
		id := segs[3]
		if code := m.taskStageStatusCode[id]; code != 0 && code != http.StatusOK {
			writeErr(code, http.StatusText(code), "denied or missing task stage")
			return
		}
		res, ok := m.taskStages[id]
		if !ok {
			writeErr(http.StatusNotFound, "Not Found", "task stage not found")
			return
		}
		writeRes(http.StatusOK, map[string]any{"data": res})

	// /api/v2/runs/{run_id}/task-stages
	case len(segs) == 5 && segs[2] == "runs" && segs[4] == "task-stages":
		runID := segs[3]
		items := []fixture.Resource{}
		for _, res := range m.taskStages {
			if relSingleID(res, "run") == runID {
				items = append(items, res)
			}
		}
		writeRes(http.StatusOK, map[string]any{
			"data": items,
			"meta": map[string]any{"pagination": map[string]any{"current-page": 1, "page-size": 20, "next-page": nil}},
		})

	// /api/v2/task-stages/{id}/policy-evaluations
	case len(segs) == 5 && segs[2] == "task-stages" && segs[4] == "policy-evaluations":
		stageID := segs[3]
		if code := m.taskStageStatusCode[stageID]; code != 0 && code != http.StatusOK {
			writeErr(code, http.StatusText(code), "denied stage evals")
			return
		}
		stage, ok := m.taskStages[stageID]
		if !ok {
			writeErr(http.StatusNotFound, "Not Found", "task stage not found")
			return
		}
		items := []fixture.Resource{}
		for _, peID := range relManyIDs(stage, "policy-evaluations") {
			if pe, ok := m.policyEvaluations[peID]; ok {
				items = append(items, pe)
			}
		}
		pageNum := 1
		if raw := r.URL.Query().Get("page[number]"); raw != "" {
			if n, err := strconv.Atoi(raw); err == nil && n > 0 {
				pageNum = n
			}
		}
		pageSize := 20
		if raw := r.URL.Query().Get("page[size]"); raw != "" {
			if n, err := strconv.Atoi(raw); err == nil && n > 0 {
				pageSize = n
			}
		}
		start := (pageNum - 1) * pageSize
		if start > len(items) {
			start = len(items)
		}
		end := start + pageSize
		if end > len(items) {
			end = len(items)
		}
		var nextPage any
		links := map[string]any{}
		if end < len(items) {
			np := pageNum + 1
			nextPage = np
			links["next"] = fmt.Sprintf("http://%s%s?page[number]=%d&page[size]=%d", r.Host, r.URL.Path, np, pageSize)
		}
		writeRes(http.StatusOK, map[string]any{
			"data":  items[start:end],
			"meta":  map[string]any{"pagination": map[string]any{"current-page": pageNum, "page-size": pageSize, "next-page": nextPage}},
			"links": links,
		})

	// /api/v2/policy-evaluations/{id}/policy-set-outcomes
	case len(segs) == 5 && segs[2] == "policy-evaluations" && segs[4] == "policy-set-outcomes":
		id := segs[3]
		if code := m.setOutcomeStatusCode["peval:"+id]; code != 0 && code != http.StatusOK {
			writeErr(code, http.StatusText(code), "denied policy set outcomes")
			return
		}
		writePaginated(w, r, m.policySetOutcomes[id])

	// /api/v2/policy-evaluations/{id}
	case len(segs) == 4 && segs[2] == "policy-evaluations":
		id := segs[3]
		if code := m.evalStatusCode[id]; code != 0 && code != http.StatusOK {
			writeErr(code, http.StatusText(code), "denied policy evaluation")
			return
		}
		res, ok := m.policyEvaluations[id]
		if !ok {
			writeErr(http.StatusNotFound, "Not Found", "policy evaluation not found")
			return
		}
		writeRes(http.StatusOK, map[string]any{"data": res})

	// /api/v2/task-results/{id}/outcomes
	case len(segs) == 5 && segs[2] == "task-results" && segs[4] == "outcomes":
		id := segs[3]
		if code := m.trOutcomeStatusCode[id]; code != 0 && code != http.StatusOK {
			writeErr(code, http.StatusText(code), "denied task result outcomes")
			return
		}
		writePaginated(w, r, m.taskResultOutcomes[id])

	// /api/v2/task-results/{id}
	case len(segs) == 4 && segs[2] == "task-results":
		id := segs[3]
		if code := m.taskResultStatusCode[id]; code != 0 && code != http.StatusOK {
			writeErr(code, http.StatusText(code), "denied task result")
			return
		}
		res, ok := m.taskResults[id]
		if !ok {
			writeErr(http.StatusNotFound, "Not Found", "task result not found")
			return
		}
		writeRes(http.StatusOK, map[string]any{"data": res})

	default:
		writeErr(http.StatusNotFound, "Not Found", "unknown route")
	}
}

func writePaginated(w http.ResponseWriter, r *http.Request, items []fixture.Resource) {
	if items == nil {
		items = []fixture.Resource{}
	}
	pageNum := 1
	if raw := r.URL.Query().Get("page[number]"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			pageNum = n
		}
	}
	pageSize := 20
	if raw := r.URL.Query().Get("page[size]"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			pageSize = n
		}
	}
	start := (pageNum - 1) * pageSize
	if start > len(items) {
		start = len(items)
	}
	end := start + pageSize
	if end > len(items) {
		end = len(items)
	}
	var nextPage any
	links := map[string]any{}
	if end < len(items) {
		np := pageNum + 1
		nextPage = np
		links["next"] = fmt.Sprintf("http://%s%s?page[number]=%d&page[size]=%d", r.Host, r.URL.Path, np, pageSize)
	}
	w.Header().Set("Content-Type", "application/vnd.api+json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"data":  items[start:end],
		"meta":  map[string]any{"pagination": map[string]any{"current-page": pageNum, "page-size": pageSize, "next-page": nextPage}},
		"links": links,
	})
}

func relSingleID(res fixture.Resource, name string) string {
	if res.Relationships == nil {
		return ""
	}
	rel, ok := res.Relationships[name].(map[string]any)
	if !ok {
		return ""
	}
	data, ok := rel["data"].(map[string]any)
	if !ok {
		return ""
	}
	id, _ := data["id"].(string)
	return id
}

func relManyIDs(res fixture.Resource, name string) []string {
	if res.Relationships == nil {
		return nil
	}
	rel, ok := res.Relationships[name].(map[string]any)
	if !ok {
		return nil
	}
	arr, ok := rel["data"].([]any)
	if !ok {
		return nil
	}
	var ids []string
	for _, elem := range arr {
		if m, ok := elem.(map[string]any); ok {
			if id, _ := m["id"].(string); id != "" {
				ids = append(ids, id)
			}
		}
	}
	return ids
}

func findGaugeValue(t *testing.T, view *snapshot.ReadView, instrument string, scope telemetry.Scope, attrs map[string]string) (float64, bool) {
	t.Helper()
	for _, obs := range view.Gauges {
		if obs.Instrument != instrument || obs.Scope != scope {
			continue
		}
		if matchesAttrs(obs, attrs) {
			return obs.Value, true
		}
	}
	return 0, false
}

func findCounterValue(t *testing.T, view *snapshot.ReadView, instrument string, scope telemetry.Scope, attrs map[string]string) (float64, bool) {
	t.Helper()
	for _, cp := range view.Counters {
		obs := cp.Observation
		if obs.Instrument != instrument || obs.Scope != scope {
			continue
		}
		if matchesAttrs(obs, attrs) {
			return obs.Value, true
		}
	}
	return 0, false
}

func matchesAttrs(obs telemetry.Observation, want map[string]string) bool {
	if len(want) == 0 {
		return true
	}
	got := make(map[string]string, len(obs.Attributes)+3)
	for _, a := range obs.Attributes {
		got[a.Key] = a.Value
	}
	if obs.OrganizationID != "" {
		got[telemetry.AttrOrganizationID] = obs.OrganizationID
	}
	if obs.ProjectID != "" {
		got[telemetry.AttrProjectID] = obs.ProjectID
	}
	if obs.WorkspaceID != "" {
		got[telemetry.AttrWorkspaceID] = obs.WorkspaceID
	}
	for k, v := range want {
		if got[k] != v {
			return false
		}
	}
	return true
}

func TestExtendCatalogueValidationAndSeriesBudget(t *testing.T) {
	cat, err := policy.ExtendCatalogue(nil)
	if err != nil {
		t.Fatalf("ExtendCatalogue(nil): %v", err)
	}
	// Idempotent second call.
	cat2, err := policy.ExtendCatalogue(cat)
	if err != nil {
		t.Fatalf("ExtendCatalogue(cat): %v", err)
	}
	if len(cat2.Instruments()) != len(cat.Instruments()) {
		t.Fatalf("expected idempotent ExtendCatalogue, got %d vs %d", len(cat2.Instruments()), len(cat.Instruments()))
	}

	for _, inst := range policy.ExtraInstruments() {
		if _, ok := cat.Lookup(inst.Name); !ok {
			t.Errorf("extended catalogue missing %q", inst.Name)
		}
		if _, ok := cat.Prometheus(inst.Name); !ok {
			t.Errorf("extended catalogue missing Prometheus translation for %q", inst.Name)
		}
	}

	report, err := cat.EstimateSeries(telemetry.BudgetProfile{
		Organizations:    1,
		ProjectsPerOrg:   5,
		WorkspaceLimit:   100,
		AgentPoolsPerOrg: 2,
		IncludeOptIn:     true,
	})
	if err != nil {
		t.Fatalf("EstimateSeries(IncludeOptIn=true): %v", err)
	}
	if report.TotalSeries <= 0 {
		t.Fatalf("expected positive TotalSeries, got %d", report.TotalSeries)
	}
}

func TestLegacySentinelOPAEvaluationsOverridesAndRunTasks(t *testing.T) {
	clk := fixture.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	_, store := newExtendedStore(t, clk.Now)
	cp := openTestCheckpoints(t, clk.Now)

	srv := newMockPolicyServer()
	// Organization policy sets: 1 Sentinel global, 1 OPA project, 1 OPA workspace.
	srv.policySets = []fixture.Resource{
		{
			ID:   "polset-sentinel-global",
			Type: "policy-sets",
			Attributes: map[string]any{
				"kind":            "sentinel",
				"global":          true,
				"overridable":     true,
				"policy-count":    3,
				"description":     "CANARY_POLICYSET_DESC_01",
				"vcs-repo":        map[string]any{"identifier": "org/canary-repo"},
				"tag-selectors":   []any{"env:prod"},
				"policies-path":   "sentinel/policies",
				"created-at":      "2026-12-10T00:00:00Z",
				"updated-at":      "2026-12-11T00:00:00Z",
				"scoping-type":    "global",
				"workspace-count": 0,
			},
		},
		{
			ID:   "polset-opa-proj",
			Type: "policy-sets",
			Attributes: map[string]any{
				"kind":          "opa",
				"global":        false,
				"scoping-type":  "project",
				"overridable":   false,
				"policy-count":  2,
				"project-count": 1,
			},
		},
		{
			ID:   "polset-opa-ws",
			Type: "policy-sets",
			Attributes: map[string]any{
				"kind":            "opa",
				"global":          false,
				"scoping-type":    "workspace",
				"overridable":     true,
				"policy-count":    1,
				"workspace-count": 2,
			},
		},
	}

	// Legacy Sentinel policy checks covering passed, advisory failure, soft-fail -> override, hard-fail, errored, canceled.
	srv.policyChecks["pchk-passed"] = fixture.Resource{
		ID:   "pchk-passed",
		Type: "policy-checks",
		Attributes: map[string]any{
			"scope":             "organization",
			"status":            "passed",
			"result":            map[string]any{"result": true, "passed": 2, "advisory-failed": 0},
			"status-timestamps": map[string]any{"passed-at": "2026-12-12T11:50:00Z"},
		},
		Relationships: map[string]any{"run": map[string]any{"data": map[string]any{"id": "run-1", "type": "runs"}}},
	}
	srv.policyChecks["pchk-advisory"] = fixture.Resource{
		ID:   "pchk-advisory",
		Type: "policy-checks",
		Attributes: map[string]any{
			"scope":             "organization",
			"status":            "passed",
			"result":            map[string]any{"result": true, "passed": 1, "advisory-failed": 1},
			"status-timestamps": map[string]any{"passed-at": "2026-12-12T11:51:00Z"},
		},
		Relationships: map[string]any{"run": map[string]any{"data": map[string]any{"id": "run-2", "type": "runs"}}},
	}
	srv.policyChecks["pchk-soft"] = fixture.Resource{
		ID:   "pchk-soft",
		Type: "policy-checks",
		Attributes: map[string]any{
			"scope":             "organization",
			"status":            "soft_failed",
			"result":            map[string]any{"result": false, "passed": 0, "soft-failed": 1},
			"override-comment":  "CANARY_OVERRIDE_COMMENT_01",
			"status-timestamps": map[string]any{"soft-failed-at": "2026-12-12T11:52:00Z"},
		},
		Relationships: map[string]any{"run": map[string]any{"data": map[string]any{"id": "run-3", "type": "runs"}}},
	}
	srv.policyChecks["pchk-hard"] = fixture.Resource{
		ID:   "pchk-hard",
		Type: "policy-checks",
		Attributes: map[string]any{
			"scope":             "organization",
			"status":            "hard_failed",
			"result":            map[string]any{"result": false, "passed": 0, "hard-failed": 1},
			"status-timestamps": map[string]any{"hard-failed-at": "2026-12-12T11:53:00Z"},
		},
		Relationships: map[string]any{"run": map[string]any{"data": map[string]any{"id": "run-4", "type": "runs"}}},
	}
	srv.policyChecks["pchk-err"] = fixture.Resource{
		ID:   "pchk-err",
		Type: "policy-checks",
		Attributes: map[string]any{
			"scope":             "organization",
			"status":            "errored",
			"status-timestamps": map[string]any{"errored-at": "2026-12-12T11:54:00Z"},
		},
		Relationships: map[string]any{"run": map[string]any{"data": map[string]any{"id": "run-5", "type": "runs"}}},
	}
	srv.policyChecks["pchk-cancel"] = fixture.Resource{
		ID:   "pchk-cancel",
		Type: "policy-checks",
		Attributes: map[string]any{
			"scope":             "organization",
			"status":            "canceled",
			"status-timestamps": map[string]any{"canceled-at": "2026-12-12T11:55:00Z"},
		},
		Relationships: map[string]any{"run": map[string]any{"data": map[string]any{"id": "run-6", "type": "runs"}}},
	}

	// Task stages covering all 4 lifecycle stages (pre_plan, post_plan, pre_apply, post_apply),
	// task results (advisory & mandatory), and current OPA policy evaluations (both single & multi-eval stages).
	srv.taskStages["ts-pre-plan"] = fixture.Resource{
		ID:   "ts-pre-plan",
		Type: "task-stages",
		Attributes: map[string]any{
			"stage":             "pre_plan",
			"status":            "passed",
			"status-timestamps": map[string]any{"passed-at": "2026-12-12T11:50:10Z"},
		},
		Relationships: map[string]any{
			"run":          map[string]any{"data": map[string]any{"id": "run-1", "type": "runs"}},
			"task-results": map[string]any{"data": []any{map[string]any{"id": "tr-pre-adv", "type": "task-results"}}},
		},
	}
	srv.taskResults["tr-pre-adv"] = fixture.Resource{
		ID:   "tr-pre-adv",
		Type: "task-results",
		Attributes: map[string]any{
			"stage":                            "pre_plan",
			"status":                           "failed",
			"workspace-task-enforcement-level": "advisory",
			"message":                          "CANARY_TASK_MESSAGE_01",
			"task-url":                         "https://callback.example.invalid/CANARY_URL_01",
			"url":                              "https://callback.example.invalid/CANARY_URL_02",
			"status-timestamps":                map[string]any{"failed-at": "2026-12-12T11:50:10Z"},
		},
		Relationships: map[string]any{
			"task-stage": map[string]any{"data": map[string]any{"id": "ts-pre-plan", "type": "task-stages"}},
		},
	}

	srv.taskStages["ts-post-plan"] = fixture.Resource{
		ID:   "ts-post-plan",
		Type: "task-stages",
		Attributes: map[string]any{
			"stage":  "post_plan",
			"status": "passed",
		},
		Relationships: map[string]any{
			"run": map[string]any{"data": map[string]any{"id": "run-1", "type": "runs"}},
			"policy-evaluations": map[string]any{"data": []any{
				map[string]any{"id": "pe-opa-pass", "type": "policy-evaluations"},
				map[string]any{"id": "pe-opa-adv", "type": "policy-evaluations"},
			}},
		},
	}
	srv.policyEvaluations["pe-opa-pass"] = fixture.Resource{
		ID:   "pe-opa-pass",
		Type: "policy-evaluations",
		Attributes: map[string]any{
			"policy-kind":  "opa",
			"status":       "passed",
			"result-count": map[string]any{"passed": 3, "advisory-failed": 0, "mandatory-failed": 0, "errored": 0},
			"updated-at":   "2026-12-12T11:50:20Z",
		},
	}
	srv.policyEvaluations["pe-opa-adv"] = fixture.Resource{
		ID:   "pe-opa-adv",
		Type: "policy-evaluations",
		Attributes: map[string]any{
			"policy-kind":  "opa",
			"status":       "passed",
			"result-count": map[string]any{"passed": 1, "advisory-failed": 2, "mandatory-failed": 0, "errored": 0},
			"updated-at":   "2026-12-12T11:50:21Z",
		},
	}

	srv.taskStages["ts-pre-apply"] = fixture.Resource{
		ID:   "ts-pre-apply",
		Type: "task-stages",
		Attributes: map[string]any{
			"stage":  "pre_apply",
			"status": "failed",
		},
		Relationships: map[string]any{
			"run":          map[string]any{"data": map[string]any{"id": "run-4", "type": "runs"}},
			"task-results": map[string]any{"data": []any{map[string]any{"id": "tr-pre-app-mand", "type": "task-results"}}},
			"policy-evaluations": map[string]any{"data": []any{
				map[string]any{"id": "pe-opa-hard", "type": "policy-evaluations"},
			}},
		},
	}
	srv.taskResults["tr-pre-app-mand"] = fixture.Resource{
		ID:   "tr-pre-app-mand",
		Type: "task-results",
		Attributes: map[string]any{
			"stage":                            "pre_apply",
			"status":                           "failed",
			"workspace-task-enforcement-level": "mandatory",
			"updated-at":                       "2026-12-12T11:53:10Z",
		},
	}
	srv.policyEvaluations["pe-opa-hard"] = fixture.Resource{
		ID:   "pe-opa-hard",
		Type: "policy-evaluations",
		Attributes: map[string]any{
			"policy-kind":  "opa",
			"status":       "failed",
			"result-count": map[string]any{"passed": 0, "advisory-failed": 0, "mandatory-failed": 1, "errored": 0},
			"error":        "CANARY_OPA_ERROR_TEXT_01",
			"updated-at":   "2026-12-12T11:53:12Z",
		},
	}

	srv.taskStages["ts-post-apply"] = fixture.Resource{
		ID:   "ts-post-apply",
		Type: "task-stages",
		Attributes: map[string]any{
			"stage":  "post_apply",
			"status": "passed",
		},
		Relationships: map[string]any{
			"run":          map[string]any{"data": map[string]any{"id": "run-1", "type": "runs"}},
			"task-results": map[string]any{"data": []any{map[string]any{"id": "tr-post-app", "type": "task-results"}}},
		},
	}
	srv.taskResults["tr-post-app"] = fixture.Resource{
		ID:   "tr-post-app",
		Type: "task-results",
		Attributes: map[string]any{
			"stage":                            "post_apply",
			"status":                           "passed",
			"workspace-task-enforcement-level": "mandatory",
			"updated-at":                       "2026-12-12T11:50:30Z",
		},
	}

	ts := httptest.NewServer(srv)
	defer ts.Close()

	org := config.OrganizationConfig{
		Name:   "example-org",
		ID:     "org-ex-01",
		APIURL: ts.URL,
		Token:  config.NewSecret("synth-tok"),
	}
	client, err := transport.NewClient(transport.ClientConfig{
		Origin: ts.URL,
		Token:  org.Token,
		Clock:  clk,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	inv := &fakeInventory{}
	admitter, _ := telemetry.NewEntityAdmitter(100)
	adm, _ := admitter.Admit("org-ex-01", []string{"ws-1", "ws-2"})
	inv.set("example-org", inventory.OrgInventory{
		OrganizationName: "example-org",
		OrganizationID:   "org-ex-01",
		Admission:        adm,
		Workspaces: map[string]inventory.WorkspaceRecord{
			"ws-1": {ID: "ws-1", ProjectID: "prj-1"},
			"ws-2": {ID: "ws-2", ProjectID: "prj-2"},
		},
	})

	coll, err := policy.NewCollector(policy.Config{
		Writer:      store,
		Checkpoints: cp,
		Inventory:   inv,
		Clock:       clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	// Simulate ChangeObserver events from runs.Collector, including a duplicate
	// ts-pre-plan reference on run-2 to verify within-tick stage deduplication.
	coll.OnRunsChanged(context.Background(), org, []runs.ChangedRun{
		{
			Kind: runs.ChangeCompleted,
			Run: runs.RunRecord{
				ID:             "run-1",
				OrganizationID: "org-ex-01",
				WorkspaceID:    "ws-1",
				Status:         "applied",
				Terminal:       true,
				PolicyCheckIDs: []string{"pchk-passed"},
				TaskStageIDs:   []string{"ts-pre-plan", "ts-post-plan", "ts-post-apply"},
			},
		},
		{
			Kind: runs.ChangeCompleted,
			Run: runs.RunRecord{
				ID:             "run-2",
				OrganizationID: "org-ex-01",
				WorkspaceID:    "ws-1",
				Status:         "applied",
				Terminal:       true,
				PolicyCheckIDs: []string{"pchk-advisory"},
				TaskStageIDs:   []string{"ts-pre-plan"}, // duplicate stage across runs!
			},
		},
		{
			Kind: runs.ChangeTransition,
			Run: runs.RunRecord{
				ID:             "run-3",
				OrganizationID: "org-ex-01",
				WorkspaceID:    "ws-2",
				Status:         "policy_override",
				Terminal:       false,
				PolicyCheckIDs: []string{"pchk-soft"},
			},
		},
		{
			Kind: runs.ChangeCompleted,
			Run: runs.RunRecord{
				ID:             "run-4",
				OrganizationID: "org-ex-01",
				WorkspaceID:    "ws-2",
				Status:         "errored",
				Terminal:       true,
				PolicyCheckIDs: []string{"pchk-hard"},
				TaskStageIDs:   []string{"ts-pre-apply"},
			},
		},
		{
			Kind: runs.ChangeCompleted,
			Run: runs.RunRecord{
				ID:             "run-5",
				OrganizationID: "org-ex-01",
				WorkspaceID:    "ws-2",
				Status:         "errored",
				Terminal:       true,
				PolicyCheckIDs: []string{"pchk-err"},
			},
		},
		{
			Kind: runs.ChangeCompleted,
			Run: runs.RunRecord{
				ID:             "run-6",
				OrganizationID: "org-ex-01",
				WorkspaceID:    "ws-2",
				Status:         "canceled",
				Terminal:       true,
				PolicyCheckIDs: []string{"pchk-cancel"},
			},
		},
	})

	res, err := coll.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if res.Coverage != snapshot.CoverageHealthy {
		t.Fatalf("Coverage = %q, want healthy", res.Coverage)
	}

	// Multi-stage run-1 uses /runs/run-1/task-stages, and multi-eval stage ts-post-plan
	// uses /task-stages/ts-post-plan/policy-evaluations; single-eval ts-pre-apply uses /policy-evaluations/pe-opa-hard.
	if got := srv.count("/api/v2/task-stages/ts-post-plan/policy-evaluations"); got != 1 {
		t.Errorf("expected 1 call to /task-stages/ts-post-plan/policy-evaluations, got %d", got)
	}
	if got := srv.count("/api/v2/policy-evaluations/pe-opa-hard"); got != 1 {
		t.Errorf("expected 1 call to /policy-evaluations/pe-opa-hard, got %d", got)
	}

	view := store.ReadAt(clk.Now())

	// Policy sets gauge checks.
	if v, ok := findGaugeValue(t, view, policy.MetricPolicySetCount, telemetry.ScopeOrganization, map[string]string{
		policy.AttrKind: "sentinel", policy.AttrPolicyScope: "global",
	}); !ok || v != 1 {
		t.Errorf("sentinel global policy_set count = (%v, %v), want (1, true)", v, ok)
	}
	if v, ok := findGaugeValue(t, view, policy.MetricPolicySetCount, telemetry.ScopeOrganization, map[string]string{
		policy.AttrKind: "opa", policy.AttrPolicyScope: "project",
	}); !ok || v != 1 {
		t.Errorf("opa project policy_set count = (%v, %v), want (1, true)", v, ok)
	}
	if v, ok := findGaugeValue(t, view, policy.MetricPolicySetCount, telemetry.ScopeOrganization, map[string]string{
		policy.AttrKind: "opa", policy.AttrPolicyScope: "workspace",
	}); !ok || v != 1 {
		t.Errorf("opa workspace policy_set count = (%v, %v), want (1, true)", v, ok)
	}

	// MetricPolicyCount org rollups:
	// - passed: pchk-passed (unknown) + pe-opa-pass (unknown) = 2
	// - advisory + soft_failed: pchk-advisory + pe-opa-adv = 2
	// - soft_mandatory + soft_failed: pchk-soft = 1
	// - hard_mandatory + hard_failed: pchk-hard + pe-opa-hard = 2
	// - unknown + errored: pchk-err = 1
	// - unknown + canceled: pchk-cancel = 1
	wantPolicyCounts := []struct {
		enf, res string
		want     float64
	}{
		{"unknown", "passed", 2},
		{"advisory", "soft_failed", 2},
		{"soft_mandatory", "soft_failed", 1},
		{"hard_mandatory", "hard_failed", 2},
		{"unknown", "errored", 1},
		{"unknown", "canceled", 1},
	}
	for _, tc := range wantPolicyCounts {
		v, ok := findGaugeValue(t, view, telemetry.MetricPolicyCount, telemetry.ScopeOrganization, map[string]string{
			telemetry.AttrEnforcement: tc.enf,
			telemetry.AttrResult:      tc.res,
		})
		if !ok || v != tc.want {
			t.Errorf("MetricPolicyCount(%s, %s) = (%v, %v), want (%v, true)", tc.enf, tc.res, v, ok, tc.want)
		}
	}

	// Duplicate stage ts-pre-plan was shared by run-1 and run-2 -> MUST count as 1, not 2!
	if v, ok := findCounterValue(t, view, policy.MetricTaskStageCount, telemetry.ScopeOrganization, map[string]string{
		policy.AttrStage: "pre_plan", telemetry.AttrStatus: "passed",
	}); !ok || v != 1 {
		t.Errorf("task_stage(pre_plan, passed) = (%v, %v), want (1, true)", v, ok)
	}
	if v, ok := findCounterValue(t, view, policy.MetricTaskResultCount, telemetry.ScopeOrganization, map[string]string{
		policy.AttrStage: "pre_plan", telemetry.AttrEnforcement: "advisory", telemetry.AttrStatus: "failed",
	}); !ok || v != 1 {
		t.Errorf("task_result(pre_plan, advisory, failed) = (%v, %v), want (1, true)", v, ok)
	}
	if v, ok := findCounterValue(t, view, policy.MetricTaskResultCount, telemetry.ScopeOrganization, map[string]string{
		policy.AttrStage: "pre_apply", telemetry.AttrEnforcement: "mandatory", telemetry.AttrStatus: "failed",
	}); !ok || v != 1 {
		t.Errorf("task_result(pre_apply, mandatory, failed) = (%v, %v), want (1, true)", v, ok)
	}
	if v, ok := findCounterValue(t, view, policy.MetricTaskResultCount, telemetry.ScopeOrganization, map[string]string{
		policy.AttrStage: "post_apply", telemetry.AttrEnforcement: "mandatory", telemetry.AttrStatus: "passed",
	}); !ok || v != 1 {
		t.Errorf("task_result(post_apply, mandatory, passed) = (%v, %v), want (1, true)", v, ok)
	}

	// Policy evaluation counter emitted for OPA evaluations.
	if v, ok := findCounterValue(t, view, policy.MetricPolicyEvaluationCount, telemetry.ScopeProject, map[string]string{
		telemetry.AttrProjectID: "prj-1",
		policy.AttrPolicyKind:   "opa",
		policy.AttrStage:        "post_plan",
		telemetry.AttrResult:    "passed",
	}); !ok || v != 1 {
		t.Errorf("policy_evaluation(opa, post_plan, passed) at prj-1 = (%v, %v), want (1, true)", v, ok)
	}

	// Ensure hcp.terraform.run.completed was NEVER touched by policy.Collector.
	for _, cpPoint := range view.Counters {
		if cpPoint.Observation.Instrument == telemetry.MetricRunCompleted {
			t.Fatalf("policy.Collector must never emit %s, got %+v", telemetry.MetricRunCompleted, cpPoint.Observation)
		}
	}

	// Now transition pchk-soft -> overridden and run-3 -> applied!
	srv.mu.Lock()
	pchkSoft := srv.policyChecks["pchk-soft"]
	pchkSoft.Attributes["status"] = "overridden"
	pchkSoft.Attributes["status-timestamps"] = map[string]any{"overridden-at": "2026-12-12T12:01:00Z"}
	srv.policyChecks["pchk-soft"] = pchkSoft
	srv.mu.Unlock()

	clk.Advance(1 * time.Minute)
	coll.OnRunsChanged(context.Background(), org, []runs.ChangedRun{
		{
			Kind: runs.ChangeCompleted,
			Run: runs.RunRecord{
				ID:             "run-3",
				OrganizationID: "org-ex-01",
				WorkspaceID:    "ws-2",
				Status:         "applied",
				Terminal:       true,
				PolicyCheckIDs: []string{"pchk-soft"},
			},
		},
	})
	if _, err := coll.Collect(context.Background(), org, client); err != nil {
		t.Fatalf("Collect after override: %v", err)
	}

	view2 := store.ReadAt(clk.Now())
	if v, ok := findGaugeValue(t, view2, telemetry.MetricPolicyCount, telemetry.ScopeOrganization, map[string]string{
		telemetry.AttrEnforcement: "soft_mandatory", telemetry.AttrResult: "overridden",
	}); !ok || v != 1 {
		t.Errorf("after override: MetricPolicyCount(soft_mandatory, overridden) = (%v, %v), want (1, true)", v, ok)
	}
	if _, ok := findGaugeValue(t, view2, telemetry.MetricPolicyCount, telemetry.ScopeOrganization, map[string]string{
		telemetry.AttrEnforcement: "soft_mandatory", telemetry.AttrResult: "soft_failed",
	}); ok {
		t.Errorf("after override: expected soft_failed gauge to disappear when pchk-soft became overridden")
	}
	if v, ok := findCounterValue(t, view2, policy.MetricPolicyOverrideCount, telemetry.ScopeOrganization, map[string]string{
		policy.AttrPolicyKind: "sentinel",
	}); !ok || v != 1 {
		t.Errorf("override counter = (%v, %v), want (1, true)", v, ok)
	}

	// Re-collecting the same terminal run/evaluations must not re-fetch or double-count.
	beforeFetches := srv.count("/api/v2/policy-checks/pchk-soft") + srv.count("/api/v2/policy-evaluations/pe-opa-hard")
	clk.Advance(1 * time.Minute)
	coll.OnRunsChanged(context.Background(), org, []runs.ChangedRun{
		{
			Kind: runs.ChangeCompleted,
			Run: runs.RunRecord{
				ID:             "run-3",
				OrganizationID: "org-ex-01",
				WorkspaceID:    "ws-2",
				Status:         "applied",
				Terminal:       true,
				PolicyCheckIDs: []string{"pchk-soft"},
			},
		},
	})
	if _, err := coll.Collect(context.Background(), org, client); err != nil {
		t.Fatalf("Collect repeat: %v", err)
	}
	afterFetches := srv.count("/api/v2/policy-checks/pchk-soft") + srv.count("/api/v2/policy-evaluations/pe-opa-hard")
	if afterFetches != beforeFetches {
		t.Errorf("expected terminal check to be skipped via dedup, fetches went from %d to %d", beforeFetches, afterFetches)
	}
	view3 := store.ReadAt(clk.Now())
	if v, ok := findCounterValue(t, view3, policy.MetricPolicyOverrideCount, telemetry.ScopeOrganization, map[string]string{
		policy.AttrPolicyKind: "sentinel",
	}); !ok || v != 1 {
		t.Errorf("override counter after repeat = (%v, %v), want (1, true)", v, ok)
	}
}

func TestDeniedPartialAndUnavailableWithoutFabricatedZeros(t *testing.T) {
	clk := fixture.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	org := config.OrganizationConfig{
		Name:  "example-org",
		ID:    "org-ex-01",
		Token: config.NewSecret("synth-tok"),
	}

	t.Run("all denied reports CoverageDenied with no fabricated zeros", func(t *testing.T) {
		_, store := newExtendedStore(t, clk.Now)
		srv := newMockPolicyServer()
		srv.policySetsStatus = http.StatusForbidden
		srv.policyCheckStatusCode["pchk-1"] = http.StatusForbidden

		ts := httptest.NewServer(srv)
		defer ts.Close()
		org.APIURL = ts.URL
		client, err := transport.NewClient(transport.ClientConfig{Origin: ts.URL, Token: org.Token, Clock: clk})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}

		coll, err := policy.NewCollector(policy.Config{Writer: store, Clock: clk.Now})
		if err != nil {
			t.Fatalf("NewCollector: %v", err)
		}
		coll.OnRunsChanged(context.Background(), org, []runs.ChangedRun{
			{
				Kind: runs.ChangeCompleted,
				Run: runs.RunRecord{
					ID:             "run-denied",
					OrganizationID: "org-ex-01",
					WorkspaceID:    "ws-1",
					Status:         "applied",
					Terminal:       true,
					PolicyCheckIDs: []string{"pchk-1"},
				},
			},
		})

		_, err = coll.Collect(context.Background(), org, client)
		if !transport.IsDenied(err) {
			t.Fatalf("expected ClassDenied error, got %v", err)
		}
		view := store.ReadAt(clk.Now())
		for _, g := range view.Gauges {
			if g.Instrument == telemetry.MetricPolicyCount || g.Instrument == policy.MetricPolicySetCount {
				t.Fatalf("must not fabricate zero gauge on denied collection: %+v", g)
			}
		}
		if v, ok := findGaugeValue(t, view, telemetry.MetricCollectionStatus, telemetry.ScopeOrganization, map[string]string{
			telemetry.AttrCollector: "policy",
			telemetry.AttrCoverage:  "denied",
		}); !ok || v != 1 {
			t.Errorf("expected collection.status coverage=denied=1, got (%v, %v)", v, ok)
		}
	})

	t.Run("denied policy-sets with readable policy-checks reports CoveragePartial without fabricated policy_set zeros", func(t *testing.T) {
		_, store := newExtendedStore(t, clk.Now)
		srv := newMockPolicyServer()
		srv.policySetsStatus = http.StatusForbidden
		srv.policyChecks["pchk-1"] = fixture.Resource{
			ID:   "pchk-1",
			Type: "policy-checks",
			Attributes: map[string]any{
				"status": "passed",
				"result": map[string]any{"result": true, "passed": 1},
			},
		}
		srv.taskStageStatusCode["ts-missing"] = http.StatusNotFound

		ts := httptest.NewServer(srv)
		defer ts.Close()
		org.APIURL = ts.URL
		client, err := transport.NewClient(transport.ClientConfig{Origin: ts.URL, Token: org.Token, Clock: clk})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}

		coll, err := policy.NewCollector(policy.Config{Writer: store, Clock: clk.Now})
		if err != nil {
			t.Fatalf("NewCollector: %v", err)
		}
		coll.OnRunsChanged(context.Background(), org, []runs.ChangedRun{
			{
				Kind: runs.ChangeCompleted,
				Run: runs.RunRecord{
					ID:             "run-part",
					OrganizationID: "org-ex-01",
					WorkspaceID:    "ws-1",
					Status:         "applied",
					Terminal:       true,
					PolicyCheckIDs: []string{"pchk-1"},
					TaskStageIDs:   []string{"ts-missing"},
				},
			},
		})

		res, err := coll.Collect(context.Background(), org, client)
		if err != nil {
			t.Fatalf("Collect partial: %v", err)
		}
		if res.Coverage != snapshot.CoveragePartial {
			t.Fatalf("Coverage = %q, want partial", res.Coverage)
		}
		view := store.ReadAt(clk.Now())
		if v, ok := findGaugeValue(t, view, telemetry.MetricPolicyCount, telemetry.ScopeOrganization, map[string]string{
			telemetry.AttrEnforcement: "unknown",
			telemetry.AttrResult:      "passed",
		}); !ok || v != 1 {
			t.Errorf("MetricPolicyCount(unknown, passed) = (%v, %v), want (1, true)", v, ok)
		}
		for _, g := range view.Gauges {
			if g.Instrument == policy.MetricPolicySetCount {
				t.Fatalf("must not emit fabricated policy_set.count zero when denied: %+v", g)
			}
		}
	})

	t.Run("valid empty policy-sets emits explicit zero", func(t *testing.T) {
		_, store := newExtendedStore(t, clk.Now)
		srv := newMockPolicyServer()
		srv.policySets = nil // valid 200 empty array

		ts := httptest.NewServer(srv)
		defer ts.Close()
		org.APIURL = ts.URL
		client, err := transport.NewClient(transport.ClientConfig{Origin: ts.URL, Token: org.Token, Clock: clk})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}

		coll, err := policy.NewCollector(policy.Config{Writer: store, Clock: clk.Now})
		if err != nil {
			t.Fatalf("NewCollector: %v", err)
		}
		res, err := coll.Collect(context.Background(), org, client)
		if err != nil {
			t.Fatalf("Collect empty: %v", err)
		}
		if res.Coverage != snapshot.CoverageHealthy {
			t.Fatalf("Coverage = %q, want healthy", res.Coverage)
		}
		view := store.ReadAt(clk.Now())
		if v, ok := findGaugeValue(t, view, policy.MetricPolicySetCount, telemetry.ScopeOrganization, map[string]string{
			policy.AttrKind: telemetry.ValueUnknown, policy.AttrPolicyScope: telemetry.ValueUnknown,
		}); !ok || v != 0 {
			t.Errorf("valid empty policy_set.count = (%v, %v), want (0, true)", v, ok)
		}
	})
}

func TestPerTickFetchCapAndCheckpointRestartDedup(t *testing.T) {
	clk := fixture.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	cpDir := filepath.Join(t.TempDir(), "cp")
	cp1, err := checkpoint.Open(cpDir, &checkpoint.Options{Clock: clk.Now})
	if err != nil {
		t.Fatalf("checkpoint.Open 1: %v", err)
	}
	_, store1 := newExtendedStore(t, clk.Now)

	srv := newMockPolicyServer()
	for i := 1; i <= 4; i++ {
		id := fmt.Sprintf("pchk-%d", i)
		srv.policyChecks[id] = fixture.Resource{
			ID:   id,
			Type: "policy-checks",
			Attributes: map[string]any{
				"status": "passed",
				"result": map[string]any{"result": true, "passed": 1},
			},
		}
	}
	ts := httptest.NewServer(srv)
	defer ts.Close()

	org := config.OrganizationConfig{
		Name:   "example-org",
		ID:     "org-ex-01",
		APIURL: ts.URL,
		Token:  config.NewSecret("synth-tok"),
	}
	client, err := transport.NewClient(transport.ClientConfig{Origin: ts.URL, Token: org.Token, Clock: clk})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	// Cap at 2 detail fetches per tick.
	coll1, err := policy.NewCollector(policy.Config{
		Writer:            store1,
		Checkpoints:       cp1,
		MaxFetchesPerTick: 2,
		Clock:             clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector 1: %v", err)
	}

	var changes []runs.ChangedRun
	for i := 1; i <= 4; i++ {
		changes = append(changes, runs.ChangedRun{
			Kind: runs.ChangeCompleted,
			Run: runs.RunRecord{
				ID:             fmt.Sprintf("run-%d", i),
				OrganizationID: "org-ex-01",
				WorkspaceID:    "ws-1",
				Status:         "applied",
				Terminal:       true,
				PolicyCheckIDs: []string{fmt.Sprintf("pchk-%d", i)},
			},
		})
	}
	coll1.OnRunsChanged(context.Background(), org, changes)

	res1, err := coll1.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect tick 1: %v", err)
	}
	if !res1.Capped || res1.Coverage != snapshot.CoveragePartial || res1.PendingRunsRemaining != 2 || res1.FetchesUsed != 2 {
		t.Fatalf("unexpected tick 1 result: capped=%v cov=%q pending=%d fetches=%d",
			res1.Capped, res1.Coverage, res1.PendingRunsRemaining, res1.FetchesUsed)
	}

	clk.Advance(1 * time.Minute)
	res2, err := coll1.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect tick 2: %v", err)
	}
	if res2.Capped || res2.Coverage != snapshot.CoverageHealthy || res2.PendingRunsRemaining != 0 {
		t.Fatalf("unexpected tick 2 result: capped=%v cov=%q pending=%d",
			res2.Capped, res2.Coverage, res2.PendingRunsRemaining)
	}
	if err := cp1.Close(); err != nil {
		t.Fatalf("cp1.Close: %v", err)
	}

	// Simulate process restart with new checkpoint.Store and new snapshot.Store.
	cp2, err := checkpoint.Open(cpDir, &checkpoint.Options{Clock: clk.Now})
	if err != nil {
		t.Fatalf("checkpoint.Open 2: %v", err)
	}
	defer func() { _ = cp2.Close() }()

	_, store2 := newExtendedStore(t, clk.Now)
	coll2, err := policy.NewCollector(policy.Config{
		Writer:      store2,
		Checkpoints: cp2,
		Clock:       clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector 2: %v", err)
	}

	beforeFetches := srv.count("/api/v2/policy-checks/pchk-1") + srv.count("/api/v2/policy-checks/pchk-4")
	// Replay the same changed runs after restart; checkpoint dedup must skip fetching.
	coll2.OnRunsChanged(context.Background(), org, changes)
	clk.Advance(1 * time.Minute)
	res3, err := coll2.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect after restart: %v", err)
	}
	afterFetches := srv.count("/api/v2/policy-checks/pchk-1") + srv.count("/api/v2/policy-checks/pchk-4")
	if afterFetches != beforeFetches {
		t.Fatalf("expected checkpoint terminal dedup across restart, fetches increased from %d to %d", beforeFetches, afterFetches)
	}
	if res3.Coverage != snapshot.CoverageHealthy {
		t.Fatalf("Coverage after restart = %q, want healthy", res3.Coverage)
	}
	// Restored gauge state from checkpoint still reflects all 4 checks!
	view2 := store2.ReadAt(clk.Now())
	if v, ok := findGaugeValue(t, view2, telemetry.MetricPolicyCount, telemetry.ScopeOrganization, map[string]string{
		telemetry.AttrEnforcement: "unknown", telemetry.AttrResult: "passed",
	}); !ok || v != 4 {
		t.Errorf("restored MetricPolicyCount = (%v, %v), want (4, true)", v, ok)
	}
}

func TestCanaryPrivacyExclusionsInMetricsLogsAndErrors(t *testing.T) {
	canaries := []string{
		"CANARY_POLICY_BODY_SENTINEL_CODE",
		"CANARY_OPA_REGO_SOURCE_BODY",
		"CANARY_ADVISORY_FAILURE_MESSAGE",
		"CANARY_OVERRIDE_COMMENT_SECRET",
		"CANARY_TASK_RESULT_MESSAGE_BODY",
		"https://canary-callback.example.invalid/hook?secret=abc",
		"CANARY_UPSTREAM_ERROR_DETAIL_TEXT",
	}

	clk := fixture.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	_, store := newExtendedStore(t, clk.Now)
	cp := openTestCheckpoints(t, clk.Now)

	srv := newMockPolicyServer()
	srv.policySets = []fixture.Resource{
		{
			ID:   "ps-canary",
			Type: "policy-sets",
			Attributes: map[string]any{
				"kind":                   "opa",
				"global":                 true,
				"description":            canaries[0],
				"policy-update-patterns": []string{canaries[1]},
				"vcs-repo":               map[string]any{"url": canaries[5]},
			},
		},
	}
	srv.policyChecks["pchk-canary"] = fixture.Resource{
		ID:   "pchk-canary",
		Type: "policy-checks",
		Attributes: map[string]any{
			"status":           "overridden",
			"result":           map[string]any{"result": false, "soft-failed": 1},
			"message":          canaries[2],
			"override-comment": canaries[3],
			"output":           canaries[0],
		},
	}
	srv.policyEvaluations["pe-canary"] = fixture.Resource{
		ID:   "pe-canary",
		Type: "policy-evaluations",
		Attributes: map[string]any{
			"policy-kind":  "opa",
			"status":       "failed",
			"result-count": map[string]any{"mandatory-failed": 1},
			"error":        canaries[1],
			"outcomes":     []string{canaries[2]},
		},
	}
	srv.taskStages["ts-canary"] = fixture.Resource{
		ID:   "ts-canary",
		Type: "task-stages",
		Attributes: map[string]any{
			"stage":  "post_plan",
			"status": "passed",
		},
		Relationships: map[string]any{
			"task-results":       map[string]any{"data": []any{map[string]any{"id": "tr-canary", "type": "task-results"}}},
			"policy-evaluations": map[string]any{"data": []any{map[string]any{"id": "pe-canary", "type": "policy-evaluations"}}},
		},
	}
	srv.taskResults["tr-canary"] = fixture.Resource{
		ID:   "tr-canary",
		Type: "task-results",
		Attributes: map[string]any{
			"stage":                            "post_plan",
			"status":                           "failed",
			"workspace-task-enforcement-level": "advisory",
			"message":                          canaries[4],
			"task-url":                         canaries[5],
			"url":                              canaries[5],
		},
	}
	srv.policyCheckStatusCode["pchk-err-canary"] = http.StatusForbidden
	// Inject upstream error detail canary when policy-sets fails in subtest below.
	ts := httptest.NewServer(srv)
	defer ts.Close()

	org := config.OrganizationConfig{
		Name:   "example-org",
		ID:     "org-ex-01",
		APIURL: ts.URL,
		Token:  config.NewSecret("synth-tok"),
	}
	client, err := transport.NewClient(transport.ClientConfig{Origin: ts.URL, Token: org.Token, Clock: clk})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	coll, err := policy.NewCollector(policy.Config{
		Writer:      store,
		Checkpoints: cp,
		Clock:       clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}
	coll.OnRunsChanged(context.Background(), org, []runs.ChangedRun{
		{
			Kind: runs.ChangeCompleted,
			Run: runs.RunRecord{
				ID:             "run-canary",
				OrganizationID: "org-ex-01",
				WorkspaceID:    "ws-1",
				Status:         "applied",
				Terminal:       true,
				PolicyCheckIDs: []string{"pchk-canary"},
				TaskStageIDs:   []string{"ts-canary"},
			},
		},
	})

	res, err := coll.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect canary: %v", err)
	}

	// Inspect serialized view, outbox logs, and CollectResult for any canary string.
	view := store.ReadAt(clk.Now())
	outbox, err := cp.PeekOutbox(policy.StreamKey(extractTestHost(ts.URL), "org-ex-01"), 100)
	if err != nil {
		t.Fatalf("ReadOutbox: %v", err)
	}
	if len(outbox) == 0 {
		t.Fatalf("expected outbox decision/task logs to be emitted")
	}

	blobs := []string{
		fmt.Sprintf("%#v", res),
		fmt.Sprintf("%#v", view),
		fmt.Sprintf("%#v", outbox),
	}
	for _, blob := range blobs {
		for _, canary := range canaries {
			if strings.Contains(blob, canary) {
				t.Fatalf("canary %q leaked into telemetry/result/outbox: %s", canary, blob)
			}
		}
	}

	// Also verify upstream error detail containing a canary is scrubbed from returned errors and RecordFailure.
	_, errStore := newExtendedStore(t, clk.Now)
	srvErr := newMockPolicyServer()
	srvErr.policySetsStatus = http.StatusInternalServerError
	srvErr.policySetsErrDetail = canaries[6]
	tsErr := httptest.NewServer(srvErr)
	defer tsErr.Close()
	errClient, err := transport.NewClient(transport.ClientConfig{Origin: tsErr.URL, Token: org.Token, Clock: clk, Retry: transport.RetryPolicy{MaxAttempts: 1}})
	if err != nil {
		t.Fatalf("NewClient err: %v", err)
	}
	errOrg := org
	errOrg.APIURL = tsErr.URL
	errColl, err := policy.NewCollector(policy.Config{Writer: errStore, Clock: clk.Now})
	if err != nil {
		t.Fatalf("NewCollector err: %v", err)
	}
	_, gotErr := errColl.Collect(context.Background(), errOrg, errClient)
	if gotErr == nil {
		t.Fatal("expected error from 500 policy-sets")
	}
	errView := errStore.ReadAt(clk.Now())
	errBlob := gotErr.Error() + " " + fmt.Sprintf("%#v", errView.Partitions)
	if strings.Contains(errBlob, canaries[6]) {
		t.Fatalf("upstream error canary %q leaked into error/partition status: %s", canaries[6], errBlob)
	}
}

func TestFixtureServerEndToEndWithRunsObserverAndJob(t *testing.T) {
	clk := fixture.NewFakeClock(fixture.DefaultClockTime)
	_, ts, err := fixture.StartTestServer(fixture.Options{
		Clock:       clk,
		ValidTokens: []string{"synth-policy-tok"},
	})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	defer ts.Close()

	_, store := newExtendedStore(t, clk.Now)
	cp := openTestCheckpoints(t, clk.Now)

	org := config.OrganizationConfig{
		Name:   "example-org",
		ID:     "org-example-01",
		APIURL: ts.URL,
		Token:  config.NewSecret("synth-policy-tok"),
	}
	client, err := transport.NewClient(transport.ClientConfig{
		Origin: ts.URL,
		Token:  org.Token,
		Clock:  clk,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	invColl, err := inventory.NewCollector(inventory.Config{
		Writer: store,
		Clock:  clk.Now,
	})
	if err != nil {
		t.Fatalf("inventory.NewCollector: %v", err)
	}
	if _, err := invColl.Collect(context.Background(), org, client); err != nil {
		t.Fatalf("inventory.Collect: %v", err)
	}

	var hinted atomic.Int32
	policyColl, err := policy.NewCollector(policy.Config{
		Writer:      store,
		Checkpoints: cp,
		Inventory:   invColl,
		OnHint:      func(config.OrganizationConfig) { hinted.Add(1) },
		Clock:       clk.Now,
	})
	if err != nil {
		t.Fatalf("policy.NewCollector: %v", err)
	}

	runsColl, err := runs.NewCollector(runs.Config{
		Writer:          store,
		Checkpoints:     cp,
		Inventory:       invColl,
		InitialLookback: 4 * time.Hour,
		Observers:       []runs.ChangeObserver{policyColl},
		Clock:           clk.Now,
	})
	if err != nil {
		t.Fatalf("runs.NewCollector: %v", err)
	}

	if _, err := runsColl.Collect(context.Background(), org, client); err != nil {
		t.Fatalf("runs.Collect: %v", err)
	}
	if hinted.Load() == 0 {
		t.Fatal("expected OnHint to fire when runs.Collector notified policy.Collector")
	}

	job := policyColl.Job(org, client, policy.WithJobClass(scheduler.ClassDetail), policy.WithJobInterval(2*time.Minute))
	if job.Class != scheduler.ClassDetail {
		t.Fatalf("job.Class = %q, want detail", job.Class)
	}
	if err := job.Run(context.Background(), scheduler.RunContext{}); err != nil {
		// fixture.Server does not implement /policy-sets (404 -> partial), which is allowed without erroring when runs checks succeeded!
		t.Fatalf("job.Run: %v", err)
	}

	view := store.ReadAt(clk.Now())
	// fixture/testdata/jsonapi/policy_checks.json has:
	// - pchk-ex-01 (passed)
	// - pchk-ex-02 (overridden)
	// - pchk-ex-03 (hard_failed)
	// fixture/testdata/jsonapi/tf_policy_evaluations.json has:
	// - tpe-ex-01 (passed)
	// So MetricPolicyCount(unknown, passed) = 2, (soft_mandatory, overridden) = 1, (hard_mandatory, hard_failed) = 1.
	if v, ok := findGaugeValue(t, view, telemetry.MetricPolicyCount, telemetry.ScopeOrganization, map[string]string{
		telemetry.AttrEnforcement: "unknown", telemetry.AttrResult: "passed",
	}); !ok || v != 2 {
		t.Errorf("fixture MetricPolicyCount(unknown, passed) = (%v, %v), want (2, true)", v, ok)
	}
	if v, ok := findGaugeValue(t, view, telemetry.MetricPolicyCount, telemetry.ScopeOrganization, map[string]string{
		telemetry.AttrEnforcement: "soft_mandatory", telemetry.AttrResult: "overridden",
	}); !ok || v != 1 {
		t.Errorf("fixture MetricPolicyCount(soft_mandatory, overridden) = (%v, %v), want (1, true)", v, ok)
	}
	if v, ok := findGaugeValue(t, view, telemetry.MetricPolicyCount, telemetry.ScopeOrganization, map[string]string{
		telemetry.AttrEnforcement: "hard_mandatory", telemetry.AttrResult: "hard_failed",
	}); !ok || v != 1 {
		t.Errorf("fixture MetricPolicyCount(hard_mandatory, hard_failed) = (%v, %v), want (1, true)", v, ok)
	}
	// runs.json shares ts-ex-01 across run-ex-01 and run-ex-03 -> must count once!
	if v, ok := findCounterValue(t, view, policy.MetricTaskStageCount, telemetry.ScopeOrganization, map[string]string{
		policy.AttrStage: "post_plan", telemetry.AttrStatus: "passed",
	}); !ok || v != 1 {
		t.Errorf("fixture task_stage(post_plan, passed) = (%v, %v), want (1, true)", v, ok)
	}
}

func TestFetchOnChangeImmediateMode(t *testing.T) {
	clk := fixture.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	_, store := newExtendedStore(t, clk.Now)
	srv := newMockPolicyServer()
	srv.policyChecks["pchk-imm"] = fixture.Resource{
		ID:   "pchk-imm",
		Type: "policy-checks",
		Attributes: map[string]any{
			"status": "passed",
			"result": map[string]any{"result": true, "passed": 1},
		},
	}
	ts := httptest.NewServer(srv)
	defer ts.Close()

	org := config.OrganizationConfig{
		Name:   "example-org",
		ID:     "org-ex-01",
		APIURL: ts.URL,
		Token:  config.NewSecret("synth-tok"),
	}
	client, err := transport.NewClient(transport.ClientConfig{Origin: ts.URL, Token: org.Token, Clock: clk})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	coll, err := policy.NewCollector(policy.Config{
		Writer:        store,
		FetchOnChange: true,
		Clock:         clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}
	coll.RegisterClient(org.EffectiveName(), client)

	coll.OnRunsChanged(context.Background(), org, []runs.ChangedRun{
		{
			Kind: runs.ChangeCompleted,
			Run: runs.RunRecord{
				ID:             "run-imm",
				OrganizationID: "org-ex-01",
				WorkspaceID:    "ws-1",
				Status:         "applied",
				Terminal:       true,
				PolicyCheckIDs: []string{"pchk-imm"},
			},
		},
	})

	view := store.ReadAt(clk.Now())
	if v, ok := findGaugeValue(t, view, telemetry.MetricPolicyCount, telemetry.ScopeOrganization, map[string]string{
		telemetry.AttrEnforcement: "unknown", telemetry.AttrResult: "passed",
	}); !ok || v != 1 {
		t.Errorf("FetchOnChange MetricPolicyCount = (%v, %v), want (1, true)", v, ok)
	}
	if !slices.Contains([]string{"sentinel", "opa", "unknown"}, policy.NormalizePolicyKind("opa")) {
		t.Fatal("unexpected policy kind normalization")
	}
}

func TestMultiCheckRunListInProgressStageAndDiscovery(t *testing.T) {
	clk := fixture.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	cat, store := newExtendedStore(t, clk.Now)
	srv := newMockPolicyServer()

	// Run with 2 legacy policy checks (exercises /api/v2/runs/{id}/policy-checks)
	// and an in-progress task-stage that omits rel:policy-evaluations (exercises
	// DiscoverStagePolicyEvaluations + non-terminal -> terminal stage transition).
	srv.policyChecks["pchk-a"] = fixture.Resource{
		ID:            "pchk-a",
		Type:          "policy-checks",
		Attributes:    map[string]any{"status": "passed", "result": map[string]any{"result": true, "passed": 1}},
		Relationships: map[string]any{"run": map[string]any{"data": map[string]any{"id": "run-multi", "type": "runs"}}},
	}
	srv.policyChecks["pchk-b"] = fixture.Resource{
		ID:            "pchk-b",
		Type:          "policy-checks",
		Attributes:    map[string]any{"status": "hard_failed", "result": map[string]any{"result": false, "hard-failed": 1}},
		Relationships: map[string]any{"run": map[string]any{"data": map[string]any{"id": "run-multi", "type": "runs"}}},
	}
	srv.taskStages["ts-disc"] = fixture.Resource{
		ID:         "ts-disc",
		Type:       "task-stages",
		Attributes: map[string]any{"stage": "post_plan", "status": "running"},
		Relationships: map[string]any{
			"run": map[string]any{"data": map[string]any{"id": "run-multi", "type": "runs"}},
		},
	}
	srv.policyEvaluations["pe-disc"] = fixture.Resource{
		ID:         "pe-disc",
		Type:       "policy-evaluations",
		Attributes: map[string]any{"policy-kind": "opa", "status": "overridden"},
	}

	ts := httptest.NewServer(srv)
	defer ts.Close()

	org := config.OrganizationConfig{
		Name:   "example-org",
		ID:     "org-ex-01",
		APIURL: ts.URL,
		Token:  config.NewSecret("synth-tok"),
	}
	client, err := transport.NewClient(transport.ClientConfig{Origin: ts.URL, Token: org.Token, Clock: clk})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	coll, err := policy.NewCollector(policy.Config{
		Writer:                         store,
		DiscoverStagePolicyEvaluations: true,
		Clock:                          clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	coll.OnRunsChanged(context.Background(), org, []runs.ChangedRun{
		{
			Kind: runs.ChangeTransition,
			Run: runs.RunRecord{
				ID:             "run-multi",
				OrganizationID: "org-ex-01",
				WorkspaceID:    "ws-1",
				Status:         "post_plan_running",
				Terminal:       false,
				PolicyCheckIDs: []string{"pchk-a", "pchk-b"},
				TaskStageIDs:   []string{"ts-disc"},
			},
		},
	})

	// Tick 1: ts-disc is running (non-terminal), pchk-a & pchk-b fetched in 1 list call.
	if _, err := coll.Collect(context.Background(), org, client); err != nil {
		t.Fatalf("Collect tick 1: %v", err)
	}
	if got := srv.count("/api/v2/runs/run-multi/policy-checks"); got != 1 {
		t.Errorf("expected 1 call to /runs/run-multi/policy-checks, got %d", got)
	}

	// Stage finishes and exposes pe-disc via /task-stages/ts-disc/policy-evaluations.
	srv.mu.Lock()
	stg := srv.taskStages["ts-disc"]
	stg.Attributes["status"] = "passed"
	stg.Relationships["policy-evaluations"] = map[string]any{
		"data": []any{map[string]any{"id": "pe-disc", "type": "policy-evaluations"}},
	}
	srv.taskStages["ts-disc"] = stg
	srv.mu.Unlock()

	clk.Advance(1 * time.Minute)
	if _, err := coll.Collect(context.Background(), org, client); err != nil {
		t.Fatalf("Collect tick 2: %v", err)
	}

	view := store.ReadAt(clk.Now())
	for _, g := range view.Gauges {
		if _, err := g.PrometheusLabels(); err != nil {
			t.Fatalf("gauge %s PrometheusLabels error: %v", g.Instrument, err)
		}
		if err := cat.ValidateObservation(g); err != nil {
			t.Fatalf("gauge %s ValidateObservation error: %v", g.Instrument, err)
		}
	}
	if v, ok := findCounterValue(t, view, policy.MetricTaskStageCount, telemetry.ScopeOrganization, map[string]string{
		policy.AttrStage: "post_plan", telemetry.AttrStatus: "passed",
	}); !ok || v != 1 {
		t.Errorf("task_stage(post_plan, passed) = (%v, %v), want (1, true)", v, ok)
	}
	if v, ok := findCounterValue(t, view, policy.MetricPolicyOverrideCount, telemetry.ScopeOrganization, map[string]string{
		policy.AttrPolicyKind: "opa",
	}); !ok || v != 1 {
		t.Errorf("opa override count = (%v, %v), want (1, true)", v, ok)
	}
}

func TestTerminalStageRemainsTraversableUntilChildrenCollected(t *testing.T) {
	clk := fixture.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	_, store := newExtendedStore(t, clk.Now)
	cp := openTestCheckpoints(t, clk.Now)

	srv := newMockPolicyServer()
	srv.policyChecks["pchk-cap"] = fixture.Resource{
		ID:         "pchk-cap",
		Type:       "policy-checks",
		Attributes: map[string]any{"status": "passed", "result": map[string]any{"result": true, "passed": 1}},
	}
	srv.taskStages["ts-cap"] = fixture.Resource{
		ID:         "ts-cap",
		Type:       "task-stages",
		Attributes: map[string]any{"stage": "post_plan", "status": "passed"},
		Relationships: map[string]any{
			"run":                map[string]any{"data": map[string]any{"id": "run-cap", "type": "runs"}},
			"task-results":       map[string]any{"data": []any{map[string]any{"id": "tr-cap", "type": "task-results"}}},
			"policy-evaluations": map[string]any{"data": []any{map[string]any{"id": "pe-cap", "type": "policy-evaluations"}}},
		},
	}
	srv.taskResults["tr-cap"] = fixture.Resource{
		ID:   "tr-cap",
		Type: "task-results",
		Attributes: map[string]any{
			"stage":                            "post_plan",
			"status":                           "passed",
			"workspace-task-enforcement-level": "mandatory",
		},
	}
	srv.policyEvaluations["pe-cap"] = fixture.Resource{
		ID:         "pe-cap",
		Type:       "policy-evaluations",
		Attributes: map[string]any{"policy-kind": "opa", "status": "passed"},
	}

	ts := httptest.NewServer(srv)
	defer ts.Close()

	org := config.OrganizationConfig{
		Name:   "example-org",
		ID:     "org-ex-01",
		APIURL: ts.URL,
		Token:  config.NewSecret("synth-tok"),
	}
	client, err := transport.NewClient(transport.ClientConfig{Origin: ts.URL, Token: org.Token, Clock: clk})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	// Cap at 2 fetches on tick 1: pchk-cap (1) + ts-cap (2), hitting cap right
	// before fetching ts-cap's children (tr-cap and pe-cap).
	coll1, err := policy.NewCollector(policy.Config{
		Writer:            store,
		Checkpoints:       cp,
		MaxFetchesPerTick: 2,
		Clock:             clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector 1: %v", err)
	}

	coll1.OnRunsChanged(context.Background(), org, []runs.ChangedRun{
		{
			Kind: runs.ChangeCompleted,
			Run: runs.RunRecord{
				ID:             "run-cap",
				OrganizationID: "org-ex-01",
				WorkspaceID:    "ws-1",
				Status:         "applied",
				Terminal:       true,
				PolicyCheckIDs: []string{"pchk-cap"},
				TaskStageIDs:   []string{"ts-cap"},
			},
		},
	})

	res1, err := coll1.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect tick 1: %v", err)
	}
	if !res1.Capped || res1.PendingRunsRemaining != 1 {
		t.Fatalf("expected tick 1 to cap before stage children, got capped=%v pending=%d", res1.Capped, res1.PendingRunsRemaining)
	}

	// Tick 2 with headroom: ts-cap must be traversed again to collect tr-cap
	// and pe-cap, without double-counting ts-cap itself.
	coll2, err := policy.NewCollector(policy.Config{
		Writer:            store,
		Checkpoints:       cp,
		MaxFetchesPerTick: 10,
		Clock:             clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector 2: %v", err)
	}
	clk.Advance(1 * time.Minute)
	res2, err := coll2.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect tick 2: %v", err)
	}
	if res2.Capped || res2.PendingRunsRemaining != 0 {
		t.Fatalf("expected tick 2 to complete cleanly, got capped=%v pending=%d", res2.Capped, res2.PendingRunsRemaining)
	}

	view := store.ReadAt(clk.Now())
	if v, ok := findCounterValue(t, view, policy.MetricTaskStageCount, telemetry.ScopeOrganization, map[string]string{
		policy.AttrStage: "post_plan", telemetry.AttrStatus: "passed",
	}); !ok || v != 1 {
		t.Errorf("task_stage(post_plan, passed) = (%v, %v), want (1, true)", v, ok)
	}
	if v, ok := findCounterValue(t, view, policy.MetricTaskResultCount, telemetry.ScopeOrganization, map[string]string{
		policy.AttrStage: "post_plan", telemetry.AttrEnforcement: "mandatory", telemetry.AttrStatus: "passed",
	}); !ok || v != 1 {
		t.Errorf("task_result(post_plan, mandatory, passed) = (%v, %v), want (1, true)", v, ok)
	}
	if v, ok := findCounterValue(t, view, policy.MetricPolicyEvaluationCount, telemetry.ScopeOrganization, map[string]string{
		policy.AttrPolicyKind: "opa", policy.AttrStage: "post_plan", telemetry.AttrResult: "passed",
	}); !ok || v != 1 {
		t.Errorf("policy_evaluation(opa, post_plan, passed) = (%v, %v), want (1, true)", v, ok)
	}
}

func TestAllSurfacesTransientFailureRequeuesDrainedRuns(t *testing.T) {
	clk := fixture.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	_, store := newExtendedStore(t, clk.Now)

	srv := newMockPolicyServer()
	srv.policySetsStatus = http.StatusServiceUnavailable
	srv.policyCheckStatusCode["pchk-503"] = http.StatusServiceUnavailable
	srv.policyChecks["pchk-503"] = fixture.Resource{
		ID:         "pchk-503",
		Type:       "policy-checks",
		Attributes: map[string]any{"status": "passed", "result": map[string]any{"result": true, "passed": 1}},
	}

	ts := httptest.NewServer(srv)
	defer ts.Close()

	org := config.OrganizationConfig{
		Name:   "example-org",
		ID:     "org-ex-01",
		APIURL: ts.URL,
		Token:  config.NewSecret("synth-tok"),
	}
	client, err := transport.NewClient(transport.ClientConfig{
		Origin: ts.URL,
		Token:  org.Token,
		Clock:  clk,
		Retry:  transport.RetryPolicy{MaxAttempts: 1},
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	coll, err := policy.NewCollector(policy.Config{
		Writer: store,
		Clock:  clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	coll.OnRunsChanged(context.Background(), org, []runs.ChangedRun{
		{
			Kind: runs.ChangeCompleted,
			Run: runs.RunRecord{
				ID:             "run-503",
				OrganizationID: "org-ex-01",
				WorkspaceID:    "ws-1",
				Status:         "applied",
				Terminal:       true,
				PolicyCheckIDs: []string{"pchk-503"},
			},
		},
	})

	if _, err := coll.Collect(context.Background(), org, client); err == nil {
		t.Fatal("expected Collect tick 1 to fail when all surfaces return 503")
	}
	if got := coll.PendingRunCount(org.EffectiveName()); got != 1 {
		t.Fatalf("expected drained run to be requeued after all-surfaces failure, pending=%d", got)
	}

	// Recover both upstream surfaces without re-sending OnRunsChanged.
	srv.mu.Lock()
	srv.policySetsStatus = http.StatusOK
	srv.policyCheckStatusCode["pchk-503"] = http.StatusOK
	srv.mu.Unlock()

	clk.Advance(1 * time.Minute)
	res, err := coll.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect tick 2 after recovery: %v", err)
	}
	if res.Coverage != snapshot.CoverageHealthy || len(res.PolicyChecks) != 1 {
		t.Fatalf("expected recovered healthy collection with 1 check, got cov=%q checks=%d", res.Coverage, len(res.PolicyChecks))
	}
}

func TestDeferredRunsSurviveCheckpointRestartAfterCappedTick(t *testing.T) {
	clk := fixture.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	cpDir := filepath.Join(t.TempDir(), "cp")
	cp1, err := checkpoint.Open(cpDir, &checkpoint.Options{Clock: clk.Now})
	if err != nil {
		t.Fatalf("checkpoint.Open 1: %v", err)
	}
	_, store1 := newExtendedStore(t, clk.Now)

	srv := newMockPolicyServer()
	for i := 1; i <= 3; i++ {
		id := fmt.Sprintf("pchk-def-%d", i)
		srv.policyChecks[id] = fixture.Resource{
			ID:         id,
			Type:       "policy-checks",
			Attributes: map[string]any{"status": "passed", "result": map[string]any{"result": true, "passed": 1}},
		}
	}
	ts := httptest.NewServer(srv)
	defer ts.Close()

	org := config.OrganizationConfig{
		Name:   "example-org",
		ID:     "org-ex-01",
		APIURL: ts.URL,
		Token:  config.NewSecret("synth-tok"),
	}
	client, err := transport.NewClient(transport.ClientConfig{Origin: ts.URL, Token: org.Token, Clock: clk})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	coll1, err := policy.NewCollector(policy.Config{
		Writer:            store1,
		Checkpoints:       cp1,
		MaxFetchesPerTick: 1,
		Clock:             clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector 1: %v", err)
	}

	var changes []runs.ChangedRun
	for i := 1; i <= 3; i++ {
		changes = append(changes, runs.ChangedRun{
			Kind: runs.ChangeCompleted,
			Run: runs.RunRecord{
				ID:             fmt.Sprintf("run-def-%d", i),
				OrganizationID: "org-ex-01",
				WorkspaceID:    "ws-1",
				Status:         "applied",
				Terminal:       true,
				PolicyCheckIDs: []string{fmt.Sprintf("pchk-def-%d", i)},
			},
		})
	}
	coll1.OnRunsChanged(context.Background(), org, changes)

	res1, err := coll1.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect tick 1: %v", err)
	}
	if !res1.Capped || res1.PendingRunsRemaining != 2 {
		t.Fatalf("expected tick 1 capped with 2 deferred runs, got capped=%v pending=%d", res1.Capped, res1.PendingRunsRemaining)
	}
	if err := cp1.Close(); err != nil {
		t.Fatalf("cp1.Close: %v", err)
	}

	// Reopen checkpoint store in a fresh collector (empty in-memory queue).
	cp2, err := checkpoint.Open(cpDir, &checkpoint.Options{Clock: clk.Now})
	if err != nil {
		t.Fatalf("checkpoint.Open 2: %v", err)
	}
	defer func() { _ = cp2.Close() }()

	_, store2 := newExtendedStore(t, clk.Now)
	coll2, err := policy.NewCollector(policy.Config{
		Writer:            store2,
		Checkpoints:       cp2,
		MaxFetchesPerTick: 10,
		Clock:             clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector 2: %v", err)
	}

	clk.Advance(1 * time.Minute)
	res2, err := coll2.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect after restart: %v", err)
	}
	if res2.Capped || len(res2.PolicyChecks) != 2 {
		t.Fatalf("expected 2 deferred checks collected after restart, got capped=%v checks=%d", res2.Capped, len(res2.PolicyChecks))
	}
	view2 := store2.ReadAt(clk.Now())
	if v, ok := findGaugeValue(t, view2, telemetry.MetricPolicyCount, telemetry.ScopeOrganization, map[string]string{
		telemetry.AttrEnforcement: "unknown", telemetry.AttrResult: "passed",
	}); !ok || v != 3 {
		t.Errorf("MetricPolicyCount after restart = (%v, %v), want (3, true)", v, ok)
	}
}

func TestFallbackProbeRetainsDiscoveredCheckIDsAcrossOverride(t *testing.T) {
	clk := fixture.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	_, store := newExtendedStore(t, clk.Now)
	cp := openTestCheckpoints(t, clk.Now)

	srv := newMockPolicyServer()
	srv.policyChecks["pchk-probe"] = fixture.Resource{
		ID:         "pchk-probe",
		Type:       "policy-checks",
		Attributes: map[string]any{"status": "soft_failed", "result": map[string]any{"result": false, "soft-failed": 1}},
		Relationships: map[string]any{
			"run": map[string]any{"data": map[string]any{"id": "run-probe", "type": "runs"}},
		},
	}

	ts := httptest.NewServer(srv)
	defer ts.Close()

	org := config.OrganizationConfig{
		Name:   "example-org",
		ID:     "org-ex-01",
		APIURL: ts.URL,
		Token:  config.NewSecret("synth-tok"),
	}
	client, err := transport.NewClient(transport.ClientConfig{Origin: ts.URL, Token: org.Token, Clock: clk})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	coll, err := policy.NewCollector(policy.Config{
		Writer:      store,
		Checkpoints: cp,
		Clock:       clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	// Queue run with NO PolicyCheckIDs, triggering the fallback probe.
	coll.OnRunsChanged(context.Background(), org, []runs.ChangedRun{
		{
			Kind: runs.ChangeTransition,
			Run: runs.RunRecord{
				ID:             "run-probe",
				OrganizationID: "org-ex-01",
				WorkspaceID:    "ws-1",
				Status:         "policy_override",
				Terminal:       false,
			},
		},
	})

	if _, err := coll.Collect(context.Background(), org, client); err != nil {
		t.Fatalf("Collect tick 1: %v", err)
	}
	view1 := store.ReadAt(clk.Now())
	if v, ok := findGaugeValue(t, view1, telemetry.MetricPolicyCount, telemetry.ScopeOrganization, map[string]string{
		telemetry.AttrEnforcement: "soft_mandatory", telemetry.AttrResult: "soft_failed",
	}); !ok || v != 1 {
		t.Fatalf("tick 1 soft_failed = (%v, %v), want (1, true)", v, ok)
	}

	// Operator overrides the check; tick 2 polls using retained PolicyCheckIDs.
	srv.mu.Lock()
	chk := srv.policyChecks["pchk-probe"]
	chk.Attributes["status"] = "overridden"
	srv.policyChecks["pchk-probe"] = chk
	srv.mu.Unlock()

	clk.Advance(1 * time.Minute)
	if _, err := coll.Collect(context.Background(), org, client); err != nil {
		t.Fatalf("Collect tick 2: %v", err)
	}
	if got := srv.count("/api/v2/policy-checks/pchk-probe"); got != 1 {
		t.Errorf("expected direct fetch to /policy-checks/pchk-probe on tick 2, got %d", got)
	}

	view2 := store.ReadAt(clk.Now())
	if v, ok := findGaugeValue(t, view2, telemetry.MetricPolicyCount, telemetry.ScopeOrganization, map[string]string{
		telemetry.AttrEnforcement: "soft_mandatory", telemetry.AttrResult: "overridden",
	}); !ok || v != 1 {
		t.Errorf("tick 2 overridden = (%v, %v), want (1, true)", v, ok)
	}
	if v, ok := findCounterValue(t, view2, policy.MetricPolicyOverrideCount, telemetry.ScopeOrganization, map[string]string{
		policy.AttrPolicyKind: "sentinel",
	}); !ok || v != 1 {
		t.Errorf("sentinel override counter = (%v, %v), want (1, true)", v, ok)
	}
}

func TestStageProgressPreservedWithFetchCapOne(t *testing.T) {
	clk := fixture.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	_, store := newExtendedStore(t, clk.Now)
	cp := openTestCheckpoints(t, clk.Now)

	srv := newMockPolicyServer()
	srv.taskStages["ts-one"] = fixture.Resource{
		ID:         "ts-one",
		Type:       "task-stages",
		Attributes: map[string]any{"stage": "post_plan", "status": "passed"},
		Relationships: map[string]any{
			"run":                map[string]any{"data": map[string]any{"id": "run-one", "type": "runs"}},
			"task-results":       map[string]any{"data": []any{map[string]any{"id": "tr-one", "type": "task-results"}}},
			"policy-evaluations": map[string]any{"data": []any{map[string]any{"id": "pe-one", "type": "policy-evaluations"}}},
		},
	}
	srv.taskResults["tr-one"] = fixture.Resource{
		ID:   "tr-one",
		Type: "task-results",
		Attributes: map[string]any{
			"stage":                            "post_plan",
			"status":                           "passed",
			"workspace-task-enforcement-level": "mandatory",
		},
	}
	srv.policyEvaluations["pe-one"] = fixture.Resource{
		ID:         "pe-one",
		Type:       "policy-evaluations",
		Attributes: map[string]any{"policy-kind": "opa", "status": "passed"},
	}

	ts := httptest.NewServer(srv)
	defer ts.Close()

	org := config.OrganizationConfig{
		Name:   "example-org",
		ID:     "org-ex-01",
		APIURL: ts.URL,
		Token:  config.NewSecret("synth-tok"),
	}
	client, err := transport.NewClient(transport.ClientConfig{Origin: ts.URL, Token: org.Token, Clock: clk})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	coll, err := policy.NewCollector(policy.Config{
		Writer:            store,
		Checkpoints:       cp,
		MaxFetchesPerTick: 1,
		Clock:             clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	coll.OnRunsChanged(context.Background(), org, []runs.ChangedRun{
		{
			Kind: runs.ChangeCompleted,
			Run: runs.RunRecord{
				ID:             "run-one",
				OrganizationID: "org-ex-01",
				WorkspaceID:    "ws-1",
				Status:         "applied",
				Terminal:       true,
				TaskStageIDs:   []string{"ts-one"},
			},
		},
	})

	// Tick 1 (budget=1): fetches ts-one, caches it, caps before tr-one.
	res1, err := coll.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect tick 1: %v", err)
	}
	if !res1.Capped || res1.FetchesUsed != 1 || res1.PendingRunsRemaining != 1 {
		t.Fatalf("tick 1: capped=%v fetches=%d pending=%d, want true/1/1", res1.Capped, res1.FetchesUsed, res1.PendingRunsRemaining)
	}

	// Tick 2 (budget=1): skips ts-one (cached!), fetches tr-one, caps before pe-one.
	clk.Advance(1 * time.Minute)
	res2, err := coll.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect tick 2: %v", err)
	}
	if !res2.Capped || res2.FetchesUsed != 1 || res2.PendingRunsRemaining != 1 {
		t.Fatalf("tick 2: capped=%v fetches=%d pending=%d, want true/1/1", res2.Capped, res2.FetchesUsed, res2.PendingRunsRemaining)
	}

	// Tick 3 (budget=1): skips ts-one & tr-one, fetches pe-one, finishes!
	clk.Advance(1 * time.Minute)
	res3, err := coll.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect tick 3: %v", err)
	}
	if res3.Capped || res3.FetchesUsed != 1 || res3.PendingRunsRemaining != 0 {
		t.Fatalf("tick 3: capped=%v fetches=%d pending=%d, want false/1/0", res3.Capped, res3.FetchesUsed, res3.PendingRunsRemaining)
	}

	if got := srv.count("/api/v2/task-stages/ts-one"); got != 1 {
		t.Errorf("expected /task-stages/ts-one to be fetched exactly once across 3 ticks, got %d", got)
	}
	view := store.ReadAt(clk.Now())
	if v, ok := findCounterValue(t, view, policy.MetricTaskStageCount, telemetry.ScopeOrganization, map[string]string{
		policy.AttrStage: "post_plan", telemetry.AttrStatus: "passed",
	}); !ok || v != 1 {
		t.Errorf("task_stage count = (%v, %v), want (1, true)", v, ok)
	}
	if v, ok := findCounterValue(t, view, policy.MetricTaskResultCount, telemetry.ScopeOrganization, map[string]string{
		policy.AttrStage: "post_plan", telemetry.AttrEnforcement: "mandatory", telemetry.AttrStatus: "passed",
	}); !ok || v != 1 {
		t.Errorf("task_result count = (%v, %v), want (1, true)", v, ok)
	}
	if v, ok := findCounterValue(t, view, policy.MetricPolicyEvaluationCount, telemetry.ScopeOrganization, map[string]string{
		policy.AttrPolicyKind: "opa", policy.AttrStage: "post_plan", telemetry.AttrResult: "passed",
	}); !ok || v != 1 {
		t.Errorf("policy_evaluation count = (%v, %v), want (1, true)", v, ok)
	}
}

func TestMultiPageDetailListChargedAgainstFetchCap(t *testing.T) {
	clk := fixture.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	_, store := newExtendedStore(t, clk.Now)
	cp := openTestCheckpoints(t, clk.Now)

	srv := newMockPolicyServer()
	srv.taskStages["ts-3page"] = fixture.Resource{
		ID:         "ts-3page",
		Type:       "task-stages",
		Attributes: map[string]any{"stage": "post_plan", "status": "passed"},
		Relationships: map[string]any{
			"run": map[string]any{"data": map[string]any{"id": "run-3page", "type": "runs"}},
			"policy-evaluations": map[string]any{"data": []any{
				map[string]any{"id": "pe-p1", "type": "policy-evaluations"},
				map[string]any{"id": "pe-p2", "type": "policy-evaluations"},
				map[string]any{"id": "pe-p3", "type": "policy-evaluations"},
			}},
		},
	}
	for i := 1; i <= 3; i++ {
		id := fmt.Sprintf("pe-p%d", i)
		srv.policyEvaluations[id] = fixture.Resource{
			ID:         id,
			Type:       "policy-evaluations",
			Attributes: map[string]any{"policy-kind": "opa", "status": "passed"},
		}
	}

	ts := httptest.NewServer(srv)
	defer ts.Close()

	org := config.OrganizationConfig{
		Name:   "example-org",
		ID:     "org-ex-01",
		APIURL: ts.URL,
		Token:  config.NewSecret("synth-tok"),
	}
	client, err := transport.NewClient(transport.ClientConfig{Origin: ts.URL, Token: org.Token, Clock: clk})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	// PageSize=1 forces 3 pages on /task-stages/ts-3page/policy-evaluations.
	// MaxFetchesPerTick=2 allows: fetch 1 = ts-3page, fetch 2 = page 1 of evals -> stops before page 2!
	coll, err := policy.NewCollector(policy.Config{
		Writer:            store,
		Checkpoints:       cp,
		PageSize:          1,
		MaxFetchesPerTick: 2,
		Clock:             clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	coll.OnRunsChanged(context.Background(), org, []runs.ChangedRun{
		{
			Kind: runs.ChangeCompleted,
			Run: runs.RunRecord{
				ID:             "run-3page",
				OrganizationID: "org-ex-01",
				WorkspaceID:    "ws-1",
				Status:         "applied",
				Terminal:       true,
				TaskStageIDs:   []string{"ts-3page"},
			},
		},
	})

	res1, err := coll.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect tick 1: %v", err)
	}
	if !res1.Capped || res1.FetchesUsed != 2 || res1.PendingRunsRemaining != 1 {
		t.Fatalf("tick 1: capped=%v fetches=%d pending=%d, want true/2/1", res1.Capped, res1.FetchesUsed, res1.PendingRunsRemaining)
	}
	if got := srv.count("/api/v2/task-stages/ts-3page/policy-evaluations"); got != 1 {
		t.Fatalf("tick 1 expected exactly 1 page request to policy-evaluations list, got %d", got)
	}

	// Tick 2 (budget=2): skips cached ts-3page, resumes at page 2 (fetch 1) + page 3 (fetch 2) and completes!
	clk.Advance(1 * time.Minute)
	res2, err := coll.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect tick 2: %v", err)
	}
	if res2.Capped || res2.FetchesUsed != 2 || res2.PendingRunsRemaining != 0 {
		t.Fatalf("tick 2: capped=%v fetches=%d pending=%d, want false/2/0", res2.Capped, res2.FetchesUsed, res2.PendingRunsRemaining)
	}
	if got := srv.count("/api/v2/task-stages/ts-3page/policy-evaluations"); got != 3 {
		t.Fatalf("total page requests to policy-evaluations list = %d, want 3", got)
	}

	view := store.ReadAt(clk.Now())
	if v, ok := findCounterValue(t, view, policy.MetricPolicyEvaluationCount, telemetry.ScopeOrganization, map[string]string{
		policy.AttrPolicyKind: "opa", policy.AttrStage: "post_plan", telemetry.AttrResult: "passed",
	}); !ok || v != 3 {
		t.Errorf("policy_evaluation count across 3 pages = (%v, %v), want (3, true)", v, ok)
	}
	if v, ok := findCounterValue(t, view, policy.MetricTaskStageCount, telemetry.ScopeOrganization, map[string]string{
		policy.AttrStage: "post_plan", telemetry.AttrStatus: "passed",
	}); !ok || v != 1 {
		t.Errorf("task_stage count = (%v, %v), want (1, true)", v, ok)
	}
}

func extractTestHost(rawURL string) string {
	idx := strings.Index(rawURL, "://")
	if idx < 0 {
		return rawURL
	}
	return rawURL[idx+3:]
}

func TestPolicySetsJobAndPostureMetrics(t *testing.T) {
	clk := fixture.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	_, store := newExtendedStore(t, clk.Now)

	srv := newMockPolicyServer()
	srv.policySets = []fixture.Resource{
		{
			ID:   "ps-sentinel-global-ovr",
			Type: "policy-sets",
			Attributes: map[string]any{
				"kind":          "sentinel",
				"global":        true,
				"overridable":   true,
				"name":          "CANARY_PS_NAME_01",
				"policies-path": "CANARY_POLICIES_PATH_01",
				"description":   "CANARY_PS_DESC_01",
			},
		},
		{
			ID:   "ps-opa-scoped-nonovr",
			Type: "policy-sets",
			Attributes: map[string]any{
				"kind":            "opa",
				"global":          false,
				"overridable":     false,
				"scoping-type":    "workspace",
				"workspace-count": 2,
			},
		},
		{
			ID:   "ps-custom-unknown",
			Type: "policy-sets",
			Attributes: map[string]any{
				"kind": "rego-v2",
			},
		},
	}

	ts := httptest.NewServer(srv)
	defer ts.Close()

	org := config.OrganizationConfig{
		Name:   "example-org",
		ID:     "org-ex-01",
		APIURL: ts.URL,
		Token:  config.NewSecret("synth-tok"),
	}
	client, err := transport.NewClient(transport.ClientConfig{Origin: ts.URL, Token: org.Token, Clock: clk})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	coll, err := policy.NewCollector(policy.Config{Writer: store, Clock: clk.Now})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	job := coll.PolicySetsJob(org, client, policy.WithJobInterval(10*time.Minute))
	if job.Class != scheduler.ClassStandard || job.Interval != 10*time.Minute {
		t.Fatalf("unexpected PolicySetsJob config: class=%q interval=%v", job.Class, job.Interval)
	}
	if err := job.Run(context.Background(), scheduler.RunContext{}); err != nil {
		t.Fatalf("PolicySetsJob.Run: %v", err)
	}

	view := store.ReadAt(clk.Now())
	if v, ok := findGaugeValue(t, view, policy.MetricPolicySetPostureCount, telemetry.ScopeOrganization, map[string]string{
		policy.AttrKind:        "sentinel",
		policy.AttrOverridable: "true",
		policy.AttrGlobal:      "true",
	}); !ok || v != 1 {
		t.Errorf("sentinel/true/true posture count = (%v, %v), want (1, true)", v, ok)
	}
	if v, ok := findGaugeValue(t, view, policy.MetricPolicySetPostureCount, telemetry.ScopeOrganization, map[string]string{
		policy.AttrKind:        "opa",
		policy.AttrOverridable: "false",
		policy.AttrGlobal:      "false",
	}); !ok || v != 1 {
		t.Errorf("opa/false/false posture count = (%v, %v), want (1, true)", v, ok)
	}
	if v, ok := findGaugeValue(t, view, policy.MetricPolicySetPostureCount, telemetry.ScopeOrganization, map[string]string{
		policy.AttrKind:        telemetry.ValueUnknown,
		policy.AttrOverridable: telemetry.ValueUnknown,
		policy.AttrGlobal:      telemetry.ValueUnknown,
	}); !ok || v != 1 {
		t.Errorf("unknown/unknown/unknown posture count = (%v, %v), want (1, true)", v, ok)
	}

	// Ensure forbidden policy-set fields never leaked.
	blob := fmt.Sprintf("%#v", view)
	for _, canary := range []string{"CANARY_PS_NAME_01", "CANARY_POLICIES_PATH_01", "CANARY_PS_DESC_01"} {
		if strings.Contains(blob, canary) {
			t.Fatalf("canary %q leaked into policy-sets snapshot: %s", canary, blob)
		}
	}

	// Denied (403) /policy-sets via PolicySetsJob fails with ClassDenied and does NOT fabricate zeros.
	_, deniedStore := newExtendedStore(t, clk.Now)
	srvDenied := newMockPolicyServer()
	srvDenied.policySetsStatus = http.StatusForbidden
	tsDenied := httptest.NewServer(srvDenied)
	defer tsDenied.Close()
	deniedClient, _ := transport.NewClient(transport.ClientConfig{Origin: tsDenied.URL, Token: org.Token, Clock: clk})
	deniedOrg := org
	deniedOrg.APIURL = tsDenied.URL
	deniedColl, _ := policy.NewCollector(policy.Config{Writer: deniedStore, Clock: clk.Now})
	if err := deniedColl.PolicySetsJob(deniedOrg, deniedClient).Run(context.Background(), scheduler.RunContext{}); !transport.IsDenied(err) {
		t.Fatalf("expected ClassDenied from PolicySetsJob on 403, got %v", err)
	}
	for _, g := range deniedStore.ReadAt(clk.Now()).Gauges {
		if g.Instrument == policy.MetricPolicySetPostureCount || g.Instrument == policy.MetricPolicySetCount {
			t.Fatalf("fabricated policy_set gauge on 403: %+v", g)
		}
	}
}

func TestPolicySetOutcomesAndTaskResultOutcomes(t *testing.T) {
	clk := fixture.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	cat, store := newExtendedStore(t, clk.Now)
	cp := openTestCheckpoints(t, clk.Now)

	srv := newMockPolicyServer()
	srv.taskStages["ts-out"] = fixture.Resource{
		ID:         "ts-out",
		Type:       "task-stages",
		Attributes: map[string]any{"stage": "post_plan", "status": "passed"},
		Relationships: map[string]any{
			"run":          map[string]any{"data": map[string]any{"id": "run-out-1", "type": "runs"}},
			"task-results": map[string]any{"data": []any{map[string]any{"id": "tr-out-1", "type": "task-results"}}},
			"policy-evaluations": map[string]any{"data": []any{
				map[string]any{"id": "pe-out-1", "type": "policy-evaluations"},
			}},
		},
	}
	srv.taskResults["tr-out-1"] = fixture.Resource{
		ID:   "tr-out-1",
		Type: "task-results",
		Attributes: map[string]any{
			"stage":                            "post_plan",
			"status":                           "passed",
			"workspace-task-enforcement-level": "mandatory",
			"task-result-outcomes-count":       3,
			"task-name":                        "CANARY_TASK_NAME_01",
			"message":                          "CANARY_TR_MESSAGE_01",
			"url":                              "https://canary.example.invalid/tr",
		},
		Relationships: map[string]any{
			"task-result-outcomes": map[string]any{"data": []any{
				map[string]any{"id": "tro-1", "type": "task-result-outcomes"},
				map[string]any{"id": "tro-2", "type": "task-result-outcomes"},
				map[string]any{"id": "tro-3", "type": "task-result-outcomes"},
			}},
		},
	}
	srv.taskResultOutcomes["tr-out-1"] = []fixture.Resource{
		{ID: "tro-1", Type: "task-result-outcomes", Attributes: map[string]any{"outcome-id": "CANARY_OUTCOME_ID_1", "description": "CANARY_TRO_DESC_1", "tags": map[string]any{"sev": []string{"high"}}, "url": "https://canary.example.invalid/tro1", "created-at": "2026-12-12T11:55:00Z"}},
		{ID: "tro-2", Type: "task-result-outcomes", Attributes: map[string]any{"outcome-id": "CANARY_OUTCOME_ID_2", "created-at": "2026-12-12T11:55:01Z"}},
		{ID: "tro-3", Type: "task-result-outcomes", Attributes: map[string]any{"outcome-id": "CANARY_OUTCOME_ID_3", "created-at": "2026-12-12T11:55:02Z"}},
	}

	// Unified OPA policy-evaluation with policy-set-outcomes relation (passed, soft_failed, hard_failed).
	srv.policyEvaluations["pe-out-1"] = fixture.Resource{
		ID:   "pe-out-1",
		Type: "policy-evaluations",
		Attributes: map[string]any{
			"policy-kind": "opa",
			"status":      "failed",
			"overridable": true,
			"result-count": map[string]any{
				"passed":      1,
				"soft-failed": 1,
				"hard-failed": 1,
			},
			"updated-at": "2026-12-12T11:56:00Z",
		},
		Relationships: map[string]any{
			"policy-set-outcomes": map[string]any{
				"data": []any{
					map[string]any{"id": "pso-pass", "type": "policy-set-outcomes"},
					map[string]any{"id": "pso-soft", "type": "policy-set-outcomes"},
					map[string]any{"id": "pso-hard", "type": "policy-set-outcomes"},
				},
			},
		},
	}
	srv.policySetOutcomes["pe-out-1"] = []fixture.Resource{
		{
			ID:   "pso-pass",
			Type: "policy-set-outcomes",
			Attributes: map[string]any{
				"overridable":     false,
				"policy-set-name": "CANARY_POLICY_SET_NAME_PASS",
				"result-count":    map[string]any{"passed": 2},
			},
		},
		{
			ID:   "pso-soft",
			Type: "policy-set-outcomes",
			Attributes: map[string]any{
				"overridable":     true,
				"policy-set-name": "CANARY_POLICY_SET_NAME_SOFT",
				"result-count":    map[string]any{"soft-failed": 1},
			},
		},
		{
			ID:   "pso-hard",
			Type: "policy-set-outcomes",
			Attributes: map[string]any{
				"overridable":     false,
				"policy-set-name": "CANARY_POLICY_SET_NAME_HARD",
				"result-count":    map[string]any{"mandatory-failed": 1},
			},
		},
	}

	// Run-level tf-policy-evaluation transitioning soft_failed -> overridden.
	srv.tfEvaluations["tpe-out-1"] = fixture.Resource{
		ID:   "tpe-out-1",
		Type: "tf-policy-evaluations",
		Attributes: map[string]any{
			"status":       "failed",
			"stage-type":   "post_plan",
			"overridable":  true,
			"result-count": map[string]any{"mandatory-failed": 1},
			"updated-at":   "2026-12-12T11:56:10Z",
		},
		Relationships: map[string]any{
			"run":                    map[string]any{"data": map[string]any{"id": "run-out-1", "type": "runs"}},
			"tf-policy-set-outcomes": map[string]any{"data": []any{map[string]any{"id": "tfpso-soft", "type": "tf-policy-set-outcomes"}}},
		},
	}
	srv.tfPolicySetOutcomes["tpe-out-1"] = []fixture.Resource{
		{
			ID:   "tfpso-soft",
			Type: "tf-policy-set-outcomes",
			Attributes: map[string]any{
				"overridable":            true,
				"policy-set-name":        "CANARY_TF_POLICY_SET_NAME",
				"policy-set-description": "CANARY_TF_POLICY_SET_DESC",
				"policy-set-result-url":  "https://canary.example.invalid/tfpso",
				"result-count":           map[string]any{"mandatory-failed": 1},
			},
		},
	}

	ts := httptest.NewServer(srv)
	defer ts.Close()

	org := config.OrganizationConfig{
		Name:   "example-org",
		ID:     "org-ex-01",
		APIURL: ts.URL,
		Token:  config.NewSecret("synth-tok"),
	}
	client, err := transport.NewClient(transport.ClientConfig{Origin: ts.URL, Token: org.Token, Clock: clk})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	// Use PageSize=2 and MaxFetchesPerTick=3 to test multi-page outcome cursor persistence + checkpoint dedup!
	coll, err := policy.NewCollector(policy.Config{
		Writer:            store,
		Checkpoints:       cp,
		PageSize:          2,
		MaxFetchesPerTick: 3,
		Clock:             clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	coll.OnRunsChanged(context.Background(), org, []runs.ChangedRun{
		{
			Kind: runs.ChangeTransition,
			Run: runs.RunRecord{
				ID:                    "run-out-1",
				OrganizationID:        "org-ex-01",
				WorkspaceID:           "ws-1",
				ProjectID:             "prj-1",
				Status:                "policy_override",
				Terminal:              false,
				TFPolicyEvaluationIDs: []string{"tpe-out-1"},
				TaskStageIDs:          []string{"ts-out"},
			},
		},
	})

	// Drain across capped ticks until queue empties.
	for step := range 8 {
		res, collectErr := coll.Collect(context.Background(), org, client)
		if collectErr != nil {
			t.Fatalf("Collect step %d: %v", step, collectErr)
		}
		if !res.Capped {
			break
		}
		clk.Advance(10 * time.Second)
	}

	view1 := store.ReadAt(clk.Now())
	if v, ok := findCounterValue(t, view1, policy.MetricTaskResultOutcomeCount, telemetry.ScopeWorkspace, map[string]string{
		telemetry.AttrWorkspaceID: "ws-1",
		policy.AttrStage:          "post_plan",
		telemetry.AttrEnforcement: "mandatory",
		telemetry.AttrStatus:      "passed",
	}); !ok || v != 3 {
		t.Errorf("task_result.outcome count(ws-1) = (%v, %v), want (3, true)", v, ok)
	}
	if v, ok := findCounterValue(t, view1, policy.MetricPolicySetOutcomeCount, telemetry.ScopeOrganization, map[string]string{
		telemetry.AttrEnforcement: "unknown",
		telemetry.AttrResult:      "passed",
		policy.AttrOverridable:    "false",
	}); !ok || v != 1 {
		t.Errorf("policy_set_outcome(unknown, passed, false) = (%v, %v), want (1, true)", v, ok)
	}
	if v, ok := findCounterValue(t, view1, policy.MetricPolicySetOutcomeCount, telemetry.ScopeOrganization, map[string]string{
		telemetry.AttrEnforcement: "hard_mandatory",
		telemetry.AttrResult:      "hard_failed",
		policy.AttrOverridable:    "false",
	}); !ok || v != 1 {
		t.Errorf("policy_set_outcome(hard_mandatory, hard_failed, false) = (%v, %v), want (1, true)", v, ok)
	}
	// soft_failed from both pe-out-1 (pso-soft) and tpe-out-1 (tfpso-soft) = 2!
	if v, ok := findCounterValue(t, view1, policy.MetricPolicySetOutcomeCount, telemetry.ScopeOrganization, map[string]string{
		telemetry.AttrEnforcement: "soft_mandatory",
		telemetry.AttrResult:      "soft_failed",
		policy.AttrOverridable:    "true",
	}); !ok || v != 2 {
		t.Errorf("policy_set_outcome(soft_mandatory, soft_failed, true) = (%v, %v), want (2, true)", v, ok)
	}

	// Ensure /task-results/tr-out-1/body was NEVER requested.
	if got := srv.count("/api/v2/task-results/tr-out-1/body"); got != 0 {
		t.Fatalf("must never fetch /task-results/{id}/body, got %d requests", got)
	}

	// Now tpe-out-1 transitions to overridden and run completes!
	srv.mu.Lock()
	tpe := srv.tfEvaluations["tpe-out-1"]
	tpe.Attributes["status"] = "overridden"
	tpe.Attributes["updated-at"] = "2026-12-12T12:05:00Z"
	srv.tfEvaluations["tpe-out-1"] = tpe
	srv.mu.Unlock()

	clk.Advance(1 * time.Minute)
	coll.OnRunsChanged(context.Background(), org, []runs.ChangedRun{
		{
			Kind: runs.ChangeCompleted,
			Run: runs.RunRecord{
				ID:                    "run-out-1",
				OrganizationID:        "org-ex-01",
				WorkspaceID:           "ws-1",
				ProjectID:             "prj-1",
				Status:                "applied",
				Terminal:              true,
				TFPolicyEvaluationIDs: []string{"tpe-out-1"},
				TaskStageIDs:          []string{"ts-out"},
			},
		},
	})
	for step := range 5 {
		res, collectErr := coll.Collect(context.Background(), org, client)
		if collectErr != nil {
			t.Fatalf("Collect override step %d: %v", step, collectErr)
		}
		if !res.Capped {
			break
		}
		clk.Advance(10 * time.Second)
	}

	view2 := store.ReadAt(clk.Now())
	if v, ok := findCounterValue(t, view2, policy.MetricPolicySetOutcomeCount, telemetry.ScopeProject, map[string]string{
		telemetry.AttrProjectID:   "prj-1",
		telemetry.AttrEnforcement: "soft_mandatory",
		telemetry.AttrResult:      "overridden",
		policy.AttrOverridable:    "true",
	}); !ok || v != 1 {
		t.Errorf("policy_set_outcome(soft_mandatory, overridden, true) = (%v, %v), want (1, true)", v, ok)
	}

	// Verify zero policy-set-name or task-result canary leakage across all observations and labels.
	for _, cpPoint := range view2.Counters {
		if err := cat.ValidateObservation(cpPoint.Observation); err != nil {
			t.Fatalf("counter failed catalogue validation: %v", err)
		}
		promLabels, err := cpPoint.Observation.PrometheusLabels()
		if err != nil {
			t.Fatalf("PrometheusLabels: %v", err)
		}
		for _, a := range promLabels {
			if a.Key == "policy_set_name" || a.Key == "outcome_id" || telemetry.IsForbiddenAttributeKey(a.Key) {
				t.Fatalf("forbidden label %q on %s", a.Key, cpPoint.Observation.Instrument)
			}
		}
	}
	outbox, _ := cp.PeekOutbox(policy.StreamKey(extractTestHost(ts.URL), "org-ex-01"), 100)
	blob := fmt.Sprintf("%#v %#v", view2, outbox)
	for _, canary := range []string{
		"CANARY_TASK_NAME_01", "CANARY_TR_MESSAGE_01", "CANARY_OUTCOME_ID_1",
		"CANARY_TRO_DESC_1", "CANARY_POLICY_SET_NAME_PASS", "CANARY_POLICY_SET_NAME_SOFT",
		"CANARY_POLICY_SET_NAME_HARD", "CANARY_TF_POLICY_SET_NAME", "CANARY_TF_POLICY_SET_DESC",
		"canary.example.invalid",
	} {
		if strings.Contains(blob, canary) {
			t.Fatalf("canary %q leaked into telemetry/outbox: %s", canary, blob)
		}
	}
}

func TestPolicyOutcomeEndpoints403And404Degradation(t *testing.T) {
	for _, statusCode := range []int{http.StatusForbidden, http.StatusNotFound} {
		t.Run(fmt.Sprintf("status_%d", statusCode), func(t *testing.T) {
			clk := fixture.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
			_, store := newExtendedStore(t, clk.Now)
			cp := openTestCheckpoints(t, clk.Now)

			srv := newMockPolicyServer()
			srv.taskStages["ts-deg"] = fixture.Resource{
				ID:         "ts-deg",
				Type:       "task-stages",
				Attributes: map[string]any{"stage": "post_plan", "status": "passed"},
				Relationships: map[string]any{
					"run":                map[string]any{"data": map[string]any{"id": "run-deg", "type": "runs"}},
					"task-results":       map[string]any{"data": []any{map[string]any{"id": "tr-deg", "type": "task-results"}}},
					"policy-evaluations": map[string]any{"data": []any{map[string]any{"id": "pe-deg", "type": "policy-evaluations"}}},
				},
			}
			srv.taskResults["tr-deg"] = fixture.Resource{
				ID:   "tr-deg",
				Type: "task-results",
				Attributes: map[string]any{
					"stage":                            "post_plan",
					"status":                           "passed",
					"workspace-task-enforcement-level": "mandatory",
					"task-result-outcomes-count":       2,
				},
			}
			srv.policyEvaluations["pe-deg"] = fixture.Resource{
				ID:         "pe-deg",
				Type:       "policy-evaluations",
				Attributes: map[string]any{"policy-kind": "opa", "status": "passed", "result-count": map[string]any{"passed": 1}},
				Relationships: map[string]any{
					"policy-set-outcomes": map[string]any{"data": []any{map[string]any{"id": "pso-hidden", "type": "policy-set-outcomes"}}},
				},
			}
			srv.tfEvaluations["tpe-deg"] = fixture.Resource{
				ID:         "tpe-deg",
				Type:       "tf-policy-evaluations",
				Attributes: map[string]any{"stage-type": "post_plan", "status": "passed", "result-count": map[string]any{"passed": 1}},
				Relationships: map[string]any{
					"run":                    map[string]any{"data": map[string]any{"id": "run-deg", "type": "runs"}},
					"tf-policy-set-outcomes": map[string]any{"data": []any{map[string]any{"id": "tfpso-hidden", "type": "tf-policy-set-outcomes"}}},
				},
			}
			srv.setOutcomeStatusCode["peval:pe-deg"] = statusCode
			srv.setOutcomeStatusCode["tfeval:tpe-deg"] = statusCode
			srv.trOutcomeStatusCode["tr-deg"] = statusCode

			ts := httptest.NewServer(srv)
			defer ts.Close()

			org := config.OrganizationConfig{
				Name:   "example-org",
				ID:     "org-ex-01",
				APIURL: ts.URL,
				Token:  config.NewSecret("synth-tok"),
			}
			client, err := transport.NewClient(transport.ClientConfig{Origin: ts.URL, Token: org.Token, Clock: clk})
			if err != nil {
				t.Fatalf("NewClient: %v", err)
			}

			coll, err := policy.NewCollector(policy.Config{
				Writer:      store,
				Checkpoints: cp,
				Clock:       clk.Now,
			})
			if err != nil {
				t.Fatalf("NewCollector: %v", err)
			}

			coll.OnRunsChanged(context.Background(), org, []runs.ChangedRun{
				{
					Kind: runs.ChangeCompleted,
					Run: runs.RunRecord{
						ID:                    "run-deg",
						OrganizationID:        "org-ex-01",
						WorkspaceID:           "ws-1",
						Status:                "applied",
						Terminal:              true,
						TFPolicyEvaluationIDs: []string{"tpe-deg"},
						TaskStageIDs:          []string{"ts-deg"},
					},
				},
			})

			res, err := coll.Collect(context.Background(), org, client)
			if err != nil {
				t.Fatalf("Collect should degrade cleanly on %d outcomes, got err: %v", statusCode, err)
			}
			if res.Coverage != snapshot.CoveragePartial {
				t.Fatalf("Coverage = %q, want partial", res.Coverage)
			}
			if res.PendingRunsRemaining != 0 {
				t.Fatalf("PendingRunsRemaining = %d, want 0 (403/404 child outcomes must not loop)", res.PendingRunsRemaining)
			}

			view := store.ReadAt(clk.Now())
			// Parent evaluation & task result counters must still be emitted!
			if v, ok := findCounterValue(t, view, policy.MetricPolicyEvaluationCount, telemetry.ScopeOrganization, map[string]string{
				policy.AttrPolicyKind: "opa", policy.AttrStage: "post_plan", telemetry.AttrResult: "passed",
			}); !ok || v != 1 {
				t.Errorf("parent policy_evaluation count = (%v, %v), want (1, true)", v, ok)
			}
			if v, ok := findCounterValue(t, view, policy.MetricTaskResultCount, telemetry.ScopeOrganization, map[string]string{
				policy.AttrStage: "post_plan", telemetry.AttrEnforcement: "mandatory", telemetry.AttrStatus: "passed",
			}); !ok || v != 1 {
				t.Errorf("parent task_result count = (%v, %v), want (1, true)", v, ok)
			}
			// Must NOT fabricate zero counters for denied/hidden outcome instruments!
			for _, cpPoint := range view.Counters {
				if cpPoint.Observation.Instrument == policy.MetricPolicySetOutcomeCount ||
					cpPoint.Observation.Instrument == policy.MetricTaskResultOutcomeCount {
					t.Fatalf("fabricated outcome counter on %d: %+v", statusCode, cpPoint.Observation)
				}
			}
		})
	}
}

func TestDiscoveredStagePolicyEvaluationsMultiPageDrainsEarlierPageOutcomes(t *testing.T) {
	clk := fixture.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	_, store := newExtendedStore(t, clk.Now)
	cp := openTestCheckpoints(t, clk.Now)

	srv := newMockPolicyServer()
	// Stage omits rel:policy-evaluations, forcing DiscoverStagePolicyEvaluations.
	srv.taskStages["ts-disc-mp"] = fixture.Resource{
		ID:         "ts-disc-mp",
		Type:       "task-stages",
		Attributes: map[string]any{"stage": "post_plan", "status": "passed"},
		Relationships: map[string]any{
			"run": map[string]any{"data": map[string]any{"id": "run-disc-mp", "type": "runs"}},
			// mockPolicyServer uses relManyIDs(stage, "policy-evaluations") ONLY inside
			// /task-stages/{id}/policy-evaluations; wait: if rel is present, DiscoverPolicyEvals
			// would be false! Let's omit policy-evaluations on GET /task-stages/{id} and serve
			// pe-disc-p1, pe-disc-p2 on /task-stages/{id}/policy-evaluations via a separate map or
			// wrapper handler!
		},
	}
	srv.policyEvaluations["pe-disc-p1"] = fixture.Resource{
		ID:   "pe-disc-p1",
		Type: "policy-evaluations",
		Attributes: map[string]any{
			"policy-kind":  "opa",
			"status":       "passed",
			"result-count": map[string]any{"passed": 1},
		},
		Relationships: map[string]any{
			"policy-set-outcomes": map[string]any{
				"data": []any{map[string]any{"id": "pso-disc-1", "type": "policy-set-outcomes"}},
			},
		},
	}
	srv.policyEvaluations["pe-disc-p2"] = fixture.Resource{
		ID:   "pe-disc-p2",
		Type: "policy-evaluations",
		Attributes: map[string]any{
			"policy-kind":  "opa",
			"status":       "failed",
			"overridable":  true,
			"result-count": map[string]any{"soft-failed": 1},
		},
		Relationships: map[string]any{
			"policy-set-outcomes": map[string]any{
				"data": []any{map[string]any{"id": "pso-disc-2", "type": "policy-set-outcomes"}},
			},
		},
	}
	srv.policySetOutcomes["pe-disc-p1"] = []fixture.Resource{
		{
			ID:         "pso-disc-1",
			Type:       "policy-set-outcomes",
			Attributes: map[string]any{"overridable": false, "result-count": map[string]any{"passed": 2}},
		},
	}
	srv.policySetOutcomes["pe-disc-p2"] = []fixture.Resource{
		{
			ID:         "pso-disc-2",
			Type:       "policy-set-outcomes",
			Attributes: map[string]any{"overridable": true, "result-count": map[string]any{"soft-failed": 1}},
		},
	}

	// Wrap srv so /task-stages/ts-disc-mp/policy-evaluations serves [pe-disc-p1, pe-disc-p2]
	// while GET /task-stages/ts-disc-mp omits rel:policy-evaluations.
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v2/task-stages/ts-disc-mp/policy-evaluations" {
			writePaginated(w, r, []fixture.Resource{
				srv.policyEvaluations["pe-disc-p1"],
				srv.policyEvaluations["pe-disc-p2"],
			})
			return
		}
		srv.ServeHTTP(w, r)
	})

	ts := httptest.NewServer(handler)
	defer ts.Close()

	org := config.OrganizationConfig{
		Name:   "example-org",
		ID:     "org-ex-01",
		APIURL: ts.URL,
		Token:  config.NewSecret("synth-tok"),
	}
	client, err := transport.NewClient(transport.ClientConfig{Origin: ts.URL, Token: org.Token, Clock: clk})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	// PageSize=1 forces 2 pages on /task-stages/ts-disc-mp/policy-evaluations.
	// MaxFetchesPerTick=2:
	// Tick 1: ts-disc-mp (1) + page 1 pe-disc-p1 (2) -> capped.
	// Tick 2+: must resume page 2 pe-disc-p2 AND drain BOTH pso-disc-1 and pso-disc-2!
	coll, err := policy.NewCollector(policy.Config{
		Writer:                         store,
		Checkpoints:                    cp,
		DiscoverStagePolicyEvaluations: true,
		PageSize:                       1,
		MaxFetchesPerTick:              2,
		Clock:                          clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	coll.OnRunsChanged(context.Background(), org, []runs.ChangedRun{
		{
			Kind: runs.ChangeCompleted,
			Run: runs.RunRecord{
				ID:             "run-disc-mp",
				OrganizationID: "org-ex-01",
				WorkspaceID:    "ws-1",
				Status:         "applied",
				Terminal:       true,
				TaskStageIDs:   []string{"ts-disc-mp"},
			},
		},
	})

	for step := range 6 {
		res, collectErr := coll.Collect(context.Background(), org, client)
		if collectErr != nil {
			t.Fatalf("Collect step %d: %v", step, collectErr)
		}
		if !res.Capped && res.PendingRunsRemaining == 0 {
			break
		}
		clk.Advance(10 * time.Second)
	}

	view := store.ReadAt(clk.Now())
	if v, ok := findCounterValue(t, view, policy.MetricPolicySetOutcomeCount, telemetry.ScopeOrganization, map[string]string{
		telemetry.AttrEnforcement: "unknown",
		telemetry.AttrResult:      "passed",
		policy.AttrOverridable:    "false",
	}); !ok || v != 1 {
		t.Errorf("page 1 discovered outcome pso-disc-1 = (%v, %v), want (1, true)", v, ok)
	}
	if v, ok := findCounterValue(t, view, policy.MetricPolicySetOutcomeCount, telemetry.ScopeOrganization, map[string]string{
		telemetry.AttrEnforcement: "soft_mandatory",
		telemetry.AttrResult:      "soft_failed",
		policy.AttrOverridable:    "true",
	}); !ok || v != 1 {
		t.Errorf("page 2 discovered outcome pso-disc-2 = (%v, %v), want (1, true)", v, ok)
	}
}

func TestOverriddenParentDoesNotMisclassifyPassingOverridableSet(t *testing.T) {
	clk := fixture.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	_, store := newExtendedStore(t, clk.Now)

	srv := newMockPolicyServer()
	srv.tfEvaluations["tpe-mixed-ovr"] = fixture.Resource{
		ID:   "tpe-mixed-ovr",
		Type: "tf-policy-evaluations",
		Attributes: map[string]any{
			"status":       "overridden",
			"stage-type":   "post_plan",
			"overridable":  true,
			"result-count": map[string]any{"passed": 2, "mandatory-failed": 1},
		},
		Relationships: map[string]any{
			"run": map[string]any{"data": map[string]any{"id": "run-mixed-ovr", "type": "runs"}},
			"tf-policy-set-outcomes": map[string]any{"data": []any{
				map[string]any{"id": "tfpso-ovr", "type": "tf-policy-set-outcomes"},
				map[string]any{"id": "tfpso-pass-counts", "type": "tf-policy-set-outcomes"},
				map[string]any{"id": "tfpso-pass-explicit", "type": "tf-policy-set-outcomes"},
				map[string]any{"id": "tfpso-not-ovr", "type": "tf-policy-set-outcomes"},
			}},
		},
	}
	srv.tfPolicySetOutcomes["tpe-mixed-ovr"] = []fixture.Resource{
		{
			// Soft/overridable failure under overridden parent -> overridden.
			ID:   "tfpso-ovr",
			Type: "tf-policy-set-outcomes",
			Attributes: map[string]any{
				"overridable":  true,
				"result-count": map[string]any{"mandatory-failed": 1},
			},
		},
		{
			// Passing set (0 failures) with overridable: true -> must stay passed!
			ID:   "tfpso-pass-counts",
			Type: "tf-policy-set-outcomes",
			Attributes: map[string]any{
				"overridable":  true,
				"result-count": map[string]any{"passed": 3},
			},
		},
		{
			// Explicit status: passed with overridable: true -> must stay passed!
			ID:   "tfpso-pass-explicit",
			Type: "tf-policy-set-outcomes",
			Attributes: map[string]any{
				"status":       "passed",
				"overridable":  true,
				"result-count": map[string]any{"passed": 1},
			},
		},
		{
			// Explicit overridden: false -> must NOT be overridden!
			ID:   "tfpso-not-ovr",
			Type: "tf-policy-set-outcomes",
			Attributes: map[string]any{
				"overridable":  true,
				"overridden":   false,
				"result-count": map[string]any{"soft-failed": 1},
			},
		},
	}

	ts := httptest.NewServer(srv)
	defer ts.Close()

	org := config.OrganizationConfig{
		Name:   "example-org",
		ID:     "org-ex-01",
		APIURL: ts.URL,
		Token:  config.NewSecret("synth-tok"),
	}
	client, err := transport.NewClient(transport.ClientConfig{Origin: ts.URL, Token: org.Token, Clock: clk})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	coll, err := policy.NewCollector(policy.Config{Writer: store, Clock: clk.Now})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}
	coll.OnRunsChanged(context.Background(), org, []runs.ChangedRun{
		{
			Kind: runs.ChangeCompleted,
			Run: runs.RunRecord{
				ID:                    "run-mixed-ovr",
				OrganizationID:        "org-ex-01",
				WorkspaceID:           "ws-1",
				Status:                "applied",
				Terminal:              true,
				TFPolicyEvaluationIDs: []string{"tpe-mixed-ovr"},
			},
		},
	})

	if _, err := coll.Collect(context.Background(), org, client); err != nil {
		t.Fatalf("Collect: %v", err)
	}

	view := store.ReadAt(clk.Now())
	if v, ok := findCounterValue(t, view, policy.MetricPolicySetOutcomeCount, telemetry.ScopeOrganization, map[string]string{
		telemetry.AttrEnforcement: "soft_mandatory",
		telemetry.AttrResult:      "overridden",
		policy.AttrOverridable:    "true",
	}); !ok || v != 1 {
		t.Errorf("overridden outcome count = (%v, %v), want (1, true)", v, ok)
	}
	if v, ok := findCounterValue(t, view, policy.MetricPolicySetOutcomeCount, telemetry.ScopeOrganization, map[string]string{
		telemetry.AttrEnforcement: "unknown",
		telemetry.AttrResult:      "passed",
		policy.AttrOverridable:    "true",
	}); !ok || v != 2 {
		t.Errorf("passing overridable outcome count = (%v, %v), want (2, true)", v, ok)
	}
	if v, ok := findCounterValue(t, view, policy.MetricPolicySetOutcomeCount, telemetry.ScopeOrganization, map[string]string{
		telemetry.AttrEnforcement: "soft_mandatory",
		telemetry.AttrResult:      "soft_failed",
		policy.AttrOverridable:    "true",
	}); !ok || v != 1 {
		t.Errorf("explicit overridden=false soft_failed outcome count = (%v, %v), want (1, true)", v, ok)
	}
}

func TestOverriddenEvaluationRestartsOutcomePaginationFromPageOne(t *testing.T) {
	clk := fixture.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	_, store := newExtendedStore(t, clk.Now)
	cp := openTestCheckpoints(t, clk.Now)

	srv := newMockPolicyServer()
	srv.tfEvaluations["tpe-pag-ovr"] = fixture.Resource{
		ID:   "tpe-pag-ovr",
		Type: "tf-policy-evaluations",
		Attributes: map[string]any{
			"status":       "failed",
			"stage-type":   "post_plan",
			"overridable":  true,
			"result-count": map[string]any{"mandatory-failed": 1},
			"updated-at":   "2026-12-12T11:55:00Z",
		},
		Relationships: map[string]any{
			"run": map[string]any{"data": map[string]any{"id": "run-pag-ovr", "type": "runs"}},
			"tf-policy-set-outcomes": map[string]any{"data": []any{
				map[string]any{"id": "tfpso-p1", "type": "tf-policy-set-outcomes"},
				map[string]any{"id": "tfpso-p2", "type": "tf-policy-set-outcomes"},
			}},
		},
	}
	srv.tfPolicySetOutcomes["tpe-pag-ovr"] = []fixture.Resource{
		{
			ID:   "tfpso-p1",
			Type: "tf-policy-set-outcomes",
			Attributes: map[string]any{
				"overridable":  true,
				"result-count": map[string]any{"mandatory-failed": 1},
			},
		},
		{
			ID:   "tfpso-p2",
			Type: "tf-policy-set-outcomes",
			Attributes: map[string]any{
				"overridable":  true,
				"result-count": map[string]any{"soft-failed": 1},
			},
		},
	}

	ts := httptest.NewServer(srv)
	defer ts.Close()

	org := config.OrganizationConfig{
		Name:   "example-org",
		ID:     "org-ex-01",
		APIURL: ts.URL,
		Token:  config.NewSecret("synth-tok"),
	}
	client, err := transport.NewClient(transport.ClientConfig{Origin: ts.URL, Token: org.Token, Clock: clk})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	// PageSize=1 forces 2 outcome pages; MaxFetchesPerTick=2 allows parent eval (1) + outcome page 1 (2).
	coll, err := policy.NewCollector(policy.Config{
		Writer:            store,
		Checkpoints:       cp,
		PageSize:          1,
		MaxFetchesPerTick: 2,
		Clock:             clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	// Tick 1: soft-failed non-terminal evaluation fetches page 1 and hits cap before page 2.
	coll.OnRunsChanged(context.Background(), org, []runs.ChangedRun{
		{
			Kind: runs.ChangeTransition,
			Run: runs.RunRecord{
				ID:                    "run-pag-ovr",
				OrganizationID:        "org-ex-01",
				WorkspaceID:           "ws-1",
				Status:                "policy_override",
				Terminal:              false,
				TFPolicyEvaluationIDs: []string{"tpe-pag-ovr"},
			},
		},
	})
	res1, err := coll.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect tick 1: %v", err)
	}
	if !res1.Capped || res1.FetchesUsed != 2 {
		t.Fatalf("expected tick 1 capped at 2 fetches, got capped=%v fetches=%d", res1.Capped, res1.FetchesUsed)
	}

	// Evaluation is overridden between ticks and run completes.
	srv.mu.Lock()
	tpe := srv.tfEvaluations["tpe-pag-ovr"]
	tpe.Attributes["status"] = "overridden"
	tpe.Attributes["updated-at"] = "2026-12-12T12:01:00Z"
	srv.tfEvaluations["tpe-pag-ovr"] = tpe
	srv.mu.Unlock()

	clk.Advance(1 * time.Minute)
	coll.OnRunsChanged(context.Background(), org, []runs.ChangedRun{
		{
			Kind: runs.ChangeCompleted,
			Run: runs.RunRecord{
				ID:                    "run-pag-ovr",
				OrganizationID:        "org-ex-01",
				WorkspaceID:           "ws-1",
				Status:                "applied",
				Terminal:              true,
				TFPolicyEvaluationIDs: []string{"tpe-pag-ovr"},
			},
		},
	})

	// Drain remaining ticks (tick 2 fetches updated eval + page 1; tick 3 finishes page 2).
	for step := range 4 {
		res, collectErr := coll.Collect(context.Background(), org, client)
		if collectErr != nil {
			t.Fatalf("Collect step %d: %v", step, collectErr)
		}
		if !res.Capped && res.PendingRunsRemaining == 0 {
			break
		}
		clk.Advance(10 * time.Second)
	}

	view := store.ReadAt(clk.Now())
	// Both page 1 (tfpso-p1) AND page 2 (tfpso-p2) must receive their overridden outcome counters!
	if v, ok := findCounterValue(t, view, policy.MetricPolicySetOutcomeCount, telemetry.ScopeOrganization, map[string]string{
		telemetry.AttrEnforcement: "soft_mandatory",
		telemetry.AttrResult:      "overridden",
		policy.AttrOverridable:    "true",
	}); !ok || v != 2 {
		t.Errorf("overridden outcome count across both pages = (%v, %v), want (2, true)", v, ok)
	}
}

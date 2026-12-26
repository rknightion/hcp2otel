package stacks_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/promexporter"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/fixture"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
	"github.com/rknightion/hcp2otel/internal/terraform/schedule"
	"github.com/rknightion/hcp2otel/internal/terraform/stacks"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

func newTestClient(t *testing.T, origin, orgName string, clk *scheduler.FakeClock) *transport.Client {
	t.Helper()
	c, err := transport.NewClient(transport.ClientConfig{
		Origin:       origin,
		Organization: orgName,
		Principal:    "test-stacks-reader",
		AuthScope:    transport.AuthScopeAPI,
		Token:        config.NewSecret("synthetic-stacks-token"),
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
	cat, err := stacks.ExtendCatalogue(telemetry.DefaultCatalogue())
	if err != nil {
		t.Fatalf("ExtendCatalogue: %v", err)
	}
	return cat
}

type jsonResource struct {
	ID            string         `json:"id"`
	Type          string         `json:"type"`
	Attributes    map[string]any `json:"attributes"`
	Relationships map[string]any `json:"relationships,omitempty"`
}

type syntheticStacksServer struct {
	mu            sync.RWMutex
	orgID         string
	orgName       string
	stacksEnabled *bool
	stacksStatus  int
	stacksBodyErr string
	subFailStatus int
	pathStatuses  map[string]int
	pageSize      int

	stacks  []jsonResource
	configs map[string][]jsonResource
	groups  map[string][]jsonResource
	runs    map[string][]jsonResource
	steps   map[string][]jsonResource

	deployments    map[string][]jsonResource
	directRuns     map[string][]jsonResource
	pathErrDetails map[string]string

	forbiddenHits atomic.Int32
	requests      []string
}

func newSyntheticStacksServer(orgName, orgID string) *syntheticStacksServer {
	return &syntheticStacksServer{
		orgName:        orgName,
		orgID:          orgID,
		pathStatuses:   make(map[string]int),
		pathErrDetails: make(map[string]string),
		configs:        make(map[string][]jsonResource),
		groups:         make(map[string][]jsonResource),
		runs:           make(map[string][]jsonResource),
		steps:          make(map[string][]jsonResource),
		deployments:    make(map[string][]jsonResource),
		directRuns:     make(map[string][]jsonResource),
	}
}

func (s *syntheticStacksServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.requests = append(s.requests, r.Method+" "+r.URL.Path)
	orgName := s.orgName
	orgID := s.orgID
	stacksEnabled := s.stacksEnabled
	stacksStatus := s.stacksStatus
	stacksBodyErr := s.stacksBodyErr
	subFailStatus := s.subFailStatus
	pageSize := s.pageSize
	s.mu.Unlock()

	p := r.URL.Path
	if strings.Contains(p, "diagnostics") ||
		strings.Contains(p, "published-outputs") ||
		strings.Contains(p, "artifacts") ||
		strings.Contains(p, "latest-output-summary") ||
		strings.Contains(p, "description") {
		s.forbiddenHits.Add(1)
		writeAPIError(w, http.StatusForbidden, "Forbidden", "Forbidden sensitive path")
		return
	}

	if p == "/api/v2/organizations/"+orgName {
		attrs := map[string]any{
			"external-id": orgID,
		}
		if stacksEnabled != nil {
			attrs["stacks-enabled"] = *stacksEnabled
		}
		writeJSONAPI(w, http.StatusOK, map[string]any{
			"data": jsonResource{
				ID:         orgName,
				Type:       "organizations",
				Attributes: attrs,
			},
		})
		return
	}

	if p == "/api/v2/organizations/"+orgName+"/stacks" {
		if stacksStatus != 0 && stacksStatus != http.StatusOK {
			detail := stacksBodyErr
			if detail == "" {
				detail = http.StatusText(stacksStatus)
			}
			writeAPIError(w, stacksStatus, http.StatusText(stacksStatus), detail)
			return
		}
		s.mu.RLock()
		items := append([]jsonResource(nil), s.stacks...)
		s.mu.RUnlock()
		writePaginatedJSONAPI(w, r, items, pageSize)
		return
	}

	s.mu.RLock()
	pathStatus := s.pathStatuses[p]
	errDetail := s.pathErrDetails[p]
	s.mu.RUnlock()
	if pathStatus != 0 && pathStatus != http.StatusOK {
		title := http.StatusText(pathStatus)
		if errDetail == "" {
			errDetail = "endpoint fault"
		} else {
			title = errDetail
		}
		writeAPIError(w, pathStatus, title, errDetail)
		return
	}

	if subFailStatus != 0 && subFailStatus != http.StatusOK {
		writeAPIError(w, subFailStatus, http.StatusText(subFailStatus), "sub-resource fault")
		return
	}

	switch {
	case strings.HasPrefix(p, "/api/v2/stacks/") && strings.HasSuffix(p, "/stack-configurations"):
		id := strings.TrimSuffix(strings.TrimPrefix(p, "/api/v2/stacks/"), "/stack-configurations")
		s.mu.RLock()
		items := append([]jsonResource(nil), s.configs[id]...)
		s.mu.RUnlock()
		writePaginatedJSONAPI(w, r, items, pageSize)
	case strings.HasPrefix(p, "/api/v2/stack-configurations/") && strings.HasSuffix(p, "/stack-deployment-groups"):
		id := strings.TrimSuffix(strings.TrimPrefix(p, "/api/v2/stack-configurations/"), "/stack-deployment-groups")
		s.mu.RLock()
		items := append([]jsonResource(nil), s.groups[id]...)
		s.mu.RUnlock()
		writePaginatedJSONAPI(w, r, items, pageSize)
	case strings.HasPrefix(p, "/api/v2/stack-deployment-groups/") && strings.HasSuffix(p, "/stack-deployment-runs"):
		id := strings.TrimSuffix(strings.TrimPrefix(p, "/api/v2/stack-deployment-groups/"), "/stack-deployment-runs")
		s.mu.RLock()
		items := append([]jsonResource(nil), s.runs[id]...)
		s.mu.RUnlock()
		writePaginatedJSONAPI(w, r, items, pageSize)
	case strings.HasPrefix(p, "/api/v2/stacks/") && strings.HasSuffix(p, "/stack-deployments"):
		id := strings.TrimSuffix(strings.TrimPrefix(p, "/api/v2/stacks/"), "/stack-deployments")
		s.mu.RLock()
		items := append([]jsonResource(nil), s.deployments[id]...)
		s.mu.RUnlock()
		writePaginatedJSONAPI(w, r, items, pageSize)
	case strings.HasPrefix(p, "/api/v2/stacks/") && strings.Contains(p, "/stack-deployments/") && strings.HasSuffix(p, "/stack-deployment-runs"):
		rest := strings.TrimPrefix(p, "/api/v2/stacks/")
		parts := strings.Split(rest, "/")
		if len(parts) != 4 || parts[1] != "stack-deployments" || parts[3] != "stack-deployment-runs" {
			writeAPIError(w, http.StatusNotFound, "Not Found", "invalid deployment runs path")
			return
		}
		key := parts[0] + "/" + parts[2]
		s.mu.RLock()
		items := append([]jsonResource(nil), s.directRuns[key]...)
		s.mu.RUnlock()
		writePaginatedJSONAPI(w, r, items, pageSize)
	case strings.HasPrefix(p, "/api/v2/stack-deployment-runs/") && strings.HasSuffix(p, "/stack-deployment-steps"):
		id := strings.TrimSuffix(strings.TrimPrefix(p, "/api/v2/stack-deployment-runs/"), "/stack-deployment-steps")
		s.mu.RLock()
		items := append([]jsonResource(nil), s.steps[id]...)
		s.mu.RUnlock()
		writePaginatedJSONAPI(w, r, items, pageSize)
	default:
		writeAPIError(w, http.StatusNotFound, "Not Found", "route not found")
	}
}

func writePaginatedJSONAPI(w http.ResponseWriter, r *http.Request, items []jsonResource, defaultSize int) {
	if items == nil {
		items = []jsonResource{}
	}
	size := defaultSize
	if size <= 0 {
		size = 20
	}
	if rawSize := r.URL.Query().Get("page[size]"); rawSize != "" {
		var parsed int
		if _, err := fmt.Sscanf(rawSize, "%d", &parsed); err == nil && parsed > 0 {
			size = parsed
		}
	}
	page := 1
	if rawPage := r.URL.Query().Get("page[number]"); rawPage != "" {
		var parsed int
		if _, err := fmt.Sscanf(rawPage, "%d", &parsed); err == nil && parsed > 0 {
			page = parsed
		}
	}
	total := len(items)
	totalPages := 0
	if total > 0 {
		totalPages = (total + size - 1) / size
	}
	start := (page - 1) * size
	var slice []jsonResource
	if start >= total {
		slice = []jsonResource{}
	} else {
		end := min(start+size, total)
		slice = items[start:end]
	}
	var nextPage any
	if page < totalPages {
		nextPage = page + 1
	}
	var prevPage any
	if page > 1 && totalPages > 0 {
		prevPage = page - 1
	}
	writeJSONAPI(w, http.StatusOK, map[string]any{
		"data": slice,
		"meta": map[string]any{
			"pagination": map[string]any{
				"current-page": page,
				"page-size":    size,
				"prev-page":    prevPage,
				"next-page":    nextPage,
				"total-pages":  totalPages,
				"total-count":  total,
			},
		},
	})
}

func writeAPIError(w http.ResponseWriter, status int, title, detail string) {
	writeJSONAPI(w, status, map[string]any{
		"errors": []map[string]any{
			{
				"status": fmt.Sprintf("%d", status),
				"title":  title,
				"detail": detail,
			},
		},
	})
}

func writeJSONAPI(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/vnd.api+json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func TestMultipleStacksDeploymentsAndFailedSteps(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)

	srv := newSyntheticStacksServer("example-org", "org-example-01")
	srv.pageSize = 1 // Force multi-page pagination across every endpoint.
	enabled := true
	srv.stacksEnabled = &enabled

	srv.stacks = []jsonResource{
		{
			ID:   "stk-01",
			Type: "stacks",
			Attributes: map[string]any{
				"name":           "platform-foundation",
				"resource-count": 24,
				"created-at":     "2026-08-01T10:00:00Z",
				"updated-at":     "2026-12-12T11:55:00Z",
			},
			Relationships: map[string]any{
				"project": map[string]any{"data": map[string]any{"id": "prj-platform-01", "type": "projects"}},
			},
		},
		{
			ID:   "stk-02",
			Type: "stacks",
			Attributes: map[string]any{
				"name":           "app-null-resources",
				"resource-count": nil,
				"created-at":     "2026-09-01T10:00:00Z",
				"updated-at":     "2026-12-12T11:40:00Z",
			},
			Relationships: map[string]any{
				"project": map[string]any{"data": map[string]any{"id": "prj-app-02", "type": "projects"}},
			},
		},
		{
			ID:   "stk-03",
			Type: "stacks",
			Attributes: map[string]any{
				"name":           "app-edge",
				"resource-count": 10,
				"created-at":     "2026-10-01T10:00:00Z",
				"updated-at":     "2026-12-12T11:10:00Z",
			},
			Relationships: map[string]any{
				"project": map[string]any{"data": map[string]any{"id": "prj-app-02", "type": "projects"}},
			},
		},
	}

	srv.configs["stk-01"] = []jsonResource{
		{ID: "sc-01a", Type: "stack-configurations", Attributes: map[string]any{"sequence-number": 1, "status": "completed"}},
		{ID: "sc-01b", Type: "stack-configurations", Attributes: map[string]any{"sequence-number": 2, "status": "completed"}},
	}
	srv.configs["stk-02"] = []jsonResource{
		{ID: "sc-02a", Type: "stack-configurations", Attributes: map[string]any{"sequence-number": 1, "status": "completed"}},
	}
	srv.configs["stk-03"] = []jsonResource{
		{ID: "sc-03a", Type: "stack-configurations", Attributes: map[string]any{"sequence-number": 1, "status": "completed"}},
	}

	srv.groups["sc-01a"] = []jsonResource{{ID: "sdg-01a", Type: "stack-deployment-groups", Attributes: map[string]any{"status": "succeeded"}}}
	srv.groups["sc-01b"] = []jsonResource{{ID: "sdg-01b", Type: "stack-deployment-groups", Attributes: map[string]any{"status": "failed"}}}
	srv.groups["sc-02a"] = []jsonResource{{ID: "sdg-02a", Type: "stack-deployment-groups", Attributes: map[string]any{"status": "failed"}}}
	srv.groups["sc-03a"] = []jsonResource{{ID: "sdg-03a", Type: "stack-deployment-groups", Attributes: map[string]any{"status": "abandoned"}}}

	srv.runs["sdg-01a"] = []jsonResource{
		{
			ID:         "sdr-01a",
			Type:       "stack-deployment-runs",
			Attributes: map[string]any{"status": "succeeded", "created-at": "2026-12-12T11:25:00Z", "succeeded-at": "2026-12-12T11:30:00Z"},
		},
	}
	srv.runs["sdg-01b"] = []jsonResource{
		{
			ID:         "sdr-01b-1",
			Type:       "stack-deployment-runs",
			Attributes: map[string]any{"status": "failed", "created-at": "2026-12-12T11:45:00Z", "failed-at": "2026-12-12T11:50:00Z"},
		},
		{
			ID:         "sdr-01b-2",
			Type:       "stack-deployment-runs",
			Attributes: map[string]any{"status": "deploying_pending_operator", "created-at": "2026-12-12T11:52:00Z", "deploying-pending-operator-at": "2026-12-12T11:55:00Z"},
		},
	}
	srv.runs["sdg-02a"] = []jsonResource{
		{
			ID:         "sdr-02a",
			Type:       "stack-deployment-runs",
			Attributes: map[string]any{"status": "failed", "created-at": "2026-12-12T11:35:00Z", "failed-at": "2026-12-12T11:40:00Z"},
		},
	}
	srv.runs["sdg-03a"] = []jsonResource{
		{
			ID:         "sdr-03a",
			Type:       "stack-deployment-runs",
			Attributes: map[string]any{"status": "canceled", "created-at": "2026-12-12T11:05:00Z", "canceled-at": "2026-12-12T11:10:00Z"},
		},
	}

	srv.steps["sdr-01a"] = []jsonResource{
		{ID: "sds-1", Type: "stack-deployment-steps", Attributes: map[string]any{"status": "completed"}},
		{ID: "sds-2", Type: "stack-deployment-steps", Attributes: map[string]any{"status": "completed"}},
	}
	srv.steps["sdr-01b-1"] = []jsonResource{
		{ID: "sds-3", Type: "stack-deployment-steps", Attributes: map[string]any{"status": "completed"}},
		{ID: "sds-4", Type: "stack-deployment-steps", Attributes: map[string]any{"status": "failed"}},
		// Abandoned downstream steps must NOT be counted as failed steps.
		{ID: "sds-5", Type: "stack-deployment-steps", Attributes: map[string]any{"status": "abandoned"}},
	}
	srv.steps["sdr-01b-2"] = []jsonResource{
		{ID: "sds-6", Type: "stack-deployment-steps", Attributes: map[string]any{"status": "completed"}},
		{ID: "sds-7", Type: "stack-deployment-steps", Attributes: map[string]any{"status": "pending_operator"}},
	}
	srv.steps["sdr-02a"] = []jsonResource{
		{ID: "sds-8", Type: "stack-deployment-steps", Attributes: map[string]any{"status": "failed"}},
		{ID: "sds-9", Type: "stack-deployment-steps", Attributes: map[string]any{"status": "failed"}},
	}
	srv.steps["sdr-03a"] = []jsonResource{
		{ID: "sds-10", Type: "stack-deployment-steps", Attributes: map[string]any{"status": "completed"}},
	}

	ts := httptest.NewServer(srv)
	defer ts.Close()

	cat := extendedCatalogue(t)
	store, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	coll, err := stacks.NewCollector(stacks.Config{
		Writer:    store,
		Catalogue: cat,
		PageSize:  1,
		Clock:     clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "example-org", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk)

	summary, err := coll.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if summary.Coverage != snapshot.CoverageHealthy {
		t.Fatalf("summary.Coverage = %q, want healthy", summary.Coverage)
	}
	if summary.StackCount != 3 || summary.DeploymentCount != 5 || summary.FailedStepCount != 3 {
		t.Fatalf("unexpected summary counts: %+v", summary)
	}
	if summary.AvailableResourceTotal == nil || *summary.AvailableResourceTotal != 34 {
		t.Fatalf("summary.AvailableResourceTotal = %v, want 34", summary.AvailableResourceTotal)
	}
	if wantLatest := time.Date(2026, 12, 12, 11, 55, 0, 0, time.UTC); !summary.LatestDeploymentAt.Equal(wantLatest) {
		t.Fatalf("summary.LatestDeploymentAt = %s, want %s", summary.LatestDeploymentAt, wantLatest)
	}

	rv := store.ReadAt(now)
	assertGaugeValue(t, rv.Gauges, stacks.MetricStackCount, telemetry.ScopeOrganization, "org-example-01", "", 3)
	assertGaugeValue(t, rv.Gauges, stacks.MetricStackCount, telemetry.ScopeProject, "org-example-01", "prj-platform-01", 1)
	assertGaugeValue(t, rv.Gauges, stacks.MetricStackCount, telemetry.ScopeProject, "org-example-01", "prj-app-02", 2)

	assertGaugeValue(t, rv.Gauges, stacks.MetricStackResourceCount, telemetry.ScopeOrganization, "org-example-01", "", 34)
	assertGaugeValue(t, rv.Gauges, stacks.MetricStackResourceCount, telemetry.ScopeProject, "org-example-01", "prj-platform-01", 24)
	assertGaugeValue(t, rv.Gauges, stacks.MetricStackResourceCount, telemetry.ScopeProject, "org-example-01", "prj-app-02", 10)

	assertGaugeValue(t, rv.Gauges, stacks.MetricStackFailedStepCount, telemetry.ScopeOrganization, "org-example-01", "", 3)
	assertGaugeValue(t, rv.Gauges, stacks.MetricStackFailedStepCount, telemetry.ScopeProject, "org-example-01", "prj-platform-01", 1)
	assertGaugeValue(t, rv.Gauges, stacks.MetricStackFailedStepCount, telemetry.ScopeProject, "org-example-01", "prj-app-02", 2)

	assertGaugeValue(t, rv.Gauges, stacks.MetricStackDeploymentLatestAge, telemetry.ScopeOrganization, "org-example-01", "", 300)
	assertGaugeValue(t, rv.Gauges, stacks.MetricStackDeploymentLatestAge, telemetry.ScopeProject, "org-example-01", "prj-platform-01", 300)
	assertGaugeValue(t, rv.Gauges, stacks.MetricStackDeploymentLatestAge, telemetry.ScopeProject, "org-example-01", "prj-app-02", 1200)

	assertGaugeValueWithAttrs(t, rv.Gauges, stacks.MetricStackDeploymentCount, telemetry.ScopeOrganization, "org-example-01", "", 1,
		telemetry.Attribute{Key: telemetry.AttrOutcome, Value: "succeeded"},
		telemetry.Attribute{Key: telemetry.AttrStatus, Value: "succeeded"},
	)
	assertGaugeValueWithAttrs(t, rv.Gauges, stacks.MetricStackDeploymentCount, telemetry.ScopeOrganization, "org-example-01", "", 2,
		telemetry.Attribute{Key: telemetry.AttrOutcome, Value: "failed"},
		telemetry.Attribute{Key: telemetry.AttrStatus, Value: "failed"},
	)
	assertGaugeValueWithAttrs(t, rv.Gauges, stacks.MetricStackDeploymentCount, telemetry.ScopeOrganization, "org-example-01", "", 1,
		telemetry.Attribute{Key: telemetry.AttrOutcome, Value: "in_progress"},
		telemetry.Attribute{Key: telemetry.AttrStatus, Value: "deploying_pending_operator"},
	)
	assertGaugeValueWithAttrs(t, rv.Gauges, stacks.MetricStackDeploymentCount, telemetry.ScopeOrganization, "org-example-01", "", 1,
		telemetry.Attribute{Key: telemetry.AttrOutcome, Value: "canceled"},
		telemetry.Attribute{Key: telemetry.AttrStatus, Value: "canceled"},
	)

	// Verify Prometheus exposition and series budget checks pass cleanly.
	promColl, err := promexporter.NewCollector(store)
	if err != nil {
		t.Fatalf("promexporter.NewCollector: %v", err)
	}
	reg, err := promexporter.NewRegistry(promColl)
	if err != nil {
		t.Fatalf("promexporter.NewRegistry: %v", err)
	}
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("reg.Gather: %v", err)
	}
	foundFamilies := make(map[string]bool)
	for _, mf := range mfs {
		foundFamilies[mf.GetName()] = true
	}
	for _, wantFamily := range []string{
		"hcp_terraform_stack_count",
		"hcp_terraform_stack_deployment_count",
		"hcp_terraform_stack_failed_step_count",
		"hcp_terraform_stack_deployment_latest_age_seconds",
		"hcp_terraform_stack_resource_count",
	} {
		if !foundFamilies[wantFamily] {
			t.Fatalf("expected Prometheus family %q in reg.Gather()", wantFamily)
		}
	}

	budget := telemetry.DefaultBudgetProfile()
	budget.IncludeOptIn = true
	report, err := cat.EstimateSeries(budget)
	if err != nil {
		t.Fatalf("EstimateSeries: %v", err)
	}
	if report.TotalSeries <= 0 {
		t.Fatalf("unexpected TotalSeries = %d", report.TotalSeries)
	}

	srv.mu.RLock()
	firstScanRequests := len(srv.requests)
	srv.mu.RUnlock()
	// Hold time fixed so the age and freshness gauges are directly comparable.
	if _, err := coll.Collect(context.Background(), org, client); err != nil {
		t.Fatalf("second Collect: %v", err)
	}
	if got := store.ReadAt(now).Gauges; !reflect.DeepEqual(got, rv.Gauges) {
		t.Errorf("second scan changed published gauges: got %+v, want %+v", got, rv.Gauges)
	}
	srv.mu.RLock()
	var secondScanSteps []string
	for _, req := range srv.requests[firstScanRequests:] {
		if strings.HasSuffix(req, "/stack-deployment-steps") {
			secondScanSteps = append(secondScanSteps, req)
		}
	}
	srv.mu.RUnlock()
	// The only non-terminal run has two step pages. Terminal runs include
	// both zero and nonzero counts; neither should make a request.
	activeSteps := "GET /api/v2/stack-deployment-runs/sdr-01b-2/stack-deployment-steps"
	if want := []string{activeSteps, activeSteps}; !slices.Equal(secondScanSteps, want) {
		t.Errorf("second scan made %d step requests; want only the two active run pages; got %v", len(secondScanSteps), secondScanSteps)
	}
}

func TestAllNullStackResourcesOmitted(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)

	srv := newSyntheticStacksServer("null-org", "org-null-01")
	srv.stacks = []jsonResource{
		{
			ID:         "stk-n1",
			Type:       "stacks",
			Attributes: map[string]any{"resource-count": nil},
			Relationships: map[string]any{
				"project": map[string]any{"data": map[string]any{"id": "prj-1", "type": "projects"}},
			},
		},
		{
			ID:         "stk-n2",
			Type:       "stacks",
			Attributes: map[string]any{},
			Relationships: map[string]any{
				"project": map[string]any{"data": map[string]any{"id": "prj-1", "type": "projects"}},
			},
		},
	}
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

	org := config.OrganizationConfig{Name: "null-org", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk)
	summary, err := coll.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if summary.AvailableResourceTotal != nil {
		t.Fatalf("expected nil AvailableResourceTotal when all stacks are null/unknown, got %v", *summary.AvailableResourceTotal)
	}
	rv := store.ReadAt(now)
	assertGaugeValue(t, rv.Gauges, stacks.MetricStackCount, telemetry.ScopeOrganization, "org-null-01", "", 2)
	if hasInstrument(rv.Gauges, stacks.MetricStackResourceCount) {
		t.Fatalf("expected MetricStackResourceCount to be omitted when all stack resource totals are null, got %+v", rv.Gauges)
	}
	if hasInstrument(rv.Gauges, stacks.MetricStackDeploymentLatestAge) {
		t.Fatalf("expected MetricStackDeploymentLatestAge to be omitted when 0 deployments exist")
	}
}

func TestUnsupportedEditionVsDeniedVsSupportedEmptyOrg(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)

	t.Run("403 denied records CoverageDenied without fabricated zeros and suspends scheduler job", func(t *testing.T) {
		clk := scheduler.NewFakeClock(now)
		srv := newSyntheticStacksServer("denied-org", "org-denied-01")
		srv.stacksStatus = http.StatusForbidden
		srv.stacksBodyErr = "Insufficient permissions for stacks"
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

		org := config.OrganizationConfig{Name: "denied-org", ID: "org-denied-01", APIURL: ts.URL}
		client := newTestClient(t, ts.URL, org.EffectiveName(), clk)
		job := coll.Job(org, client, stacks.WithJobMaxJitter(scheduler.NoJitter))
		if job.Class != scheduler.ClassDetail {
			t.Fatalf("job.Class = %q, want %q", job.Class, scheduler.ClassDetail)
		}
		if job.Interval != stacks.DefaultInterval {
			t.Fatalf("job.Interval = %v, want %v", job.Interval, stacks.DefaultInterval)
		}
		if err := sched.Register(job); err != nil {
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

		rv := store.ReadAt(clk.Now())
		if len(rv.Partitions) != 1 || rv.Partitions[0].Coverage != snapshot.CoverageDenied {
			t.Fatalf("expected CoverageDenied partition, got %+v", rv.Partitions)
		}
		for _, m := range []string{
			stacks.MetricStackCount,
			stacks.MetricStackDeploymentCount,
			stacks.MetricStackFailedStepCount,
			stacks.MetricStackDeploymentLatestAge,
			stacks.MetricStackResourceCount,
		} {
			if hasInstrument(rv.Gauges, m) {
				t.Fatalf("must not fabricate zero for %q when denied", m)
			}
		}

		// Restore access and advance 1h to capability recheck -> publishes explicit zeros for empty org.
		srv.mu.Lock()
		srv.stacksStatus = http.StatusOK
		srv.mu.Unlock()
		clk.Advance(1 * time.Hour)
		waitUntil(t, ctx, func() bool {
			st := sched.Stats()
			return st.Jobs[0].TotalSuccesses == 1 && st.Jobs[0].State == scheduler.JobStateIdle
		})

		rvHealthy := store.ReadAt(clk.Now())
		if rvHealthy.Partitions[0].Coverage != snapshot.CoverageHealthy {
			t.Fatalf("expected CoverageHealthy after recovery, got %q", rvHealthy.Partitions[0].Coverage)
		}
		assertGaugeValue(t, rvHealthy.Gauges, stacks.MetricStackCount, telemetry.ScopeOrganization, "org-denied-01", "", 0)
		assertGaugeValue(t, rvHealthy.Gauges, stacks.MetricStackResourceCount, telemetry.ScopeOrganization, "org-denied-01", "", 0)
	})

	t.Run("404 absent records CoverageUnavailable without fabricated zeros", func(t *testing.T) {
		clk := scheduler.NewFakeClock(now)
		srv := newSyntheticStacksServer("free-org", "org-free-01")
		srv.stacksStatus = http.StatusNotFound
		srv.stacksBodyErr = "Stacks is not available on this plan"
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

		org := config.OrganizationConfig{Name: "free-org", APIURL: ts.URL}
		client := newTestClient(t, ts.URL, org.EffectiveName(), clk)
		if _, err := coll.Collect(context.Background(), org, client); err == nil {
			t.Fatal("expected error for 404 unsupported stacks endpoint")
		}

		rv := store.ReadAt(now)
		if len(rv.Partitions) != 1 || rv.Partitions[0].Coverage != snapshot.CoverageUnavailable {
			t.Fatalf("expected CoverageUnavailable partition, got %+v", rv.Partitions)
		}
		if hasInstrument(rv.Gauges, stacks.MetricStackCount) || hasInstrument(rv.Gauges, stacks.MetricStackResourceCount) {
			t.Fatalf("must not fabricate zeros when stacks endpoint is unavailable (404)")
		}
	})

	t.Run("stacks-enabled false records CoverageUnavailable without fabricated zeros", func(t *testing.T) {
		clk := scheduler.NewFakeClock(now)
		srv := newSyntheticStacksServer("disabled-org", "org-disabled-01")
		disabled := false
		srv.stacksEnabled = &disabled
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

		org := config.OrganizationConfig{Name: "disabled-org", APIURL: ts.URL}
		client := newTestClient(t, ts.URL, org.EffectiveName(), clk)
		if _, err := coll.Collect(context.Background(), org, client); err == nil {
			t.Fatal("expected error when stacks-enabled is false")
		}
		rv := store.ReadAt(now)
		if len(rv.Partitions) != 1 || rv.Partitions[0].Coverage != snapshot.CoverageUnavailable {
			t.Fatalf("expected CoverageUnavailable, got %+v", rv.Partitions)
		}
		if hasInstrument(rv.Gauges, stacks.MetricStackCount) {
			t.Fatalf("must not fabricate zeros when stacks-enabled is false")
		}
	})

	t.Run("inventory capability stacks-enabled false short-circuits with CoverageUnavailable", func(t *testing.T) {
		clk := scheduler.NewFakeClock(now)
		srv := newSyntheticStacksServer("inv-disabled", "org-inv-disabled")
		ts := httptest.NewServer(srv)
		defer ts.Close()

		cat := extendedCatalogue(t)
		store, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
		if err != nil {
			t.Fatalf("NewStore: %v", err)
		}
		prov := staticInventoryProvider{
			snaps: map[string]inventory.OrgInventory{
				"inv-disabled": {
					OrganizationName: "inv-disabled",
					OrganizationID:   "org-inv-disabled",
					Host:             strings.TrimPrefix(ts.URL, "http://"),
					Capabilities:     map[string]bool{"stacks-enabled": false},
				},
			},
		}
		coll, err := stacks.NewCollector(stacks.Config{
			Writer:    store,
			Inventory: prov,
			Catalogue: cat,
			Clock:     clk.Now,
		})
		if err != nil {
			t.Fatalf("NewCollector: %v", err)
		}

		org := config.OrganizationConfig{Name: "inv-disabled", APIURL: ts.URL}
		client := newTestClient(t, ts.URL, org.EffectiveName(), clk)
		if _, err := coll.Collect(context.Background(), org, client); err == nil {
			t.Fatal("expected error when inventory capabilities disable stacks")
		}
		rv := store.ReadAt(now)
		if len(rv.Partitions) != 1 || rv.Partitions[0].Coverage != snapshot.CoverageUnavailable {
			t.Fatalf("expected CoverageUnavailable, got %+v", rv.Partitions)
		}
	})

	t.Run("supported empty org publishes explicit zero rollups with CoverageHealthy", func(t *testing.T) {
		clk := scheduler.NewFakeClock(now)
		srv := newSyntheticStacksServer("empty-org", "org-empty-01")
		enabled := true
		srv.stacksEnabled = &enabled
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

		org := config.OrganizationConfig{Name: "empty-org", APIURL: ts.URL}
		client := newTestClient(t, ts.URL, org.EffectiveName(), clk)
		summary, err := coll.Collect(context.Background(), org, client)
		if err != nil {
			t.Fatalf("Collect(empty-org): %v", err)
		}
		if summary.Coverage != snapshot.CoverageHealthy || summary.StackCount != 0 || summary.AvailableResourceTotal == nil || *summary.AvailableResourceTotal != 0 {
			t.Fatalf("unexpected empty-org summary: %+v", summary)
		}

		rv := store.ReadAt(now)
		if len(rv.Partitions) != 1 || rv.Partitions[0].Coverage != snapshot.CoverageHealthy {
			t.Fatalf("expected CoverageHealthy, got %+v", rv.Partitions)
		}
		assertGaugeValue(t, rv.Gauges, stacks.MetricStackCount, telemetry.ScopeOrganization, "org-empty-01", "", 0)
		assertGaugeValue(t, rv.Gauges, stacks.MetricStackResourceCount, telemetry.ScopeOrganization, "org-empty-01", "", 0)
		assertGaugeValue(t, rv.Gauges, stacks.MetricStackFailedStepCount, telemetry.ScopeOrganization, "org-empty-01", "", 0)
		assertGaugeValueWithAttrs(t, rv.Gauges, stacks.MetricStackDeploymentCount, telemetry.ScopeOrganization, "org-empty-01", "", 0,
			telemetry.Attribute{Key: telemetry.AttrOutcome, Value: telemetry.ValueUnknown},
			telemetry.Attribute{Key: telemetry.AttrStatus, Value: telemetry.ValueUnknown},
		)
		if hasInstrument(rv.Gauges, stacks.MetricStackDeploymentLatestAge) {
			t.Fatal("expected latest deployment age to be omitted when 0 deployments exist")
		}
	})
}

func TestBuiltinFixtureServerIntegration(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)

	_, ts, err := fixture.StartTestServer(fixture.Options{
		Clock:       clk,
		ValidTokens: []string{"synthetic-stacks-token"},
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
	coll, err := stacks.NewCollector(stacks.Config{Writer: store, Catalogue: cat, Clock: clk.Now})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	// example-org has stk-ex-01 (resource-count=24), sub-routes absent on fixture server -> CoveragePartial, no fabricated 0 deployments.
	orgEx := config.OrganizationConfig{Name: "example-org", APIURL: ts.URL}
	sumEx, err := coll.Collect(context.Background(), orgEx, newTestClient(t, ts.URL, orgEx.EffectiveName(), clk))
	if err != nil {
		t.Fatalf("Collect(example-org): %v", err)
	}
	if sumEx.Coverage != snapshot.CoveragePartial || sumEx.StackCount != 1 || sumEx.AvailableResourceTotal == nil || *sumEx.AvailableResourceTotal != 24 {
		t.Fatalf("unexpected example-org summary: %+v", sumEx)
	}

	// sandbox-org has 0 stacks -> CoverageHealthy, explicit 0s.
	orgSbx := config.OrganizationConfig{Name: "sandbox-org", APIURL: ts.URL}
	sumSbx, err := coll.Collect(context.Background(), orgSbx, newTestClient(t, ts.URL, orgSbx.EffectiveName(), clk))
	if err != nil {
		t.Fatalf("Collect(sandbox-org): %v", err)
	}
	if sumSbx.Coverage != snapshot.CoverageHealthy || sumSbx.StackCount != 0 {
		t.Fatalf("unexpected sandbox-org summary: %+v", sumSbx)
	}

	rv := store.ReadAt(now)
	assertGaugeValue(t, rv.Gauges, stacks.MetricStackCount, telemetry.ScopeOrganization, "org-example-01", "", 1)
	assertGaugeValue(t, rv.Gauges, stacks.MetricStackResourceCount, telemetry.ScopeOrganization, "org-example-01", "", 24)
	assertGaugeValue(t, rv.Gauges, stacks.MetricStackCount, telemetry.ScopeOrganization, "org-sandbox-02", "", 0)
}

func TestTransientFailurePreservesPriorHealthyGeneration(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)

	srv := newSyntheticStacksServer("flaky-org", "org-flaky-01")
	srv.stacks = []jsonResource{
		{ID: "stk-1", Type: "stacks", Attributes: map[string]any{"resource-count": 12}},
	}
	srv.configs["stk-1"] = []jsonResource{
		{ID: "sc-1", Type: "stack-configurations", Attributes: map[string]any{"status": "completed"}},
	}
	srv.groups["sc-1"] = []jsonResource{
		{ID: "sdg-1", Type: "stack-deployment-groups", Attributes: map[string]any{"status": "succeeded"}},
	}
	srv.runs["sdg-1"] = []jsonResource{
		{ID: "sdr-1", Type: "stack-deployment-runs", Attributes: map[string]any{"status": "succeeded", "succeeded-at": "2026-12-12T11:50:00Z"}},
	}
	srv.steps["sdr-1"] = []jsonResource{
		{ID: "sds-1", Type: "stack-deployment-steps", Attributes: map[string]any{"status": "completed"}},
	}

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

	org := config.OrganizationConfig{Name: "flaky-org", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk)

	if _, err := coll.Collect(context.Background(), org, client); err != nil {
		t.Fatalf("tick 1 Collect: %v", err)
	}

	// Inject 500 on sub-resources and advance 30m: prior healthy gauges must remain intact.
	srv.mu.Lock()
	srv.subFailStatus = http.StatusInternalServerError
	srv.mu.Unlock()
	clk.Advance(30 * time.Minute)

	if _, err := coll.Collect(context.Background(), org, client); err == nil {
		t.Fatal("expected error on 500 sub-resource fault")
	}

	rv := store.ReadAt(clk.Now())
	if len(rv.Partitions) != 1 || rv.Partitions[0].Coverage != snapshot.CoverageUnavailable {
		t.Fatalf("expected CoverageUnavailable after transient failure, got %+v", rv.Partitions)
	}
	assertGaugeValue(t, rv.Gauges, stacks.MetricStackCount, telemetry.ScopeOrganization, "org-flaky-01", "", 1)
	assertGaugeValue(t, rv.Gauges, stacks.MetricStackResourceCount, telemetry.ScopeOrganization, "org-flaky-01", "", 12)
}

func TestSubResourceDenialGatesDeploymentAndStepGauges(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)

	t.Run("configs 200 but deployment groups 403 omits deployment and failed step gauges", func(t *testing.T) {
		clk := scheduler.NewFakeClock(now)
		srv := newSyntheticStacksServer("grp-denied-org", "org-grp-denied-01")
		srv.stacks = []jsonResource{
			{
				ID:         "stk-1",
				Type:       "stacks",
				Attributes: map[string]any{"resource-count": 15},
				Relationships: map[string]any{
					"project": map[string]any{"data": map[string]any{"id": "prj-1", "type": "projects"}},
				},
			},
		}
		srv.configs["stk-1"] = []jsonResource{
			{ID: "sc-1", Type: "stack-configurations", Attributes: map[string]any{"status": "completed"}},
		}
		srv.pathStatuses["/api/v2/stack-configurations/sc-1/stack-deployment-groups"] = http.StatusForbidden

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

		org := config.OrganizationConfig{Name: "grp-denied-org", APIURL: ts.URL}
		summary, err := coll.Collect(context.Background(), org, newTestClient(t, ts.URL, org.EffectiveName(), clk))
		if err != nil {
			t.Fatalf("Collect: %v", err)
		}
		if summary.Coverage != snapshot.CoveragePartial {
			t.Fatalf("summary.Coverage = %q, want partial", summary.Coverage)
		}

		rv := store.ReadAt(now)
		assertGaugeValue(t, rv.Gauges, stacks.MetricStackCount, telemetry.ScopeOrganization, "org-grp-denied-01", "", 1)
		assertGaugeValue(t, rv.Gauges, stacks.MetricStackResourceCount, telemetry.ScopeOrganization, "org-grp-denied-01", "", 15)
		for _, omitted := range []string{
			stacks.MetricStackDeploymentCount,
			stacks.MetricStackDeploymentLatestAge,
			stacks.MetricStackFailedStepCount,
		} {
			if hasInstrument(rv.Gauges, omitted) {
				t.Fatalf("must not fabricate %q when deployment groups returned 403", omitted)
			}
		}
	})

	t.Run("configs and groups 200 but deployment runs 403 omits deployment and failed step gauges", func(t *testing.T) {
		clk := scheduler.NewFakeClock(now)
		srv := newSyntheticStacksServer("runs-denied-org", "org-runs-denied-01")
		srv.stacks = []jsonResource{
			{
				ID:         "stk-1",
				Type:       "stacks",
				Attributes: map[string]any{"resource-count": 9},
				Relationships: map[string]any{
					"project": map[string]any{"data": map[string]any{"id": "prj-1", "type": "projects"}},
				},
			},
		}
		srv.configs["stk-1"] = []jsonResource{
			{ID: "sc-1", Type: "stack-configurations", Attributes: map[string]any{"status": "completed"}},
		}
		srv.groups["sc-1"] = []jsonResource{
			{ID: "sdg-1", Type: "stack-deployment-groups", Attributes: map[string]any{"status": "failed"}},
		}
		srv.pathStatuses["/api/v2/stack-deployment-groups/sdg-1/stack-deployment-runs"] = http.StatusForbidden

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

		org := config.OrganizationConfig{Name: "runs-denied-org", APIURL: ts.URL}
		summary, err := coll.Collect(context.Background(), org, newTestClient(t, ts.URL, org.EffectiveName(), clk))
		if err != nil {
			t.Fatalf("Collect: %v", err)
		}
		if summary.Coverage != snapshot.CoveragePartial {
			t.Fatalf("summary.Coverage = %q, want partial", summary.Coverage)
		}

		rv := store.ReadAt(now)
		assertGaugeValue(t, rv.Gauges, stacks.MetricStackCount, telemetry.ScopeOrganization, "org-runs-denied-01", "", 1)
		assertGaugeValue(t, rv.Gauges, stacks.MetricStackResourceCount, telemetry.ScopeOrganization, "org-runs-denied-01", "", 9)
		for _, omitted := range []string{
			stacks.MetricStackDeploymentCount,
			stacks.MetricStackDeploymentLatestAge,
			stacks.MetricStackFailedStepCount,
		} {
			if hasInstrument(rv.Gauges, omitted) {
				t.Fatalf("must not fabricate %q when deployment runs returned 403", omitted)
			}
		}
	})

	t.Run("runs 200 but deployment steps 403 omits failed steps while keeping deployment metrics", func(t *testing.T) {
		clk := scheduler.NewFakeClock(now)
		srv := newSyntheticStacksServer("steps-denied-org", "org-steps-denied-01")
		srv.stacks = []jsonResource{
			{
				ID:         "stk-ok",
				Type:       "stacks",
				Attributes: map[string]any{"resource-count": 10},
				Relationships: map[string]any{
					"project": map[string]any{"data": map[string]any{"id": "prj-ok", "type": "projects"}},
				},
			},
			{
				ID:         "stk-denied-steps",
				Type:       "stacks",
				Attributes: map[string]any{"resource-count": 5},
				Relationships: map[string]any{
					"project": map[string]any{"data": map[string]any{"id": "prj-denied", "type": "projects"}},
				},
			},
		}
		srv.configs["stk-ok"] = []jsonResource{
			{ID: "sc-ok", Type: "stack-configurations", Attributes: map[string]any{"status": "completed"}},
		}
		srv.groups["sc-ok"] = []jsonResource{
			{ID: "sdg-ok", Type: "stack-deployment-groups", Attributes: map[string]any{"status": "succeeded"}},
		}
		srv.runs["sdg-ok"] = []jsonResource{
			{ID: "sdr-ok", Type: "stack-deployment-runs", Attributes: map[string]any{"status": "succeeded", "succeeded-at": "2026-12-12T11:50:00Z"}},
		}
		srv.steps["sdr-ok"] = []jsonResource{
			{ID: "sds-ok", Type: "stack-deployment-steps", Attributes: map[string]any{"status": "completed"}},
		}

		srv.configs["stk-denied-steps"] = []jsonResource{
			{ID: "sc-denied", Type: "stack-configurations", Attributes: map[string]any{"status": "completed"}},
		}
		srv.groups["sc-denied"] = []jsonResource{
			{ID: "sdg-denied", Type: "stack-deployment-groups", Attributes: map[string]any{"status": "failed"}},
		}
		srv.runs["sdg-denied"] = []jsonResource{
			{ID: "sdr-denied", Type: "stack-deployment-runs", Attributes: map[string]any{"status": "failed", "failed-at": "2026-12-12T11:55:00Z"}},
		}
		srv.pathStatuses["/api/v2/stack-deployment-runs/sdr-denied/stack-deployment-steps"] = http.StatusForbidden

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

		org := config.OrganizationConfig{Name: "steps-denied-org", APIURL: ts.URL}
		client := newTestClient(t, ts.URL, org.EffectiveName(), clk)
		summary, err := coll.Collect(context.Background(), org, client)
		if err != nil {
			t.Fatalf("Collect: %v", err)
		}
		if summary.Coverage != snapshot.CoveragePartial {
			t.Fatalf("summary.Coverage = %q, want partial", summary.Coverage)
		}

		rv := store.ReadAt(now)
		// Deployment counts and latest age are complete across both projects and org.
		assertGaugeValueWithAttrs(t, rv.Gauges, stacks.MetricStackDeploymentCount, telemetry.ScopeOrganization, "org-steps-denied-01", "", 1,
			telemetry.Attribute{Key: telemetry.AttrOutcome, Value: "succeeded"},
			telemetry.Attribute{Key: telemetry.AttrStatus, Value: "succeeded"},
		)
		assertGaugeValueWithAttrs(t, rv.Gauges, stacks.MetricStackDeploymentCount, telemetry.ScopeOrganization, "org-steps-denied-01", "", 1,
			telemetry.Attribute{Key: telemetry.AttrOutcome, Value: "failed"},
			telemetry.Attribute{Key: telemetry.AttrStatus, Value: "failed"},
		)
		assertGaugeValue(t, rv.Gauges, stacks.MetricStackDeploymentLatestAge, telemetry.ScopeOrganization, "org-steps-denied-01", "", 300)

		// prj-ok has readable steps -> emits failed_step.count = 0.
		assertGaugeValue(t, rv.Gauges, stacks.MetricStackFailedStepCount, telemetry.ScopeProject, "org-steps-denied-01", "prj-ok", 0)

		// Org scope and prj-denied had denied steps -> failed_step.count MUST be omitted.
		for _, g := range rv.Gauges {
			if g.Instrument != stacks.MetricStackFailedStepCount {
				continue
			}
			if g.Scope == telemetry.ScopeOrganization {
				t.Fatalf("must not publish org-scoped failed_step.count when a run's steps returned 403: %+v", g)
			}
			if g.Scope == telemetry.ScopeProject && g.ProjectID == "prj-denied" {
				t.Fatalf("must not publish prj-denied failed_step.count when its steps returned 403: %+v", g)
			}
		}

		srv.mu.Lock()
		delete(srv.pathStatuses, "/api/v2/stack-deployment-runs/sdr-denied/stack-deployment-steps")
		srv.steps["sdr-denied"] = []jsonResource{
			{ID: "sds-recovered", Type: "stack-deployment-steps", Attributes: map[string]any{"status": "failed"}},
		}
		srv.mu.Unlock()

		recovered, err := coll.Collect(context.Background(), org, client)
		if err != nil {
			t.Fatalf("Collect after restoring step access: %v", err)
		}
		if recovered.Coverage != snapshot.CoverageHealthy {
			t.Fatalf("coverage after restoring step access = %q, want healthy", recovered.Coverage)
		}
		gauges := store.ReadAt(now).Gauges
		assertGaugeValue(t, gauges, stacks.MetricStackFailedStepCount, telemetry.ScopeOrganization, "org-steps-denied-01", "", 1)
		assertGaugeValue(t, gauges, stacks.MetricStackFailedStepCount, telemetry.ScopeProject, "org-steps-denied-01", "prj-denied", 1)
	})
}

func TestStrictExclusionOfDiagnosticsOutputsAndStateContent(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)

	canaries := []string{
		"CANARY_DIAG_DETAIL_9001",
		"CANARY_DIAG_SUMMARY_9002",
		"CANARY_OUTPUT_VALUE_9003",
		"CANARY_STATE_CONTENT_9004",
		"CANARY_PLAN_JSON_9005",
		"CANARY_FREE_DESC_9006",
		"CANARY_EVENT_URL_9007",
		"CANARY_STEP_ERROR_9008",
	}

	srv := newSyntheticStacksServer("canary-org", "org-canary-01")
	srv.stacks = []jsonResource{
		{
			ID:   "stk-c1",
			Type: "stacks",
			Attributes: map[string]any{
				"name":           "secret-stack-name",
				"description":    canaries[5],
				"resource-count": 7,
				"vcs-repo":       map[string]any{"identifier": "private-org/secret-repo"},
			},
			Relationships: map[string]any{
				"project":                 map[string]any{"data": map[string]any{"id": "prj-canary-01", "type": "projects"}},
				"stack-published-outputs": map[string]any{"links": map[string]any{"related": "/api/v2/stacks/stk-c1/latest-output-summary"}},
			},
		},
	}
	srv.configs["stk-c1"] = []jsonResource{
		{
			ID:   "sc-c1",
			Type: "stack-configurations",
			Attributes: map[string]any{
				"status":                     "completed",
				"preparing-event-stream-url": canaries[6],
				"diagnostics":                canaries[0],
				"outputs":                    canaries[2],
			},
			Relationships: map[string]any{
				"stack-diagnostics":       map[string]any{"links": map[string]any{"related": "/api/v2/stack-configurations/sc-c1/stack-diagnostics"}},
				"stack-published-outputs": map[string]any{"links": map[string]any{"related": "/api/v2/stack-configurations/sc-c1/stack-published-outputs"}},
			},
		},
	}
	srv.groups["sc-c1"] = []jsonResource{
		{
			ID:         "sdg-c1",
			Type:       "stack-deployment-groups",
			Attributes: map[string]any{"status": "failed", "summary": canaries[1]},
		},
	}
	srv.runs["sdg-c1"] = []jsonResource{
		{
			ID:   "sdr-c1",
			Type: "stack-deployment-runs",
			Attributes: map[string]any{
				"status":        "failed",
				"failed-at":     "2026-12-12T11:50:00Z",
				"plan":          canaries[4],
				"state":         canaries[3],
				"output-values": canaries[2],
			},
		},
	}
	srv.steps["sdr-c1"] = []jsonResource{
		{
			ID:   "sds-c1",
			Type: "stack-deployment-steps",
			Attributes: map[string]any{
				"status":        "failed",
				"detail":        canaries[0],
				"diags":         canaries[1],
				"error":         canaries[7],
				"state-content": canaries[3],
				"current-value": canaries[2],
			},
			Relationships: map[string]any{
				"stack-diagnostics": map[string]any{"links": map[string]any{"related": "/api/v2/stack-deployment-steps/sds-c1/stack-diagnostics"}},
				"artifacts":         map[string]any{"links": map[string]any{"related": "/api/v2/stack-deployment-steps/sds-c1/artifacts"}},
			},
		},
	}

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

	org := config.OrganizationConfig{Name: "canary-org", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk)
	if _, err := coll.Collect(context.Background(), org, client); err != nil {
		t.Fatalf("Collect: %v", err)
	}

	if hits := srv.forbiddenHits.Load(); hits != 0 {
		t.Fatalf("collector hit %d forbidden diagnostics/output/artifact paths", hits)
	}

	// Verify transport route guard still blocks every sensitive stack endpoint.
	blockedPaths := []string{
		"/api/v2/stack-configurations/sc-c1/stack-diagnostics",
		"/api/v2/stack-configurations/sc-c1/stack-published-outputs",
		"/api/v2/stack-deployment-steps/sds-c1/stack-diagnostics",
		"/api/v2/stack-deployment-steps/sds-c1/artifacts",
		"/api/v2/stacks/stk-c1/latest-output-summary",
		"/api/v2/stack-states/st-1/description",
	}
	for _, bp := range blockedPaths {
		if _, ok := transport.MatchApprovedRoute(transport.AuthScopeAPI, bp); ok {
			t.Errorf("sensitive stack path %q must NOT be approved in transport routes", bp)
		}
	}

	// Verify zero canaries anywhere in observations, attributes, Prometheus output, or partition errors.
	rv := store.ReadAt(now)
	var b strings.Builder
	for _, g := range rv.Gauges {
		if err := cat.ValidateObservation(g); err != nil {
			t.Fatalf("ValidateObservation(%s): %v", g.Instrument, err)
		}
		for _, a := range g.AllAttributes() {
			if telemetry.IsForbiddenAttributeKey(a.Key) {
				t.Fatalf("forbidden attribute key %q on %s", a.Key, g.Instrument)
			}
			b.WriteString(a.Key)
			b.WriteByte('=')
			b.WriteString(a.Value)
			b.WriteByte(' ')
		}
	}
	for _, p := range rv.Partitions {
		b.WriteString(p.LastError)
	}
	promColl, err := promexporter.NewCollector(store)
	if err != nil {
		t.Fatalf("promexporter.NewCollector: %v", err)
	}
	reg, err := promexporter.NewRegistry(promColl)
	if err != nil {
		t.Fatalf("promexporter.NewRegistry: %v", err)
	}
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("reg.Gather: %v", err)
	}
	for _, mf := range mfs {
		b.WriteString(mf.String())
	}

	serialized := b.String()
	for _, canary := range canaries {
		if strings.Contains(serialized, canary) {
			t.Fatalf("sensitive canary %q leaked into telemetry output", canary)
		}
	}
	if strings.Contains(serialized, "secret-stack-name") || strings.Contains(serialized, "secret-repo") {
		t.Fatalf("stack name or vcs repo leaked into telemetry output")
	}

	// Also verify malformed decode errors do not leak attribute content.
	srv.mu.Lock()
	srv.stacks[0].Attributes["resource-count"] = "CANARY_BAD_TYPE_NOT_INT"
	srv.mu.Unlock()
	_, malErr := coll.Collect(context.Background(), org, client)
	if malErr == nil {
		t.Fatal("expected malformed decode error")
	}
	if strings.Contains(malErr.Error(), "CANARY_BAD_TYPE_NOT_INT") {
		t.Fatalf("malformed error leaked payload string: %v", malErr)
	}
}

func TestConcurrencyAndDefaultCatalogueInit(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)

	srv := newSyntheticStacksServer("conc-org", "org-conc-01")
	srv.stacks = []jsonResource{
		{ID: "stk-1", Type: "stacks", Attributes: map[string]any{"resource-count": 5}},
	}
	srv.configs["stk-1"] = []jsonResource{
		{ID: "sc-1", Type: "stack-configurations", Attributes: map[string]any{"status": "completed"}},
	}
	srv.groups["sc-1"] = []jsonResource{
		{ID: "sdg-1", Type: "stack-deployment-groups", Attributes: map[string]any{"status": "succeeded"}},
	}
	srv.runs["sdg-1"] = []jsonResource{
		{ID: "sdr-1", Type: "stack-deployment-runs", Attributes: map[string]any{"status": "succeeded", "succeeded-at": "2026-12-12T11:58:00Z"}},
	}
	srv.steps["sdr-1"] = []jsonResource{
		{ID: "sds-1", Type: "stack-deployment-steps", Attributes: map[string]any{"status": "completed"}},
	}

	ts := httptest.NewServer(srv)
	defer ts.Close()

	// Verify ExtendCatalogue is idempotent and NewCollector works with default extended catalogue.
	cat, err := stacks.ExtendCatalogue(nil)
	if err != nil {
		t.Fatalf("ExtendCatalogue(nil): %v", err)
	}
	cat2, err := stacks.ExtendCatalogue(cat)
	if err != nil {
		t.Fatalf("ExtendCatalogue(cat): %v", err)
	}
	if len(cat2.Instruments()) != len(cat.Instruments()) {
		t.Fatalf("ExtendCatalogue was not idempotent")
	}

	store, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	coll, err := stacks.NewCollector(stacks.Config{Writer: store, Clock: clk.Now})
	if err != nil {
		t.Fatalf("NewCollector with default stacks catalogue: %v", err)
	}

	org := config.OrganizationConfig{Name: "conc-org", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk)

	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 3 {
				if _, err := coll.Collect(context.Background(), org, client); err != nil {
					t.Errorf("concurrent Collect: %v", err)
				}
			}
		}()
	}
	wg.Wait()
}

func TestIncludeDeploymentsOptInAndBoundedMetrics(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)

	srv := newSyntheticStacksServer("deploy-org", "org-deploy-01")
	srv.pageSize = 1 // Exercise pagination across stack-deployments and stack-deployment-runs.
	enabled := true
	srv.stacksEnabled = &enabled

	srv.stacks = []jsonResource{
		{
			ID:   "stk-a",
			Type: "stacks",
			Attributes: map[string]any{
				"resource-count": 10,
			},
			Relationships: map[string]any{
				"project": map[string]any{"data": map[string]any{"id": "prj-a", "type": "projects"}},
			},
		},
		{
			ID:   "stk-b",
			Type: "stacks",
			Attributes: map[string]any{
				"resource-count": 6,
			},
			Relationships: map[string]any{
				"project": map[string]any{"data": map[string]any{"id": "prj-b", "type": "projects"}},
			},
		},
	}

	srv.deployments["stk-a"] = []jsonResource{
		{ID: "sd-a-prod", Type: "stack-deployments", Attributes: map[string]any{"name": "prod", "branch": "main", "group-name": "grp-prod"}},
		{ID: "sd-a-stg", Type: "stack-deployments", Attributes: map[string]any{"name": "staging", "branch": "release/v1", "group-name": "grp-stg"}},
	}
	srv.deployments["stk-b"] = []jsonResource{
		{ID: "sd-b-dev", Type: "stack-deployments", Attributes: map[string]any{"name": "dev", "branch": "feature/x", "group-name": "grp-dev"}},
	}

	srv.directRuns["stk-a/prod"] = []jsonResource{
		{ID: "sdr-p1", Type: "stack-deployment-runs", Attributes: map[string]any{"status": "succeeded"}},
		{ID: "sdr-p2", Type: "stack-deployment-runs", Attributes: map[string]any{"status": "deploying-pending-operator"}},
	}
	srv.directRuns["stk-a/staging"] = []jsonResource{
		{ID: "sdr-s1", Type: "stack-deployment-runs", Attributes: map[string]any{"status": "pre-deploying-pending-operator"}},
		{ID: "sdr-s2", Type: "stack-deployment-runs", Attributes: map[string]any{"status": "pending_approval"}},
	}
	srv.directRuns["stk-b/dev"] = []jsonResource{
		{ID: "sdr-d1", Type: "stack-deployment-runs", Attributes: map[string]any{"status": "failed"}},
		{ID: "sdr-d2", Type: "stack-deployment-runs", Attributes: map[string]any{"status": "brand_new_upstream_state"}},
	}

	ts := httptest.NewServer(srv)
	defer ts.Close()

	cat := extendedCatalogue(t)
	org := config.OrganizationConfig{Name: "deploy-org", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk)

	// 1. Default IncludeDeployments=false does not touch direct deployment endpoints.
	storeOff, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore(off): %v", err)
	}
	collOff, err := stacks.NewCollector(stacks.Config{Writer: storeOff, Catalogue: cat, Clock: clk.Now})
	if err != nil {
		t.Fatalf("NewCollector(off): %v", err)
	}
	sumOff, err := collOff.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect(off): %v", err)
	}
	if sumOff.DirectDeploymentCount != nil || sumOff.DirectDeploymentRunCount != nil || sumOff.PendingApprovalCount != nil {
		t.Fatalf("expected nil direct deployment summary counts when IncludeDeployments=false, got %+v", sumOff)
	}
	rvOff := storeOff.ReadAt(now)
	for _, m := range []string{stacks.MetricStackDeploymentsCount, stacks.MetricStackDeploymentRunCount, stacks.MetricStackPendingApprovalCount} {
		if hasInstrument(rvOff.Gauges, m) {
			t.Fatalf("unexpected metric %q when IncludeDeployments=false", m)
		}
	}

	// 2. IncludeDeployments=true collects deployments, run statuses, and pending approvals.
	storeOn, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore(on): %v", err)
	}
	collOn, err := stacks.NewCollector(stacks.Config{
		Writer:             storeOn,
		Catalogue:          cat,
		PageSize:           1,
		IncludeDeployments: true,
		Clock:              clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector(on): %v", err)
	}
	sumOn, err := collOn.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect(on): %v", err)
	}
	if sumOn.Coverage != snapshot.CoverageHealthy {
		t.Fatalf("sumOn.Coverage = %q, want healthy", sumOn.Coverage)
	}
	if sumOn.DirectDeploymentCount == nil || *sumOn.DirectDeploymentCount != 3 {
		t.Fatalf("DirectDeploymentCount = %v, want 3", sumOn.DirectDeploymentCount)
	}
	if sumOn.DirectDeploymentRunCount == nil || *sumOn.DirectDeploymentRunCount != 6 {
		t.Fatalf("DirectDeploymentRunCount = %v, want 6", sumOn.DirectDeploymentRunCount)
	}
	if sumOn.PendingApprovalCount == nil || *sumOn.PendingApprovalCount != 3 {
		t.Fatalf("PendingApprovalCount = %v, want 3", sumOn.PendingApprovalCount)
	}

	rv := storeOn.ReadAt(now)
	assertGaugeValue(t, rv.Gauges, stacks.MetricStackDeploymentsCount, telemetry.ScopeOrganization, "org-deploy-01", "", 3)
	assertGaugeValue(t, rv.Gauges, stacks.MetricStackDeploymentsCount, telemetry.ScopeProject, "org-deploy-01", "prj-a", 2)
	assertGaugeValue(t, rv.Gauges, stacks.MetricStackDeploymentsCount, telemetry.ScopeProject, "org-deploy-01", "prj-b", 1)

	assertGaugeValue(t, rv.Gauges, stacks.MetricStackPendingApprovalCount, telemetry.ScopeOrganization, "org-deploy-01", "", 3)
	assertGaugeValue(t, rv.Gauges, stacks.MetricStackPendingApprovalCount, telemetry.ScopeProject, "org-deploy-01", "prj-a", 3)
	assertGaugeValue(t, rv.Gauges, stacks.MetricStackPendingApprovalCount, telemetry.ScopeProject, "org-deploy-01", "prj-b", 0)

	assertGaugeValueWithAttrs(t, rv.Gauges, stacks.MetricStackDeploymentRunCount, telemetry.ScopeOrganization, "org-deploy-01", "", 1,
		telemetry.Attribute{Key: telemetry.AttrStatus, Value: "succeeded"})
	assertGaugeValueWithAttrs(t, rv.Gauges, stacks.MetricStackDeploymentRunCount, telemetry.ScopeOrganization, "org-deploy-01", "", 1,
		telemetry.Attribute{Key: telemetry.AttrStatus, Value: "deploying_pending_operator"})
	assertGaugeValueWithAttrs(t, rv.Gauges, stacks.MetricStackDeploymentRunCount, telemetry.ScopeOrganization, "org-deploy-01", "", 1,
		telemetry.Attribute{Key: telemetry.AttrStatus, Value: "pre_deploying_pending_operator"})
	assertGaugeValueWithAttrs(t, rv.Gauges, stacks.MetricStackDeploymentRunCount, telemetry.ScopeOrganization, "org-deploy-01", "", 1,
		telemetry.Attribute{Key: telemetry.AttrStatus, Value: "pending_operator"})
	assertGaugeValueWithAttrs(t, rv.Gauges, stacks.MetricStackDeploymentRunCount, telemetry.ScopeOrganization, "org-deploy-01", "", 1,
		telemetry.Attribute{Key: telemetry.AttrStatus, Value: "failed"})
	assertGaugeValueWithAttrs(t, rv.Gauges, stacks.MetricStackDeploymentRunCount, telemetry.ScopeOrganization, "org-deploy-01", "", 1,
		telemetry.Attribute{Key: telemetry.AttrStatus, Value: telemetry.ValueUnknown})
	assertGaugeValueWithAttrs(t, rv.Gauges, stacks.MetricStackDeploymentRunCount, telemetry.ScopeProject, "org-deploy-01", "prj-b", 1,
		telemetry.Attribute{Key: telemetry.AttrStatus, Value: "failed"})

	// Verify Prometheus exposition and series budget checks include all new families.
	promColl, err := promexporter.NewCollector(storeOn)
	if err != nil {
		t.Fatalf("promexporter.NewCollector: %v", err)
	}
	reg, err := promexporter.NewRegistry(promColl)
	if err != nil {
		t.Fatalf("promexporter.NewRegistry: %v", err)
	}
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("reg.Gather: %v", err)
	}
	foundFamilies := make(map[string]bool)
	for _, mf := range mfs {
		foundFamilies[mf.GetName()] = true
	}
	for _, wantFamily := range []string{
		"hcp_terraform_stack_deployments_count",
		"hcp_terraform_stack_deployment_run_count",
		"hcp_terraform_stack_deployment_pending_approval_count",
	} {
		if !foundFamilies[wantFamily] {
			t.Fatalf("expected Prometheus family %q in reg.Gather()", wantFamily)
		}
	}

	budget := telemetry.DefaultBudgetProfile()
	budget.IncludeOptIn = true
	if _, err := cat.EstimateSeries(budget); err != nil {
		t.Fatalf("EstimateSeries: %v", err)
	}
}

func TestIncludeDeploymentsDegradesGracefullyOn403And404(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)

	for _, statusCode := range []int{http.StatusForbidden, http.StatusNotFound} {
		t.Run(fmt.Sprintf("deployments_%d_degrades_without_zeros", statusCode), func(t *testing.T) {
			clk := scheduler.NewFakeClock(now)
			srv := newSyntheticStacksServer("deg-org", "org-deg-01")
			srv.stacks = []jsonResource{
				{
					ID:         "stk-1",
					Type:       "stacks",
					Attributes: map[string]any{"resource-count": 12},
					Relationships: map[string]any{
						"project": map[string]any{"data": map[string]any{"id": "prj-1", "type": "projects"}},
					},
				},
			}
			srv.pathStatuses["/api/v2/stacks/stk-1/stack-deployments"] = statusCode

			ts := httptest.NewServer(srv)
			defer ts.Close()

			cat := extendedCatalogue(t)
			store, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
			if err != nil {
				t.Fatalf("NewStore: %v", err)
			}
			coll, err := stacks.NewCollector(stacks.Config{
				Writer:             store,
				Catalogue:          cat,
				IncludeDeployments: true,
				Clock:              clk.Now,
			})
			if err != nil {
				t.Fatalf("NewCollector: %v", err)
			}

			org := config.OrganizationConfig{Name: "deg-org", APIURL: ts.URL}
			summary, err := coll.Collect(context.Background(), org, newTestClient(t, ts.URL, org.EffectiveName(), clk))
			if err != nil {
				t.Fatalf("Collect: %v", err)
			}
			if summary.Coverage != snapshot.CoveragePartial {
				t.Fatalf("Coverage = %q, want partial", summary.Coverage)
			}
			if summary.DirectDeploymentCount != nil || summary.DirectDeploymentRunCount != nil || summary.PendingApprovalCount != nil {
				t.Fatalf("expected nil direct deployment counts on %d, got %+v", statusCode, summary)
			}

			rv := store.ReadAt(now)
			assertGaugeValue(t, rv.Gauges, stacks.MetricStackCount, telemetry.ScopeOrganization, "org-deg-01", "", 1)
			assertGaugeValue(t, rv.Gauges, stacks.MetricStackResourceCount, telemetry.ScopeOrganization, "org-deg-01", "", 12)
			for _, omitted := range []string{
				stacks.MetricStackDeploymentsCount,
				stacks.MetricStackDeploymentRunCount,
				stacks.MetricStackPendingApprovalCount,
			} {
				if hasInstrument(rv.Gauges, omitted) {
					t.Fatalf("must not fabricate %q when stack-deployments returned %d", omitted, statusCode)
				}
			}
		})
	}

	t.Run("partial_deployment_runs_403_keeps_deployments_count_and_healthy_project", func(t *testing.T) {
		clk := scheduler.NewFakeClock(now)
		srv := newSyntheticStacksServer("part-org", "org-part-01")
		srv.stacks = []jsonResource{
			{
				ID:         "stk-ok",
				Type:       "stacks",
				Attributes: map[string]any{"resource-count": 8},
				Relationships: map[string]any{
					"project": map[string]any{"data": map[string]any{"id": "prj-ok", "type": "projects"}},
				},
			},
			{
				ID:         "stk-denied",
				Type:       "stacks",
				Attributes: map[string]any{"resource-count": 4},
				Relationships: map[string]any{
					"project": map[string]any{"data": map[string]any{"id": "prj-denied", "type": "projects"}},
				},
			},
		}
		srv.deployments["stk-ok"] = []jsonResource{
			{ID: "sd-ok", Type: "stack-deployments", Attributes: map[string]any{"name": "prod"}},
		}
		srv.deployments["stk-denied"] = []jsonResource{
			{ID: "sd-den", Type: "stack-deployments", Attributes: map[string]any{"name": "restricted"}},
		}
		srv.directRuns["stk-ok/prod"] = []jsonResource{
			{ID: "sdr-ok", Type: "stack-deployment-runs", Attributes: map[string]any{"status": "deploying_pending_operator"}},
		}
		srv.pathStatuses["/api/v2/stacks/stk-denied/stack-deployments/restricted/stack-deployment-runs"] = http.StatusForbidden

		ts := httptest.NewServer(srv)
		defer ts.Close()

		cat := extendedCatalogue(t)
		store, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
		if err != nil {
			t.Fatalf("NewStore: %v", err)
		}
		coll, err := stacks.NewCollector(stacks.Config{
			Writer:             store,
			Catalogue:          cat,
			IncludeDeployments: true,
			Clock:              clk.Now,
		})
		if err != nil {
			t.Fatalf("NewCollector: %v", err)
		}

		org := config.OrganizationConfig{Name: "part-org", APIURL: ts.URL}
		summary, err := coll.Collect(context.Background(), org, newTestClient(t, ts.URL, org.EffectiveName(), clk))
		if err != nil {
			t.Fatalf("Collect: %v", err)
		}
		if summary.Coverage != snapshot.CoveragePartial {
			t.Fatalf("Coverage = %q, want partial", summary.Coverage)
		}
		if summary.DirectDeploymentCount == nil || *summary.DirectDeploymentCount != 2 {
			t.Fatalf("DirectDeploymentCount = %v, want 2", summary.DirectDeploymentCount)
		}
		if summary.DirectDeploymentRunCount != nil || summary.PendingApprovalCount != nil {
			t.Fatalf("expected nil org run/approval counts when a deployment runs read was 403")
		}

		rv := store.ReadAt(now)
		assertGaugeValue(t, rv.Gauges, stacks.MetricStackDeploymentsCount, telemetry.ScopeOrganization, "org-part-01", "", 2)
		assertGaugeValue(t, rv.Gauges, stacks.MetricStackPendingApprovalCount, telemetry.ScopeProject, "org-part-01", "prj-ok", 1)
		for _, g := range rv.Gauges {
			if g.Instrument != stacks.MetricStackDeploymentRunCount && g.Instrument != stacks.MetricStackPendingApprovalCount {
				continue
			}
			if g.Scope == telemetry.ScopeOrganization || g.ProjectID == "prj-denied" {
				t.Fatalf("must not fabricate %s for org or prj-denied on 403: %+v", g.Instrument, g)
			}
		}
	})
}

func TestIncludeDeploymentsAdversarialCanaries(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)

	canaries := []string{
		"CANARY_BRANCH_NAME_701",
		"CANARY_DEPLOY_NAME_702",
		"CANARY_GROUP_NAME_703",
		"CANARY_DEPLOY_PLAN_704",
		"CANARY_DEPLOY_STATE_705",
		"CANARY_DEPLOY_ERROR_706",
	}

	srv := newSyntheticStacksServer("canary-dep-org", "org-canary-dep-01")
	srv.stacks = []jsonResource{
		{
			ID:         "stk-c1",
			Type:       "stacks",
			Attributes: map[string]any{"resource-count": 3},
			Relationships: map[string]any{
				"project": map[string]any{"data": map[string]any{"id": "prj-c1", "type": "projects"}},
			},
		},
	}
	srv.deployments["stk-c1"] = []jsonResource{
		{
			ID:   "sd-c1",
			Type: "stack-deployments",
			Attributes: map[string]any{
				"name":        canaries[1],
				"branch":      canaries[0],
				"group-name":  canaries[2],
				"description": canaries[5],
			},
		},
	}
	srv.directRuns["stk-c1/"+canaries[1]] = []jsonResource{
		{
			ID:   "sdr-c1",
			Type: "stack-deployment-runs",
			Attributes: map[string]any{
				"status":      "deploying_pending_operator",
				"deployment":  canaries[1],
				"plan":        canaries[3],
				"state":       canaries[4],
				"error":       canaries[5],
				"description": canaries[2],
			},
		},
	}

	ts := httptest.NewServer(srv)
	defer ts.Close()

	cat := extendedCatalogue(t)
	store, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	coll, err := stacks.NewCollector(stacks.Config{
		Writer:             store,
		Catalogue:          cat,
		IncludeDeployments: true,
		Clock:              clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "canary-dep-org", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk)
	sum, err := coll.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}

	rv := store.ReadAt(now)
	var b strings.Builder
	for _, g := range rv.Gauges {
		if err := cat.ValidateObservation(g); err != nil {
			t.Fatalf("ValidateObservation(%s): %v", g.Instrument, err)
		}
		for _, a := range g.AllAttributes() {
			b.WriteString(a.Key)
			b.WriteByte('=')
			b.WriteString(a.Value)
			b.WriteByte(' ')
		}
	}
	for _, p := range rv.Partitions {
		b.WriteString(p.LastError)
	}
	sumJSON, _ := json.Marshal(sum)
	b.Write(sumJSON)

	serialized := b.String()
	for _, canary := range canaries {
		if strings.Contains(serialized, canary) {
			t.Fatalf("sensitive canary %q leaked into stacks telemetry or summary", canary)
		}
	}

	// Verify 500 error on stack-deployment-runs never leaks deployment name or upstream error detail.
	srv.mu.Lock()
	srv.pathStatuses["/api/v2/stacks/stk-c1/stack-deployments/"+canaries[1]+"/stack-deployment-runs"] = http.StatusInternalServerError
	srv.pathErrDetails["/api/v2/stacks/stk-c1/stack-deployments/"+canaries[1]+"/stack-deployment-runs"] = canaries[5]
	srv.mu.Unlock()

	_, err = coll.Collect(context.Background(), org, client)
	if err == nil {
		t.Fatal("expected error on 500 stack-deployment-runs")
	}
	for _, canary := range canaries {
		if strings.Contains(err.Error(), canary) {
			t.Fatalf("error string leaked canary %q: %v", canary, err)
		}
	}
}

type staticInventoryProvider struct {
	snaps map[string]inventory.OrgInventory
}

func (p staticInventoryProvider) Snapshot(orgName string) (inventory.OrgInventory, bool) {
	s, ok := p.snaps[orgName]
	if !ok {
		return inventory.OrgInventory{}, false
	}
	return s.Clone(), true
}

func hasInstrument(obs []telemetry.Observation, inst string) bool {
	for _, o := range obs {
		if o.Instrument == inst {
			return true
		}
	}
	return false
}

func assertGaugeValue(t *testing.T, obs []telemetry.Observation, inst string, scope telemetry.Scope, orgID, projectID string, want float64) {
	t.Helper()
	assertGaugeValueWithAttrs(t, obs, inst, scope, orgID, projectID, want)
}

func assertGaugeValueWithAttrs(t *testing.T, obs []telemetry.Observation, inst string, scope telemetry.Scope, orgID, projectID string, want float64, attrs ...telemetry.Attribute) {
	t.Helper()
	for _, o := range obs {
		if o.Instrument != inst || o.Scope != scope || o.OrganizationID != orgID || o.ProjectID != projectID {
			continue
		}
		if len(attrs) > 0 && !attrsEqual(o.Attributes, attrs) {
			continue
		}
		if o.Value != want {
			t.Fatalf("%s (%s org=%s proj=%s attrs=%+v) = %v, want %v", inst, scope, orgID, projectID, attrs, o.Value, want)
		}
		return
	}
	t.Fatalf("missing gauge %s (%s org=%s proj=%s attrs=%+v)", inst, scope, orgID, projectID, attrs)
}

func attrsEqual(a, b []telemetry.Attribute) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func waitUntil(t *testing.T, ctx context.Context, pred func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if pred() {
			return
		}
		if ctx.Err() != nil {
			t.Fatalf("context canceled waiting for condition: %v", ctx.Err())
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("timed out waiting for condition")
}

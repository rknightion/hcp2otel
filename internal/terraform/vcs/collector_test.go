package vcs_test

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
	"github.com/rknightion/hcp2otel/internal/terraform/vcs"
)

func newTestClient(t *testing.T, origin, orgName string, clk *scheduler.FakeClock) *transport.Client {
	t.Helper()
	c, err := transport.NewClient(transport.ClientConfig{
		Origin:       origin,
		Organization: orgName,
		Principal:    "vcs-reader",
		AuthScope:    transport.AuthScopeAPI,
		Token:        config.NewSecret("synthetic-vcs-token"),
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

func newTestStore(t *testing.T, clk *scheduler.FakeClock) (*snapshot.Store, *telemetry.Catalogue) {
	t.Helper()
	cat, err := vcs.ExtendCatalogue(telemetry.DefaultCatalogue())
	if err != nil {
		t.Fatalf("ExtendCatalogue: %v", err)
	}
	store, err := snapshot.NewStore(
		snapshot.WithClock(clk.Now),
		snapshot.WithCatalogue(cat),
	)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	return store, cat
}

type mockVCSServer struct {
	mu              sync.RWMutex
	orgName         string
	orgID           string
	vcsEvents       []map[string]any
	oauthClients    []map[string]any
	githubApps      []map[string]any
	pageSize        int
	statusOverrides map[string]int
	recordedMethods []string
	recordedPaths   []string
}

func newMockVCSServer(orgName, orgID string) *mockVCSServer {
	return &mockVCSServer{
		orgName:         orgName,
		orgID:           orgID,
		statusOverrides: make(map[string]int),
	}
}

func (m *mockVCSServer) setStatus(path string, status int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if status == 0 {
		delete(m.statusOverrides, path)
		return
	}
	m.statusOverrides[path] = status
}

func (m *mockVCSServer) requests() (methods []string, paths []string) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return slices.Clone(m.recordedMethods), slices.Clone(m.recordedPaths)
}

func (m *mockVCSServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	m.recordedMethods = append(m.recordedMethods, r.Method)
	m.recordedPaths = append(m.recordedPaths, r.URL.Path)
	if status, ok := m.statusOverrides[r.URL.Path]; ok {
		m.mu.Unlock()
		writeErr(w, status, "Injected Fault")
		return
	}
	orgName := m.orgName
	orgID := m.orgID
	vcsEvents := slices.Clone(m.vcsEvents)
	oauthClients := slices.Clone(m.oauthClients)
	githubApps := slices.Clone(m.githubApps)
	pageSize := m.pageSize
	m.mu.Unlock()

	if r.Method != http.MethodGet {
		writeErr(w, http.StatusMethodNotAllowed, "Only GET Allowed")
		return
	}

	switch r.URL.Path {
	case "/api/v2/organizations/" + orgName:
		w.Header().Set("Content-Type", "application/vnd.api+json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{
				"id":   orgName,
				"type": "organizations",
				"attributes": map[string]any{
					"external-id": orgID,
				},
			},
		})
	case "/api/v2/organizations/" + orgName + "/vcs-events":
		writePaginated(w, r, vcsEvents, pageSize)
	case "/api/v2/organizations/" + orgName + "/oauth-clients":
		if r.URL.Query().Get("show_affected_workspaces") != "true" {
			oauthClients = stripOAuthAffectedCounts(oauthClients)
		}
		writePaginated(w, r, oauthClients, pageSize)
	case "/api/v2/organizations/" + orgName + "/github-app-installations":
		writePaginated(w, r, githubApps, pageSize)
	default:
		writeErr(w, http.StatusNotFound, "Not Found")
	}
}

func stripOAuthAffectedCounts(items []map[string]any) []map[string]any {
	if len(items) == 0 {
		return nil
	}
	out := make([]map[string]any, len(items))
	for i, item := range items {
		cloned := maps.Clone(item)
		if attrs, ok := item["attributes"].(map[string]any); ok {
			clonedAttrs := maps.Clone(attrs)
			delete(clonedAttrs, "affected-workspaces-count")
			cloned["attributes"] = clonedAttrs
		}
		out[i] = cloned
	}
	return out
}

func writeErr(w http.ResponseWriter, status int, title string) {
	w.Header().Set("Content-Type", "application/vnd.api+json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"errors": []map[string]any{{
			"status": strconv.Itoa(status),
			"title":  title,
			"detail": title,
		}},
	})
}

func writePaginated(w http.ResponseWriter, r *http.Request, items []map[string]any, defaultPageSize int) {
	size := defaultPageSize
	if raw := r.URL.Query().Get("page[size]"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			size = n
		}
	}
	if size <= 0 {
		size = 20
	}
	page := 1
	if raw := r.URL.Query().Get("page[number]"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			page = n
		}
	}

	total := len(items)
	totalPages := 1
	if total > 0 {
		totalPages = (total + size - 1) / size
	}
	start := min((page-1)*size, total)
	end := min(start+size, total)

	var nextPage any
	if page < totalPages {
		nextPage = page + 1
	}

	pageItems := items[start:end]
	if pageItems == nil {
		pageItems = []map[string]any{}
	}

	w.Header().Set("Content-Type", "application/vnd.api+json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"data": pageItems,
		"meta": map[string]any{
			"pagination": map[string]any{
				"current-page": page,
				"next-page":    nextPage,
				"total-pages":  totalPages,
				"total-count":  total,
			},
		},
	})
}

type staticInventory struct {
	snaps map[string]inventory.OrgInventory
}

func (s staticInventory) Snapshot(orgName string) (inventory.OrgInventory, bool) {
	snap, ok := s.snaps[orgName]
	return snap, ok
}

func findGaugeValue(
	t *testing.T,
	gauges []telemetry.Observation,
	instrument string,
	wantAttrs map[string]string,
) (float64, bool) {
	t.Helper()
	for _, obs := range gauges {
		if obs.Instrument != instrument {
			continue
		}
		if obs.Scope != telemetry.ScopeOrganization {
			continue
		}
		matched := true
		for k, v := range wantAttrs {
			found := false
			for _, a := range obs.Attributes {
				if a.Key == k && a.Value == v {
					found = true
					break
				}
			}
			if !found {
				matched = false
				break
			}
		}
		if matched && len(obs.Attributes) == len(wantAttrs) {
			return obs.Value, true
		}
	}
	return 0, false
}

func gaugesForInstrument(gauges []telemetry.Observation, instrument string) []telemetry.Observation {
	var out []telemetry.Observation
	for _, obs := range gauges {
		if obs.Instrument == instrument {
			out = append(out, obs)
		}
	}
	return out
}

func TestExtraInstrumentsAndCatalogue(t *testing.T) {
	insts := vcs.ExtraInstruments()
	if len(insts) != 4 {
		t.Fatalf("ExtraInstruments() len = %d, want 4", len(insts))
	}

	cat, err := vcs.ExtendCatalogue(nil)
	if err != nil {
		t.Fatalf("ExtendCatalogue(nil): %v", err)
	}

	for _, inst := range insts {
		if inst.Collector != vcs.CollectorName {
			t.Errorf("instrument %q collector = %q, want %q", inst.Name, inst.Collector, vcs.CollectorName)
		}
		if !slices.Equal(inst.AllowedScopes, []telemetry.Scope{telemetry.ScopeOrganization}) {
			t.Errorf("instrument %q AllowedScopes = %v, want [organization]", inst.Name, inst.AllowedScopes)
		}
		for _, dim := range inst.Dimensions {
			if dim.Kind != telemetry.DimensionEnum {
				t.Errorf("instrument %q dim %q kind = %q, want enum", inst.Name, dim.Key, dim.Kind)
			}
			if !slices.Contains(dim.AllowedValues, telemetry.ValueUnknown) {
				t.Errorf("instrument %q dim %q missing ValueUnknown", inst.Name, dim.Key)
			}
			if telemetry.IsForbiddenAttributeKey(dim.Key) {
				t.Errorf("instrument %q dim %q is forbidden attribute key", inst.Name, dim.Key)
			}
		}
		if _, ok := cat.Lookup(inst.Name); !ok {
			t.Errorf("extended catalogue missing %q", inst.Name)
		}
	}
}

func TestNewCollectorValidationAndJobMetadata(t *testing.T) {
	clk := scheduler.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))

	if _, err := vcs.NewCollector(vcs.Config{}); err == nil {
		t.Fatal("expected error for nil writer")
	}

	plainStore, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	if _, err := vcs.NewCollector(vcs.Config{
		Writer:    plainStore,
		Catalogue: telemetry.DefaultCatalogue(),
	}); err == nil {
		t.Fatal("expected error when catalogue lacks vcs instruments")
	}

	store, cat := newTestStore(t, clk)
	for _, invalidCfg := range []vcs.Config{
		{Writer: store, Catalogue: cat, PageSize: -1},
		{Writer: store, Catalogue: cat, PageSize: 101},
		{Writer: store, Catalogue: cat, MaxPages: -1},
	} {
		if _, err := vcs.NewCollector(invalidCfg); err == nil {
			t.Fatalf("expected validation error for config %+v", invalidCfg)
		}
	}

	c, err := vcs.NewCollector(vcs.Config{
		Writer:    store,
		Catalogue: cat,
		Clock:     clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{
		Name:      "example-org",
		ID:        "org-example-01",
		Principal: "vcs-reader",
		APIURL:    "https://app.terraform.io",
	}
	job := c.Job(org, nil)
	if job.Class != scheduler.ClassStandard {
		t.Errorf("job.Class = %q, want %q", job.Class, scheduler.ClassStandard)
	}
	if job.Interval != vcs.DefaultInterval {
		t.Errorf("job.Interval = %v, want %v", job.Interval, vcs.DefaultInterval)
	}
	if job.Partition.Collector != vcs.CollectorName {
		t.Errorf("job.Partition.Collector = %q, want %q", job.Partition.Collector, vcs.CollectorName)
	}
	if job.Partition.Scope != telemetry.ScopeOrganization {
		t.Errorf("job.Partition.Scope = %q, want %q", job.Partition.Scope, telemetry.ScopeOrganization)
	}

	custom := c.Job(org, nil,
		vcs.WithJobInterval(5*time.Minute),
		vcs.WithJobTimeout(30*time.Second),
		vcs.WithJobMaxJitter(scheduler.NoJitter),
		vcs.WithJobCapabilityRecheckInterval(2*time.Hour),
	)
	if custom.Interval != 5*time.Minute || custom.Timeout != 30*time.Second ||
		custom.MaxJitter != scheduler.NoJitter || custom.CapabilityRecheckInterval != 2*time.Hour {
		t.Errorf("JobOptions not applied: %+v", custom)
	}
}

func TestCollectHealthyAllThreeSurfaces(t *testing.T) {
	clk := scheduler.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	store, cat := newTestStore(t, clk)

	srv := newMockVCSServer("example-org", "org-example-01")
	srv.pageSize = 2
	srv.vcsEvents = []map[string]any{
		{
			"id":   "ve-1",
			"type": "vcs-events",
			"attributes": map[string]any{
				"level":            "info",
				"suggested-action": nil,
				"message":          "synthetic sync completed",
			},
		},
		{
			"id":   "ve-2",
			"type": "vcs-events",
			"attributes": map[string]any{
				"level":            "warning",
				"suggested-action": "reauthorize",
				"message":          "synthetic warning",
			},
		},
		{
			"id":   "ve-3",
			"type": "vcs-events",
			"attributes": map[string]any{
				"level":            "error",
				"suggested-action": "check-permissions",
				"message":          "synthetic permission failure",
			},
		},
		{
			"id":   "ve-4",
			"type": "vcs-events",
			"attributes": map[string]any{
				"level":            "error",
				"suggested-action": "reconnect",
				"message":          "synthetic disconnect",
			},
		},
		{
			"id":   "ve-5",
			"type": "vcs-events",
			"attributes": map[string]any{
				"level":            "trace",
				"suggested-action": "custom-unrecognized-action",
			},
		},
	}
	srv.oauthClients = []map[string]any{
		{
			"id":   "oc-1",
			"type": "oauth-clients",
			"attributes": map[string]any{
				"service-provider":          "github",
				"organization-scoped":       true,
				"affected-workspaces-count": 5,
				"name":                      "gh-main",
			},
		},
		{
			"id":   "oc-2",
			"type": "oauth-clients",
			"attributes": map[string]any{
				"service-provider":          "github",
				"organization-scoped":       true,
				"affected-workspaces-count": 3,
				"name":                      "gh-backup",
			},
		},
		{
			"id":   "oc-3",
			"type": "oauth-clients",
			"attributes": map[string]any{
				"service-provider":          "gitlab_enterprise_edition",
				"organization-scoped":       false,
				"affected-workspaces-count": 4,
			},
		},
		{
			"id":   "oc-4",
			"type": "oauth-clients",
			"attributes": map[string]any{
				"service-provider":          "bitbucket_data_center",
				"organization-scoped":       false,
				"affected-workspaces-count": nil,
			},
		},
		{
			"id":   "oc-5",
			"type": "oauth-clients",
			"attributes": map[string]any{
				"service-provider":    "ado_services",
				"organization-scoped": nil,
			},
		},
		{
			"id":   "oc-6",
			"type": "oauth-clients",
			"attributes": map[string]any{
				"service-provider":          "mystery-vcs",
				"organization-scoped":       true,
				"affected-workspaces-count": 1,
			},
		},
	}
	srv.githubApps = []map[string]any{
		{
			"id":   "gha-1",
			"type": "github-app-installations",
			"attributes": map[string]any{
				"installation-type": "Organization",
				"disconnected":      false,
				"suspended":         false,
				"name":              "org-app-1",
			},
		},
		{
			"id":   "gha-2",
			"type": "github-app-installations",
			"attributes": map[string]any{
				"installation-type": "Organization",
				"disconnected":      true,
				"suspended":         false,
				"name":              "org-app-2",
			},
		},
		{
			"id":   "gha-3",
			"type": "github-app-installations",
			"attributes": map[string]any{
				"installation-type": "Organization",
				"disconnected":      false,
				"suspended":         true,
				"name":              "org-app-3",
			},
		},
		{
			"id":   "gha-4",
			"type": "github-app-installations",
			"attributes": map[string]any{
				"installation-type": "User",
				"disconnected":      false,
				"suspended":         false,
				"name":              "user-app-1",
			},
		},
	}

	ts := httptest.NewServer(srv)
	defer ts.Close()

	c, err := vcs.NewCollector(vcs.Config{
		Writer:    store,
		Catalogue: cat,
		PageSize:  2,
		Clock:     clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "example-org"}
	client := newTestClient(t, ts.URL, "example-org", clk)

	snap, err := c.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if snap.OrganizationID != "org-example-01" {
		t.Fatalf("OrganizationID = %q, want org-example-01", snap.OrganizationID)
	}
	if snap.Coverage != snapshot.CoverageHealthy {
		t.Fatalf("Coverage = %q, want healthy", snap.Coverage)
	}

	methods, paths := srv.requests()
	for _, m := range methods {
		if m != http.MethodGet {
			t.Errorf("unexpected non-GET method %q", m)
		}
	}
	if !slices.Contains(paths, "/api/v2/organizations/example-org") {
		t.Errorf("expected org resolution GET, got paths %v", paths)
	}

	view := store.Read()
	checkGauge := func(instrument string, attrs map[string]string, want float64) {
		t.Helper()
		got, ok := findGaugeValue(t, view.Gauges, instrument, attrs)
		if !ok {
			t.Fatalf("missing gauge %s %v", instrument, attrs)
		}
		if got != want {
			t.Errorf("gauge %s %v = %v, want %v", instrument, attrs, got, want)
		}
	}

	checkGauge(vcs.MetricVCSEventCount, map[string]string{"level": "info", "suggested_action": "none"}, 1)
	checkGauge(vcs.MetricVCSEventCount, map[string]string{"level": "warning", "suggested_action": "reauthorize"}, 1)
	checkGauge(vcs.MetricVCSEventCount, map[string]string{"level": "error", "suggested_action": "check_permissions"}, 1)
	checkGauge(vcs.MetricVCSEventCount, map[string]string{"level": "error", "suggested_action": "reconnect"}, 1)
	checkGauge(vcs.MetricVCSEventCount, map[string]string{"level": "unknown", "suggested_action": "action_required"}, 1)

	checkGauge(vcs.MetricOAuthClientCount, map[string]string{"service_provider": "github", "organization_scoped": "true"}, 2)
	checkGauge(vcs.MetricOAuthClientAffectedWorkspaces, map[string]string{"service_provider": "github", "organization_scoped": "true"}, 8)
	checkGauge(vcs.MetricOAuthClientCount, map[string]string{"service_provider": "gitlab_enterprise_edition", "organization_scoped": "false"}, 1)
	checkGauge(vcs.MetricOAuthClientAffectedWorkspaces, map[string]string{"service_provider": "gitlab_enterprise_edition", "organization_scoped": "false"}, 4)
	checkGauge(vcs.MetricOAuthClientCount, map[string]string{"service_provider": "bitbucket_data_center", "organization_scoped": "false"}, 1)
	if _, ok := findGaugeValue(t, view.Gauges, vcs.MetricOAuthClientAffectedWorkspaces, map[string]string{
		"service_provider":    "bitbucket_data_center",
		"organization_scoped": "false",
	}); ok {
		t.Error("expected null affected-workspaces-count not to fabricate zero")
	}
	checkGauge(vcs.MetricOAuthClientCount, map[string]string{"service_provider": "ado_services", "organization_scoped": "unknown"}, 1)
	checkGauge(vcs.MetricOAuthClientCount, map[string]string{"service_provider": "unknown", "organization_scoped": "true"}, 1)

	checkGauge(vcs.MetricGitHubAppInstallationCount, map[string]string{"installation_type": "organization", "health_status": "connected"}, 1)
	checkGauge(vcs.MetricGitHubAppInstallationCount, map[string]string{"installation_type": "organization", "health_status": "disconnected"}, 1)
	checkGauge(vcs.MetricGitHubAppInstallationCount, map[string]string{"installation_type": "organization", "health_status": "suspended"}, 1)
	checkGauge(vcs.MetricGitHubAppInstallationCount, map[string]string{"installation_type": "user", "health_status": "connected"}, 1)
	checkGauge(vcs.MetricGitHubAppInstallationCount, map[string]string{"installation_type": "user", "health_status": "disconnected"}, 0)
	checkGauge(vcs.MetricGitHubAppInstallationCount, map[string]string{"installation_type": "user", "health_status": "suspended"}, 0)
}

func TestCollectPartialAndDeniedIsolationWithoutZeroFabrication(t *testing.T) {
	clk := scheduler.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	store, cat := newTestStore(t, clk)

	srv := newMockVCSServer("example-org", "org-example-01")
	srv.githubApps = []map[string]any{
		{
			"id":   "gha-1",
			"type": "github-app-installations",
			"attributes": map[string]any{
				"installation-type": "Organization",
				"disconnected":      false,
				"suspended":         false,
			},
		},
	}
	srv.setStatus("/api/v2/organizations/example-org/oauth-clients", http.StatusForbidden)
	srv.setStatus("/api/v2/organizations/example-org/vcs-events", http.StatusNotFound)

	ts := httptest.NewServer(srv)
	defer ts.Close()

	c, err := vcs.NewCollector(vcs.Config{
		Writer:    store,
		Catalogue: cat,
		Inventory: staticInventory{
			snaps: map[string]inventory.OrgInventory{
				"example-org": {OrganizationID: "org-example-01"},
			},
		},
		Clock: clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "example-org"}
	client := newTestClient(t, ts.URL, "example-org", clk)

	snap, err := c.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect partial: %v", err)
	}
	if snap.Coverage != snapshot.CoveragePartial {
		t.Errorf("Coverage = %q, want partial", snap.Coverage)
	}
	if snap.VCSEventsStatus != vcs.SurfaceUnavailable {
		t.Errorf("VCSEventsStatus = %q, want unavailable", snap.VCSEventsStatus)
	}
	if snap.OAuthClientsStatus != vcs.SurfaceDenied {
		t.Errorf("OAuthClientsStatus = %q, want denied", snap.OAuthClientsStatus)
	}
	if snap.GitHubAppsStatus != vcs.SurfaceAvailable {
		t.Errorf("GitHubAppsStatus = %q, want available", snap.GitHubAppsStatus)
	}

	// Verify inventory hit avoided /organizations/{org} lookup.
	_, paths := srv.requests()
	if slices.Contains(paths, "/api/v2/organizations/example-org") {
		t.Errorf("expected inventory org ID to avoid /organizations/{org} GET, got %v", paths)
	}

	view := store.Read()
	if len(gaugesForInstrument(view.Gauges, vcs.MetricOAuthClientCount)) != 0 {
		t.Error("expected 0 oauth_client gauges on 403 (no fabricated zeros)")
	}
	if len(gaugesForInstrument(view.Gauges, vcs.MetricOAuthClientAffectedWorkspaces)) != 0 {
		t.Error("expected 0 affected_workspaces gauges on 403 (no fabricated zeros)")
	}
	if len(gaugesForInstrument(view.Gauges, vcs.MetricVCSEventCount)) != 0 {
		t.Error("expected 0 vcs.event gauges on 404 (no fabricated zeros)")
	}
	if got, ok := findGaugeValue(t, view.Gauges, vcs.MetricGitHubAppInstallationCount, map[string]string{
		"installation_type": "organization",
		"health_status":     "connected",
	}); !ok || got != 1 {
		t.Errorf("expected github_app connected = 1, got %v (ok=%v)", got, ok)
	}

	// Now deny the remaining endpoint (403 on github-app-installations) -> CoverageDenied.
	srv.setStatus("/api/v2/organizations/example-org/github-app-installations", http.StatusForbidden)
	clk.Advance(vcs.DefaultInterval)

	if _, err := c.Collect(context.Background(), org, client); err == nil {
		t.Fatal("expected error when all surfaces are denied/unavailable")
	}
	deniedView := store.Read()
	if len(deniedView.Partitions) != 1 || deniedView.Partitions[0].ReportedCoverage != snapshot.CoverageDenied {
		t.Fatalf("expected CoverageDenied partition, got %+v", deniedView.Partitions)
	}

	// Now set all 3 to 404 -> CoverageUnavailable.
	srv.setStatus("/api/v2/organizations/example-org/oauth-clients", http.StatusNotFound)
	srv.setStatus("/api/v2/organizations/example-org/github-app-installations", http.StatusNotFound)
	clk.Advance(vcs.DefaultInterval)

	if _, err := c.Collect(context.Background(), org, client); err == nil {
		t.Fatal("expected error when all surfaces return 404")
	}
	unavailView := store.Read()
	if len(unavailView.Partitions) != 1 || unavailView.Partitions[0].ReportedCoverage != snapshot.CoverageUnavailable {
		t.Fatalf("expected CoverageUnavailable partition, got %+v", unavailView.Partitions)
	}
}

func TestCollectEmptyListsPublishZero(t *testing.T) {
	clk := scheduler.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	store, cat := newTestStore(t, clk)

	srv := newMockVCSServer("empty-org", "org-empty-01")
	ts := httptest.NewServer(srv)
	defer ts.Close()

	c, err := vcs.NewCollector(vcs.Config{
		Writer:    store,
		Catalogue: cat,
		Clock:     clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "empty-org", ID: "org-empty-01"}
	client := newTestClient(t, ts.URL, "empty-org", clk)

	snap, err := c.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect empty org: %v", err)
	}
	if snap.Coverage != snapshot.CoverageHealthy {
		t.Errorf("Coverage = %q, want healthy", snap.Coverage)
	}

	view := store.Read()
	for _, tc := range []struct {
		metric string
		attrs  map[string]string
	}{
		{vcs.MetricVCSEventCount, map[string]string{"level": "unknown", "suggested_action": "none"}},
		{vcs.MetricOAuthClientCount, map[string]string{"service_provider": "unknown", "organization_scoped": "unknown"}},
		{vcs.MetricOAuthClientAffectedWorkspaces, map[string]string{"service_provider": "unknown", "organization_scoped": "unknown"}},
		{vcs.MetricGitHubAppInstallationCount, map[string]string{"installation_type": "unknown", "health_status": "connected"}},
		{vcs.MetricGitHubAppInstallationCount, map[string]string{"installation_type": "unknown", "health_status": "disconnected"}},
		{vcs.MetricGitHubAppInstallationCount, map[string]string{"installation_type": "unknown", "health_status": "suspended"}},
	} {
		got, ok := findGaugeValue(t, view.Gauges, tc.metric, tc.attrs)
		if !ok || got != 0 {
			t.Errorf("empty org gauge %s %v = %v (ok=%v), want 0", tc.metric, tc.attrs, got, ok)
		}
	}
}

func TestCollectPaginationCapEnforced(t *testing.T) {
	clk := scheduler.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	store, cat := newTestStore(t, clk)

	srv := newMockVCSServer("paged-org", "org-paged-01")
	srv.pageSize = 1
	srv.vcsEvents = []map[string]any{
		{"id": "ve-1", "type": "vcs-events", "attributes": map[string]any{"level": "info"}},
		{"id": "ve-2", "type": "vcs-events", "attributes": map[string]any{"level": "info"}},
		{"id": "ve-3", "type": "vcs-events", "attributes": map[string]any{"level": "info"}},
	}
	ts := httptest.NewServer(srv)
	defer ts.Close()

	c, err := vcs.NewCollector(vcs.Config{
		Writer:    store,
		Catalogue: cat,
		PageSize:  1,
		MaxPages:  2,
		Clock:     clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "paged-org", ID: "org-paged-01"}
	client := newTestClient(t, ts.URL, "paged-org", clk)

	err = func() error {
		_, err := c.Collect(context.Background(), org, client)
		return err
	}()
	if err == nil || !transport.IsMalformed(err) || !strings.Contains(err.Error(), "pagination exceeded") {
		t.Fatalf("expected pagination exceeded malformed error, got %v", err)
	}
}

func TestAdversarialCanarySecretAndFreeTextRedaction(t *testing.T) {
	clk := scheduler.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	store, cat := newTestStore(t, clk)

	canaries := []string{
		"CANARY_OAUTH_SECRET_999",
		"CANARY_OAUTH_KEY_888",
		"CANARY_RSA_PUBLIC_KEY_777",
		"CANARY_CALLBACK_URL",
		"CANARY_API_URL",
		"CANARY_HTTP_URL",
		"CANARY_CLIENT_NAME",
		"CANARY_OAUTH_TOKEN_XYZ",
		"canary-user@example.com",
		"CANARY_FREE_TEXT_MESSAGE",
		"CANARY_SUGGESTED_ACTION_SECRET_URL",
		"CANARY_GH_APP_NAME",
		"CANARY_ICON_URL",
		"CANARY_INSTALL_URL",
		"CANARY_PROVIDER_INJECTION",
		"CANARY_LEVEL_INJECTION",
	}

	srv := newMockVCSServer("canary-org", "org-canary-01")
	srv.vcsEvents = []map[string]any{
		{
			"id":   "ve-canary",
			"type": "vcs-events",
			"attributes": map[string]any{
				"level":            "CANARY_LEVEL_INJECTION",
				"suggested-action": "https://secret.example.com/CANARY_SUGGESTED_ACTION_SECRET_URL?tok=CANARY_OAUTH_TOKEN_XYZ",
				"message":          "CANARY_FREE_TEXT_MESSAGE for canary-user@example.com with token CANARY_OAUTH_TOKEN_XYZ",
			},
			"relationships": map[string]any{
				"oauth-token": map[string]any{"data": map[string]any{"id": "CANARY_OAUTH_TOKEN_XYZ", "type": "oauth-tokens"}},
			},
		},
	}
	srv.oauthClients = []map[string]any{
		{
			"id":   "oc-canary",
			"type": "oauth-clients",
			"attributes": map[string]any{
				"name":                      "CANARY_CLIENT_NAME",
				"service-provider":          "CANARY_PROVIDER_INJECTION",
				"organization-scoped":       true,
				"affected-workspaces-count": 2,
				"secret":                    "CANARY_OAUTH_SECRET_999",
				"key":                       "CANARY_OAUTH_KEY_888",
				"rsa-public-key":            "ssh-rsa AAAAB3NzaC1yc2E CANARY_RSA_PUBLIC_KEY_777",
				"callback-url":              "https://tfe.example.com/CANARY_CALLBACK_URL",
				"api-url":                   "https://api.example.com/CANARY_API_URL",
				"http-url":                  "https://vcs.example.com/CANARY_HTTP_URL",
			},
			"relationships": map[string]any{
				"oauth-tokens": map[string]any{"data": []map[string]any{{"id": "CANARY_OAUTH_TOKEN_XYZ", "type": "oauth-tokens"}}},
			},
		},
	}
	srv.githubApps = []map[string]any{
		{
			"id":   "gha-canary-999",
			"type": "github-app-installations",
			"attributes": map[string]any{
				"name":              "CANARY_GH_APP_NAME",
				"installation-type": "Organization",
				"installation-id":   999999,
				"disconnected":      false,
				"suspended":         false,
				"icon-url":          "https://github.com/CANARY_ICON_URL.png",
				"installation-url":  "https://github.com/organizations/example/CANARY_INSTALL_URL",
			},
		},
	}

	ts := httptest.NewServer(srv)
	defer ts.Close()

	c, err := vcs.NewCollector(vcs.Config{
		Writer:    store,
		Catalogue: cat,
		Clock:     clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "canary-org", ID: "org-canary-01"}
	client := newTestClient(t, ts.URL, "canary-org", clk)

	snap, err := c.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect canary: %v", err)
	}

	view := store.Read()
	viewJSON, _ := json.Marshal(view)
	combined := fmt.Sprintf("%+v\n%s", snap, string(viewJSON))
	for _, obs := range view.Gauges {
		combined += "\n" + fmt.Sprintf("%+v", obs)
	}

	for _, canary := range canaries {
		if strings.Contains(combined, canary) {
			t.Errorf("canary %q leaked into snapshot or telemetry observations", canary)
		}
	}

	// Verify adversarial fields collapsed safely to bounded unknown/action_required enums.
	if got, ok := findGaugeValue(t, view.Gauges, vcs.MetricVCSEventCount, map[string]string{
		"level":            "unknown",
		"suggested_action": "action_required",
	}); !ok || got != 1 {
		t.Errorf("expected bounded unknown/action_required event count = 1, got %v (ok=%v)", got, ok)
	}
	if got, ok := findGaugeValue(t, view.Gauges, vcs.MetricOAuthClientCount, map[string]string{
		"service_provider":    "unknown",
		"organization_scoped": "true",
	}); !ok || got != 1 {
		t.Errorf("expected bounded unknown provider count = 1, got %v (ok=%v)", got, ok)
	}

	// Verify malformed attribute payload containing a canary never leaks it into errors or partition LastError.
	srv.oauthClients = []map[string]any{
		{
			"id":   "oc-bad",
			"type": "oauth-clients",
			"attributes": map[string]any{
				"service-provider": 12345,
				"secret":           "CANARY_OAUTH_SECRET_999",
			},
		},
	}
	clk.Advance(vcs.DefaultInterval)
	_, err = c.Collect(context.Background(), org, client)
	if err == nil {
		t.Fatal("expected decode error on malformed service-provider type")
	}
	errView := store.Read()
	errCombined := err.Error() + "\n" + fmt.Sprintf("%+v", errView.Partitions)
	for _, canary := range canaries {
		if strings.Contains(errCombined, canary) {
			t.Errorf("canary %q leaked into error or partition status", canary)
		}
	}
}

func TestCollectTransientAndUnauthorizedPreservesPriorAndJobRun(t *testing.T) {
	clk := scheduler.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	store, cat := newTestStore(t, clk)

	srv := newMockVCSServer("job-org", "org-job-01")
	srv.vcsEvents = []map[string]any{
		{"id": "ve-1", "type": "vcs-events", "attributes": map[string]any{"level": "info"}},
	}
	ts := httptest.NewServer(srv)
	defer ts.Close()

	c, err := vcs.NewCollector(vcs.Config{
		Writer:    store,
		Catalogue: cat,
		Clock:     clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "job-org", ID: "org-job-01"}
	client := newTestClient(t, ts.URL, "job-org", clk)
	job := c.Job(org, client)

	if err := job.Run(context.Background(), scheduler.RunContext{Clock: clk}); err != nil {
		t.Fatalf("job.Run healthy: %v", err)
	}

	// 500 on oauth-clients fails fast and keeps prior good gauges intact.
	srv.setStatus("/api/v2/organizations/job-org/oauth-clients", http.StatusInternalServerError)
	clk.Advance(vcs.DefaultInterval)
	if err := job.Run(context.Background(), scheduler.RunContext{Clock: clk}); err == nil {
		t.Fatal("expected error on 500 Internal Server Error")
	}

	view500 := store.Read()
	if len(view500.Partitions) != 1 || view500.Partitions[0].ReportedCoverage != snapshot.CoverageUnavailable {
		t.Fatalf("expected CoverageUnavailable after 500, got %+v", view500.Partitions)
	}
	if got, ok := findGaugeValue(t, view500.Gauges, vcs.MetricVCSEventCount, map[string]string{
		"level":            "info",
		"suggested_action": "none",
	}); !ok || got != 1 {
		t.Errorf("expected prior vcs.event gauge preserved across 500, got %v (ok=%v)", got, ok)
	}

	// 401 on vcs-events fails fast as CoverageDenied (never partial).
	srv.setStatus("/api/v2/organizations/job-org/oauth-clients", 0)
	srv.setStatus("/api/v2/organizations/job-org/vcs-events", http.StatusUnauthorized)
	clk.Advance(vcs.DefaultInterval)
	if err := job.Run(context.Background(), scheduler.RunContext{Clock: clk}); err == nil {
		t.Fatal("expected error on 401 Unauthorized")
	}
	view401 := store.Read()
	if len(view401.Partitions) != 1 || view401.Partitions[0].ReportedCoverage != snapshot.CoverageDenied {
		t.Fatalf("expected CoverageDenied after 401, got %+v", view401.Partitions)
	}
}

func TestSuggestedActionSnakeCaseAndMixedAffectedWorkspaces(t *testing.T) {
	clk := scheduler.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	store, cat := newTestStore(t, clk)

	srv := newMockVCSServer("compat-org", "org-compat-01")
	srv.vcsEvents = []map[string]any{
		{
			"id":   "ve-snake",
			"type": "vcs-events",
			"attributes": map[string]any{
				"level":            "warning",
				"suggested_action": "reauthorize",
			},
		},
		{
			"id":   "ve-hyphen",
			"type": "vcs-events",
			"attributes": map[string]any{
				"level":            "error",
				"suggested-action": "reconnect",
			},
		},
	}
	srv.oauthClients = []map[string]any{
		// Mixed bucket 1: valid count first, then null count -> omit affected_workspaces.count.
		{
			"id":   "oc-gh-1",
			"type": "oauth-clients",
			"attributes": map[string]any{
				"service-provider":          "github",
				"organization-scoped":       true,
				"affected-workspaces-count": 5,
			},
		},
		{
			"id":   "oc-gh-2",
			"type": "oauth-clients",
			"attributes": map[string]any{
				"service-provider":          "github",
				"organization-scoped":       true,
				"affected-workspaces-count": nil,
			},
		},
		// Mixed bucket 2: omitted count first, then valid count -> still omit affected_workspaces.count.
		{
			"id":   "oc-gl-1",
			"type": "oauth-clients",
			"attributes": map[string]any{
				"service-provider":    "gitlab_hosted",
				"organization-scoped": false,
			},
		},
		{
			"id":   "oc-gl-2",
			"type": "oauth-clients",
			"attributes": map[string]any{
				"service-provider":          "gitlab_hosted",
				"organization-scoped":       false,
				"affected-workspaces-count": 7,
			},
		},
		// Complete bucket alongside mixed buckets -> emits exact sum.
		{
			"id":   "oc-bb-1",
			"type": "oauth-clients",
			"attributes": map[string]any{
				"service-provider":          "bitbucket_hosted",
				"organization-scoped":       true,
				"affected-workspaces-count": 3,
			},
		},
	}

	ts := httptest.NewServer(srv)
	defer ts.Close()

	c, err := vcs.NewCollector(vcs.Config{
		Writer:    store,
		Catalogue: cat,
		Clock:     clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "compat-org", ID: "org-compat-01"}
	client := newTestClient(t, ts.URL, "compat-org", clk)

	snap, err := c.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}

	if _, exists := snap.OAuthAffectedWorkspaces[vcs.OAuthClientBucket{
		ServiceProvider:    "github",
		OrganizationScoped: "true",
	}]; exists {
		t.Error("expected mixed (github, true) bucket to be omitted from OAuthAffectedWorkspaces")
	}
	if _, exists := snap.OAuthAffectedWorkspaces[vcs.OAuthClientBucket{
		ServiceProvider:    "gitlab_hosted",
		OrganizationScoped: "false",
	}]; exists {
		t.Error("expected mixed (gitlab_hosted, false) bucket to be omitted from OAuthAffectedWorkspaces")
	}

	view := store.Read()
	if got, ok := findGaugeValue(t, view.Gauges, vcs.MetricVCSEventCount, map[string]string{
		"level":            "warning",
		"suggested_action": "reauthorize",
	}); !ok || got != 1 {
		t.Errorf("expected snake_case suggested_action=reauthorize gauge=1, got %v (ok=%v)", got, ok)
	}
	if got, ok := findGaugeValue(t, view.Gauges, vcs.MetricVCSEventCount, map[string]string{
		"level":            "error",
		"suggested_action": "reconnect",
	}); !ok || got != 1 {
		t.Errorf("expected hyphenated suggested-action=reconnect gauge=1, got %v (ok=%v)", got, ok)
	}

	if got, ok := findGaugeValue(t, view.Gauges, vcs.MetricOAuthClientCount, map[string]string{
		"service_provider":    "github",
		"organization_scoped": "true",
	}); !ok || got != 2 {
		t.Errorf("expected (github, true) client count=2, got %v (ok=%v)", got, ok)
	}
	if _, ok := findGaugeValue(t, view.Gauges, vcs.MetricOAuthClientAffectedWorkspaces, map[string]string{
		"service_provider":    "github",
		"organization_scoped": "true",
	}); ok {
		t.Error("expected mixed (github, true) affected_workspaces.count gauge to be omitted")
	}
	if _, ok := findGaugeValue(t, view.Gauges, vcs.MetricOAuthClientAffectedWorkspaces, map[string]string{
		"service_provider":    "gitlab_hosted",
		"organization_scoped": "false",
	}); ok {
		t.Error("expected mixed (gitlab_hosted, false) affected_workspaces.count gauge to be omitted")
	}
	if got, ok := findGaugeValue(t, view.Gauges, vcs.MetricOAuthClientAffectedWorkspaces, map[string]string{
		"service_provider":    "bitbucket_hosted",
		"organization_scoped": "true",
	}); !ok || got != 3 {
		t.Errorf("expected complete (bitbucket_hosted, true) affected_workspaces.count=3, got %v (ok=%v)", got, ok)
	}
}

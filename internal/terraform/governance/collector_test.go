package governance_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/promexporter"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/governance"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
	"github.com/rknightion/hcp2otel/internal/terraform/schedule"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

func newTestClient(t *testing.T, origin, orgName string, clk *scheduler.FakeClock) *transport.Client {
	t.Helper()
	c, err := transport.NewClient(transport.ClientConfig{
		Origin:       origin,
		Organization: orgName,
		Principal:    "governance-reader",
		AuthScope:    transport.AuthScopeAPI,
		Token:        config.NewSecret("synthetic-governance-token"),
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
	cat, err := governance.ExtendCatalogue(telemetry.DefaultCatalogue())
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

type mockGovernanceServer struct {
	mu                 sync.RWMutex
	orgID              string
	orgName            string
	workspaces         []map[string]any
	inboundTriggers    map[string][]map[string]any
	outboundTriggers   map[string][]map[string]any
	varsets            []map[string]any
	recoverableItems   []map[string]any
	workspaceTransfers []map[string]any
	hyokConfigs        []map[string]any
	hyokKeyVersions    map[string][]map[string]any
	pageSize           int
	statusOverrides    map[string]int
	errDetails         map[string]string
	workspaceListError int
	recordedPaths      []string
}

func newMockGovernanceServer(orgName, orgID string) *mockGovernanceServer {
	return &mockGovernanceServer{
		orgID:            orgID,
		orgName:          orgName,
		inboundTriggers:  make(map[string][]map[string]any),
		outboundTriggers: make(map[string][]map[string]any),
		hyokKeyVersions:  make(map[string][]map[string]any),
		statusOverrides:  make(map[string]int),
		errDetails:       make(map[string]string),
	}
}

func (m *mockGovernanceServer) setStatus(path string, status int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if status == 0 {
		delete(m.statusOverrides, path)
		return
	}
	m.statusOverrides[path] = status
}

func (m *mockGovernanceServer) paths() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return slices.Clone(m.recordedPaths)
}

func (m *mockGovernanceServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	m.recordedPaths = append(m.recordedPaths, r.URL.Path)
	if status, ok := m.statusOverrides[r.URL.Path]; ok {
		detail := m.errDetails[r.URL.Path]
		m.mu.Unlock()
		if detail == "" {
			detail = "Injected Fault"
		}
		writeErr(w, status, detail)
		return
	}
	orgName := m.orgName
	orgID := m.orgID
	workspaces := slices.Clone(m.workspaces)
	inbound := m.inboundTriggers
	outbound := m.outboundTriggers
	varsets := slices.Clone(m.varsets)
	recoverable := slices.Clone(m.recoverableItems)
	transfers := slices.Clone(m.workspaceTransfers)
	hyokConfigs := slices.Clone(m.hyokConfigs)
	hyokKeys := m.hyokKeyVersions
	pageSize := m.pageSize
	wsListErr := m.workspaceListError
	m.mu.Unlock()

	if r.URL.Path == "/api/v2/organizations/"+orgName {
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
		return
	}

	if r.URL.Path == "/api/v2/organizations/"+orgName+"/workspaces" {
		if wsListErr != 0 {
			writeErr(w, wsListErr, "Workspaces Error")
			return
		}
		writePaginated(w, r, workspaces, pageSize)
		return
	}

	if r.URL.Path == "/api/v2/organizations/"+orgName+"/varsets" {
		writePaginated(w, r, varsets, pageSize)
		return
	}

	if r.URL.Path == "/api/v2/organizations/"+orgName+"/recoverable-items" {
		writePaginated(w, r, recoverable, pageSize)
		return
	}

	if r.URL.Path == "/api/v2/workspace-transfers" {
		writePaginated(w, r, transfers, pageSize)
		return
	}

	if r.URL.Path == "/api/v2/organizations/"+orgName+"/hyok-configurations" {
		writePaginated(w, r, hyokConfigs, pageSize)
		return
	}

	if strings.HasPrefix(r.URL.Path, "/api/v2/hyok-configurations/") && strings.HasSuffix(r.URL.Path, "/hyok-customer-key-versions") {
		cfgID := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/api/v2/hyok-configurations/"), "/hyok-customer-key-versions")
		writePaginated(w, r, hyokKeys[cfgID], pageSize)
		return
	}

	if strings.HasPrefix(r.URL.Path, "/api/v2/workspaces/") && strings.HasSuffix(r.URL.Path, "/run-triggers") {
		wsID := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/api/v2/workspaces/"), "/run-triggers")
		switch r.URL.Query().Get("filter[run-trigger][type]") {
		case "inbound":
			writePaginated(w, r, inbound[wsID], pageSize)
		case "outbound":
			writePaginated(w, r, outbound[wsID], pageSize)
		default:
			writeErr(w, http.StatusBadRequest, "Missing filter[run-trigger][type]")
		}
		return
	}

	writeErr(w, http.StatusNotFound, "Not Found")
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
	start := (page - 1) * size
	var slice []map[string]any
	if start < total {
		end := min(start+size, total)
		slice = items[start:end]
	} else {
		slice = []map[string]any{}
	}

	var nextPage *int
	if page < totalPages {
		np := page + 1
		nextPage = &np
	}
	var prevPage *int
	if page > 1 {
		pp := page - 1
		prevPage = &pp
	}

	w.Header().Set("Content-Type", "application/vnd.api+json")
	_ = json.NewEncoder(w).Encode(map[string]any{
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

func makeWorkspace(id, projectID string, attrs map[string]any, rels map[string]any) map[string]any {
	r := map[string]any{
		"organization": map[string]any{"data": map[string]any{"id": "synth-org", "type": "organizations"}},
	}
	if projectID != "" {
		r["project"] = map[string]any{"data": map[string]any{"id": projectID, "type": "projects"}}
	}
	for k, v := range rels {
		r[k] = v
	}
	return map[string]any{
		"id":            id,
		"type":          "workspaces",
		"attributes":    attrs,
		"relationships": r,
	}
}

func TestDisconnectedVCSAndSafeLabels(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)
	mock := newMockGovernanceServer("synth-org", "org-synth-01")

	canaryRepoIDs := []string{
		"canary-org/connected-repo",
		"canary-org/missing-token-repo",
		"canary-org/orphaned-repo",
		"canary-org/revoked-repo",
		"canary-org/flag-disconnected-repo",
		"ot-canary-secret-123",
		"gh-app-canary-456",
		"https://vcs.example.invalid/canary/repo.git",
		"https://hooks.example.invalid/canary/webhook",
	}

	mock.workspaces = []map[string]any{
		// 1. Connected VCS repo (oauth-token-id present + identifier present).
		makeWorkspace("ws-conn", "prj-a", map[string]any{
			"execution-mode":      "remote",
			"auto-apply":          false,
			"assessments-enabled": true,
			"vcs-repo-identifier": "canary-org/connected-repo",
			"vcs-repo": map[string]any{
				"identifier":          "canary-org/connected-repo",
				"oauth-token-id":      "ot-canary-secret-123",
				"repository-http-url": "https://vcs.example.invalid/canary/repo.git",
				"webhook-url":         "https://hooks.example.invalid/canary/webhook",
			},
		}, nil),
		// 2. Disconnected VCS repo: identifier present, oauth-token-id & github-app-installation-id missing.
		makeWorkspace("ws-disc-notok", "prj-a", map[string]any{
			"execution-mode":      "remote",
			"auto-apply":          true,
			"assessments-enabled": true,
			"vcs-repo-identifier": "canary-org/missing-token-repo",
			"vcs-repo": map[string]any{
				"identifier":                 "canary-org/missing-token-repo",
				"oauth-token-id":             "",
				"github-app-installation-id": "",
			},
		}, nil),
		// 3. Disconnected VCS repo: vcs-repo is null while vcs-repo-identifier remains set.
		makeWorkspace("ws-disc-orphan", "prj-a", map[string]any{
			"execution-mode":      "agent",
			"auto-apply":          false,
			"assessments-enabled": false,
			"vcs-repo-identifier": "canary-org/orphaned-repo",
			"vcs-repo":            nil,
		}, nil),
		// 4. Disconnected VCS repo: explicit status="disconnected".
		makeWorkspace("ws-disc-status", "prj-b", map[string]any{
			"execution-mode":      "local",
			"auto-apply":          false,
			"assessments-enabled": false,
			"vcs-repo": map[string]any{
				"identifier":                 "canary-org/revoked-repo",
				"github-app-installation-id": "gh-app-canary-456",
				"status":                     "disconnected",
			},
		}, nil),
		// 5. Disconnected VCS repo: explicit disconnected=true.
		makeWorkspace("ws-disc-flag", "prj-b", map[string]any{
			"execution-mode":      "remote",
			"auto-apply":          false,
			"assessments-enabled": true,
			"vcs-repo": map[string]any{
				"identifier":     "canary-org/flag-disconnected-repo",
				"oauth-token-id": "ot-canary-secret-123",
				"disconnected":   true,
			},
		}, nil),
		// 6. Unconfigured VCS (explicitly null).
		makeWorkspace("ws-unconf", "prj-b", map[string]any{
			"execution-mode":      "remote",
			"auto-apply":          false,
			"assessments-enabled": false,
			"vcs-repo":            nil,
			"vcs-repo-identifier": nil,
		}, nil),
		// 7. Unknown VCS (omitted).
		makeWorkspace("ws-unk", "prj-b", map[string]any{
			"execution-mode": "remote",
		}, nil),
	}

	ts := httptest.NewServer(mock)
	defer ts.Close()

	store, cat := newTestStore(t, clk)
	coll, err := governance.NewCollector(governance.Config{
		Writer:    store,
		Catalogue: cat,
		Clock:     clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "synth-org", ID: "org-synth-01", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk)

	res, err := coll.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}

	wantStates := map[string]string{
		"ws-conn":        "connected",
		"ws-disc-notok":  "disconnected",
		"ws-disc-orphan": "disconnected",
		"ws-disc-status": "disconnected",
		"ws-disc-flag":   "disconnected",
		"ws-unconf":      "unconfigured",
		"ws-unk":         telemetry.ValueUnknown,
	}
	for id, want := range wantStates {
		if got := res.Workspaces[id].VCSState; got != want {
			t.Errorf("workspace %s VCSState = %q, want %q", id, got, want)
		}
	}

	rv := store.ReadAt(start)
	assertGauge(t, rv.Gauges, governance.MetricVCSCount, telemetry.ScopeOrganization, "org-synth-01", "", "",
		[]telemetry.Attribute{{Key: governance.AttrVCSState, Value: "connected"}}, 1)
	assertGauge(t, rv.Gauges, governance.MetricVCSCount, telemetry.ScopeOrganization, "org-synth-01", "", "",
		[]telemetry.Attribute{{Key: governance.AttrVCSState, Value: "disconnected"}}, 4)
	assertGauge(t, rv.Gauges, governance.MetricVCSCount, telemetry.ScopeOrganization, "org-synth-01", "", "",
		[]telemetry.Attribute{{Key: governance.AttrVCSState, Value: "unconfigured"}}, 1)
	assertGauge(t, rv.Gauges, governance.MetricVCSCount, telemetry.ScopeOrganization, "org-synth-01", "", "",
		[]telemetry.Attribute{{Key: governance.AttrVCSState, Value: telemetry.ValueUnknown}}, 1)

	// Disconnected workspace must emit vcs_state="disconnected" at workspace scope, never "connected".
	assertGauge(t, rv.Gauges, governance.MetricVCSCount, telemetry.ScopeWorkspace, "org-synth-01", "prj-a", "ws-disc-notok",
		[]telemetry.Attribute{{Key: governance.AttrVCSState, Value: "disconnected"}}, 1)

	// Verify repo identifiers, token IDs, and URLs are completely absent from all observations and returned summary.
	assertNoCanariesInTelemetry(t, cat, rv.Gauges, canaryRepoIDs)
	serialized, _ := json.Marshal(res)
	for _, canary := range canaryRepoIDs {
		if strings.Contains(string(serialized), canary) {
			t.Fatalf("canary %q leaked into OrgGovernance result", canary)
		}
	}
}

func TestInaccessibleSettingsPublishPartialWithoutFabricatedZeros(t *testing.T) {
	t.Run("403 on all run-triggers publishes CoveragePartial with zero run_trigger observations", func(t *testing.T) {
		start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
		clk := scheduler.NewFakeClock(start)
		mock := newMockGovernanceServer("synth-org", "org-synth-01")
		mock.workspaces = []map[string]any{
			makeWorkspace("ws-1", "prj-a", map[string]any{"execution-mode": "remote", "auto-apply": false, "assessments-enabled": true}, nil),
			makeWorkspace("ws-2", "prj-a", map[string]any{"execution-mode": "local", "auto-apply": false, "assessments-enabled": false}, nil),
		}
		mock.setStatus("/api/v2/workspaces/ws-1/run-triggers", http.StatusForbidden)
		mock.setStatus("/api/v2/workspaces/ws-2/run-triggers", http.StatusForbidden)

		ts := httptest.NewServer(mock)
		defer ts.Close()

		store, cat := newTestStore(t, clk)
		coll, err := governance.NewCollector(governance.Config{Writer: store, Catalogue: cat, Clock: clk.Now})
		if err != nil {
			t.Fatalf("NewCollector: %v", err)
		}

		org := config.OrganizationConfig{Name: "synth-org", ID: "org-synth-01", APIURL: ts.URL}
		res, err := coll.Collect(context.Background(), org, newTestClient(t, ts.URL, org.EffectiveName(), clk))
		if err != nil {
			t.Fatalf("Collect: %v", err)
		}
		if res.Coverage != snapshot.CoveragePartial {
			t.Fatalf("Coverage = %q, want partial", res.Coverage)
		}
		if res.RunTriggersStatus != governance.SurfaceDenied {
			t.Fatalf("RunTriggersStatus = %q, want denied", res.RunTriggersStatus)
		}
		if res.Workspaces["ws-1"].InboundRunTriggerCount != nil || res.Workspaces["ws-1"].OutboundRunTriggerCount != nil {
			t.Fatalf("expected nil run-trigger counts on 403, got %+v", res.Workspaces["ws-1"])
		}

		rv := store.ReadAt(start)
		if got := filterMetric(rv.Gauges, governance.MetricRunTriggerCount); len(got) != 0 {
			t.Fatalf("expected 0 run_trigger observations (no fabricated zeros) on 403, got %+v", got)
		}
		if len(rv.Partitions) != 1 || rv.Partitions[0].Coverage != snapshot.CoveragePartial {
			t.Fatalf("expected CoveragePartial partition, got %+v", rv.Partitions)
		}
		// Accessible varsets still published explicit 0.
		assertGauge(t, rv.Gauges, governance.MetricVarsetAttachmentCount, telemetry.ScopeOrganization, "org-synth-01", "", "",
			[]telemetry.Attribute{{Key: governance.AttrAttachmentScope, Value: "workspace"}}, 0)
	})

	t.Run("403 on subset of workspace run-triggers omits denied workspace without fabricating zero", func(t *testing.T) {
		start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
		clk := scheduler.NewFakeClock(start)
		mock := newMockGovernanceServer("synth-org", "org-synth-01")
		mock.workspaces = []map[string]any{
			makeWorkspace("ws-denied", "prj-a", map[string]any{"execution-mode": "remote"}, nil),
			makeWorkspace("ws-ok", "prj-a", map[string]any{"execution-mode": "remote"}, nil),
		}
		mock.setStatus("/api/v2/workspaces/ws-denied/run-triggers", http.StatusForbidden)
		mock.inboundTriggers["ws-ok"] = []map[string]any{{"id": "rt-1", "type": "run-triggers"}, {"id": "rt-2", "type": "run-triggers"}}
		mock.outboundTriggers["ws-ok"] = []map[string]any{{"id": "rt-3", "type": "run-triggers"}}

		ts := httptest.NewServer(mock)
		defer ts.Close()

		store, cat := newTestStore(t, clk)
		coll, err := governance.NewCollector(governance.Config{Writer: store, Catalogue: cat, Clock: clk.Now})
		if err != nil {
			t.Fatalf("NewCollector: %v", err)
		}

		org := config.OrganizationConfig{Name: "synth-org", ID: "org-synth-01", APIURL: ts.URL}
		res, err := coll.Collect(context.Background(), org, newTestClient(t, ts.URL, org.EffectiveName(), clk))
		if err != nil {
			t.Fatalf("Collect: %v", err)
		}
		if res.Coverage != snapshot.CoveragePartial || res.RunTriggersStatus != governance.SurfacePartial {
			t.Fatalf("unexpected status: coverage=%q rt=%q", res.Coverage, res.RunTriggersStatus)
		}
		if res.Workspaces["ws-denied"].InboundRunTriggerCount != nil {
			t.Fatalf("expected nil count for ws-denied, got %v", res.Workspaces["ws-denied"].InboundRunTriggerCount)
		}

		rv := store.ReadAt(start)
		for _, g := range filterMetric(rv.Gauges, governance.MetricRunTriggerCount) {
			if g.WorkspaceID == "ws-denied" {
				t.Fatalf("denied workspace ws-denied must not emit fabricated 0 run_trigger metric: %+v", g)
			}
		}
		assertGauge(t, rv.Gauges, governance.MetricRunTriggerCount, telemetry.ScopeWorkspace, "org-synth-01", "prj-a", "ws-ok",
			[]telemetry.Attribute{{Key: governance.AttrDirection, Value: "inbound"}}, 2)
		assertGauge(t, rv.Gauges, governance.MetricRunTriggerCount, telemetry.ScopeOrganization, "org-synth-01", "", "",
			[]telemetry.Attribute{{Key: governance.AttrDirection, Value: "inbound"}}, 2)
	})

	t.Run("403 on varsets publishes CoveragePartial with zero varset observations", func(t *testing.T) {
		start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
		clk := scheduler.NewFakeClock(start)
		mock := newMockGovernanceServer("synth-org", "org-synth-01")
		mock.workspaces = []map[string]any{
			makeWorkspace("ws-1", "prj-a", map[string]any{"execution-mode": "remote"}, nil),
		}
		mock.setStatus("/api/v2/organizations/synth-org/varsets", http.StatusForbidden)

		ts := httptest.NewServer(mock)
		defer ts.Close()

		store, cat := newTestStore(t, clk)
		coll, err := governance.NewCollector(governance.Config{Writer: store, Catalogue: cat, Clock: clk.Now})
		if err != nil {
			t.Fatalf("NewCollector: %v", err)
		}

		org := config.OrganizationConfig{Name: "synth-org", ID: "org-synth-01", APIURL: ts.URL}
		res, err := coll.Collect(context.Background(), org, newTestClient(t, ts.URL, org.EffectiveName(), clk))
		if err != nil {
			t.Fatalf("Collect: %v", err)
		}
		if res.Coverage != snapshot.CoveragePartial || res.VarsetsStatus != governance.SurfaceDenied {
			t.Fatalf("unexpected status: coverage=%q vs=%q", res.Coverage, res.VarsetsStatus)
		}
		if res.Workspaces["ws-1"].GlobalVarsetCount != nil || res.Workspaces["ws-1"].WorkspaceVarsetCount != nil {
			t.Fatalf("expected nil varset counts on 403, got %+v", res.Workspaces["ws-1"])
		}

		rv := store.ReadAt(start)
		if got := filterMetric(rv.Gauges, governance.MetricVarsetAttachmentCount); len(got) != 0 {
			t.Fatalf("expected 0 varset_attachment observations (no fabricated zeros) on 403, got %+v", got)
		}
		if len(rv.Partitions) != 1 || rv.Partitions[0].Coverage != snapshot.CoveragePartial {
			t.Fatalf("expected CoveragePartial partition, got %+v", rv.Partitions)
		}
	})
}

func TestEmptyAttachmentsPublishExplicitZeroWhenAccessible(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)
	mock := newMockGovernanceServer("synth-org", "org-synth-01")

	mock.workspaces = []map[string]any{
		makeWorkspace("ws-empty", "prj-empty", map[string]any{
			"execution-mode":      "remote",
			"auto-apply":          false,
			"assessments-enabled": false,
			"vcs-repo":            nil,
			"vcs-repo-identifier": nil,
		}, map[string]any{
			"data-retention-policy": map[string]any{"data": nil},
		}),
	}
	// Varset exists in org, attached to a different project/workspace, so ws-empty has 0 attachments.
	mock.varsets = []map[string]any{
		{
			"id":   "vs-other",
			"type": "varsets",
			"attributes": map[string]any{
				"global": false,
			},
			"relationships": map[string]any{
				"projects":   map[string]any{"data": []map[string]any{{"id": "prj-other", "type": "projects"}}},
				"workspaces": map[string]any{"data": []map[string]any{{"id": "ws-other", "type": "workspaces"}}},
			},
		},
	}

	ts := httptest.NewServer(mock)
	defer ts.Close()

	store, cat := newTestStore(t, clk)
	coll, err := governance.NewCollector(governance.Config{Writer: store, Catalogue: cat, Clock: clk.Now})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "synth-org", ID: "org-synth-01", APIURL: ts.URL}
	res, err := coll.Collect(context.Background(), org, newTestClient(t, ts.URL, org.EffectiveName(), clk))
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if res.Coverage != snapshot.CoverageHealthy {
		t.Fatalf("Coverage = %q, want healthy", res.Coverage)
	}

	rv := store.ReadAt(start)
	for _, dir := range []string{"inbound", "outbound"} {
		assertGauge(t, rv.Gauges, governance.MetricRunTriggerCount, telemetry.ScopeWorkspace, "org-synth-01", "prj-empty", "ws-empty",
			[]telemetry.Attribute{{Key: governance.AttrDirection, Value: dir}}, 0)
		assertGauge(t, rv.Gauges, governance.MetricRunTriggerCount, telemetry.ScopeOrganization, "org-synth-01", "", "",
			[]telemetry.Attribute{{Key: governance.AttrDirection, Value: dir}}, 0)
	}
	for _, sc := range []string{"global", "project", "workspace"} {
		assertGauge(t, rv.Gauges, governance.MetricVarsetAttachmentCount, telemetry.ScopeWorkspace, "org-synth-01", "prj-empty", "ws-empty",
			[]telemetry.Attribute{{Key: governance.AttrAttachmentScope, Value: sc}}, 0)
		assertGauge(t, rv.Gauges, governance.MetricVarsetAttachmentCount, telemetry.ScopeOrganization, "org-synth-01", "", "",
			[]telemetry.Attribute{{Key: governance.AttrAttachmentScope, Value: sc}}, 0)
	}

	// Also verify empty organization (0 workspaces) emits explicit 0 org rollups.
	mock.mu.Lock()
	mock.workspaces = nil
	mock.varsets = nil
	mock.mu.Unlock()

	t2 := start.Add(30 * time.Minute)
	clk.Set(t2)
	if _, err := coll.Collect(context.Background(), org, newTestClient(t, ts.URL, org.EffectiveName(), clk)); err != nil {
		t.Fatalf("Collect(empty org): %v", err)
	}
	rvEmpty := store.ReadAt(t2)
	assertGauge(t, rvEmpty.Gauges, governance.MetricRunTriggerCount, telemetry.ScopeOrganization, "org-synth-01", "", "",
		[]telemetry.Attribute{{Key: governance.AttrDirection, Value: "inbound"}}, 0)
	assertGauge(t, rvEmpty.Gauges, governance.MetricVarsetAttachmentCount, telemetry.ScopeOrganization, "org-synth-01", "", "",
		[]telemetry.Attribute{{Key: governance.AttrAttachmentScope, Value: "global"}}, 0)
}

func TestSafeEndpointGuardRejectsUnsafeEndpointsBeforeHTTP(t *testing.T) {
	// 1. Direct guard assertions across variable values, secret URLs, and configuration payloads.
	unsafeCases := []struct {
		path  string
		query url.Values
	}{
		{"/api/v2/workspaces/ws-1/vars", nil},
		{"/api/v2/workspaces/ws-1/all-vars", nil},
		{"/api/v2/varsets/vs-1/relationships/vars", nil},
		{"/api/v2/workspaces/ws-1/varsets/vs-1/relationships/vars", nil},
		{"/api/v2/vars/var-1", nil},
		{"/api/v2/organizations/synth-org/varsets", url.Values{"include": {"vars"}}},
		{"/api/v2/workspaces/ws-1/notification-configurations", nil},
		{"/api/v2/projects/prj-1/notification-configurations", nil},
		{"/api/v2/notification-configurations/nc-1", nil},
		{"/api/v2/organizations/synth-org/oauth-tokens", nil},
		{"/api/v2/organizations/synth-org/ssh-keys", nil},
		{"/api/v2/configuration-versions/cv-1", nil},
		{"/api/v2/configuration-versions/cv-1/download", nil},
		{"/api/v2/state-versions/sv-1/outputs", nil},
		{"/api/v2/workspaces/ws-1/current-state-version-outputs", nil},
		{"/api/v2/plans/plan-1/json-output", nil},
		{"/api/v2/applies/apply-1/errored-state", nil},
		{"/api/v2/organizations/synth-org/workspaces", url.Values{"include": {"outputs"}}},
		{"/api/v2/organizations/synth-org/workspaces", url.Values{"include": {"current_configuration_version"}}},
		{"/api/v2/organizations/synth-org/workspaces", url.Values{"include[]": {"vars"}}},
		{"https://upstream.example.invalid/api/v2/workspaces/ws-1/vars", nil},
	}
	for _, tc := range unsafeCases {
		err := governance.ValidateSafeEndpoint(tc.path, tc.query)
		if !errors.Is(err, governance.ErrUnsafeEndpoint) {
			t.Fatalf("ValidateSafeEndpoint(%q, %v) = %v, want ErrUnsafeEndpoint", tc.path, tc.query, err)
		}
	}

	// 2. Full Collect against an adversarial mock carrying canary vars, webhook URLs, and download links:
	// prove 0 HTTP calls hit excluded endpoints and 0 canary strings appear in telemetry.
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)
	mock := newMockGovernanceServer("synth-org", "org-synth-01")

	canarySecrets := []string{
		"CANARY_SECRET_VAR_VALUE",
		"https://webhook-secret.example.invalid/hook?token=abc",
		"canary-varset-name",
		"canary-varset-desc",
		"canary-ws-desc",
		"https://download-secret.example.invalid/config.tar.gz",
	}

	mock.workspaces = []map[string]any{
		{
			"id":   "ws-1",
			"type": "workspaces",
			"attributes": map[string]any{
				"name":                "ws-one",
				"description":         "canary-ws-desc",
				"execution-mode":      "remote",
				"auto-apply":          false,
				"assessments-enabled": true,
			},
			"relationships": map[string]any{
				"project": map[string]any{"data": map[string]any{"id": "prj-a", "type": "projects"}},
				"vars":    map[string]any{"links": map[string]any{"related": "/api/v2/workspaces/ws-1/vars"}},
				"current-configuration-version": map[string]any{
					"links": map[string]any{"related": "/api/v2/configuration-versions/cv-1/download"},
				},
			},
			"links": map[string]any{
				"download": "https://download-secret.example.invalid/config.tar.gz",
			},
		},
	}
	mock.varsets = []map[string]any{
		{
			"id":   "vs-1",
			"type": "varsets",
			"attributes": map[string]any{
				"name":        "canary-varset-name",
				"description": "canary-varset-desc",
				"global":      true,
				"var-count":   2,
			},
			"relationships": map[string]any{
				"vars": map[string]any{
					"data":  []map[string]any{{"id": "var-canary", "type": "vars"}},
					"links": map[string]any{"related": "/api/v2/varsets/vs-1/relationships/vars"},
				},
			},
		},
	}

	var forbiddenHits atomic.Int32
	guardedHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		if strings.HasSuffix(p, "/vars") || strings.Contains(p, "/vars/") ||
			strings.HasSuffix(p, "/all-vars") || strings.Contains(p, "/notification-configurations") ||
			strings.Contains(p, "/download") || strings.Contains(p, "/configuration-versions") ||
			strings.Contains(p, "/outputs") {
			forbiddenHits.Add(1)
			writeErr(w, http.StatusForbidden, "Forbidden Canary")
			return
		}
		mock.ServeHTTP(w, r)
	})
	ts := httptest.NewServer(guardedHandler)
	defer ts.Close()

	store, cat := newTestStore(t, clk)
	coll, err := governance.NewCollector(governance.Config{Writer: store, Catalogue: cat, Clock: clk.Now})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}
	org := config.OrganizationConfig{Name: "synth-org", ID: "org-synth-01", APIURL: ts.URL}
	res, err := coll.Collect(context.Background(), org, newTestClient(t, ts.URL, org.EffectiveName(), clk))
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if forbiddenHits.Load() != 0 {
		t.Fatalf("expected 0 hits to excluded endpoints, got %d", forbiddenHits.Load())
	}
	for _, p := range mock.paths() {
		if strings.HasSuffix(p, "/vars") || strings.Contains(p, "/vars/") ||
			strings.HasSuffix(p, "/all-vars") || strings.Contains(p, "/notification-configurations") ||
			strings.Contains(p, "/download") {
			t.Fatalf("collector hit excluded path %q", p)
		}
	}
	if res.NotificationDeliveryStatus != governance.SurfaceExcluded {
		t.Fatalf("NotificationDeliveryStatus = %q, want excluded", res.NotificationDeliveryStatus)
	}

	rv := store.ReadAt(start)
	assertNoCanariesInTelemetry(t, cat, rv.Gauges, canarySecrets)
	assertGauge(t, rv.Gauges, governance.MetricNotificationDeliveryCount, telemetry.ScopeOrganization, "org-synth-01", "", "",
		[]telemetry.Attribute{{Key: governance.AttrDeliveryStatus, Value: "excluded"}}, 1)
}

func TestParentRetentionPolicyStringAndAmbiguousHandling(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)
	mock := newMockGovernanceServer("synth-org", "org-synth-01")

	canaryDesc := "Canary organization data retention policy keeps 90 days"
	mock.workspaces = []map[string]any{
		// Documented OpenAPI string representation with null data-retention-policy rel -> inherited.
		makeWorkspace("ws-str-rel-null", "prj-a", map[string]any{
			"execution-mode":                    "remote",
			"parent-data-retention-policy-info": canaryDesc,
		}, map[string]any{
			"data-retention-policy": map[string]any{"data": nil},
		}),
		// Documented string representation without data-retention-policy rel -> inherited.
		makeWorkspace("ws-str-no-rel", "prj-a", map[string]any{
			"execution-mode":                    "remote",
			"parent-data-retention-policy-info": canaryDesc,
		}, nil),
		// Empty string -> none.
		makeWorkspace("ws-str-empty", "prj-a", map[string]any{
			"execution-mode":                    "remote",
			"parent-data-retention-policy-info": "   ",
		}, map[string]any{
			"data-retention-policy": map[string]any{"data": nil},
		}),
		// Explicit null -> none.
		makeWorkspace("ws-null", "prj-a", map[string]any{
			"execution-mode":                    "remote",
			"parent-data-retention-policy-info": nil,
		}, map[string]any{
			"data-retention-policy": map[string]any{"data": nil},
		}),
		// Ambiguous/unexpected non-string, non-object JSON payload -> unknown (never fabricated none).
		makeWorkspace("ws-ambig-num", "prj-a", map[string]any{
			"execution-mode":                    "remote",
			"parent-data-retention-policy-info": 90,
		}, map[string]any{
			"data-retention-policy": map[string]any{"data": nil},
		}),
		makeWorkspace("ws-ambig-arr", "prj-a", map[string]any{
			"execution-mode":                    "remote",
			"parent-data-retention-policy-info": []string{"unexpected"},
		}, nil),
		// Omitted completely -> unknown.
		makeWorkspace("ws-omitted", "prj-a", map[string]any{
			"execution-mode": "remote",
		}, nil),
	}

	ts := httptest.NewServer(mock)
	defer ts.Close()

	store, cat := newTestStore(t, clk)
	coll, err := governance.NewCollector(governance.Config{Writer: store, Catalogue: cat, Clock: clk.Now})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "synth-org", ID: "org-synth-01", APIURL: ts.URL}
	res, err := coll.Collect(context.Background(), org, newTestClient(t, ts.URL, org.EffectiveName(), clk))
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}

	wantModes := map[string]string{
		"ws-str-rel-null": "inherited",
		"ws-str-no-rel":   "inherited",
		"ws-str-empty":    "none",
		"ws-null":         "none",
		"ws-ambig-num":    telemetry.ValueUnknown,
		"ws-ambig-arr":    telemetry.ValueUnknown,
		"ws-omitted":      telemetry.ValueUnknown,
	}
	for id, want := range wantModes {
		if got := res.Workspaces[id].RetentionMode; got != want {
			t.Errorf("workspace %s RetentionMode = %q, want %q", id, got, want)
		}
	}

	rv := store.ReadAt(start)
	assertGauge(t, rv.Gauges, governance.MetricRetentionCount, telemetry.ScopeOrganization, "org-synth-01", "", "",
		[]telemetry.Attribute{{Key: governance.AttrRetentionMode, Value: "inherited"}}, 2)
	assertGauge(t, rv.Gauges, governance.MetricRetentionCount, telemetry.ScopeOrganization, "org-synth-01", "", "",
		[]telemetry.Attribute{{Key: governance.AttrRetentionMode, Value: "none"}}, 2)
	assertGauge(t, rv.Gauges, governance.MetricRetentionCount, telemetry.ScopeOrganization, "org-synth-01", "", "",
		[]telemetry.Attribute{{Key: governance.AttrRetentionMode, Value: telemetry.ValueUnknown}}, 3)

	assertNoCanariesInTelemetry(t, cat, rv.Gauges, []string{canaryDesc})
	rawRes, _ := json.Marshal(res)
	if strings.Contains(string(rawRes), canaryDesc) {
		t.Fatalf("parent-data-retention-policy-info raw string leaked into OrgGovernance result")
	}
}

func TestOrgNamedVarsAndOutputsSucceedWhileForbiddenRoutesStayBlocked(t *testing.T) {
	for _, orgName := range []string{"vars", "outputs"} {
		t.Run("org="+orgName, func(t *testing.T) {
			start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
			clk := scheduler.NewFakeClock(start)
			orgID := "org-" + orgName + "-01"
			mock := newMockGovernanceServer(orgName, orgID)
			mock.workspaces = []map[string]any{
				makeWorkspace("ws-1", "prj-1", map[string]any{
					"execution-mode":                    "remote",
					"auto-apply":                        false,
					"assessments-enabled":               true,
					"parent-data-retention-policy-info": "Organization policy retains 30 days",
				}, map[string]any{
					"data-retention-policy": map[string]any{"data": nil},
				}),
			}
			mock.varsets = []map[string]any{
				{"id": "vs-1", "type": "varsets", "attributes": map[string]any{"global": true}},
			}

			ts := httptest.NewServer(mock)
			defer ts.Close()

			store, cat := newTestStore(t, clk)
			coll, err := governance.NewCollector(governance.Config{Writer: store, Catalogue: cat, Clock: clk.Now})
			if err != nil {
				t.Fatalf("NewCollector: %v", err)
			}

			// Omit org.ID so /api/v2/organizations/{orgName} is also exercised.
			org := config.OrganizationConfig{Name: orgName, APIURL: ts.URL}
			res, err := coll.Collect(context.Background(), org, newTestClient(t, ts.URL, org.EffectiveName(), clk))
			if err != nil {
				t.Fatalf("Collect(org=%q): %v", orgName, err)
			}
			if res.OrganizationID != orgID || res.Coverage != snapshot.CoverageHealthy {
				t.Fatalf("unexpected result for org=%q: id=%q cov=%q", orgName, res.OrganizationID, res.Coverage)
			}
			if res.Workspaces["ws-1"].RetentionMode != "inherited" {
				t.Fatalf("RetentionMode = %q, want inherited", res.Workspaces["ws-1"].RetentionMode)
			}

			// Verify excluded sub-resources remain strictly blocked even under org "vars"/"outputs".
			for _, blocked := range []string{
				"/api/v2/organizations/" + orgName + "/vars",
				"/api/v2/organizations/" + orgName + "/outputs",
				"/api/v2/organizations/" + orgName + "/notification-configurations",
				"/api/v2/workspaces/ws-1/vars",
			} {
				if err := governance.ValidateSafeEndpoint(blocked, nil); !errors.Is(err, governance.ErrUnsafeEndpoint) {
					t.Fatalf("ValidateSafeEndpoint(%q) = %v, want ErrUnsafeEndpoint", blocked, err)
				}
			}
		})
	}
}

func TestGovernanceSettingsAndVarsetRollups(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)
	mock := newMockGovernanceServer("synth-org", "org-synth-01")
	mock.pageSize = 2

	mock.workspaces = []map[string]any{
		makeWorkspace("ws-1", "prj-a", map[string]any{
			"execution-mode":      "remote",
			"auto-apply":          true,
			"assessments-enabled": true,
			"vcs-repo":            map[string]any{"identifier": "org/r1", "oauth-token-id": "ot-1"},
		}, map[string]any{
			"data-retention-policy": map[string]any{"data": map[string]any{"id": "drp-1", "type": "data-retention-policy-delete-olders"}},
		}),
		makeWorkspace("ws-2", "prj-a", map[string]any{
			"execution-mode":      "agent",
			"auto-apply":          false,
			"assessments-enabled": false,
			"vcs-repo":            nil,
		}, map[string]any{
			"data-retention-policy": map[string]any{"data": map[string]any{"id": "drp-2", "type": "data-retention-policy-dont-deletes"}},
		}),
		makeWorkspace("ws-3", "prj-b", map[string]any{
			"execution-mode":                    "local",
			"auto-apply":                        false,
			"assessments-enabled":               true,
			"parent-data-retention-policy-info": map[string]any{"delete-older-than-n-days": 90},
		}, map[string]any{
			"data-retention-policy": map[string]any{"data": nil},
		}),
	}

	mock.inboundTriggers["ws-1"] = []map[string]any{{"id": "rt-1", "type": "run-triggers"}, {"id": "rt-2", "type": "run-triggers"}, {"id": "rt-3", "type": "run-triggers"}}
	mock.outboundTriggers["ws-1"] = []map[string]any{{"id": "rt-4", "type": "run-triggers"}}
	mock.inboundTriggers["ws-2"] = []map[string]any{{"id": "rt-5", "type": "run-triggers"}}

	mock.varsets = []map[string]any{
		{
			"id":         "vs-global",
			"type":       "varsets",
			"attributes": map[string]any{"global": true},
		},
		{
			"id":         "vs-prj-a",
			"type":       "varsets",
			"attributes": map[string]any{"global": false},
			"relationships": map[string]any{
				"projects": map[string]any{"data": []map[string]any{{"id": "prj-a", "type": "projects"}}},
			},
		},
		{
			"id":         "vs-ws-1",
			"type":       "varsets",
			"attributes": map[string]any{"global": false},
			"relationships": map[string]any{
				"workspaces": map[string]any{"data": []map[string]any{{"id": "ws-1", "type": "workspaces"}}},
			},
		},
	}

	ts := httptest.NewServer(mock)
	defer ts.Close()

	store, cat := newTestStore(t, clk)
	coll, err := governance.NewCollector(governance.Config{
		Writer:    store,
		Catalogue: cat,
		PageSize:  2,
		Clock:     clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "synth-org", APIURL: ts.URL}
	res, err := coll.Collect(context.Background(), org, newTestClient(t, ts.URL, org.EffectiveName(), clk))
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}

	if res.OrganizationID != "org-synth-01" {
		t.Fatalf("OrganizationID = %q, want org-synth-01", res.OrganizationID)
	}
	if res.Workspaces["ws-1"].RetentionMode != "delete_older" ||
		res.Workspaces["ws-2"].RetentionMode != "dont_delete" ||
		res.Workspaces["ws-3"].RetentionMode != "inherited" {
		t.Fatalf("unexpected retention modes: %+v", res.Workspaces)
	}

	rv := store.ReadAt(start)
	// Execution + auto-apply
	assertGauge(t, rv.Gauges, governance.MetricExecutionCount, telemetry.ScopeOrganization, "org-synth-01", "", "",
		[]telemetry.Attribute{{Key: telemetry.AttrExecutionMode, Value: "remote"}, {Key: governance.AttrAutoApply, Value: "enabled"}}, 1)
	assertGauge(t, rv.Gauges, governance.MetricExecutionCount, telemetry.ScopeOrganization, "org-synth-01", "", "",
		[]telemetry.Attribute{{Key: telemetry.AttrExecutionMode, Value: "agent"}, {Key: governance.AttrAutoApply, Value: "disabled"}}, 1)

	// Assessments setting
	assertGauge(t, rv.Gauges, governance.MetricAssessmentsCount, telemetry.ScopeOrganization, "org-synth-01", "", "",
		[]telemetry.Attribute{{Key: governance.AttrSetting, Value: "enabled"}}, 2)
	assertGauge(t, rv.Gauges, governance.MetricAssessmentsCount, telemetry.ScopeOrganization, "org-synth-01", "", "",
		[]telemetry.Attribute{{Key: governance.AttrSetting, Value: "disabled"}}, 1)

	// Run triggers (3+1=4 inbound, 1 outbound)
	assertGauge(t, rv.Gauges, governance.MetricRunTriggerCount, telemetry.ScopeOrganization, "org-synth-01", "", "",
		[]telemetry.Attribute{{Key: governance.AttrDirection, Value: "inbound"}}, 4)
	assertGauge(t, rv.Gauges, governance.MetricRunTriggerCount, telemetry.ScopeOrganization, "org-synth-01", "", "",
		[]telemetry.Attribute{{Key: governance.AttrDirection, Value: "outbound"}}, 1)

	// Varset attachments:
	// global: 1 per workspace -> 3 org, 2 prj-a, 1 prj-b
	// project: prj-a has 1 varset -> ws-1=1, ws-2=1 -> 2 org, 2 prj-a, 0 prj-b
	// workspace: ws-1=1 -> 1 org, 1 prj-a, 0 prj-b
	assertGauge(t, rv.Gauges, governance.MetricVarsetAttachmentCount, telemetry.ScopeOrganization, "org-synth-01", "", "",
		[]telemetry.Attribute{{Key: governance.AttrAttachmentScope, Value: "global"}}, 3)
	assertGauge(t, rv.Gauges, governance.MetricVarsetAttachmentCount, telemetry.ScopeOrganization, "org-synth-01", "", "",
		[]telemetry.Attribute{{Key: governance.AttrAttachmentScope, Value: "project"}}, 2)
	assertGauge(t, rv.Gauges, governance.MetricVarsetAttachmentCount, telemetry.ScopeOrganization, "org-synth-01", "", "",
		[]telemetry.Attribute{{Key: governance.AttrAttachmentScope, Value: "workspace"}}, 1)
	assertGauge(t, rv.Gauges, governance.MetricVarsetAttachmentCount, telemetry.ScopeProject, "org-synth-01", "prj-a", "",
		[]telemetry.Attribute{{Key: governance.AttrAttachmentScope, Value: "project"}}, 2)
	assertGauge(t, rv.Gauges, governance.MetricVarsetAttachmentCount, telemetry.ScopeWorkspace, "org-synth-01", "prj-a", "ws-1",
		[]telemetry.Attribute{{Key: governance.AttrAttachmentScope, Value: "workspace"}}, 1)

	// Series budget report must accept ExtraInstruments without error.
	profile := telemetry.DefaultBudgetProfile()
	profile.IncludeOptIn = true
	if _, err := cat.EstimateSeries(profile); err != nil {
		t.Fatalf("EstimateSeries: %v", err)
	}
}

type stubInventoryProvider struct {
	inv inventory.OrgInventory
	ok  bool
}

func (s stubInventoryProvider) Snapshot(string) (inventory.OrgInventory, bool) {
	if !s.ok {
		return inventory.OrgInventory{}, false
	}
	return s.inv.Clone(), true
}

func TestInventoryIntegrationSchedulerAndFailurePreservation(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)
	mock := newMockGovernanceServer("synth-org", "org-synth-01")
	mock.workspaces = []map[string]any{
		makeWorkspace("ws-1", "prj-a", map[string]any{"execution-mode": "remote", "auto-apply": false, "assessments-enabled": true}, nil),
		makeWorkspace("ws-2", "prj-a", map[string]any{"execution-mode": "remote", "auto-apply": true, "assessments-enabled": true}, nil),
		makeWorkspace("ws-3", "prj-b", map[string]any{"execution-mode": "local", "auto-apply": false, "assessments-enabled": false}, nil),
	}
	ts := httptest.NewServer(mock)
	defer ts.Close()

	limit := 2
	admitter, err := telemetry.NewEntityAdmitter(limit)
	if err != nil {
		t.Fatalf("NewEntityAdmitter: %v", err)
	}
	admission, err := admitter.Admit("org-synth-01", []string{"ws-1", "ws-2", "ws-3"})
	if err != nil {
		t.Fatalf("Admit: %v", err)
	}

	invProv := stubInventoryProvider{
		ok: true,
		inv: inventory.OrgInventory{
			OrganizationName: "synth-org",
			OrganizationID:   "org-synth-01",
			Workspaces: map[string]inventory.WorkspaceRecord{
				"ws-1": {ID: "ws-1", ProjectID: "prj-a"},
				"ws-2": {ID: "ws-2", ProjectID: "prj-a"},
				"ws-3": {ID: "ws-3", ProjectID: "prj-b"},
			},
			Admission: admission,
		},
	}

	store, cat := newTestStore(t, clk)
	coll, err := governance.NewCollector(governance.Config{
		Writer:         store,
		Inventory:      invProv,
		Catalogue:      cat,
		WorkspaceLimit: &limit,
		Clock:          clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "synth-org", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk)
	job := coll.Job(org, client, governance.WithJobMaxJitter(scheduler.NoJitter))
	if job.Class != scheduler.ClassDetail {
		t.Fatalf("job.Class = %q, want detail", job.Class)
	}
	if job.Interval != 30*time.Minute {
		t.Fatalf("job.Interval = %v, want 30m", job.Interval)
	}

	sched, err := scheduler.New(scheduler.Config{
		Workers:       2,
		InitialJitter: scheduler.NoJitter,
		Clock:         clk,
		Rand:          scheduler.ZeroRand,
		ClassifyError: schedule.ClassifyError,
	})
	if err != nil {
		t.Fatalf("scheduler.New: %v", err)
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
		return len(st.Jobs) == 1 && st.Jobs[0].TotalSuccesses == 1
	})

	// Because Inventory provided orgID, /api/v2/organizations/synth-org did not need to be called.
	if slices.Contains(mock.paths(), "/api/v2/organizations/synth-org") {
		t.Fatalf("expected inventory OrganizationID reuse without extra /organizations call, paths=%v", mock.paths())
	}

	rv1 := store.ReadAt(clk.Now())
	var wsExecutionSeries int
	var excludedVal float64
	for _, g := range rv1.Gauges {
		if g.Instrument == governance.MetricExecutionCount && g.Scope == telemetry.ScopeWorkspace {
			wsExecutionSeries++
			if !admission.IsAdmitted(g.WorkspaceID) {
				t.Fatalf("unadmitted workspace %q emitted", g.WorkspaceID)
			}
		}
		if g.Instrument == telemetry.MetricCardinalityExcluded {
			excludedVal = g.Value
		}
	}
	if wsExecutionSeries != 2 || excludedVal != 1 {
		t.Fatalf("wsExecutionSeries=%d excludedVal=%v, want 2 and 1", wsExecutionSeries, excludedVal)
	}

	// Inject 503 on varsets and advance 30m: prior generation must stay intact with CoverageUnavailable.
	mock.setStatus("/api/v2/organizations/synth-org/varsets", http.StatusServiceUnavailable)
	clk.Advance(30 * time.Minute)
	waitUntil(t, ctx, func() bool {
		st := sched.Stats()
		return st.Jobs[0].TotalFailures >= 1
	})

	rv2 := store.ReadAt(clk.Now())
	if len(rv2.Partitions) != 1 || rv2.Partitions[0].Coverage != snapshot.CoverageUnavailable || rv2.Partitions[0].Generation != 1 {
		t.Fatalf("expected preserved generation=1 and CoverageUnavailable, got %+v", rv2.Partitions)
	}
	// Previous remote+disabled count (1) and remote+enabled count (1) are preserved intact.
	assertGauge(t, rv2.Gauges, governance.MetricExecutionCount, telemetry.ScopeOrganization, "org-synth-01", "", "",
		[]telemetry.Attribute{{Key: telemetry.AttrExecutionMode, Value: "remote"}, {Key: governance.AttrAutoApply, Value: "disabled"}}, 1)
	assertGauge(t, rv2.Gauges, governance.MetricExecutionCount, telemetry.ScopeOrganization, "org-synth-01", "", "",
		[]telemetry.Attribute{{Key: telemetry.AttrExecutionMode, Value: "remote"}, {Key: governance.AttrAutoApply, Value: "enabled"}}, 1)
}

func assertNoCanariesInTelemetry(t *testing.T, cat *telemetry.Catalogue, obs []telemetry.Observation, canaries []string) {
	t.Helper()
	for _, o := range obs {
		if err := cat.ValidateObservation(o); err != nil {
			t.Fatalf("ValidateObservation(%s): %v", o.Instrument, err)
		}
		for _, a := range o.AllAttributes() {
			if telemetry.IsForbiddenAttributeKey(a.Key) {
				t.Fatalf("forbidden attribute key %q on %s", a.Key, o.Instrument)
			}
			for _, c := range canaries {
				if strings.Contains(a.Key, c) || strings.Contains(a.Value, c) {
					t.Fatalf("canary %q leaked into OTLP attribute %s=%q on %s", c, a.Key, a.Value, o.Instrument)
				}
			}
		}
		promLabels, err := o.PrometheusLabels()
		if err != nil {
			t.Fatalf("PrometheusLabels(%s): %v", o.Instrument, err)
		}
		for _, a := range promLabels {
			if telemetry.IsForbiddenAttributeKey(a.Key) {
				t.Fatalf("forbidden Prometheus label %q on %s", a.Key, o.Instrument)
			}
			for _, c := range canaries {
				if strings.Contains(a.Key, c) || strings.Contains(a.Value, c) {
					t.Fatalf("canary %q leaked into Prometheus label %s=%q on %s", c, a.Key, a.Value, o.Instrument)
				}
			}
		}
	}
}

func filterMetric(obs []telemetry.Observation, instrument string) []telemetry.Observation {
	var out []telemetry.Observation
	for _, o := range obs {
		if o.Instrument == instrument {
			out = append(out, o)
		}
	}
	return out
}

func assertGauge(
	t *testing.T,
	obs []telemetry.Observation,
	instrument string,
	scope telemetry.Scope,
	orgID, projectID, workspaceID string,
	attrs []telemetry.Attribute,
	want float64,
) {
	t.Helper()
	for _, o := range obs {
		if o.Instrument != instrument || o.Scope != scope || o.OrganizationID != orgID || o.ProjectID != projectID || o.WorkspaceID != workspaceID {
			continue
		}
		if attrsMatch(o.Attributes, attrs) {
			if o.Value != want {
				t.Fatalf("%s(%s org=%s proj=%s ws=%s attrs=%v) = %v, want %v",
					instrument, scope, orgID, projectID, workspaceID, attrs, o.Value, want)
			}
			return
		}
	}
	t.Fatalf("missing observation %s(%s org=%s proj=%s ws=%s attrs=%v); got %s",
		instrument, scope, orgID, projectID, workspaceID, attrs, formatInstruments(obs, instrument))
}

func attrsMatch(got, want []telemetry.Attribute) bool {
	if len(got) != len(want) {
		return false
	}
	for _, w := range want {
		found := false
		for _, g := range got {
			if g.Key == w.Key && g.Value == w.Value {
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

func formatInstruments(obs []telemetry.Observation, instrument string) string {
	var parts []string
	for _, o := range obs {
		if o.Instrument == instrument {
			parts = append(parts, fmt.Sprintf("{scope=%s org=%s proj=%s ws=%s attrs=%v val=%v}", o.Scope, o.OrganizationID, o.ProjectID, o.WorkspaceID, o.Attributes, o.Value))
		}
	}
	return strings.Join(parts, "; ")
}

func waitUntil(t *testing.T, ctx context.Context, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		if cond() {
			return
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			t.Fatalf("condition not met before timeout")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestRecoverableItemsTransfersAndHYOK(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)
	mock := newMockGovernanceServer("synth-org", "org-synth-01")
	mock.pageSize = 1 // Exercise multi-page pagination across all new endpoints.

	mock.workspaces = []map[string]any{
		makeWorkspace("ws-1", "prj-a", map[string]any{"execution-mode": "remote", "auto-apply": false, "assessments-enabled": true}, nil),
	}

	mock.recoverableItems = []map[string]any{
		{
			"id":   "rec-expired-exp",
			"type": "recoverable-items",
			"attributes": map[string]any{
				"expires-at":          now.Add(-2 * time.Hour).Format(time.RFC3339),
				"unmanaged-resources": 4,
			},
		},
		{
			"id":   "rec-expired-perm",
			"type": "recoverable-items",
			"attributes": map[string]any{
				"expires-at":             now.Add(10 * 24 * time.Hour).Format(time.RFC3339),
				"permanently-deleted-at": now.Add(-1 * time.Minute).Format(time.RFC3339),
				"unmanaged-resources":    2,
			},
		},
		{
			"id":   "rec-0-7d",
			"type": "recoverable-items",
			"attributes": map[string]any{
				"expires-at":          now.Add(3 * 24 * time.Hour).Format(time.RFC3339),
				"unmanaged-resources": 7,
			},
		},
		{
			"id":   "rec-7-30d",
			"type": "recoverable-items",
			"attributes": map[string]any{
				"expires-at":          now.Add(20 * 24 * time.Hour).Format(time.RFC3339),
				"unmanaged-resources": nil,
			},
		},
		{
			"id":   "rec-later",
			"type": "recoverable-items",
			"attributes": map[string]any{
				"expires-at":          now.Add(45 * 24 * time.Hour).Format(time.RFC3339),
				"unmanaged-resources": 3,
			},
		},
		{
			"id":   "rec-none",
			"type": "recoverable-items",
			"attributes": map[string]any{
				"expires-at": nil,
			},
		},
		{
			"id":   "rec-unknown",
			"type": "recoverable-items",
			"attributes": map[string]any{
				"expires-at": "not-a-valid-timestamp",
			},
		},
	}

	mock.workspaceTransfers = []map[string]any{
		{
			"id":   "wt-src",
			"type": "workspace-transfers",
			"attributes": map[string]any{
				"status":                      "paused",
				"source-organization-id":      "org-synth-01",
				"destination-organization-id": "org-other-99",
			},
		},
		{
			"id":   "wt-dst",
			"type": "workspace-transfers",
			"attributes": map[string]any{
				"status":                      "completed",
				"source-organization-id":      "org-other-99",
				"destination-organization-id": "org-synth-01",
			},
		},
		{
			"id":   "wt-rel",
			"type": "workspace-transfers",
			"attributes": map[string]any{
				"status": "pending",
			},
			"relationships": map[string]any{
				"source-organization": map[string]any{"data": map[string]any{"id": "org-synth-01", "type": "organizations"}},
			},
		},
		{
			"id":   "wt-new-status",
			"type": "workspace-transfers",
			"attributes": map[string]any{
				"status":                 "unrecognized_state",
				"source-organization-id": "org-synth-01",
			},
		},
		// Must be filtered out because it belongs to unrelated organizations.
		{
			"id":   "wt-unrelated",
			"type": "workspace-transfers",
			"attributes": map[string]any{
				"status":                      "failed",
				"source-organization-id":      "org-foreign-01",
				"destination-organization-id": "org-foreign-02",
			},
		},
	}

	mock.hyokConfigs = []map[string]any{
		{
			"id":   "hc-primary",
			"type": "hyok-configurations",
			"attributes": map[string]any{
				"status":  "available",
				"primary": true,
			},
		},
		{
			"id":   "hc-failed",
			"type": "hyok-configurations",
			"attributes": map[string]any{
				"status":  "test-failed",
				"primary": false,
			},
		},
	}
	mock.hyokKeyVersions["hc-primary"] = []map[string]any{
		{
			"id":   "hkcv-1",
			"type": "hyok-customer-key-versions",
			"attributes": map[string]any{
				"status":             "available",
				"workspaces-secured": 14,
			},
		},
		{
			"id":   "hkcv-2",
			"type": "hyok-customer-key-versions",
			"attributes": map[string]any{
				"status":             "revoked",
				"workspaces-secured": 2,
			},
		},
	}
	mock.hyokKeyVersions["hc-failed"] = []map[string]any{
		{
			"id":   "hkcv-3",
			"type": "hyok-customer-key-versions",
			"attributes": map[string]any{
				"status":             "test_failed",
				"workspaces-secured": 0,
			},
		},
		{
			"id":   "hkcv-4",
			"type": "hyok-customer-key-versions",
			"attributes": map[string]any{
				"status":             "revocation_failed",
				"workspaces-secured": 1,
			},
		},
		{
			"id":   "hkcv-5",
			"type": "hyok-customer-key-versions",
			"attributes": map[string]any{
				"status":             "errored",
				"workspaces-secured": 0,
			},
		},
		{
			"id":   "hkcv-6",
			"type": "hyok-customer-key-versions",
			"attributes": map[string]any{
				"status":             "untested",
				"workspaces-secured": 0,
			},
		},
	}

	ts := httptest.NewServer(mock)
	defer ts.Close()

	store, cat := newTestStore(t, clk)
	coll, err := governance.NewCollector(governance.Config{
		Writer:                    store,
		Catalogue:                 cat,
		PageSize:                  1,
		IncludeRecoverableItems:   true,
		IncludeWorkspaceTransfers: true,
		IncludeHYOK:               true,
		Clock:                     clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "synth-org", ID: "org-synth-01", APIURL: ts.URL}
	res, err := coll.Collect(context.Background(), org, newTestClient(t, ts.URL, org.EffectiveName(), clk))
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if res.Coverage != snapshot.CoverageHealthy {
		t.Fatalf("Coverage = %q, want healthy", res.Coverage)
	}
	if res.RecoverableItemsStatus != governance.SurfaceAvailable ||
		res.WorkspaceTransfersStatus != governance.SurfaceAvailable ||
		res.HYOKStatus != governance.SurfaceAvailable {
		t.Fatalf("unexpected surface statuses: rec=%q tr=%q hyok=%q",
			res.RecoverableItemsStatus, res.WorkspaceTransfersStatus, res.HYOKStatus)
	}
	if res.RecoverableUnmanagedTotal == nil || *res.RecoverableUnmanagedTotal != 16 {
		t.Fatalf("RecoverableUnmanagedTotal = %v, want 16", res.RecoverableUnmanagedTotal)
	}
	if res.HYOKConfigurationsTotal == nil || *res.HYOKConfigurationsTotal != 2 ||
		res.HYOKKeyVersionsTotal == nil || *res.HYOKKeyVersionsTotal != 6 ||
		res.HYOKWorkspacesSecuredTotal == nil || *res.HYOKWorkspacesSecuredTotal != 17 {
		t.Fatalf("unexpected HYOK totals: cfg=%v kv=%v ws=%v",
			res.HYOKConfigurationsTotal, res.HYOKKeyVersionsTotal, res.HYOKWorkspacesSecuredTotal)
	}

	rv := store.ReadAt(now)
	assertGauge(t, rv.Gauges, governance.MetricRecoverableItemCount, telemetry.ScopeOrganization, "org-synth-01", "", "",
		[]telemetry.Attribute{{Key: telemetry.AttrExpiryBand, Value: "expired"}}, 2)
	assertGauge(t, rv.Gauges, governance.MetricRecoverableItemCount, telemetry.ScopeOrganization, "org-synth-01", "", "",
		[]telemetry.Attribute{{Key: telemetry.AttrExpiryBand, Value: "0-7d"}}, 1)
	assertGauge(t, rv.Gauges, governance.MetricRecoverableItemCount, telemetry.ScopeOrganization, "org-synth-01", "", "",
		[]telemetry.Attribute{{Key: telemetry.AttrExpiryBand, Value: "7-30d"}}, 1)
	assertGauge(t, rv.Gauges, governance.MetricRecoverableItemCount, telemetry.ScopeOrganization, "org-synth-01", "", "",
		[]telemetry.Attribute{{Key: telemetry.AttrExpiryBand, Value: "later"}}, 1)
	assertGauge(t, rv.Gauges, governance.MetricRecoverableItemCount, telemetry.ScopeOrganization, "org-synth-01", "", "",
		[]telemetry.Attribute{{Key: telemetry.AttrExpiryBand, Value: "none"}}, 1)
	assertGauge(t, rv.Gauges, governance.MetricRecoverableItemCount, telemetry.ScopeOrganization, "org-synth-01", "", "",
		[]telemetry.Attribute{{Key: telemetry.AttrExpiryBand, Value: telemetry.ValueUnknown}}, 1)
	assertGauge(t, rv.Gauges, governance.MetricRecoverableUnmanagedResourceCount, telemetry.ScopeOrganization, "org-synth-01", "", "",
		nil, 16)

	assertGauge(t, rv.Gauges, governance.MetricWorkspaceTransferCount, telemetry.ScopeOrganization, "org-synth-01", "", "",
		[]telemetry.Attribute{{Key: telemetry.AttrStatus, Value: "paused"}}, 1)
	assertGauge(t, rv.Gauges, governance.MetricWorkspaceTransferCount, telemetry.ScopeOrganization, "org-synth-01", "", "",
		[]telemetry.Attribute{{Key: telemetry.AttrStatus, Value: "completed"}}, 1)
	assertGauge(t, rv.Gauges, governance.MetricWorkspaceTransferCount, telemetry.ScopeOrganization, "org-synth-01", "", "",
		[]telemetry.Attribute{{Key: telemetry.AttrStatus, Value: "queued"}}, 1)
	assertGauge(t, rv.Gauges, governance.MetricWorkspaceTransferCount, telemetry.ScopeOrganization, "org-synth-01", "", "",
		[]telemetry.Attribute{{Key: telemetry.AttrStatus, Value: telemetry.ValueUnknown}}, 1)
	assertGauge(t, rv.Gauges, governance.MetricWorkspaceTransferCount, telemetry.ScopeOrganization, "org-synth-01", "", "",
		[]telemetry.Attribute{{Key: telemetry.AttrStatus, Value: "failed"}}, 0)

	assertGauge(t, rv.Gauges, governance.MetricHYOKConfigurationCount, telemetry.ScopeOrganization, "org-synth-01", "", "",
		[]telemetry.Attribute{{Key: telemetry.AttrStatus, Value: "available"}, {Key: governance.AttrPrimary, Value: "true"}}, 1)
	assertGauge(t, rv.Gauges, governance.MetricHYOKConfigurationCount, telemetry.ScopeOrganization, "org-synth-01", "", "",
		[]telemetry.Attribute{{Key: telemetry.AttrStatus, Value: "test_failed"}, {Key: governance.AttrPrimary, Value: "false"}}, 1)
	assertGauge(t, rv.Gauges, governance.MetricHYOKKeyVersionCount, telemetry.ScopeOrganization, "org-synth-01", "", "",
		[]telemetry.Attribute{{Key: telemetry.AttrStatus, Value: "available"}}, 1)
	assertGauge(t, rv.Gauges, governance.MetricHYOKKeyVersionCount, telemetry.ScopeOrganization, "org-synth-01", "", "",
		[]telemetry.Attribute{{Key: telemetry.AttrStatus, Value: "revoked"}}, 1)
	assertGauge(t, rv.Gauges, governance.MetricHYOKKeyVersionCount, telemetry.ScopeOrganization, "org-synth-01", "", "",
		[]telemetry.Attribute{{Key: telemetry.AttrStatus, Value: "test_failed"}}, 1)
	assertGauge(t, rv.Gauges, governance.MetricHYOKKeyVersionCount, telemetry.ScopeOrganization, "org-synth-01", "", "",
		[]telemetry.Attribute{{Key: telemetry.AttrStatus, Value: "revocation_failed"}}, 1)
	assertGauge(t, rv.Gauges, governance.MetricHYOKKeyVersionCount, telemetry.ScopeOrganization, "org-synth-01", "", "",
		[]telemetry.Attribute{{Key: telemetry.AttrStatus, Value: "errored"}}, 1)
	assertGauge(t, rv.Gauges, governance.MetricHYOKKeyVersionCount, telemetry.ScopeOrganization, "org-synth-01", "", "",
		[]telemetry.Attribute{{Key: telemetry.AttrStatus, Value: "untested"}}, 1)
	assertGauge(t, rv.Gauges, governance.MetricHYOKKeyVersionCount, telemetry.ScopeOrganization, "org-synth-01", "", "",
		[]telemetry.Attribute{{Key: telemetry.AttrStatus, Value: telemetry.ValueUnknown}}, 0)
	assertGauge(t, rv.Gauges, governance.MetricHYOKWorkspacesSecuredCount, telemetry.ScopeOrganization, "org-synth-01", "", "",
		nil, 17)

	// Verify Prometheus exposition and series budget checks pass.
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
		"hcp_terraform_governance_recoverable_item_count",
		"hcp_terraform_governance_recoverable_item_unmanaged_resource_count",
		"hcp_terraform_governance_workspace_transfer_count",
		"hcp_terraform_governance_hyok_configuration_count",
		"hcp_terraform_governance_hyok_key_version_count",
		"hcp_terraform_governance_hyok_workspaces_secured_count",
	} {
		if !foundFamilies[wantFamily] {
			t.Fatalf("expected Prometheus family %q in reg.Gather()", wantFamily)
		}
	}

	profile := telemetry.DefaultBudgetProfile()
	profile.IncludeOptIn = true
	if _, err := cat.EstimateSeries(profile); err != nil {
		t.Fatalf("EstimateSeries: %v", err)
	}
}

func TestNewGovernanceSubSurfacesDegradeCleanlyOn403And404(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)

	for _, statusCode := range []int{http.StatusForbidden, http.StatusNotFound} {
		wantSurface := governance.SurfaceDenied
		if statusCode == http.StatusNotFound {
			wantSurface = governance.SurfaceUnavailable
		}

		t.Run(fmt.Sprintf("all_new_surfaces_%d", statusCode), func(t *testing.T) {
			clk := scheduler.NewFakeClock(now)
			mock := newMockGovernanceServer("synth-org", "org-synth-01")
			mock.workspaces = []map[string]any{
				makeWorkspace("ws-1", "prj-a", map[string]any{"execution-mode": "remote", "auto-apply": false, "assessments-enabled": true}, nil),
			}
			mock.setStatus("/api/v2/organizations/synth-org/recoverable-items", statusCode)
			mock.setStatus("/api/v2/workspace-transfers", statusCode)
			mock.setStatus("/api/v2/organizations/synth-org/hyok-configurations", statusCode)

			ts := httptest.NewServer(mock)
			defer ts.Close()

			store, cat := newTestStore(t, clk)
			coll, err := governance.NewCollector(governance.Config{
				Writer:                    store,
				Catalogue:                 cat,
				IncludeRecoverableItems:   true,
				IncludeWorkspaceTransfers: true,
				IncludeHYOK:               true,
				Clock:                     clk.Now,
			})
			if err != nil {
				t.Fatalf("NewCollector: %v", err)
			}

			org := config.OrganizationConfig{Name: "synth-org", ID: "org-synth-01", APIURL: ts.URL}
			res, err := coll.Collect(context.Background(), org, newTestClient(t, ts.URL, org.EffectiveName(), clk))
			if err != nil {
				t.Fatalf("Collect: %v", err)
			}
			if res.Coverage != snapshot.CoveragePartial {
				t.Fatalf("Coverage = %q, want partial", res.Coverage)
			}
			if res.RecoverableItemsStatus != wantSurface || res.WorkspaceTransfersStatus != wantSurface || res.HYOKStatus != wantSurface {
				t.Fatalf("unexpected surface statuses: rec=%q tr=%q hyok=%q (want %q)",
					res.RecoverableItemsStatus, res.WorkspaceTransfersStatus, res.HYOKStatus, wantSurface)
			}

			rv := store.ReadAt(now)
			// Base workspace governance metrics remain healthy.
			assertGauge(t, rv.Gauges, governance.MetricExecutionCount, telemetry.ScopeOrganization, "org-synth-01", "", "",
				[]telemetry.Attribute{{Key: telemetry.AttrExecutionMode, Value: "remote"}, {Key: governance.AttrAutoApply, Value: "disabled"}}, 1)

			// No fabricated zeros for any denied/unavailable sub-surface.
			for _, omitted := range []string{
				governance.MetricRecoverableItemCount,
				governance.MetricRecoverableUnmanagedResourceCount,
				governance.MetricWorkspaceTransferCount,
				governance.MetricHYOKConfigurationCount,
				governance.MetricHYOKKeyVersionCount,
				governance.MetricHYOKWorkspacesSecuredCount,
			} {
				if got := filterMetric(rv.Gauges, omitted); len(got) != 0 {
					t.Fatalf("must not fabricate %q on HTTP %d: %+v", omitted, statusCode, got)
				}
			}
		})
	}

	t.Run("hyok_key_versions_403_keeps_configs_without_key_zeros", func(t *testing.T) {
		clk := scheduler.NewFakeClock(now)
		mock := newMockGovernanceServer("synth-org", "org-synth-01")
		mock.workspaces = []map[string]any{
			makeWorkspace("ws-1", "prj-a", map[string]any{"execution-mode": "remote"}, nil),
		}
		mock.hyokConfigs = []map[string]any{
			{"id": "hc-1", "type": "hyok-configurations", "attributes": map[string]any{"status": "available", "primary": true}},
		}
		mock.setStatus("/api/v2/hyok-configurations/hc-1/hyok-customer-key-versions", http.StatusForbidden)

		ts := httptest.NewServer(mock)
		defer ts.Close()

		store, cat := newTestStore(t, clk)
		coll, err := governance.NewCollector(governance.Config{
			Writer:      store,
			Catalogue:   cat,
			IncludeHYOK: true,
			Clock:       clk.Now,
		})
		if err != nil {
			t.Fatalf("NewCollector: %v", err)
		}

		org := config.OrganizationConfig{Name: "synth-org", ID: "org-synth-01", APIURL: ts.URL}
		res, err := coll.Collect(context.Background(), org, newTestClient(t, ts.URL, org.EffectiveName(), clk))
		if err != nil {
			t.Fatalf("Collect: %v", err)
		}
		if res.Coverage != snapshot.CoveragePartial || res.HYOKStatus != governance.SurfacePartial {
			t.Fatalf("unexpected status: coverage=%q hyok=%q", res.Coverage, res.HYOKStatus)
		}
		if res.HYOKConfigurationsTotal == nil || *res.HYOKConfigurationsTotal != 1 || res.HYOKKeyVersionsTotal != nil || res.HYOKWorkspacesSecuredTotal != nil {
			t.Fatalf("unexpected partial HYOK summary: %+v", res)
		}

		rv := store.ReadAt(now)
		assertGauge(t, rv.Gauges, governance.MetricHYOKConfigurationCount, telemetry.ScopeOrganization, "org-synth-01", "", "",
			[]telemetry.Attribute{{Key: telemetry.AttrStatus, Value: "available"}, {Key: governance.AttrPrimary, Value: "true"}}, 1)
		for _, omitted := range []string{governance.MetricHYOKKeyVersionCount, governance.MetricHYOKWorkspacesSecuredCount} {
			if got := filterMetric(rv.Gauges, omitted); len(got) != 0 {
				t.Fatalf("must not fabricate %q when key versions returned 403: %+v", omitted, got)
			}
		}
	})

	t.Run("inventory_recoverable_items_disabled_short_circuits", func(t *testing.T) {
		clk := scheduler.NewFakeClock(now)
		mock := newMockGovernanceServer("synth-org", "org-synth-01")
		mock.workspaces = []map[string]any{
			makeWorkspace("ws-1", "prj-a", map[string]any{"execution-mode": "remote"}, nil),
		}
		ts := httptest.NewServer(mock)
		defer ts.Close()

		invProv := stubInventoryProvider{
			ok: true,
			inv: inventory.OrgInventory{
				OrganizationName: "synth-org",
				OrganizationID:   "org-synth-01",
				Workspaces:       map[string]inventory.WorkspaceRecord{"ws-1": {ID: "ws-1", ProjectID: "prj-a"}},
				Capabilities:     map[string]bool{"recoverable-items-enabled": false},
			},
		}

		store, cat := newTestStore(t, clk)
		coll, err := governance.NewCollector(governance.Config{
			Writer:                  store,
			Inventory:               invProv,
			Catalogue:               cat,
			IncludeRecoverableItems: true,
			Clock:                   clk.Now,
		})
		if err != nil {
			t.Fatalf("NewCollector: %v", err)
		}

		org := config.OrganizationConfig{Name: "synth-org", ID: "org-synth-01", APIURL: ts.URL}
		res, err := coll.Collect(context.Background(), org, newTestClient(t, ts.URL, org.EffectiveName(), clk))
		if err != nil {
			t.Fatalf("Collect: %v", err)
		}
		if res.RecoverableItemsStatus != governance.SurfaceUnavailable {
			t.Fatalf("RecoverableItemsStatus = %q, want unavailable", res.RecoverableItemsStatus)
		}
		if slices.Contains(mock.paths(), "/api/v2/organizations/synth-org/recoverable-items") {
			t.Fatalf("expected short-circuit without calling /recoverable-items")
		}
	})
}

func TestNewGovernanceSubSurfacesAdversarialCanaries(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)
	mock := newMockGovernanceServer("synth-org", "org-synth-01")

	canaries := []string{
		"CANARY_RECOVERABLE_NAME_801",
		"CANARY_WS_PREFIX_802",
		"CANARY_WS_SUFFIX_803",
		"CANARY_PAUSE_REASON_804",
		"CANARY_KEK_ID_805",
		"CANARY_KMS_OPTIONS_806",
		"CANARY_HYOK_NAME_807",
		"CANARY_HYOK_ERROR_808",
		"CANARY_ENCRYPTED_DEK_809",
	}

	mock.workspaces = []map[string]any{
		makeWorkspace("ws-1", "prj-a", map[string]any{"execution-mode": "remote"}, nil),
	}
	mock.recoverableItems = []map[string]any{
		{
			"id":   "rec-1",
			"type": "recoverable-items",
			"attributes": map[string]any{
				"recoverable-name":    canaries[0],
				"expires-at":          now.Add(2 * 24 * time.Hour).Format(time.RFC3339),
				"unmanaged-resources": 1,
			},
		},
	}
	mock.workspaceTransfers = []map[string]any{
		{
			"id":   "wt-1",
			"type": "workspace-transfers",
			"attributes": map[string]any{
				"status":                 "paused",
				"source-organization-id": "org-synth-01",
				"workspace-prefix":       canaries[1],
				"workspace-suffix":       canaries[2],
				"pause-reason":           canaries[3],
			},
		},
	}
	mock.hyokConfigs = []map[string]any{
		{
			"id":   "hc-1",
			"type": "hyok-configurations",
			"attributes": map[string]any{
				"status":      "test_failed",
				"primary":     true,
				"name":        canaries[6],
				"kek-id":      canaries[4],
				"kms-options": map[string]any{"region": canaries[5], "role-arn": canaries[5]},
				"error":       canaries[7],
			},
			"relationships": map[string]any{
				"oidc-configuration": map[string]any{"links": map[string]any{"related": "/api/v2/oidc-configurations/oidc-1"}},
			},
		},
	}
	mock.hyokKeyVersions["hc-1"] = []map[string]any{
		{
			"id":   "hkcv-1",
			"type": "hyok-customer-key-versions",
			"attributes": map[string]any{
				"status":             "test_failed",
				"workspaces-secured": 5,
				"error":              canaries[7],
				"key-version":        "v42",
				"encrypted-dek":      canaries[8],
			},
			"relationships": map[string]any{
				"hyok-encrypted-data-keys": map[string]any{"links": map[string]any{"related": "/api/v2/hyok-encrypted-data-keys/dek-1"}},
			},
		},
	}

	var forbiddenHits atomic.Int32
	guarded := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "hyok-encrypted-data-keys") || strings.Contains(r.URL.Path, "oidc-configurations") {
			forbiddenHits.Add(1)
			writeErr(w, http.StatusForbidden, canaries[8])
			return
		}
		mock.ServeHTTP(w, r)
	})
	ts := httptest.NewServer(guarded)
	defer ts.Close()

	store, cat := newTestStore(t, clk)
	coll, err := governance.NewCollector(governance.Config{
		Writer:                    store,
		Catalogue:                 cat,
		IncludeRecoverableItems:   true,
		IncludeWorkspaceTransfers: true,
		IncludeHYOK:               true,
		Clock:                     clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "synth-org", ID: "org-synth-01", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk)
	res, err := coll.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if forbiddenHits.Load() != 0 {
		t.Fatalf("collector hit %d forbidden HYOK/OIDC paths", forbiddenHits.Load())
	}

	rv := store.ReadAt(now)
	assertNoCanariesInTelemetry(t, cat, rv.Gauges, canaries)
	rawRes, _ := json.Marshal(res)
	for _, c := range canaries {
		if strings.Contains(string(rawRes), c) {
			t.Fatalf("canary %q leaked into OrgGovernance result", c)
		}
	}

	// Verify 500 error with canary detail never leaks into returned error or partition LastError.
	mock.setStatus("/api/v2/organizations/synth-org/hyok-configurations", http.StatusInternalServerError)
	mock.mu.Lock()
	mock.errDetails["/api/v2/organizations/synth-org/hyok-configurations"] = canaries[7]
	mock.mu.Unlock()

	_, err = coll.Collect(context.Background(), org, client)
	if err == nil {
		t.Fatal("expected error on 500 hyok-configurations")
	}
	if strings.Contains(err.Error(), canaries[7]) {
		t.Fatalf("error leaked upstream canary detail: %v", err)
	}
	rvErr := store.ReadAt(now)
	for _, p := range rvErr.Partitions {
		if strings.Contains(p.LastError, canaries[7]) {
			t.Fatalf("partition LastError leaked upstream canary detail: %s", p.LastError)
		}
	}
}

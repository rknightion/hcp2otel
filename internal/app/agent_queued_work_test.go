package app_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"

	"github.com/rknightion/hcp2otel/internal/app"
	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/scheduler"
)

func promPoolGauge(fams map[string]*dto.MetricFamily, family, orgID, pool string) (float64, bool) {
	mf, ok := fams[family]
	if !ok {
		return 0, false
	}
	for _, m := range mf.GetMetric() {
		if promLabel(m, "scope") == "organization" && promLabel(m, "hcp_organization_id") == orgID && promLabel(m, "pool") == pool {
			return m.GetGauge().GetValue(), true
		}
	}
	return 0, false
}

// TestService_AgentPoolQueuedRunsAndSaturationFromRunsSnapshot drives the real
// service against a local fake upstream whose Explorer is denied (so inventory
// has no current-run status) and proves queued_runs and saturation_ratio are
// derived from pending runs on workspaces assigned to each agent pool.
func TestService_AgentPoolQueuedRunsAndSaturationFromRunsSnapshot(t *testing.T) {
	const (
		orgName = "org-queue"
		orgID   = "org-queue-01"
		token   = "synthetic-queue-token"
	)
	now := time.Now().UTC()

	writeJSON := func(w http.ResponseWriter, body any) {
		w.Header().Set("Content-Type", "application/vnd.api+json")
		if err := json.NewEncoder(w).Encode(body); err != nil {
			t.Errorf("encode json: %v", err)
		}
	}
	rel := func(id, typ string) map[string]any {
		return map[string]any{"data": map[string]any{"id": id, "type": typ}}
	}
	workspace := func(id, pool, run string) map[string]any {
		return map[string]any{
			"id":   id,
			"type": "workspaces",
			"attributes": map[string]any{
				"name":           id,
				"execution-mode": "agent",
				"updated-at":     now.Add(-time.Hour).Format(time.RFC3339),
			},
			"relationships": map[string]any{
				"project":     rel("prj-queue-01", "projects"),
				"agent-pool":  rel(pool, "agent-pools"),
				"current-run": rel(run, "runs"),
			},
		}
	}
	pendingRun := func(id, ws string) map[string]any {
		return map[string]any{
			"id":   id,
			"type": "runs",
			"attributes": map[string]any{
				"status":     "pending",
				"created-at": now.Add(-2 * time.Minute).Format(time.RFC3339),
			},
			"relationships": map[string]any{"workspace": rel(ws, "workspaces")},
		}
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+token {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/api/v2/organizations/" + orgName:
			writeJSON(w, map[string]any{"data": map[string]any{"id": orgID, "type": "organizations", "attributes": map[string]any{"name": orgName}}})
		case "/api/v2/organizations/" + orgName + "/projects":
			writeJSON(w, map[string]any{"data": []map[string]any{{"id": "prj-queue-01", "type": "projects", "attributes": map[string]any{"name": "core"}}}})
		case "/api/v2/organizations/" + orgName + "/workspaces":
			writeJSON(w, map[string]any{"data": []map[string]any{
				workspace("ws-busy-01", "apool-busy", "run-busy-01"),
				workspace("ws-empty-01", "apool-empty", "run-empty-01"),
			}})
		case "/api/v2/organizations/" + orgName + "/runs":
			writeJSON(w, map[string]any{"data": []map[string]any{
				pendingRun("run-busy-01", "ws-busy-01"),
				pendingRun("run-empty-01", "ws-empty-01"),
			}})
		case "/api/v2/organizations/" + orgName + "/agent-pools":
			writeJSON(w, map[string]any{"data": []map[string]any{
				{"id": "apool-busy", "type": "agent-pools", "attributes": map[string]any{"name": "busy"}},
				{"id": "apool-empty", "type": "agent-pools", "attributes": map[string]any{"name": "empty"}},
			}})
		case "/api/v2/agent-pools/apool-busy/agents":
			writeJSON(w, map[string]any{"data": []map[string]any{{
				"id": "agent-01", "type": "agents",
				"attributes": map[string]any{"status": "busy", "last-ping-at": time.Now().UTC().Format(time.RFC3339)},
			}}})
		case "/api/v2/agent-pools/apool-empty/agents":
			writeJSON(w, map[string]any{"data": []map[string]any{}})
		default:
			// Explorer and every other optional read is denied or absent.
			http.Error(w, `{"errors":[{"status":"403","title":"forbidden"}]}`, http.StatusForbidden)
		}
	})
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)

	otlpOff := false
	cfg := config.Config{
		Terraform: config.TerraformConfig{
			APIURL: ts.URL,
			Organizations: []config.OrganizationConfig{{
				Name: orgName, ID: orgID, Principal: "reader", APIURL: ts.URL, Token: config.NewSecret(token),
			}},
		},
		OTLP:       config.OTLPConfig{Enabled: &otlpOff},
		Prometheus: config.PrometheusConfig{Enabled: true, Listen: config.DefaultPrometheusListen, Path: config.DefaultPrometheusPath},
		Scheduler: config.SchedulerConfig{
			RequestsPerSecond:         50,
			OrganizationRunsPerMinute: 120,
			Workers:                   4,
			InventoryInterval:         config.Duration(150 * time.Millisecond),
			RunsInterval:              config.Duration(150 * time.Millisecond),
			RunsInitialLookback:       config.Duration(24 * time.Hour),
			AssessmentsInterval:       config.Duration(300 * time.Millisecond),
			AgentsInterval:            config.Duration(300 * time.Millisecond),
		},
		Checkpoint: config.CheckpointConfig{Directory: t.TempDir()},
		Admin:      config.AdminConfig{Listen: config.DefaultAdminListen},
	}

	svc, err := app.New(cfg,
		app.WithAdminListen("127.0.0.1:0"),
		app.WithPrometheusListen("127.0.0.1:0"),
		app.WithSchedulerInitialJitter(scheduler.NoJitter),
	)
	if err != nil {
		t.Fatalf("app.New: %v", err)
	}
	if err := svc.Start(context.Background()); err != nil {
		t.Fatalf("svc.Start: %v", err)
	}
	defer func() { _ = svc.Shutdown(context.Background()) }()

	// Preconditions that matched the live finding: pool workspaces and pending
	// runs are both published, so only the queue join is in question.
	waitUntil(t, 10*time.Second, "pool workspaces and pending runs published", func() bool {
		fams, _ := scrapePrometheus(t, svc.PrometheusURL())
		ws, okWS := promPoolGauge(fams, "hcp_terraform_agent_pool_workspaces", orgID, "apool-busy")
		pending, okRun := sumPromOrgScope(fams, "hcp_terraform_run_active", orgID)
		return okWS && ws == 1 && okRun && pending == 2
	})

	// Judge the scrape that showed them. Agent gauges last only three intervals
	// (900 ms here), so on a busy machine a later scrape may no longer have them.
	var fams map[string]*dto.MetricFamily
	waitUntil(t, 10*time.Second, "queued_runs for both agent pools", func() bool {
		fams, _ = scrapePrometheus(t, svc.PrometheusURL())
		_, okBusy := promPoolGauge(fams, "hcp_terraform_agent_pool_queued_runs", orgID, "apool-busy")
		_, okEmpty := promPoolGauge(fams, "hcp_terraform_agent_pool_queued_runs", orgID, "apool-empty")
		return okBusy && okEmpty
	})

	for pool, want := range map[string]float64{"apool-busy": 1, "apool-empty": 1} {
		if got, ok := promPoolGauge(fams, "hcp_terraform_agent_pool_queued_runs", orgID, pool); !ok || got != want {
			t.Errorf("queued_runs{pool=%s} = %v (present=%v), want %v", pool, got, ok, want)
		}
	}
	// Saturation: (1 busy + 1 queued) / 1 online = 2 for the busy pool, which is
	// the input Hcp2OtelAgentPoolSaturated fires on.
	if got, ok := promPoolGauge(fams, "hcp_terraform_agent_pool_saturation_ratio", orgID, "apool-busy"); !ok || got != 2 {
		t.Errorf("saturation_ratio{pool=apool-busy} = %v (present=%v), want 2", got, ok)
	}
	// No online agents: saturation stays undefined, queued_runs > 0 is the
	// input Hcp2OtelAgentPoolNoOnlineAgents fires on.
	if got, ok := promPoolGauge(fams, "hcp_terraform_agent_pool_saturation_ratio", orgID, "apool-empty"); ok {
		t.Errorf("saturation_ratio{pool=apool-empty} = %v, want absent", got)
	}
}

package app_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"

	"github.com/rknightion/hcp2otel/internal/app"
	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/scheduler"
)

// TestService_CollectorsAcceptInventoryForItsConfiguredInterval checks that the
// collectors which read the inventory still trust one that is 20 minutes old
// when the next is due after 30. Cost shows it by dropping the run of a
// workspace that a later scan no longer lists.
func TestService_CollectorsAcceptInventoryForItsConfiguredInterval(t *testing.T) {
	clock := scheduler.NewFakeClock(time.Time{})
	start := clock.Now()

	// Two runs appear once the inventory is 20 minutes old: one waits for an
	// agent, and one belongs to a workspace that is removed afterwards.
	var runsVisible, removed atomic.Bool
	holdRemovedScan := make(chan struct{})
	releaseRemovedScan := sync.OnceFunc(func() { close(holdRemovedScan) })
	created := start.Add(19 * time.Minute).Format(time.RFC3339)
	run := func(id, status, workspace string) string {
		return `{"id":"` + id + `","type":"runs","attributes":{"status":"` + status + `","created-at":"` + created + `"},
			"relationships":{"workspace":{"data":{"id":"` + workspace + `","type":"workspaces"}}}}`
	}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body := `{"data":[]}`
		switch r.URL.Path {
		case "/api/v2/organizations/example-org":
			body = `{"data":{"id":"org-example-01","type":"organizations","attributes":{"name":"example-org"}}}`
		case "/api/v2/organizations/example-org/workspaces":
			listed := `{"id":"ws-example-01","type":"workspaces","attributes":{"name":"app","execution-mode":"agent"},
				"relationships":{"agent-pool":{"data":{"id":"apool-example-01","type":"agent-pools"}}}}`
			if removed.Load() {
				<-holdRemovedScan
			} else {
				listed += `,{"id":"ws-gone-01","type":"workspaces","attributes":{"name":"old","execution-mode":"remote"}}`
			}
			body = `{"data":[` + listed + `]}`
		case "/api/v2/organizations/example-org/agent-pools":
			body = `{"data":[{"id":"apool-example-01","type":"agent-pools","attributes":{"name":"pool"}}]}`
		case "/api/v2/organizations/example-org/runs":
			if runsVisible.Load() {
				body = `{"data":[` + run("run-example-01", "pending", "ws-example-01") + `,` + run("run-example-02", "planning", "ws-gone-01") + `]}`
			}
		case "/api/v2/workspaces/ws-example-01/current-state-version":
			body = `{"data":{"id":"sv-example-01","type":"state-versions","attributes":{"serial":12}}}`
		case "/api/v2/organizations/example-org/projects",
			"/api/v2/organizations/example-org/explorer",
			"/api/v2/agent-pools/apool-example-01/agents":
		default:
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/vnd.api+json")
		_, _ = io.WriteString(w, body)
	}))
	defer upstream.Close()
	// Runs before upstream.Close, which waits for the held request.
	defer releaseRemovedScan()

	disabled := false
	cfg := config.Config{
		Terraform: config.TerraformConfig{
			APIURL: upstream.URL,
			Organizations: []config.OrganizationConfig{{
				Name:       "example-org",
				APIURL:     upstream.URL,
				Token:      config.NewSecret("synthetic-token"),
				Collectors: config.OrganizationCollectorsConfig{State: true, CostEstimates: true, Assessments: &disabled},
			}},
		},
		OTLP: config.OTLPConfig{Enabled: &disabled},
		Prometheus: config.PrometheusConfig{
			Enabled: true,
			Listen:  config.DefaultPrometheusListen,
			Path:    config.DefaultPrometheusPath,
		},
		Scheduler: config.SchedulerConfig{
			RequestsPerSecond:         50,
			OrganizationRunsPerMinute: 120,
			Workers:                   4,
			InventoryInterval:         config.Duration(30 * time.Minute),
			RunsInterval:              config.Duration(time.Minute),
			AgentsInterval:            config.Duration(time.Minute),
			CostEstimatesInterval:     config.Duration(time.Minute),
			StateInterval:             config.Duration(time.Minute),
		},
		Checkpoint: config.CheckpointConfig{Directory: t.TempDir()},
		Admin:      config.AdminConfig{Listen: config.DefaultAdminListen},
	}
	svc, err := app.New(cfg,
		app.WithClock(clock),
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

	// scanned waits until each collector has finished a run that began at or
	// after the clock's current time.
	scanned := func(collectors ...string) {
		t.Helper()
		since := clock.Now()
		waitUntil(t, 6*time.Second, "scans by the collectors", func() bool {
			done := 0
			for _, job := range svc.Scheduler().Stats().Jobs {
				for _, name := range collectors {
					if job.Partition.Collector == name && job.State != scheduler.JobStateRunning &&
						!job.LastStartedAt.Before(since) {
						done++
					}
				}
			}
			return done == len(collectors)
		})
	}

	scanned("inventory", "runs", "agents", "cost", "state")
	runsVisible.Store(true)
	clock.Advance(20 * time.Minute)
	scanned("runs", "agents", "cost", "state")
	// The other collectors may have run before the runs scan, so scan again.
	clock.Advance(time.Minute)
	scanned("runs", "agents", "cost", "state")

	fams, _ := scrapePrometheus(t, svc.PrometheusURL())
	if fams["hcp_terraform_state_serial"] == nil {
		t.Error("state metrics are missing: the state collector refused the inventory")
	}
	if got := organizationGauge(fams["hcp_terraform_agent_pool_workspaces"]); got != 1 {
		t.Errorf("agent pool workspaces = %v, want 1", got)
	}
	if got := organizationGauge(fams["hcp_terraform_agent_pool_queued_runs"]); got != 1 {
		t.Errorf("agent pool queued runs = %v, want 1", got)
	}
	if got := organizationGauge(fams["hcp_terraform_cost_estimate_count"]); got != 2 {
		t.Errorf("cost estimate count = %v, want 2 while both workspaces are listed", got)
	}

	// The next inventory scan no longer lists the second workspace. Hold its
	// answer until cost has run, so that cost first acts on that scan when it
	// is 20 minutes old.
	removed.Store(true)
	clock.Advance(9 * time.Minute)
	scanned("cost")
	releaseRemovedScan()
	scanned("inventory")
	clock.Advance(20 * time.Minute)
	scanned("cost")

	fams, _ = scrapePrometheus(t, svc.PrometheusURL())
	if got := organizationGauge(fams["hcp_terraform_cost_estimate_count"]); got != 1 {
		t.Errorf("cost estimate count = %v, want 1 without the run of the removed workspace", got)
	}
}

// organizationGauge sums the organisation series of fam, or returns -1 if there
// are none.
func organizationGauge(fam *dto.MetricFamily) float64 {
	total, found := 0.0, false
	for _, m := range fam.GetMetric() {
		for _, label := range m.GetLabel() {
			if label.GetName() == "scope" && label.GetValue() == "organization" {
				total, found = total+m.GetGauge().GetValue(), true
			}
		}
	}
	if !found {
		return -1
	}
	return total
}

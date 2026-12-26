package app_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/app"
	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/scheduler"
)

// TestService_RegistryMetricsWithLateInventory starts both collectors with an
// inventory that finishes after the registry poll, as happens after a restart.
func TestService_RegistryMetricsWithLateInventory(t *testing.T) {
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseInventory := func() { releaseOnce.Do(func() { close(release) }) }

	var mu sync.Mutex
	registryCalls := map[string]int{}

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body string
		switch r.URL.Path {
		case "/api/v2/organizations/example-org":
			body = `{"data":{"id":"org-example-01","type":"organizations","attributes":{"name":"example-org"}}}`
		case "/api/v2/organizations/example-org/projects":
			body = `{"data":[]}`
		case "/api/v2/organizations/example-org/workspaces":
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
			body = `{"data":[{"id":"ws-example-01","type":"workspaces","attributes":{"name":"app","terraform-version":"1.9.0"}}]}`
		case "/api/v2/organizations/example-org/explorer":
			if kind := r.URL.Query().Get("type"); kind != "workspaces" {
				mu.Lock()
				registryCalls["explorer "+kind]++
				mu.Unlock()
			}
			body = `{"data":[]}`
		case "/api/v2/organizations/example-org/registry-modules",
			"/api/v2/organizations/example-org/registry-providers":
			mu.Lock()
			registryCalls[r.URL.Path]++
			mu.Unlock()
			body = `{"data":[]}`
		default:
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/vnd.api+json")
		_, _ = io.WriteString(w, body)
	}))
	defer upstream.Close()
	defer releaseInventory()

	disabled := false
	cfg := config.Config{
		Terraform: config.TerraformConfig{
			APIURL: upstream.URL,
			Organizations: []config.OrganizationConfig{{
				Name:       "example-org",
				APIURL:     upstream.URL,
				Token:      config.NewSecret("synthetic-token"),
				Collectors: config.OrganizationCollectorsConfig{Registry: true},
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
			InventoryInterval:         config.Duration(10 * time.Minute),
			RegistryInterval:          config.Duration(time.Hour),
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

	// The registry collector publishes while the inventory is still running.
	waitUntil(t, 6*time.Second, "first registry publication", func() bool {
		fams, _ := scrapePrometheus(t, svc.PrometheusURL())
		return fams["hcp_terraform_registry_count"] != nil
	})
	releaseInventory()

	waitUntil(t, 6*time.Second, "Terraform version and dependency metrics after the first inventory", func() bool {
		fams, _ := scrapePrometheus(t, svc.PrometheusURL())
		for _, name := range []string{
			"hcp_terraform_version_count",
			"hcp_terraform_dependency_count",
			"hcp_terraform_dependency_outdated_count",
		} {
			found := false
			for _, m := range fams[name].GetMetric() {
				for _, label := range m.GetLabel() {
					found = found || label.GetName() == "dependency_kind" && label.GetValue() == "terraform"
				}
			}
			// Version counts describe Terraform only, so carry no kind.
			if name == "hcp_terraform_version_count" {
				found = fams[name] != nil
			}
			if !found {
				return false
			}
		}
		return true
	})

	mu.Lock()
	defer mu.Unlock()
	for _, call := range []string{
		"/api/v2/organizations/example-org/registry-modules",
		"/api/v2/organizations/example-org/registry-providers",
		"explorer modules",
		"explorer providers",
	} {
		if registryCalls[call] != 1 {
			t.Errorf("%s called %d times, want 1", call, registryCalls[call])
		}
	}
}

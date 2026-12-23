package app_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/app"
	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/scheduler"
)

// skewClock is the system clock moved forward by offset.
type skewClock struct {
	scheduler.SystemClock
	offset *atomic.Int64
}

func (c skewClock) Now() time.Time {
	return c.SystemClock.Now().Add(time.Duration(c.offset.Load()))
}

// TestService_RegistryKeepsInventoryMetricsBetweenSlowInventories checks that an
// inventory stays usable for as long as its configured interval allows.
func TestService_RegistryKeepsInventoryMetricsBetweenSlowInventories(t *testing.T) {
	var registryScans atomic.Int64
	// The upstream holds one scan across the clock move, and the next scan until
	// the test has scraped once. So the first scrape after two scans have asked
	// for modules sees only what the scan from before the clock move published.
	var holdNextScan atomic.Bool
	var blockedScan atomic.Int64
	held := make(chan struct{})
	release := make(chan struct{})
	scraped := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body string
		switch r.URL.Path {
		case "/api/v2/organizations/example-org":
			body = `{"data":{"id":"org-example-01","type":"organizations","attributes":{"name":"example-org"}}}`
		case "/api/v2/organizations/example-org/workspaces":
			body = `{"data":[{"id":"ws-example-01","type":"workspaces","attributes":{"name":"app","terraform-version":"1.9.0"}}]}`
		case "/api/v2/organizations/example-org/registry-modules":
			if holdNextScan.CompareAndSwap(true, false) {
				close(held)
				select {
				case <-release:
				case <-r.Context().Done():
					return
				}
			}
			registryScans.Add(1)
			body = `{"data":[]}`
		case "/api/v2/organizations/example-org/registry-providers":
			if n := blockedScan.Load(); n != 0 && registryScans.Load() >= n {
				select {
				case <-scraped:
				case <-r.Context().Done():
					return
				}
			}
			body = `{"data":[]}`
		case "/api/v2/organizations/example-org/projects",
			"/api/v2/organizations/example-org/explorer":
			body = `{"data":[]}`
		default:
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/vnd.api+json")
		_, _ = io.WriteString(w, body)
	}))
	defer upstream.Close()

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
			InventoryInterval:         config.Duration(30 * time.Minute),
			RegistryInterval:          config.Duration(200 * time.Millisecond),
		},
		Checkpoint: config.CheckpointConfig{Directory: t.TempDir()},
		Admin:      config.AdminConfig{Listen: config.DefaultAdminListen},
	}

	clock := skewClock{offset: &atomic.Int64{}}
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

	hasVersions := func() bool {
		fams, _ := scrapePrometheus(t, svc.PrometheusURL())
		return fams["hcp_terraform_version_count"] != nil
	}
	waitUntil(t, 6*time.Second, "Terraform version metrics", hasVersions)

	holdNextScan.Store(true)
	select {
	case <-held:
	case <-time.After(6 * time.Second):
		t.Fatal("timed out waiting for a registry scan to hold")
	}

	// Later than three default inventory intervals, but before the next
	// configured inventory. Two more scans mean one has published since.
	clock.offset.Store(int64(20 * time.Minute))
	after := registryScans.Load() + 2
	blockedScan.Store(after)
	close(release)
	waitUntil(t, 6*time.Second, "registry scans after the clock moved", func() bool {
		return registryScans.Load() >= after
	})
	present := hasVersions()
	close(scraped)
	if !present {
		t.Error("Terraform version metrics are gone before the next inventory is due")
	}
}

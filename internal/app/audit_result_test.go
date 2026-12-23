package app_test

import (
	"context"
	"maps"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/app"
	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/fixture"
)

func TestService_LazyAuditResults(t *testing.T) {
	for _, tc := range []struct {
		name, deniedPath, failedID string
		scope                      telemetry.Scope
	}{
		{"resolved", "/api/v2/organization/audit-trail", "org-example-01", telemetry.ScopeOrganization},
		{"unresolved", "/api/v2/organizations/example-org", "", telemetry.ScopeGlobal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			upstream, healthy, err := fixture.StartTestServer(fixture.Options{})
			if err != nil {
				t.Fatal(err)
			}
			defer healthy.Close()
			denied := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == tc.deniedPath {
					w.WriteHeader(http.StatusForbidden)
					return
				}
				upstream.ServeHTTP(w, r)
			}))
			defer denied.Close()
			cfg := makeTwoOrgConfig(t, t.TempDir(), denied.URL, healthy.URL, newLocalOTLPReceiver(t).URL(), true, false)
			disabled := false
			for i := range cfg.Terraform.Organizations {
				org := &cfg.Terraform.Organizations[i]
				org.ID = ""
				org.Signals.ModuleUsage = config.ModuleUsageConfig{Metrics: &disabled, Logs: &disabled}
				org.Collectors = config.OrganizationCollectorsConfig{Inventory: &disabled, Runs: &disabled, Agents: &disabled, Assessments: &disabled}
				org.Audit = config.OrganizationAuditConfig{Enabled: true, APIURL: org.APIURL, Token: config.NewSecret("synthetic-audit")}
			}
			clock := scheduler.NewFakeClock(time.Time{})
			svc, err := app.New(cfg, app.WithClock(clock), app.WithAdminListen("127.0.0.1:0"), app.WithSchedulerInitialJitter(scheduler.NoJitter))
			if err != nil {
				t.Fatal(err)
			}
			if err := svc.Start(context.Background()); err != nil {
				t.Fatal(err)
			}
			defer svc.Shutdown(context.Background())

			// Wait for both result callbacks, irrespective of how they attributed the jobs.
			waitUntil(t, 5*time.Second, "both audit collections", func() bool {
				var completed uint64
				for _, h := range svc.SnapshotReader().Read().Histograms {
					if h.Observation.Instrument == telemetry.MetricCollectionDuration {
						completed += h.Observation.Histogram.Count
					}
				}
				return completed == 2
			})
			type series struct {
				metric, collector, id, class string
				scope                        telemetry.Scope
			}
			got := map[series]float64{}
			add := func(o telemetry.Observation, value float64) {
				key := series{metric: o.Instrument, id: o.OrganizationID, scope: o.Scope}
				for _, a := range o.Attributes {
					switch a.Key {
					case telemetry.AttrCollector:
						key.collector = a.Value
					case telemetry.AttrErrorType, telemetry.AttrFailureClass:
						key.class = a.Value
					}
				}
				got[key] = value
			}
			view := svc.SnapshotReader().Read()
			for _, h := range view.Histograms {
				if h.Observation.Instrument == telemetry.MetricCollectionDuration {
					add(h.Observation, float64(h.Observation.Histogram.Count))
				}
			}
			for _, c := range view.Counters {
				if c.Observation.Instrument == telemetry.MetricCollectionErrors {
					add(c.Observation, c.Observation.Value)
				}
			}
			for _, g := range view.Gauges {
				if g.Instrument == telemetry.MetricCollectionLastSuccess || (g.Instrument == telemetry.MetricCollectionFailure && g.Value == 1) {
					add(g, g.Value)
				}
			}
			const successID = "org-sandbox-02"
			want := map[series]float64{
				{telemetry.MetricCollectionDuration, "audit", tc.failedID, "denied", tc.scope}:               1,
				{telemetry.MetricCollectionErrors, "audit", tc.failedID, "denied", tc.scope}:                 1,
				{telemetry.MetricCollectionDuration, "audit", successID, "", telemetry.ScopeOrganization}:    1,
				{telemetry.MetricCollectionFailure, "audit", successID, "none", telemetry.ScopeOrganization}: 1,
				{telemetry.MetricCollectionLastSuccess, "audit", successID, "", telemetry.ScopeOrganization}: float64(clock.Now().Unix()),
			}
			if tc.failedID != "" {
				want[series{telemetry.MetricCollectionFailure, "audit", tc.failedID, "denied", tc.scope}] = 1
			}
			if !maps.Equal(got, want) {
				t.Errorf("audit results = %v, want %v", got, want)
			}
		})
	}
}

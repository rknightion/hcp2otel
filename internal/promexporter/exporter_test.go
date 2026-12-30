package promexporter_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/promexporter"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
)

type spyReader struct {
	inner         snapshot.Reader
	upstreamCalls *atomic.Int64
	readCalls     atomic.Int64
}

func (s *spyReader) Read() *snapshot.ReadView {
	s.readCalls.Add(1)
	return s.inner.Read()
}

func (s *spyReader) ReadAt(now time.Time) *snapshot.ReadView {
	s.readCalls.Add(1)
	return s.inner.ReadAt(now)
}

func (s *spyReader) Catalogue() *telemetry.Catalogue {
	return s.inner.Catalogue()
}

type nilCatalogueReader struct{}

func (nilCatalogueReader) Read() *snapshot.ReadView            { return nil }
func (nilCatalogueReader) ReadAt(time.Time) *snapshot.ReadView { return nil }
func (nilCatalogueReader) Catalogue() *telemetry.Catalogue     { return nil }

func newSyntheticStore(t *testing.T, clockNow *time.Time) (*snapshot.Store, telemetry.Resource) {
	t.Helper()
	res, err := telemetry.NewResource("0.9.0-test", "11111111-2222-4333-8444-555555555555")
	if err != nil {
		t.Fatalf("NewResource: %v", err)
	}
	store, err := snapshot.NewStore(
		snapshot.WithCatalogue(telemetry.DefaultCatalogue()),
		snapshot.WithClock(func() time.Time { return *clockNow }),
		snapshot.WithResource(res),
	)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	return store, res
}

func seedSyntheticObservations(t *testing.T, store *snapshot.Store, now time.Time) {
	t.Helper()

	orgID := "org-synth-01"
	projID := "prj-synth-01"
	wsID := "ws-synth-01"

	err := store.Publish(snapshot.PartitionUpdate{
		Key: snapshot.PartitionKey{
			Product:        "terraform",
			Host:           "app.terraform.io",
			OrganizationID: orgID,
			Collector:      "inventory",
			Scope:          telemetry.ScopeOrganization,
		},
		Coverage:    snapshot.CoverageHealthy,
		CollectedAt: now,
		Interval:    5 * time.Minute,
		Complete:    true,
		Observations: []telemetry.Observation{
			telemetry.NewGauge(
				telemetry.MetricWorkspaceCount,
				telemetry.ScopeOrganization,
				orgID,
				12,
				telemetry.Attribute{Key: telemetry.AttrExecutionMode, Value: "remote"},
				telemetry.Attribute{Key: telemetry.AttrLockState, Value: "unlocked"},
			),
			telemetry.NewGauge(
				telemetry.MetricResourceCount,
				telemetry.ScopeOrganization,
				orgID,
				480,
			),
			telemetry.NewGauge(
				telemetry.MetricWorkspaceCount,
				telemetry.ScopeProject,
				orgID,
				5,
				telemetry.Attribute{Key: telemetry.AttrExecutionMode, Value: "agent"},
				telemetry.Attribute{Key: telemetry.AttrLockState, Value: "locked"},
			).WithProject(projID),
			telemetry.NewGauge(
				telemetry.MetricWorkspaceCount,
				telemetry.ScopeWorkspace,
				orgID,
				1,
				telemetry.Attribute{Key: telemetry.AttrExecutionMode, Value: "remote"},
				telemetry.Attribute{Key: telemetry.AttrLockState, Value: "unlocked"},
			).WithProject(projID).WithWorkspace(wsID),
			telemetry.NewGauge(
				telemetry.MetricCardinalityExcluded,
				telemetry.ScopeOrganization,
				orgID,
				2,
				telemetry.Attribute{Key: telemetry.AttrEntityType, Value: "workspace"},
			),
		},
	})
	if err != nil {
		t.Fatalf("Publish inventory: %v", err)
	}

	err = store.Publish(snapshot.PartitionUpdate{
		Key: snapshot.PartitionKey{
			Product:        "terraform",
			Host:           "app.terraform.io",
			OrganizationID: orgID,
			Collector:      "runs",
			Scope:          telemetry.ScopeOrganization,
		},
		Coverage:    snapshot.CoverageHealthy,
		CollectedAt: now,
		Interval:    1 * time.Minute,
		Complete:    true,
		Observations: []telemetry.Observation{
			telemetry.NewGauge(
				telemetry.MetricRunActive,
				telemetry.ScopeOrganization,
				orgID,
				3,
				telemetry.Attribute{Key: telemetry.AttrPhase, Value: "applying"},
			),
		},
	})
	if err != nil {
		t.Fatalf("Publish runs: %v", err)
	}

	if err := store.AddCounter(telemetry.NewCounter(
		telemetry.MetricRunCompleted,
		telemetry.ScopeOrganization,
		orgID,
		7,
		telemetry.Attribute{Key: telemetry.AttrOutcome, Value: "applied"},
		telemetry.Attribute{Key: telemetry.AttrOperation, Value: "plan_apply"},
	)); err != nil {
		t.Fatalf("AddCounter run.completed: %v", err)
	}

	if err := store.AddCounter(telemetry.NewCounter(
		telemetry.MetricLogsExported,
		telemetry.ScopeGlobal,
		"",
		19,
		telemetry.Attribute{Key: telemetry.AttrComponentType, Value: "otlp_http_log_exporter"},
	)); err != nil {
		t.Fatalf("AddCounter log records exported: %v", err)
	}

	baseHist := telemetry.NewHistogram(
		telemetry.MetricRunDuration,
		telemetry.ScopeOrganization,
		orgID,
		nil,
		telemetry.Attribute{Key: telemetry.AttrPhase, Value: "apply"},
		telemetry.Attribute{Key: telemetry.AttrOutcome, Value: "applied"},
	)
	for _, sample := range []float64{0.5, 12.0, 75.0, 4000.0} {
		if err := store.RecordHistogramSample(baseHist, sample); err != nil {
			t.Fatalf("RecordHistogramSample(%v): %v", sample, err)
		}
	}
}

func scrapeFamilies(t *testing.T, scrapeURL string) map[string]*dto.MetricFamily {
	t.Helper()
	client := &http.Client{Timeout: 5 * time.Second}
	defer client.CloseIdleConnections()
	resp, err := client.Get(scrapeURL)
	if err != nil {
		t.Fatalf("GET %s: %v", scrapeURL, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("GET %s status = %d, want 200; body=%s", scrapeURL, resp.StatusCode, string(body))
	}

	parser := expfmt.NewTextParser(model.LegacyValidation)
	families, err := parser.TextToMetricFamilies(resp.Body)
	if err != nil {
		t.Fatalf("TextToMetricFamilies: %v", err)
	}
	return families
}

func assertScrapeMatchesReadView(
	t *testing.T,
	cat *telemetry.Catalogue,
	view *snapshot.ReadView,
	res telemetry.Resource,
	families map[string]*dto.MetricFamily,
) {
	t.Helper()

	// Verify no runtime Go/process/promhttp metrics pollute the isolated registry.
	for name := range families {
		if name != promexporter.TargetInfoMetricName &&
			!hasPrefixAny(name, "hcp_terraform_", "hcp2otel_", "io_m7kni_exporter_collector_", "http_client_", "otel_sdk_exporter_") {
			t.Errorf("unexpected non-catalogue metric family %q in isolated registry", name)
		}
	}

	// Verify target_info.
	ti, ok := families[promexporter.TargetInfoMetricName]
	if !ok {
		t.Fatalf("missing %s metric family", promexporter.TargetInfoMetricName)
	}
	if ti.GetType() != dto.MetricType_GAUGE || len(ti.GetMetric()) != 1 {
		t.Fatalf("%s = type %v len %d, want GAUGE len 1", promexporter.TargetInfoMetricName, ti.GetType(), len(ti.GetMetric()))
	}
	tiLabels := labelMap(ti.GetMetric()[0].GetLabel())
	if tiLabels["service_name"] != res.ServiceName ||
		tiLabels["service_version"] != res.ServiceVersion ||
		tiLabels["service_instance_id"] != res.ServiceInstanceID {
		t.Errorf("%s labels = %v, want resource %+v", promexporter.TargetInfoMetricName, tiLabels, res)
	}
	if got := ti.GetMetric()[0].GetGauge().GetValue(); got != 1 {
		t.Errorf("%s value = %v, want 1", promexporter.TargetInfoMetricName, got)
	}

	// Verify every gauge in ReadView.
	for _, obs := range view.Gauges {
		tr, ok := cat.Prometheus(obs.Instrument)
		if !ok {
			t.Fatalf("missing translation for %q", obs.Instrument)
		}
		mf, ok := families[tr.FamilyName]
		if !ok {
			t.Fatalf("scraped families missing gauge %q", tr.FamilyName)
		}
		if mf.GetType() != dto.MetricType_GAUGE {
			t.Fatalf("family %q type = %v, want GAUGE", tr.FamilyName, mf.GetType())
		}
		wantLabels := expectedLabelsForObservation(t, tr, obs)
		m := findMetricByLabels(t, mf, wantLabels)
		if m.GetGauge() == nil {
			t.Fatalf("metric %q missing gauge payload", tr.FamilyName)
		}
		if got := m.GetGauge().GetValue(); got != obs.Value {
			t.Errorf("gauge %q labels %v = %v, want %v", tr.FamilyName, wantLabels, got, obs.Value)
		}
	}

	// Verify every counter in ReadView.
	for _, cp := range view.Counters {
		obs := cp.Observation
		tr, ok := cat.Prometheus(obs.Instrument)
		if !ok {
			t.Fatalf("missing translation for %q", obs.Instrument)
		}
		mf, ok := families[tr.FamilyName]
		if !ok {
			t.Fatalf("scraped families missing counter %q", tr.FamilyName)
		}
		if mf.GetType() != dto.MetricType_COUNTER {
			t.Fatalf("family %q type = %v, want COUNTER", tr.FamilyName, mf.GetType())
		}
		wantLabels := expectedLabelsForObservation(t, tr, obs)
		m := findMetricByLabels(t, mf, wantLabels)
		if m.GetCounter() == nil {
			t.Fatalf("metric %q missing counter payload", tr.FamilyName)
		}
		if got := m.GetCounter().GetValue(); got != obs.Value {
			t.Errorf("counter %q labels %v = %v, want %v", tr.FamilyName, wantLabels, got, obs.Value)
		}
	}

	// Verify every histogram in ReadView.
	for _, hp := range view.Histograms {
		obs := hp.Observation
		tr, ok := cat.Prometheus(obs.Instrument)
		if !ok {
			t.Fatalf("missing translation for %q", obs.Instrument)
		}
		mf, ok := families[tr.FamilyName]
		if !ok {
			t.Fatalf("scraped families missing histogram %q", tr.FamilyName)
		}
		if mf.GetType() != dto.MetricType_HISTOGRAM {
			t.Fatalf("family %q type = %v, want HISTOGRAM", tr.FamilyName, mf.GetType())
		}
		wantLabels := expectedLabelsForObservation(t, tr, obs)
		m := findMetricByLabels(t, mf, wantLabels)
		hist := m.GetHistogram()
		if hist == nil {
			t.Fatalf("metric %q missing histogram payload", tr.FamilyName)
		}
		if hist.GetSampleCount() != obs.Histogram.Count {
			t.Errorf("histogram %q count = %d, want %d", tr.FamilyName, hist.GetSampleCount(), obs.Histogram.Count)
		}
		if hist.GetSampleSum() != obs.Histogram.Sum {
			t.Errorf("histogram %q sum = %v, want %v", tr.FamilyName, hist.GetSampleSum(), obs.Histogram.Sum)
		}
		cum := obs.Histogram.CumulativeCounts()
		gotBuckets := make(map[float64]uint64, len(hist.GetBucket()))
		for _, b := range hist.GetBucket() {
			gotBuckets[b.GetUpperBound()] = b.GetCumulativeCount()
		}
		for i, upper := range hp.Buckets {
			if got := gotBuckets[upper]; got != cum[i] {
				t.Errorf("histogram %q bucket le=%v = %d, want %d", tr.FamilyName, upper, got, cum[i])
			}
		}
	}
}

func expectedLabelsForObservation(t *testing.T, tr telemetry.PrometheusTranslation, obs telemetry.Observation) map[string]string {
	t.Helper()
	out := make(map[string]string, len(tr.LabelMap))
	for _, promLabel := range tr.LabelMap {
		out[promLabel] = ""
	}
	promAttrs, err := obs.PrometheusLabels()
	if err != nil {
		t.Fatalf("obs.PrometheusLabels: %v", err)
	}
	for _, a := range promAttrs {
		out[a.Key] = a.Value
	}
	return out
}

func findMetricInFamily(mf *dto.MetricFamily, want map[string]string) *dto.Metric {
	if mf == nil {
		return nil
	}
	for _, m := range mf.GetMetric() {
		got := labelMap(m.GetLabel())
		if len(got) != len(want) {
			continue
		}
		match := true
		for k, v := range want {
			if gv, ok := got[k]; !ok || gv != v {
				match = false
				break
			}
		}
		if match {
			return m
		}
	}
	return nil
}

func findMetricByLabels(t *testing.T, mf *dto.MetricFamily, want map[string]string) *dto.Metric {
	t.Helper()
	m := findMetricInFamily(mf, want)
	if m == nil {
		t.Fatalf("family %q has no series matching labels %v", mf.GetName(), want)
	}
	return m
}

func labelMap(pairs []*dto.LabelPair) map[string]string {
	out := make(map[string]string, len(pairs))
	for _, p := range pairs {
		out[p.GetName()] = p.GetValue()
	}
	return out
}

func hasPrefixAny(s string, prefixes ...string) bool {
	for _, p := range prefixes {
		if len(s) >= len(p) && s[:len(p)] == p {
			return true
		}
	}
	return false
}

func startTestServer(t *testing.T, cfg config.PrometheusConfig, reader snapshot.Reader, opts ...promexporter.ServerOption) *promexporter.Server {
	t.Helper()
	srv, err := promexporter.NewServer(cfg, reader, opts...)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Serve()
	}()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.Shutdown(ctx); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
		if err := <-errCh; err != nil {
			t.Errorf("Serve returned error: %v", err)
		}
	})
	return srv
}

func TestPrometheusOnlyModeAndLiveScrapeMatchesReadView(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	store, res := newSyntheticStore(t, &now)
	seedSyntheticObservations(t, store, now)

	// Advance clock by 15s to verify synthesized collection.age is exported identically.
	now = now.Add(15 * time.Second)

	otlpDisabled := false
	cfg := config.Config{
		Terraform: config.TerraformConfig{
			Organizations: []config.OrganizationConfig{
				{Name: "example-org"},
			},
		},
		OTLP: config.OTLPConfig{
			Enabled: &otlpDisabled,
		},
		Prometheus: config.PrometheusConfig{
			Enabled: true,
			Listen:  "127.0.0.1:0",
			Path:    "/metrics",
		},
	}

	if got := promexporter.ResolveExportMode(cfg); got != promexporter.ExportModePrometheus {
		t.Fatalf("ResolveExportMode = %q, want %q", got, promexporter.ExportModePrometheus)
	}
	if promexporter.EventInputsEnabled(cfg) {
		t.Fatal("EventInputsEnabled = true in Prometheus-only mode, want false")
	}
	if promexporter.AuditInputEnabled(cfg, config.OrganizationConfig{Name: "example-org", Audit: config.OrganizationAuditConfig{Enabled: true}}) {
		t.Fatal("AuditInputEnabled = true in Prometheus-only mode, want false")
	}
	gates := promexporter.FeaturesForConfig(cfg)
	if !gates.PrometheusEnabled || !gates.MetricCollectorsEnabled ||
		gates.OTLPMetricsEnabled || gates.OTLPLogsEnabled || gates.OTLPTracesEnabled || gates.AuditStreamEnabled {
		t.Fatalf("unexpected FeatureGates in Prometheus-only mode: %+v", gates)
	}

	var upstreamCalls atomic.Int64
	reader := &spyReader{inner: store, upstreamCalls: &upstreamCalls}
	srv := startTestServer(t, cfg.Prometheus, reader)

	families := scrapeFamilies(t, srv.URL())
	view := store.Read()
	assertScrapeMatchesReadView(t, store.Catalogue(), view, res, families)

	if got := upstreamCalls.Load(); got != 0 {
		t.Fatalf("upstreamCalls = %d, want 0", got)
	}
	if got := reader.readCalls.Load(); got != 1 {
		t.Fatalf("readCalls = %d, want 1 for single scrape", got)
	}
}

func TestDualModeOTLPAndPrometheusAgreeWithoutResetOrDoubleCount(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	store, res := newSyntheticStore(t, &now)
	seedSyntheticObservations(t, store, now)

	otlpEnabled := true
	cfg := config.Config{
		Terraform: config.TerraformConfig{
			Organizations: []config.OrganizationConfig{
				{
					Name:  "example-org",
					Audit: config.OrganizationAuditConfig{Enabled: true},
				},
			},
		},
		OTLP: config.OTLPConfig{
			Enabled:  &otlpEnabled,
			Endpoint: "http://127.0.0.1:4318",
			Protocol: "http/protobuf",
		},
		Prometheus: config.PrometheusConfig{
			Enabled: true,
			Listen:  "127.0.0.1:0",
			Path:    "/custom/metrics",
		},
	}

	if got := promexporter.ResolveExportMode(cfg); got != promexporter.ExportModeDual {
		t.Fatalf("ResolveExportMode = %q, want %q", got, promexporter.ExportModeDual)
	}
	if !promexporter.EventInputsEnabled(cfg) {
		t.Fatal("EventInputsEnabled = false in dual mode, want true")
	}
	if !promexporter.AuditInputEnabled(cfg, cfg.Terraform.Organizations[0]) {
		t.Fatal("AuditInputEnabled = false in dual mode with audit enabled, want true")
	}
	gates := promexporter.FeaturesForConfig(cfg)
	if !gates.PrometheusEnabled || !gates.OTLPMetricsEnabled || !gates.OTLPLogsEnabled ||
		!gates.OTLPTracesEnabled || !gates.AuditStreamEnabled || !gates.MetricCollectorsEnabled {
		t.Fatalf("unexpected FeatureGates in dual mode: %+v", gates)
	}

	srv := startTestServer(t, cfg.Prometheus, store)

	// Repeated scrapes and OTLP ReadView reads must agree without resetting counters.
	for i := range 3 {
		families := scrapeFamilies(t, srv.URL())
		view := store.Read()
		assertScrapeMatchesReadView(t, store.Catalogue(), view, res, families)

		counterMF := families["hcp_terraform_run_completed_total"]
		gotCounter := counterMF.GetMetric()[0].GetCounter().GetValue()
		if gotCounter != 7 {
			t.Fatalf("scrape %d counter = %v, want 7 (must not double-count or reset)", i, gotCounter)
		}
	}
}

func TestConcurrentScrapesWithLiveUpdatesNeverResetOrCallUpstream(t *testing.T) {
	var clockMu sync.Mutex
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	res, err := telemetry.NewResource("1.2.3", "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee")
	if err != nil {
		t.Fatalf("NewResource: %v", err)
	}
	store, err := snapshot.NewStore(
		snapshot.WithCatalogue(telemetry.DefaultCatalogue()),
		snapshot.WithClock(func() time.Time {
			clockMu.Lock()
			defer clockMu.Unlock()
			return now
		}),
		snapshot.WithResource(res),
	)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	orgID := "org-conc-01"
	seedSyntheticObservations(t, store, now)

	var upstreamCalls atomic.Int64
	reader := &spyReader{inner: store, upstreamCalls: &upstreamCalls}

	srv := startTestServer(t, config.PrometheusConfig{
		Enabled: true,
		Listen:  "127.0.0.1:0",
		Path:    "/metrics",
	}, reader)

	const workers = 32
	const scrapesPerWorker = 10

	baseHist := telemetry.NewHistogram(
		telemetry.MetricRunDuration,
		telemetry.ScopeOrganization,
		orgID,
		nil,
		telemetry.Attribute{Key: telemetry.AttrPhase, Value: "apply"},
		telemetry.Attribute{Key: telemetry.AttrOutcome, Value: "applied"},
	)

	stopWriter := make(chan struct{})
	writerDone := make(chan error, 1)
	go func() {
		defer close(writerDone)
		for i := range 60 {
			select {
			case <-stopWriter:
				return
			default:
			}
			clockMu.Lock()
			now = now.Add(50 * time.Millisecond)
			ts := now
			clockMu.Unlock()

			if err := store.AddCounter(telemetry.NewCounter(
				telemetry.MetricRunCompleted,
				telemetry.ScopeOrganization,
				orgID,
				1,
				telemetry.Attribute{Key: telemetry.AttrOutcome, Value: "applied"},
				telemetry.Attribute{Key: telemetry.AttrOperation, Value: "plan_apply"},
			)); err != nil {
				writerDone <- err
				return
			}
			if err := store.RecordHistogramSample(baseHist, float64((i%10)+1)); err != nil {
				writerDone <- err
				return
			}
			if err := store.Publish(snapshot.PartitionUpdate{
				Key: snapshot.PartitionKey{
					Product:        "terraform",
					Host:           "app.terraform.io",
					OrganizationID: orgID,
					Collector:      "runs",
					Scope:          telemetry.ScopeOrganization,
				},
				Coverage:    snapshot.CoverageHealthy,
				CollectedAt: ts,
				Interval:    1 * time.Minute,
				Complete:    true,
				Observations: []telemetry.Observation{
					telemetry.NewGauge(
						telemetry.MetricRunActive,
						telemetry.ScopeOrganization,
						orgID,
						float64(i%5),
						telemetry.Attribute{Key: telemetry.AttrPhase, Value: "applying"},
					),
				},
			}); err != nil {
				writerDone <- err
				return
			}
			time.Sleep(time.Millisecond)
		}
	}()

	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	startGate := make(chan struct{})

	wantConcCounterLabels := map[string]string{
		"hcp_organization_id": orgID,
		"hcp_project_id":      "",
		"hcp_workspace_id":    "",
		"operation":           "plan_apply",
		"outcome":             "applied",
		"scope":               "organization",
	}
	wantStaticCounterLabels := map[string]string{
		"hcp_organization_id": "org-synth-01",
		"hcp_project_id":      "",
		"hcp_workspace_id":    "",
		"operation":           "plan_apply",
		"outcome":             "applied",
		"scope":               "organization",
	}
	wantConcHistLabels := map[string]string{
		"hcp_organization_id": orgID,
		"outcome":             "applied",
		"phase":               "apply",
		"scope":               "organization",
	}

	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-startGate

			client := &http.Client{Timeout: 5 * time.Second}
			defer client.CloseIdleConnections()
			parser := expfmt.NewTextParser(model.LegacyValidation)
			var prevCounter float64
			var prevHistCount uint64
			var prevHistSum float64

			for range scrapesPerWorker {
				resp, err := client.Get(srv.URL())
				if err != nil {
					errCh <- err
					return
				}
				families, parseErr := parser.TextToMetricFamilies(resp.Body)
				_ = resp.Body.Close()
				if resp.StatusCode != http.StatusOK {
					errCh <- fmt.Errorf("unexpected status %d", resp.StatusCode)
					return
				}
				if parseErr != nil {
					errCh <- parseErr
					return
				}

				staticMetric := findMetricInFamily(families["hcp_terraform_run_completed_total"], wantStaticCounterLabels)
				if staticMetric == nil || staticMetric.GetCounter().GetValue() != 7 {
					errCh <- fmt.Errorf("static counter series mismatch: %v", staticMetric)
					return
				}

				if concMetric := findMetricInFamily(families["hcp_terraform_run_completed_total"], wantConcCounterLabels); concMetric != nil {
					cVal := concMetric.GetCounter().GetValue()
					if cVal < prevCounter {
						errCh <- fmt.Errorf("counter regressed: got %v, prev %v", cVal, prevCounter)
						return
					}
					prevCounter = cVal
				} else if prevCounter > 0 {
					errCh <- fmt.Errorf("concurrent counter series disappeared after reaching %v", prevCounter)
					return
				}

				if histMetric := findMetricInFamily(families["hcp_terraform_run_duration_seconds"], wantConcHistLabels); histMetric != nil {
					h := histMetric.GetHistogram()
					if h.GetSampleCount() < prevHistCount || h.GetSampleSum() < prevHistSum {
						errCh <- fmt.Errorf("histogram regressed: count %d<%d or sum %v<%v", h.GetSampleCount(), prevHistCount, h.GetSampleSum(), prevHistSum)
						return
					}
					prevHistCount = h.GetSampleCount()
					prevHistSum = h.GetSampleSum()
				} else if prevHistCount > 0 {
					errCh <- fmt.Errorf("concurrent histogram series disappeared after reaching %d", prevHistCount)
					return
				}
			}
		}()
	}

	close(startGate)
	wg.Wait()
	close(stopWriter)
	if wErr := <-writerDone; wErr != nil {
		t.Fatalf("writer error: %v", wErr)
	}
	close(errCh)
	for e := range errCh {
		t.Fatalf("concurrent scrape error: %v", e)
	}

	if got := upstreamCalls.Load(); got != 0 {
		t.Fatalf("upstreamCalls = %d, want 0", got)
	}
	if got := reader.readCalls.Load(); got != workers*scrapesPerWorker {
		t.Fatalf("readCalls = %d, want %d", got, workers*scrapesPerWorker)
	}

	finalView := store.Read()
	finalScraped := scrapeFamilies(t, srv.URL())
	assertScrapeMatchesReadView(t, store.Catalogue(), finalView, res, finalScraped)
}

func TestHTTPEndpointSemanticsAndMultipleIsolatedServers(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	store1, _ := newSyntheticStore(t, &now)
	store2, _ := newSyntheticStore(t, &now)
	seedSyntheticObservations(t, store1, now)
	seedSyntheticObservations(t, store2, now)

	srv1 := startTestServer(t, config.PrometheusConfig{Enabled: true, Listen: "127.0.0.1:0", Path: "/metrics"}, store1)
	srv2 := startTestServer(t, config.PrometheusConfig{Enabled: true, Listen: "127.0.0.1:0", Path: "/prom"}, store2)

	if srv1.Addr().String() == srv2.Addr().String() {
		t.Fatalf("expected two isolated ephemeral listeners, both bound %s", srv1.Addr().String())
	}

	client := &http.Client{Timeout: 5 * time.Second}
	defer client.CloseIdleConnections()

	// Non-metrics paths return 404.
	for _, p := range []string{"/", "/healthz", "/metrics/sub"} {
		resp, err := client.Get("http://" + srv1.Addr().String() + p)
		if err != nil {
			t.Fatalf("GET %s: %v", p, err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Errorf("GET %s status = %d, want 404", p, resp.StatusCode)
		}
	}

	// Non-GET/HEAD on metrics path return 405 with Allow: GET, HEAD.
	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodDelete} {
		req, err := http.NewRequest(method, srv1.URL(), nil)
		if err != nil {
			t.Fatalf("NewRequest: %v", err)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", method, srv1.URL(), err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusMethodNotAllowed {
			t.Errorf("%s %s status = %d, want 405", method, srv1.URL(), resp.StatusCode)
		}
		if allow := resp.Header.Get("Allow"); allow != "GET, HEAD" {
			t.Errorf("%s Allow header = %q, want %q", method, allow, "GET, HEAD")
		}
	}

	// HEAD on metrics path returns 200.
	headResp, err := client.Head(srv2.URL())
	if err != nil {
		t.Fatalf("HEAD %s: %v", srv2.URL(), err)
	}
	_ = headResp.Body.Close()
	if headResp.StatusCode != http.StatusOK {
		t.Errorf("HEAD %s status = %d, want 200", srv2.URL(), headResp.StatusCode)
	}

	// Shutdown before Serve does not leak or error.
	unstarted, err := promexporter.NewServer(config.PrometheusConfig{Enabled: true, Listen: "127.0.0.1:0"}, store1)
	if err != nil {
		t.Fatalf("NewServer unstarted: %v", err)
	}
	if err := unstarted.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown unstarted: %v", err)
	}
	if err := unstarted.Shutdown(context.Background()); err != nil {
		t.Fatalf("idempotent Shutdown: %v", err)
	}
}

func TestListenAddresses(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	store, _ := newSyntheticStore(t, &now)

	t.Run("missing_host", func(t *testing.T) {
		srv, err := promexporter.NewServer(config.PrometheusConfig{Enabled: true, Listen: ":0"}, store)
		if srv != nil {
			defer func() { _ = srv.Shutdown(context.Background()) }()
		}
		if !errors.Is(err, promexporter.ErrInvalidConfig) {
			t.Fatalf("NewServer error = %v, want ErrInvalidConfig", err)
		}
	})

	t.Run("ephemeral_port", func(t *testing.T) {
		srv, err := promexporter.NewServer(config.PrometheusConfig{Enabled: true, Listen: "127.0.0.1:0"}, store)
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		defer func() { _ = srv.Shutdown(context.Background()) }()
		if port := srv.Addr().(*net.TCPAddr).Port; port == 0 {
			t.Fatal("expected an assigned port")
		}
	})
}

func TestCollisionDetectionAndValidationFailFastAtConstruction(t *testing.T) {
	t.Run("nil reader fails", func(t *testing.T) {
		if _, err := promexporter.NewCollector(nil); !errors.Is(err, promexporter.ErrNilReader) {
			t.Fatalf("expected ErrNilReader, got %v", err)
		}
	})

	t.Run("nil catalogue fails", func(t *testing.T) {
		if _, err := promexporter.NewCollector(nilCatalogueReader{}); !errors.Is(err, promexporter.ErrNilCatalogue) {
			t.Fatalf("expected ErrNilCatalogue, got %v", err)
		}
	})

	t.Run("catalogue colliding with target_info fails NewCollector and NewServer", func(t *testing.T) {
		collidingCat, err := telemetry.DefaultCatalogue().WithExtra(telemetry.Instrument{
			Name:          "target.info",
			Description:   "Synthetic collision with exporter target info metric.",
			Kind:          telemetry.KindGauge,
			Unit:          "{instance}",
			AllowedScopes: []telemetry.Scope{telemetry.ScopeGlobal},
			Collector:     "exporter",
			Default:       telemetry.DefaultOptIn,
			Availability:  "Synthetic.",
			Sensitivity:   telemetry.SensitivityLow,
		})
		if err != nil {
			t.Fatalf("WithExtra: %v", err)
		}
		store, err := snapshot.NewStore(snapshot.WithCatalogue(collidingCat))
		if err != nil {
			t.Fatalf("NewStore: %v", err)
		}

		if _, err := promexporter.NewCollector(store); !errors.Is(err, telemetry.ErrNameCollision) || !errors.Is(err, promexporter.ErrCollision) {
			t.Fatalf("NewCollector expected ErrCollision + ErrNameCollision, got %v", err)
		}
		if _, err := promexporter.NewServer(config.PrometheusConfig{Enabled: true, Listen: "127.0.0.1:0"}, store); !errors.Is(err, telemetry.ErrNameCollision) || !errors.Is(err, promexporter.ErrCollision) {
			t.Fatalf("NewServer expected ErrCollision + ErrNameCollision, got %v", err)
		}
	})

	t.Run("pre-populated registry collision fails NewServer", func(t *testing.T) {
		now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
		store, _ := newSyntheticStore(t, &now)

		reg := prometheus.NewRegistry()
		reg.MustRegister(prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "hcp_terraform_workspace_count",
			Help: "Colliding metric family.",
		}))

		_, err := promexporter.NewServer(
			config.PrometheusConfig{Enabled: true, Listen: "127.0.0.1:0"},
			store,
			promexporter.WithRegistry(reg),
		)
		if !errors.Is(err, promexporter.ErrCollision) {
			t.Fatalf("expected ErrCollision for pre-registered family, got %v", err)
		}
	})

	t.Run("disabled prometheus config fails NewServer", func(t *testing.T) {
		now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
		store, _ := newSyntheticStore(t, &now)
		if _, err := promexporter.NewServer(config.PrometheusConfig{Enabled: false}, store); !errors.Is(err, promexporter.ErrDisabled) {
			t.Fatalf("expected ErrDisabled, got %v", err)
		}
	})

	t.Run("invalid listen or path fails NewServer", func(t *testing.T) {
		now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
		store, _ := newSyntheticStore(t, &now)

		if _, err := promexporter.NewServer(config.PrometheusConfig{Enabled: true, Listen: "not-a-listen-addr"}, store); !errors.Is(err, promexporter.ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig for bad listen, got %v", err)
		}
		if _, err := promexporter.NewServer(config.PrometheusConfig{Enabled: true, Listen: "127.0.0.1:0", Path: "metrics"}, store); !errors.Is(err, promexporter.ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig for bad path, got %v", err)
		}
	})

	t.Run("invalid resource fails NewCollector", func(t *testing.T) {
		now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
		store, _ := newSyntheticStore(t, &now)
		_, err := promexporter.NewCollector(store, promexporter.WithResource(telemetry.Resource{
			ServiceName: "wrong",
		}))
		if !errors.Is(err, promexporter.ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig for invalid resource, got %v", err)
		}
	})

	t.Run("loaded YAML config gating in metrics-only vs dual mode", func(t *testing.T) {
		metricsOnlyYAML := `
terraform:
  organizations:
    - name: example-org
      token_env: TEST_HCP_TOKEN
otlp:
  enabled: false
prometheus:
  enabled: true
`
		cfg, err := config.LoadBytes([]byte(metricsOnlyYAML), config.LoadOptions{
			LookupEnv: func(k string) (string, bool) {
				if k == "TEST_HCP_TOKEN" {
					return "synthetic-token", true
				}
				return "", false
			},
		})
		if err != nil {
			t.Fatalf("LoadBytes metrics-only: %v", err)
		}
		if got := promexporter.ResolveExportMode(cfg); got != promexporter.ExportModePrometheus {
			t.Fatalf("ResolveExportMode = %q, want %q", got, promexporter.ExportModePrometheus)
		}
		if promexporter.EventInputsEnabled(cfg) {
			t.Fatal("EventInputsEnabled = true, want false")
		}
		if !slices.Contains([]string{config.DefaultPrometheusPath}, cfg.Prometheus.Path) {
			t.Fatalf("unexpected default path %q", cfg.Prometheus.Path)
		}
	})

	t.Run("otlp-only and disabled export mode gates", func(t *testing.T) {
		otlpOnly := config.Config{
			OTLP: config.OTLPConfig{Endpoint: "https://collector.example:4318"},
		}
		if got := promexporter.ResolveExportMode(otlpOnly); got != promexporter.ExportModeOTLP {
			t.Fatalf("ResolveExportMode = %q, want %q", got, promexporter.ExportModeOTLP)
		}
		if !promexporter.EventInputsEnabled(otlpOnly) {
			t.Fatal("EventInputsEnabled = false for OTLP-only, want true")
		}

		disabledBool := false
		noneCfg := config.Config{
			OTLP:       config.OTLPConfig{Enabled: &disabledBool},
			Prometheus: config.PrometheusConfig{Enabled: false},
		}
		if got := promexporter.ResolveExportMode(noneCfg); got != promexporter.ExportModeNone {
			t.Fatalf("ResolveExportMode = %q, want %q", got, promexporter.ExportModeNone)
		}
		if gates := promexporter.FeaturesForConfig(noneCfg); gates.MetricCollectorsEnabled {
			t.Fatalf("expected MetricCollectorsEnabled=false, got %+v", gates)
		}
	})

	t.Run("non-positive server timeout fails", func(t *testing.T) {
		now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
		store, _ := newSyntheticStore(t, &now)
		_, err := promexporter.NewServer(
			config.PrometheusConfig{Enabled: true, Listen: "127.0.0.1:0"},
			store,
			promexporter.WithReadTimeout(0),
		)
		if !errors.Is(err, promexporter.ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig for zero timeout, got %v", err)
		}
	})
}

func TestTargetInfoOptionsAndEmptyResource(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	store, err := snapshot.NewStore(
		snapshot.WithCatalogue(telemetry.DefaultCatalogue()),
		snapshot.WithClock(func() time.Time { return now }),
	)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	seedSyntheticObservations(t, store, now)

	t.Run("empty resource omits target_info cleanly", func(t *testing.T) {
		srv := startTestServer(t, config.PrometheusConfig{Enabled: true, Listen: "127.0.0.1:0"}, store)
		families := scrapeFamilies(t, srv.URL())
		if _, exists := families[promexporter.TargetInfoMetricName]; exists {
			t.Fatalf("expected %s to be omitted when no resource is set", promexporter.TargetInfoMetricName)
		}
	})

	t.Run("WithServerResource overrides empty store resource", func(t *testing.T) {
		res, err := telemetry.NewResource("2.0.0-rc1", "99999999-8888-4777-8666-555555555555")
		if err != nil {
			t.Fatalf("NewResource: %v", err)
		}
		srv := startTestServer(t,
			config.PrometheusConfig{Enabled: true, Listen: "127.0.0.1:0"},
			store,
			promexporter.WithServerResource(res),
		)
		families := scrapeFamilies(t, srv.URL())
		assertScrapeMatchesReadView(t, store.Catalogue(), store.Read(), res, families)
	})

	t.Run("WithServerTargetInfo(false) suppresses target_info", func(t *testing.T) {
		res, err := telemetry.NewResource("2.0.0-rc1", "99999999-8888-4777-8666-555555555555")
		if err != nil {
			t.Fatalf("NewResource: %v", err)
		}
		srv := startTestServer(t,
			config.PrometheusConfig{Enabled: true, Listen: "127.0.0.1:0"},
			store,
			promexporter.WithServerResource(res),
			promexporter.WithServerTargetInfo(false),
		)
		families := scrapeFamilies(t, srv.URL())
		if _, exists := families[promexporter.TargetInfoMetricName]; exists {
			t.Fatalf("expected %s to be suppressed when disabled", promexporter.TargetInfoMetricName)
		}
		if srv.Path() != config.DefaultPrometheusPath {
			t.Errorf("Path() = %q, want %q", srv.Path(), config.DefaultPrometheusPath)
		}
		if srv.Collector() == nil || srv.Registry() == nil || srv.Handler() == nil {
			t.Error("expected non-nil Collector, Registry, and Handler accessors")
		}
	})
}

package app_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
	collectorlogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	collectormetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	collectortracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logpb "go.opentelemetry.io/proto/otlp/logs/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	"google.golang.org/protobuf/proto"

	"github.com/rknightion/hcp2otel/internal/app"
	"github.com/rknightion/hcp2otel/internal/checkpoint"
	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/otlp"
	"github.com/rknightion/hcp2otel/internal/promexporter"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/access"
	"github.com/rknightion/hcp2otel/internal/terraform/agents"
	"github.com/rknightion/hcp2otel/internal/terraform/assessments"
	"github.com/rknightion/hcp2otel/internal/terraform/audit"
	"github.com/rknightion/hcp2otel/internal/terraform/cost"
	"github.com/rknightion/hcp2otel/internal/terraform/fixture"
	"github.com/rknightion/hcp2otel/internal/terraform/governance"
	"github.com/rknightion/hcp2otel/internal/terraform/nativemetrics"
	"github.com/rknightion/hcp2otel/internal/terraform/policy"
	"github.com/rknightion/hcp2otel/internal/terraform/registry"
	"github.com/rknightion/hcp2otel/internal/terraform/rundetail"
	"github.com/rknightion/hcp2otel/internal/terraform/runs"
	"github.com/rknightion/hcp2otel/internal/terraform/stacks"
	"github.com/rknightion/hcp2otel/internal/terraform/state"
	"github.com/rknightion/hcp2otel/internal/terraform/subscription"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
	"github.com/rknightion/hcp2otel/internal/terraform/vcs"
	"github.com/rknightion/hcp2otel/internal/terraform/webhooks"
)

// localOTLPReceiver captures real OTLP HTTP/protobuf requests for metrics,
// logs, and traces with optional fault injection on /v1/logs.
type localOTLPReceiver struct {
	server *httptest.Server

	mu              sync.Mutex
	metricRequests  []*collectormetricspb.ExportMetricsServiceRequest
	logRequests     []*collectorlogspb.ExportLogsServiceRequest
	traceRequests   []*collectortracepb.ExportTraceServiceRequest
	rawPayloads     []string
	logStatusCode   int
	refusedRunIDs   map[string]bool
	partialRejectN  int64
	partialRejectMs string
}

func newLocalOTLPReceiver(t *testing.T) *localOTLPReceiver {
	t.Helper()
	r := &localOTLPReceiver{}
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/metrics", r.handleMetrics)
	mux.HandleFunc("/v1/logs", r.handleLogs)
	mux.HandleFunc("/v1/traces", r.handleTraces)
	r.server = httptest.NewServer(mux)
	t.Cleanup(r.server.Close)
	return r
}

func (r *localOTLPReceiver) URL() string { return r.server.URL }

func (r *localOTLPReceiver) setLogFailure(statusCode int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.logStatusCode = statusCode
	r.partialRejectN = 0
	r.partialRejectMs = ""
}

func (r *localOTLPReceiver) setLogPartialReject(n int64, msg string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.logStatusCode = 0
	r.partialRejectN = n
	r.partialRejectMs = msg
}

func (r *localOTLPReceiver) readBody(req *http.Request) ([]byte, error) {
	var rd io.Reader = req.Body
	if strings.EqualFold(req.Header.Get("Content-Encoding"), "gzip") {
		gz, err := gzip.NewReader(req.Body)
		if err != nil {
			return nil, err
		}
		defer func() { _ = gz.Close() }()
		rd = gz
	}
	return io.ReadAll(rd)
}

func (r *localOTLPReceiver) handleMetrics(w http.ResponseWriter, req *http.Request) {
	body, err := r.readBody(req)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	var pb collectormetricspb.ExportMetricsServiceRequest
	if err := proto.Unmarshal(body, &pb); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	r.mu.Lock()
	r.metricRequests = append(r.metricRequests, &pb)
	r.rawPayloads = append(r.rawPayloads, string(body))
	r.mu.Unlock()

	raw, _ := proto.Marshal(&collectormetricspb.ExportMetricsServiceResponse{})
	w.Header().Set("Content-Type", "application/x-protobuf")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(raw)
}

func (r *localOTLPReceiver) handleLogs(w http.ResponseWriter, req *http.Request) {
	body, err := r.readBody(req)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	var pb collectorlogspb.ExportLogsServiceRequest
	if err := proto.Unmarshal(body, &pb); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	r.mu.Lock()
	failCode := r.logStatusCode
	partialN := r.partialRejectN
	partialMsg := r.partialRejectMs
	if failCode == 0 {
		r.logRequests = append(r.logRequests, &pb)
		r.rawPayloads = append(r.rawPayloads, string(body))
	} else {
		for _, resource := range pb.ResourceLogs {
			for _, scope := range resource.ScopeLogs {
				for _, record := range scope.LogRecords {
					if record.GetEventName() == "hcp.terraform.run.transition" {
						if r.refusedRunIDs == nil {
							r.refusedRunIDs = make(map[string]bool)
						}
						r.refusedRunIDs[otlpAttr(record.Attributes, "event.id")] = true
					}
				}
			}
		}
	}
	r.mu.Unlock()

	if failCode != 0 {
		http.Error(w, "injected otlp logs outage", failCode)
		return
	}

	resp := &collectorlogspb.ExportLogsServiceResponse{}
	if partialN > 0 || partialMsg != "" {
		resp.PartialSuccess = &collectorlogspb.ExportLogsPartialSuccess{
			RejectedLogRecords: partialN,
			ErrorMessage:       partialMsg,
		}
	}
	raw, _ := proto.Marshal(resp)
	w.Header().Set("Content-Type", "application/x-protobuf")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(raw)
}

func (r *localOTLPReceiver) handleTraces(w http.ResponseWriter, req *http.Request) {
	body, err := r.readBody(req)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	var pb collectortracepb.ExportTraceServiceRequest
	if err := proto.Unmarshal(body, &pb); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	r.mu.Lock()
	r.traceRequests = append(r.traceRequests, &pb)
	r.rawPayloads = append(r.rawPayloads, string(body))
	r.mu.Unlock()

	raw, _ := proto.Marshal(&collectortracepb.ExportTraceServiceResponse{})
	w.Header().Set("Content-Type", "application/x-protobuf")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(raw)
}

func (r *localOTLPReceiver) latestMetrics() *collectormetricspb.ExportMetricsServiceRequest {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.metricRequests) == 0 {
		return nil
	}
	return r.metricRequests[len(r.metricRequests)-1]
}

func (r *localOTLPReceiver) allLogs() []*logpb.LogRecord {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []*logpb.LogRecord
	for _, req := range r.logRequests {
		for _, rl := range req.ResourceLogs {
			for _, sl := range rl.ScopeLogs {
				out = append(out, sl.LogRecords...)
			}
		}
	}
	return out
}

func (r *localOTLPReceiver) totalRequests() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.metricRequests) + len(r.logRequests) + len(r.traceRequests)
}

func (r *localOTLPReceiver) containsCanary(canary string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, p := range r.rawPayloads {
		if strings.Contains(p, canary) {
			return true
		}
	}
	return false
}

func sumOTLPMetricOrgScope(req *collectormetricspb.ExportMetricsServiceRequest, metricName, orgID string) (float64, bool) {
	if req == nil {
		return 0, false
	}
	var total float64
	found := false
	for _, rm := range req.ResourceMetrics {
		for _, sm := range rm.ScopeMetrics {
			for _, m := range sm.Metrics {
				if m.GetName() != metricName {
					continue
				}
				var dps []*metricspb.NumberDataPoint
				switch data := m.Data.(type) {
				case *metricspb.Metric_Gauge:
					dps = data.Gauge.GetDataPoints()
				case *metricspb.Metric_Sum:
					dps = data.Sum.GetDataPoints()
				}
				for _, dp := range dps {
					if otlpAttr(dp.Attributes, telemetry.AttrScope) != string(telemetry.ScopeOrganization) {
						continue
					}
					if otlpAttr(dp.Attributes, telemetry.AttrOrganizationID) != orgID {
						continue
					}
					found = true
					switch v := dp.Value.(type) {
					case *metricspb.NumberDataPoint_AsDouble:
						total += v.AsDouble
					case *metricspb.NumberDataPoint_AsInt:
						total += float64(v.AsInt)
					}
				}
			}
		}
	}
	return total, found
}

func otlpAttr(attrs []*commonpb.KeyValue, key string) string {
	for _, kv := range attrs {
		if kv.GetKey() == key {
			return kv.GetValue().GetStringValue()
		}
	}
	return ""
}

func scrapePrometheus(t *testing.T, url string) (map[string]*dto.MetricFamily, string) {
	t.Helper()
	client := &http.Client{
		Timeout:   5 * time.Second,
		Transport: &http.Transport{DisableKeepAlives: true},
	}
	resp, err := client.Get(url) //nolint:gosec // loopback test listener
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read %s: %v", url, err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET %s status = %d, want 200; body=%s", url, resp.StatusCode, string(raw))
	}
	parser := expfmt.NewTextParser(model.LegacyValidation)
	fams, err := parser.TextToMetricFamilies(bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("parse prometheus exposition: %v", err)
	}
	return fams, string(raw)
}

func httpGetBytes(t *testing.T, url string) (int, []byte) {
	t.Helper()
	client := &http.Client{
		Timeout:   5 * time.Second,
		Transport: &http.Transport{DisableKeepAlives: true},
	}
	resp, err := client.Get(url) //nolint:gosec // loopback test listener
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read %s: %v", url, err)
	}
	return resp.StatusCode, raw
}

func sumPromOrgScope(fams map[string]*dto.MetricFamily, familyName, orgID string) (float64, bool) {
	mf, ok := fams[familyName]
	if !ok {
		return 0, false
	}
	var total float64
	found := false
	for _, m := range mf.GetMetric() {
		if promLabel(m, "scope") != string(telemetry.ScopeOrganization) {
			continue
		}
		if promLabel(m, "hcp_organization_id") != orgID {
			continue
		}
		found = true
		switch mf.GetType() {
		case dto.MetricType_GAUGE:
			total += m.GetGauge().GetValue()
		case dto.MetricType_COUNTER:
			total += m.GetCounter().GetValue()
		}
	}
	return total, found
}

func promLabel(m *dto.Metric, name string) string {
	for _, lp := range m.GetLabel() {
		if lp.GetName() == name {
			return lp.GetValue()
		}
	}
	return ""
}

func waitUntil(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out after %s waiting for %s", timeout, desc)
}

func makeTwoOrgConfig(t *testing.T, stateDir, orgAURL, orgBURL, otlpURL string, otlpEnabled, promEnabled bool) config.Config {
	t.Helper()
	insecure := true
	cfg := config.Config{
		Terraform: config.TerraformConfig{
			APIURL: orgAURL,
			Organizations: []config.OrganizationConfig{
				{
					Name:      "example-org",
					ID:        "org-example-01",
					Principal: "shared-reader",
					APIURL:    orgAURL,
					Token:     config.NewSecret("CANARY_EXAMPLE_TOKEN_111"),
					Collectors: config.OrganizationCollectorsConfig{
						Tokens: true,
					},
				},
				{
					Name:      "sandbox-org",
					ID:        "org-sandbox-02",
					Principal: "shared-reader",
					APIURL:    orgBURL,
					Token:     config.NewSecret("CANARY_SANDBOX_TOKEN_222"),
				},
			},
		},
		OTLP: config.OTLPConfig{
			Enabled:  &otlpEnabled,
			Endpoint: otlpURL,
			Protocol: "http/protobuf",
			Timeout:  config.Duration(3 * time.Second),
			TLS:      config.OTLPTLSConfig{Insecure: &insecure},
		},
		Prometheus: config.PrometheusConfig{
			Enabled: promEnabled,
			Listen:  config.DefaultPrometheusListen,
			Path:    config.DefaultPrometheusPath,
		},
		Scheduler: config.SchedulerConfig{
			RequestsPerSecond:         50,
			OrganizationRunsPerMinute: 120,
			Workers:                   4,
			InventoryInterval:         config.Duration(150 * time.Millisecond),
			RunsInterval:              config.Duration(150 * time.Millisecond),
			RunsInitialLookback:       config.Duration(10 * 365 * 24 * time.Hour),
			AssessmentsInterval:       config.Duration(300 * time.Millisecond),
			AgentsInterval:            config.Duration(300 * time.Millisecond),
			TokensInterval:            config.Duration(300 * time.Millisecond),
		},
		Checkpoint: config.CheckpointConfig{
			Directory: stateDir,
		},
		Admin: config.AdminConfig{
			Listen: config.DefaultAdminListen,
		},
	}
	return cfg
}

func TestBuildCatalogue_AllCollectorsAndCollectorNames(t *testing.T) {
	cat, err := app.BuildCatalogue()
	if err != nil {
		t.Fatalf("BuildCatalogue: %v", err)
	}

	// Verify all extra collector instruments are registered and have Prometheus translations.
	extraGroups := []struct {
		name  string
		insts []telemetry.Instrument
	}{
		{"assessments", assessments.ExtraInstruments()},
		{"agents", agents.ExtraInstruments()},
		{"access", access.ExtraInstruments()},
		{"nativemetrics", nativemetrics.ExtraInstruments()},
		{"policy", policy.ExtraInstruments()},
		{"cost", cost.ExtraInstruments()},
		{"rundetail", rundetail.ExtraInstruments()},
		{"stacks", stacks.ExtraInstruments()},
		{"registry", registry.ExtraInstruments()},
		{"governance", governance.ExtraInstruments()},
		{"state", state.ExtraInstruments()},
		{"subscription", subscription.ExtraInstruments()},
		{"vcs", vcs.ExtraInstruments()},
		{"webhooks", webhooks.ExtraInstruments()},
		{"audit", audit.ExtraInstruments()},
	}
	for _, g := range extraGroups {
		if len(g.insts) == 0 {
			t.Errorf("collector %q returned 0 extra instruments", g.name)
		}
		for _, inst := range g.insts {
			if _, ok := cat.Lookup(inst.Name); !ok {
				t.Errorf("catalogue missing %s instrument %q", g.name, inst.Name)
			}
			if _, ok := cat.Prometheus(inst.Name); !ok {
				t.Errorf("catalogue missing Prometheus translation for %q", inst.Name)
			}
		}
	}

	// Verify CollectorNames includes all wired collector names AND every
	// instrument's Collector field so snapshot freshness gauges never normalize
	// any collector partition to "unknown".
	requiredCollectors := []string{
		"inventory", "runs", "assessments", "agents", "policy", "tokens",
		"cost", "audit", "native_metrics", "state",
		"stacks", "registry", "governance", "rundetail", "run_details", "subscription", "vcs", "webhooks",
	}
	for _, name := range requiredCollectors {
		if !slices.Contains(telemetry.CollectorNames, name) {
			t.Errorf("telemetry.CollectorNames missing %q", name)
		}
	}
	for _, inst := range cat.Instruments() {
		if inst.Collector == "exporter" {
			continue
		}
		if !slices.Contains(telemetry.CollectorNames, inst.Collector) {
			t.Errorf("instrument %q declares collector %q which is missing from telemetry.CollectorNames", inst.Name, inst.Collector)
		}
	}
}

// auditFixtureClock starts just after the static audit events and keeps real
// timers so integration tests still exercise the scheduler and outbox retries.
type auditFixtureClock struct {
	scheduler.SystemClock
	started time.Time
}

func (c auditFixtureClock) Now() time.Time {
	return time.Date(2026, time.December, 12, 12, 0, 0, 0, time.UTC).Add(time.Since(c.started))
}

func TestService_DualMode_TwoOrgs_ExactOTLPAndPrometheusAgreement(t *testing.T) {
	const (
		tokExample = "CANARY_EXAMPLE_TOKEN_111"
		tokSandbox = "CANARY_SANDBOX_TOKEN_222"
		tokAudit   = "CANARY_AUDIT_TOKEN_333"
		tokNative  = "CANARY_NATIVE_TOKEN_444"
	)

	fixSrv, ts, err := fixture.StartTestServer(fixture.Options{
		RequireAuth: true,
		ValidTokens: []string{tokExample, tokSandbox, tokAudit, tokNative},
	})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	t.Cleanup(ts.Close)

	otlpRecv := newLocalOTLPReceiver(t)
	stateDir := t.TempDir()

	cfg := makeTwoOrgConfig(t, stateDir, ts.URL, ts.URL, otlpRecv.URL(), true, true)
	// Compare the same inventory and runs sweep across both transports.
	// The static fixture needs only the initial collection. A second sweep
	// or gauge expiry between the OTLP push and scrape would change the sample.
	cfg.Scheduler.InventoryInterval = config.Duration(10 * time.Second)
	cfg.Scheduler.RunsInterval = config.Duration(10 * time.Second)
	cfg.Terraform.Organizations[0].Audit = config.OrganizationAuditConfig{
		Enabled:         true,
		APIURL:          ts.URL,
		Token:           config.NewSecret(tokAudit),
		Interval:        config.Duration(250 * time.Millisecond),
		InitialLookback: config.Duration(10 * 365 * 24 * time.Hour),
	}
	cfg.Terraform.Organizations[0].NativeMetrics = config.OrganizationNativeMetricsConfig{
		Enabled:  true,
		APIURL:   ts.URL,
		Token:    config.NewSecret(tokNative),
		Interval: config.Duration(250 * time.Millisecond),
	}

	svc, err := app.New(cfg,
		app.WithClock(auditFixtureClock{started: time.Now()}),
		app.WithVersion("0.1.0-test"),
		app.WithAdminListen("127.0.0.1:0"),
		app.WithPrometheusListen("127.0.0.1:0"),
		app.WithSchedulerInitialJitter(scheduler.NoJitter),
		app.WithOTLPMetricsInterval(150*time.Millisecond),
		app.WithOutboxDrainInterval(100*time.Millisecond),
		app.WithStatePersistInterval(250*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("app.New: %v", err)
	}

	if svc.ExportMode() != promexporter.ExportModeDual {
		t.Fatalf("ExportMode = %q, want %q", svc.ExportMode(), promexporter.ExportModeDual)
	}

	// Before Start, /readyz must report not ready (once started, ready).
	if st := svc.Status(); st.Ready {
		t.Fatal("expected Ready=false before Start")
	}

	ctx := context.Background()
	if err := svc.Start(ctx); err != nil {
		t.Fatalf("svc.Start: %v", err)
	}
	defer func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := svc.Shutdown(shutCtx); err != nil {
			t.Errorf("svc.Shutdown: %v", err)
		}
	}()

	// Wait until OTLP has received complete metrics for both orgs AND both run transition and audit logs.
	waitUntil(t, 8*time.Second, "dual-mode OTLP metrics and logs for both orgs", func() bool {
		latest := otlpRecv.latestMetrics()
		wsA, okA := sumOTLPMetricOrgScope(latest, telemetry.MetricWorkspaceCount, "org-example-01")
		wsB, okB := sumOTLPMetricOrgScope(latest, telemetry.MetricWorkspaceCount, "org-sandbox-02")
		compA, okCA := sumOTLPMetricOrgScope(latest, telemetry.MetricRunCompleted, "org-example-01")
		compB, okCB := sumOTLPMetricOrgScope(latest, telemetry.MetricRunCompleted, "org-sandbox-02")
		active, okActive := sumOTLPMetricOrgScope(latest, telemetry.MetricRunActive, "org-example-01")
		if !okActive || active != 1 || !okA || !okB || !okCA || !okCB || wsA != 5 || wsB != 1 || compA != 4 || compB != 1 {
			return false
		}
		var hasRunLog, hasAuditLog bool
		for _, lr := range otlpRecv.allLogs() {
			switch lr.GetEventName() {
			case "hcp.terraform.run.transition":
				hasRunLog = true
			case "hcp.terraform.audit.action":
				hasAuditLog = true
			}
		}
		return hasRunLog && hasAuditLog
	})

	// Verify /healthz and /readyz return 200 OK without issuing HCP calls.
	healthStatus, _ := httpGetBytes(t, svc.AdminURL()+"/healthz")
	if healthStatus != http.StatusOK {
		t.Fatalf("/healthz status = %d, want 200", healthStatus)
	}

	readyStatus, readyRaw := httpGetBytes(t, svc.AdminURL()+"/readyz")
	var readyBody struct {
		Ready bool `json:"ready"`
	}
	if err := json.Unmarshal(readyRaw, &readyBody); err != nil {
		t.Fatalf("decode /readyz: %v", err)
	}
	if readyStatus != http.StatusOK || !readyBody.Ready {
		t.Fatalf("/readyz status=%d ready=%v, want 200/true", readyStatus, readyBody.Ready)
	}

	// Scrape real Prometheus /metrics and compare exact totals against latest OTLP export.
	promFams, promRaw := scrapePrometheus(t, svc.PrometheusURL())
	otlpLatest := otlpRecv.latestMetrics()

	type metricCheck struct {
		otlpName string
		promName string
		orgID    string
		want     float64
	}
	checks := []metricCheck{
		{telemetry.MetricWorkspaceCount, "hcp_terraform_workspace_count", "org-example-01", 5},
		{telemetry.MetricWorkspaceCount, "hcp_terraform_workspace_count", "org-sandbox-02", 1},
		{telemetry.MetricResourceCount, "hcp_terraform_resource_count", "org-example-01", 186},
		{telemetry.MetricResourceAllCount, "hcp_terraform_resource_all_count", "org-sandbox-02", 3},
		{telemetry.MetricRunActive, "hcp_terraform_run_active", "org-example-01", 1},
		{telemetry.MetricRunCompleted, "hcp_terraform_run_completed_total", "org-example-01", 4},
		{telemetry.MetricRunCompleted, "hcp_terraform_run_completed_total", "org-sandbox-02", 1},
	}
	for _, tc := range checks {
		gotOTLP, okO := sumOTLPMetricOrgScope(otlpLatest, tc.otlpName, tc.orgID)
		gotProm, okP := sumPromOrgScope(promFams, tc.promName, tc.orgID)
		if !okO {
			t.Errorf("OTLP missing %s for %s", tc.otlpName, tc.orgID)
		}
		if !okP {
			t.Errorf("Prometheus missing %s for %s", tc.promName, tc.orgID)
		}
		if gotOTLP != tc.want {
			t.Errorf("OTLP %s[%s] = %v, want %v", tc.otlpName, tc.orgID, gotOTLP, tc.want)
		}
		if gotProm != tc.want {
			t.Errorf("Prometheus %s[%s] = %v, want %v", tc.promName, tc.orgID, gotProm, tc.want)
		}
		if gotOTLP != gotProm {
			t.Errorf("OTLP vs Prometheus mismatch for %s[%s]: otlp=%v prom=%v", tc.otlpName, tc.orgID, gotOTLP, gotProm)
		}
	}

	if _, ok := sumOTLPMetricOrgScope(otlpLatest, telemetry.MetricResourceCount, "org-sandbox-02"); ok {
		t.Error("OTLP published a workspace total as unknown RUM")
	}
	if _, ok := sumPromOrgScope(promFams, "hcp_terraform_resource_count", "org-sandbox-02"); ok {
		t.Error("Prometheus published a workspace total as unknown RUM")
	}
	// Verify no canary tokens leaked into Prometheus exposition, /status, or OTLP payloads.
	statusCode, statusBytes := httpGetBytes(t, svc.AdminURL()+"/status")
	if statusCode != http.StatusOK {
		t.Fatalf("GET /status = %d, want 200", statusCode)
	}

	for _, canary := range []string{tokExample, tokSandbox, tokAudit, tokNative} {
		if strings.Contains(promRaw, canary) {
			t.Fatalf("canary %q leaked into Prometheus metrics", canary)
		}
		if strings.Contains(string(statusBytes), canary) {
			t.Fatalf("canary %q leaked into /status", canary)
		}
		if otlpRecv.containsCanary(canary) {
			t.Fatalf("canary %q leaked into OTLP payloads", canary)
		}
	}

	// Verify fixture server actually served requests (sanity check against empty mock).
	if fixSrv.Accounting().Total() == 0 {
		t.Fatal("expected fixture server to receive requests")
	}
}

func TestService_OTLPOnlyMode_PrometheusNotBound(t *testing.T) {
	_, ts, err := fixture.StartTestServer(fixture.Options{
		RequireAuth: true,
		ValidTokens: []string{"CANARY_EXAMPLE_TOKEN_111", "CANARY_SANDBOX_TOKEN_222"},
	})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	t.Cleanup(ts.Close)

	otlpRecv := newLocalOTLPReceiver(t)
	cfg := makeTwoOrgConfig(t, t.TempDir(), ts.URL, ts.URL, otlpRecv.URL(), true, false)

	// Pick an unused port to prove Prometheus does not bind it in OTLP-only mode.
	unusedLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("allocate port: %v", err)
	}
	unusedAddr := unusedLn.Addr().String()
	_ = unusedLn.Close()
	cfg.Prometheus.Listen = unusedAddr

	svc, err := app.New(cfg,
		app.WithAdminListen("127.0.0.1:0"),
		app.WithSchedulerInitialJitter(scheduler.NoJitter),
		app.WithOTLPMetricsInterval(150*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("app.New: %v", err)
	}
	if svc.ExportMode() != promexporter.ExportModeOTLP {
		t.Fatalf("ExportMode = %q, want %q", svc.ExportMode(), promexporter.ExportModeOTLP)
	}
	if svc.PrometheusAddr() != nil || svc.PrometheusURL() != "" {
		t.Fatalf("Prometheus must not be bound in otlp-only mode: addr=%v url=%q", svc.PrometheusAddr(), svc.PrometheusURL())
	}

	if err := svc.Start(context.Background()); err != nil {
		t.Fatalf("svc.Start: %v", err)
	}
	defer func() {
		_ = svc.Shutdown(context.Background())
	}()

	// Dialing configured Prometheus port must fail (not listening).
	conn, dialErr := net.DialTimeout("tcp", unusedAddr, 200*time.Millisecond)
	if dialErr == nil {
		_ = conn.Close()
		t.Fatalf("expected Prometheus port %s to be closed in otlp-only mode", unusedAddr)
	}

	waitUntil(t, 6*time.Second, "OTLP metrics for both orgs in otlp-only mode", func() bool {
		latest := otlpRecv.latestMetrics()
		wsA, okA := sumOTLPMetricOrgScope(latest, telemetry.MetricWorkspaceCount, "org-example-01")
		wsB, okB := sumOTLPMetricOrgScope(latest, telemetry.MetricWorkspaceCount, "org-sandbox-02")
		return okA && okB && wsA == 5 && wsB == 1
	})
}

func TestService_PrometheusOnlyMode_OTLPInactive(t *testing.T) {
	_, ts, err := fixture.StartTestServer(fixture.Options{
		RequireAuth: true,
		ValidTokens: []string{"CANARY_EXAMPLE_TOKEN_111", "CANARY_SANDBOX_TOKEN_222"},
	})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	t.Cleanup(ts.Close)

	otlpRecv := newLocalOTLPReceiver(t)
	cfg := makeTwoOrgConfig(t, t.TempDir(), ts.URL, ts.URL, otlpRecv.URL(), false, true)

	svc, err := app.New(cfg,
		app.WithAdminListen("127.0.0.1:0"),
		app.WithPrometheusListen("127.0.0.1:0"),
		app.WithSchedulerInitialJitter(scheduler.NoJitter),
	)
	if err != nil {
		t.Fatalf("app.New: %v", err)
	}
	if svc.ExportMode() != promexporter.ExportModePrometheus {
		t.Fatalf("ExportMode = %q, want %q", svc.ExportMode(), promexporter.ExportModePrometheus)
	}
	if svc.OTLPPipeline() != nil {
		t.Fatal("OTLPPipeline must be nil in prometheus-only mode")
	}

	if err := svc.Start(context.Background()); err != nil {
		t.Fatalf("svc.Start: %v", err)
	}
	defer func() {
		_ = svc.Shutdown(context.Background())
	}()

	waitUntil(t, 6*time.Second, "Prometheus metrics for both orgs in prometheus-only mode", func() bool {
		fams, _ := scrapePrometheus(t, svc.PrometheusURL())
		wsA, okA := sumPromOrgScope(fams, "hcp_terraform_workspace_count", "org-example-01")
		wsB, okB := sumPromOrgScope(fams, "hcp_terraform_workspace_count", "org-sandbox-02")
		compA, okCA := sumPromOrgScope(fams, "hcp_terraform_run_completed_total", "org-example-01")
		return okA && okB && okCA && wsA == 5 && wsB == 1 && compA == 4
	})

	if got := otlpRecv.totalRequests(); got != 0 {
		t.Fatalf("expected 0 OTLP requests in prometheus-only mode, got %d", got)
	}

	// Verify EmitTransitionLogs was disabled so zero run.transition records accumulated in outbox.
	pending, err := svc.CheckpointStore().ListOutbox(0)
	if err != nil {
		t.Fatalf("ListOutbox: %v", err)
	}
	for _, rec := range pending {
		if rec.Payload.Kind == runs.OutboxKindRunTransition {
			t.Fatalf("unexpected pending run.transition outbox record in prometheus-only mode: %+v", rec)
		}
	}
}

func TestService_UpstreamOutageIsolationAndRecovery(t *testing.T) {
	fixA, err := fixture.NewServer(fixture.Options{
		RequireAuth: true,
		ValidTokens: []string{"CANARY_EXAMPLE_TOKEN_111"},
	})
	if err != nil {
		t.Fatalf("NewServer A: %v", err)
	}
	tsA := httptest.NewServer(fixA)
	t.Cleanup(tsA.Close)

	fixB, err := fixture.NewServer(fixture.Options{
		RequireAuth: true,
		ValidTokens: []string{"CANARY_SANDBOX_TOKEN_222"},
	})
	if err != nil {
		t.Fatalf("NewServer B: %v", err)
	}
	var outageB atomic.Bool
	tsB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if outageB.Load() {
			w.Header().Set("Content-Type", "application/vnd.api+json")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"errors":[{"status":"503","title":"Service Unavailable"}]}`))
			return
		}
		fixB.ServeHTTP(w, r)
	}))
	t.Cleanup(tsB.Close)

	otlpRecv := newLocalOTLPReceiver(t)
	cfg := makeTwoOrgConfig(t, t.TempDir(), tsA.URL, tsB.URL, otlpRecv.URL(), true, true)
	// Advance one poll per phase. A slow runner must not consume the three
	// intervals of gauge freshness between the first 503 and the scrape.
	const interval = time.Minute
	clock := scheduler.NewFakeClock(time.Time{})
	cfg.Scheduler.InventoryInterval = config.Duration(interval)
	cfg.Scheduler.RunsInterval = config.Duration(interval)

	svc, err := app.New(cfg,
		app.WithClock(clock),
		app.WithAdminListen("127.0.0.1:0"),
		app.WithPrometheusListen("127.0.0.1:0"),
		app.WithSchedulerInitialJitter(scheduler.NoJitter),
		app.WithTransportRetry(transport.RetryPolicy{MaxAttempts: 1}),
		app.WithOTLPMetricsInterval(120*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("app.New: %v", err)
	}
	if err := svc.Start(context.Background()); err != nil {
		t.Fatalf("svc.Start: %v", err)
	}
	defer func() {
		_ = svc.Shutdown(context.Background())
	}()

	partitionGen := func(orgID, collector string) (uint64, snapshot.Coverage, bool) {
		for _, p := range svc.SnapshotReader().Read().Partitions {
			if p.Key.OrganizationID == orgID && p.Key.Collector == collector {
				return p.Generation, p.Coverage, true
			}
		}
		return 0, "", false
	}

	// Publication precedes rescheduling. Let both inventory jobs finish so
	// their next poll or backoff is set before advancing the clock.
	advancePoll := func() {
		t.Helper()
		waitUntil(t, 6*time.Second, "inventory jobs rescheduled", func() bool {
			for _, job := range svc.Scheduler().Stats().Jobs {
				if job.Partition.Collector == "inventory" && job.State == scheduler.JobStateRunning {
					return false
				}
			}
			return true
		})
		clock.Advance(interval)
	}

	// Wait until both orgs complete initial healthy inventory scans.
	waitUntil(t, 6*time.Second, "both orgs healthy", func() bool {
		genA, covA, okA := partitionGen("org-example-01", "inventory")
		genB, covB, okB := partitionGen("org-sandbox-02", "inventory")
		return okA && okB && genA >= 1 && genB >= 1 && covA == snapshot.CoverageHealthy && covB == snapshot.CoverageHealthy
	})

	// Interrupt upstream B with 503.
	genABefore, _, _ := partitionGen("org-example-01", "inventory")
	genBBefore, _, _ := partitionGen("org-sandbox-02", "inventory")
	outageB.Store(true)
	advancePoll()

	// Verify org B degrades to unavailable while org A continues advancing cleanly.
	waitUntil(t, 6*time.Second, "org B degrades while org A keeps updating", func() bool {
		genA, covA, _ := partitionGen("org-example-01", "inventory")
		_, covB, _ := partitionGen("org-sandbox-02", "inventory")
		return genA > genABefore && covA == snapshot.CoverageHealthy && covB == snapshot.CoverageUnavailable
	})

	// Verify /readyz remains 200 OK (degraded=true) so upstream outage never causes restart loops.
	readyStatus, readyRaw := httpGetBytes(t, svc.AdminURL()+"/readyz")
	var readyPayload struct {
		Ready    bool `json:"ready"`
		Degraded bool `json:"degraded"`
	}
	if err := json.Unmarshal(readyRaw, &readyPayload); err != nil {
		t.Fatalf("decode /readyz: %v", err)
	}
	if readyStatus != http.StatusOK || !readyPayload.Ready || !readyPayload.Degraded {
		t.Fatalf("/readyz during outage: status=%d payload=%+v, want 200 ready=true degraded=true", readyStatus, readyPayload)
	}

	// Verify Prometheus scrape succeeds immediately and preserves org B's last known gauges.
	fams, _ := scrapePrometheus(t, svc.PrometheusURL())
	wsA, okA := sumPromOrgScope(fams, "hcp_terraform_workspace_count", "org-example-01")
	wsB, okB := sumPromOrgScope(fams, "hcp_terraform_workspace_count", "org-sandbox-02")
	if !okA || wsA != 5 || !okB || wsB != 1 {
		t.Fatalf("unexpected workspace counts during org B outage: A=(%v,%v) B=(%v,%v)", wsA, okA, wsB, okB)
	}

	// Restore upstream B and verify recovery to healthy with advancing generation.
	outageB.Store(false)
	advancePoll()
	waitUntil(t, 8*time.Second, "org B recovers to healthy", func() bool {
		genB, covB, _ := partitionGen("org-sandbox-02", "inventory")
		return genB > genBBefore && covB == snapshot.CoverageHealthy
	})
}

func TestService_CleanShutdownAndRestartZeroDoubleCount(t *testing.T) {
	_, ts, err := fixture.StartTestServer(fixture.Options{
		RequireAuth: true,
		ValidTokens: []string{"CANARY_EXAMPLE_TOKEN_111", "CANARY_SANDBOX_TOKEN_222"},
	})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	t.Cleanup(ts.Close)

	otlpRecv := newLocalOTLPReceiver(t)
	stateDir := t.TempDir()

	// Run 1: collect both orgs, verify totals, then shut down cleanly.
	cfg1 := makeTwoOrgConfig(t, stateDir, ts.URL, ts.URL, otlpRecv.URL(), true, true)
	svc1, err := app.New(cfg1,
		app.WithAdminListen("127.0.0.1:0"),
		app.WithPrometheusListen("127.0.0.1:0"),
		app.WithSchedulerInitialJitter(scheduler.NoJitter),
		app.WithOTLPMetricsInterval(100*time.Millisecond),
		app.WithOutboxDrainInterval(100*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("app.New run1: %v", err)
	}
	if err := svc1.Start(context.Background()); err != nil {
		t.Fatalf("svc1.Start: %v", err)
	}

	waitUntil(t, 6*time.Second, "run1 completed runs exported", func() bool {
		fams, _ := scrapePrometheus(t, svc1.PrometheusURL())
		compA, okA := sumPromOrgScope(fams, "hcp_terraform_run_completed_total", "org-example-01")
		compB, okB := sumPromOrgScope(fams, "hcp_terraform_run_completed_total", "org-sandbox-02")
		return okA && okB && compA == 4 && compB == 1
	})

	// Capture original counter StartTime before shutdown.
	origState := svc1.SnapshotStore().ExportState()
	if len(origState.Counters) == 0 {
		t.Fatal("expected non-empty cumulative counters before shutdown")
	}

	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := svc1.Shutdown(shutCtx); err != nil {
		t.Fatalf("svc1.Shutdown: %v", err)
	}
	// Shutdown must be idempotent.
	if err := svc1.Shutdown(shutCtx); err != nil {
		t.Fatalf("second svc1.Shutdown: %v", err)
	}

	// Run 2: restart against the EXACT SAME persistent bbolt directory.
	cfg2 := makeTwoOrgConfig(t, stateDir, ts.URL, ts.URL, otlpRecv.URL(), true, true)
	svc2, err := app.New(cfg2,
		app.WithAdminListen("127.0.0.1:0"),
		app.WithPrometheusListen("127.0.0.1:0"),
		app.WithSchedulerInitialJitter(scheduler.NoJitter),
		app.WithOTLPMetricsInterval(100*time.Millisecond),
		app.WithOutboxDrainInterval(100*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("app.New run2: %v", err)
	}

	// Even before Start, restored cumulative totals must already be present!
	restoredView := svc2.SnapshotReader().Read()
	var preStartCompletedA float64
	for _, cp := range restoredView.Counters {
		if cp.Observation.Instrument == telemetry.MetricRunCompleted &&
			cp.Observation.Scope == telemetry.ScopeOrganization &&
			cp.Observation.OrganizationID == "org-example-01" {
			preStartCompletedA += cp.Observation.Value
		}
	}
	if preStartCompletedA != 4 {
		t.Fatalf("restored pre-start org-example-01 completed runs = %v, want 4", preStartCompletedA)
	}

	if err := svc2.Start(context.Background()); err != nil {
		t.Fatalf("svc2.Start: %v", err)
	}
	defer func() {
		_ = svc2.Shutdown(context.Background())
	}()

	// Wait for multiple ticks on svc2 so runs collector definitely re-polls both orgs.
	waitUntil(t, 6*time.Second, "run2 multiple runs ticks completed", func() bool {
		stats := svc2.Scheduler().Stats()
		runsTicks := uint64(0)
		for _, j := range stats.Jobs {
			if j.Partition.Collector == "runs" {
				runsTicks += j.TotalSuccesses
			}
		}
		return runsTicks >= 4
	})

	fams2, _ := scrapePrometheus(t, svc2.PrometheusURL())
	compA2, okA2 := sumPromOrgScope(fams2, "hcp_terraform_run_completed_total", "org-example-01")
	compB2, okB2 := sumPromOrgScope(fams2, "hcp_terraform_run_completed_total", "org-sandbox-02")
	if !okA2 || compA2 != 4 {
		t.Fatalf("after restart org-example-01 completed runs = (%v, %v), want (4, true) [zero double-counting]", compA2, okA2)
	}
	if !okB2 || compB2 != 1 {
		t.Fatalf("after restart org-sandbox-02 completed runs = (%v, %v), want (1, true) [zero double-counting]", compB2, okB2)
	}
}

func TestService_OutboxDrainerNeverTouchesMetricDeltasAndHandlesFaults(t *testing.T) {
	_, ts, err := fixture.StartTestServer(fixture.Options{
		RequireAuth: true,
		ValidTokens: []string{"CANARY_EXAMPLE_TOKEN_111", "CANARY_SANDBOX_TOKEN_222"},
	})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	t.Cleanup(ts.Close)

	otlpRecv := newLocalOTLPReceiver(t)
	cfg := makeTwoOrgConfig(t, t.TempDir(), ts.URL, ts.URL, otlpRecv.URL(), true, false)

	svc, err := app.New(cfg,
		app.WithAdminListen("127.0.0.1:0"),
		app.WithOTLPOptions(otlp.WithRetryPolicy(otlp.RetryPolicy{Enabled: false})),
	)
	if err != nil {
		t.Fatalf("app.New: %v", err)
	}
	defer func() {
		_ = svc.Shutdown(context.Background())
	}()

	sk := runs.StreamKey("127.0.0.1", "org-example-01")
	now := time.Now().UTC()

	// Seed one OutboxKindRunMetricDelta and one OutboxKindRunTransition.
	_, err = svc.CheckpointStore().CommitPage(sk, checkpoint.PageCommit{
		Outbox: []checkpoint.OutboxPayload{
			{
				EventID:      "run:run-metric-1:terminal",
				Kind:         runs.OutboxKindRunMetricDelta,
				SourceTime:   now,
				ObservedTime: now,
				Body:         []byte(`[]`),
			},
			{
				EventID:      "run:run-trans-1:status:applied",
				Kind:         runs.OutboxKindRunTransition,
				SourceTime:   now,
				ObservedTime: now,
				Attributes: map[string]string{
					telemetry.AttrOrganizationID: "org-example-01",
					telemetry.AttrWorkspaceID:    "ws-ex-01",
					telemetry.AttrOutcome:        "applied",
					"status":                     "applied",
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("CommitPage: %v", err)
	}

	// 1. Transport failure must NOT ack or park the transition record.
	otlpRecv.setLogFailure(http.StatusServiceUnavailable)
	resFail, err := svc.DrainOutbox(context.Background())
	if err == nil {
		t.Fatal("expected DrainOutbox error during OTLP 503")
	}
	if resFail.AckedRecords != 0 || resFail.ParkedBatches != 0 {
		t.Fatalf("unexpected ack/park on 503: %+v", resFail)
	}
	rem, _ := svc.CheckpointStore().PeekOutbox(sk, 0)
	if len(rem) != 2 {
		t.Fatalf("expected both records retained after 503, got %d", len(rem))
	}

	// 2. Recovery: transition record is exported & acked, metric delta stays UNTOUCHED!
	otlpRecv.setLogFailure(0)
	resOK, err := svc.DrainOutbox(context.Background())
	if err != nil {
		t.Fatalf("DrainOutbox after recovery: %v", err)
	}
	if resOK.AckedRecords != 1 {
		t.Fatalf("AckedRecords = %d, want 1", resOK.AckedRecords)
	}
	rem, _ = svc.CheckpointStore().PeekOutbox(sk, 0)
	if len(rem) != 1 || rem[0].Payload.Kind != runs.OutboxKindRunMetricDelta {
		t.Fatalf("OutboxKindRunMetricDelta must remain untouched; got %+v", rem)
	}

	// 3. Partial rejection must park the rejected transition record rather than blocking or losing it.
	_, err = svc.CheckpointStore().CommitPage(sk, checkpoint.PageCommit{
		Outbox: []checkpoint.OutboxPayload{
			{
				EventID:      "run:run-trans-2:status:errored",
				Kind:         runs.OutboxKindRunTransition,
				SourceTime:   now,
				ObservedTime: now,
				Attributes: map[string]string{
					telemetry.AttrOrganizationID: "org-example-01",
					"status":                     "errored",
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("CommitPage partial reject: %v", err)
	}
	otlpRecv.setLogPartialReject(1, "rejected by synthetic receiver")
	resPark, err := svc.DrainOutbox(context.Background())
	if err != nil {
		t.Fatalf("DrainOutbox partial rejection: %v", err)
	}
	if resPark.ParkedBatches != 1 || resPark.ParkedRecords != 1 {
		t.Fatalf("expected 1 parked batch/record, got %+v", resPark)
	}
	parked, err := svc.CheckpointStore().ListParkedBatches(sk)
	if err != nil || len(parked) != 1 {
		t.Fatalf("ListParkedBatches = (%d, %v), want (1, nil)", len(parked), err)
	}
	// Metric delta STILL untouched!
	rem, _ = svc.CheckpointStore().PeekOutbox(sk, 0)
	if len(rem) != 1 || rem[0].Payload.Kind != runs.OutboxKindRunMetricDelta {
		t.Fatalf("OutboxKindRunMetricDelta must still be untouched after parking; got %+v", rem)
	}
}

type testWebhookHook struct {
	started atomic.Int32
	stopped atomic.Int32
}

func (h *testWebhookHook) Start(_ context.Context, deps app.CollectorDependencies) error {
	if deps.Runs == nil || deps.Scheduler == nil || deps.Snapshot == nil {
		return context.Canceled
	}
	h.started.Add(1)
	return nil
}

func (h *testWebhookHook) Shutdown(_ context.Context) error {
	h.stopped.Add(1)
	return nil
}

func TestService_ExtensionHooksAndOptionalCollectors(t *testing.T) {
	_, ts, err := fixture.StartTestServer(fixture.Options{
		RequireAuth: true,
		ValidTokens: []string{"CANARY_EXAMPLE_TOKEN_111", "CANARY_SANDBOX_TOKEN_222"},
	})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	t.Cleanup(ts.Close)

	otlpRecv := newLocalOTLPReceiver(t)
	cfg := makeTwoOrgConfig(t, t.TempDir(), ts.URL, ts.URL, otlpRecv.URL(), true, true)

	var extraJobRan atomic.Int32
	var observerCalls atomic.Int32
	hook := &testWebhookHook{}

	customAdmin := http.NewServeMux()
	customAdmin.HandleFunc("/custom-admin", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("custom-ok"))
	})

	svc, err := app.New(cfg,
		app.WithAdminListen("127.0.0.1:0"),
		app.WithPrometheusListen("127.0.0.1:0"),
		app.WithSchedulerInitialJitter(scheduler.NoJitter),
		app.WithAdminHandler(customAdmin),
		app.WithWebhookHooks(hook),
		app.WithRunObservers(runs.ChangeObserverFunc(func(_ context.Context, _ config.OrganizationConfig, changes []runs.ChangedRun) {
			if len(changes) > 0 {
				observerCalls.Add(int32(len(changes)))
			}
		})),
		app.WithExtraCollectors(func(deps app.CollectorDependencies) ([]scheduler.Job, error) {
			if deps.Inventory == nil || deps.Runs == nil || len(deps.OrgClients) != 2 {
				t.Errorf("unexpected CollectorDependencies: %+v", deps)
			}
			return []scheduler.Job{
				{
					ID:       "custom/extra/job",
					Interval: 100 * time.Millisecond,
					Class:    scheduler.ClassDetail,
					Run: func(_ context.Context, _ scheduler.RunContext) error {
						extraJobRan.Add(1)
						return nil
					},
				},
			}, nil
		}),
		app.WithOptionalCollectors(app.OptionalCollectors{
			Stacks:             true,
			StacksInterval:     250 * time.Millisecond,
			Registry:           true,
			RegistryInterval:   250 * time.Millisecond,
			Governance:         true,
			GovernanceInterval: 250 * time.Millisecond,
			State:              true,
			StateInterval:      250 * time.Millisecond,
		}),
	)
	if err != nil {
		t.Fatalf("app.New with hooks: %v", err)
	}

	if err := svc.Start(context.Background()); err != nil {
		t.Fatalf("svc.Start: %v", err)
	}

	// Verify custom admin handler works.
	customStatus, body := httpGetBytes(t, svc.AdminURL()+"/custom-admin")
	if customStatus != http.StatusOK || string(body) != "custom-ok" {
		t.Fatalf("GET /custom-admin = (%d, %q), want (200, custom-ok)", customStatus, string(body))
	}

	waitUntil(t, 6*time.Second, "extra collector, run observer, and webhook hook active", func() bool {
		return extraJobRan.Load() > 0 && observerCalls.Load() > 0 && hook.started.Load() == 1
	})

	// Verify stacks and state partitions appeared in snapshot store without normalizing to unknown.
	waitUntil(t, 6*time.Second, "optional stacks and state partitions published", func() bool {
		var hasStacks, hasState bool
		for _, p := range svc.SnapshotReader().Read().Partitions {
			if p.Key.Collector == "stacks" {
				hasStacks = true
			}
			if p.Key.Collector == "state" {
				hasState = true
			}
		}
		return hasStacks && hasState
	})

	if err := svc.Shutdown(context.Background()); err != nil {
		t.Fatalf("svc.Shutdown: %v", err)
	}
	if hook.stopped.Load() != 1 {
		t.Fatalf("webhook hook Shutdown called %d times, want 1", hook.stopped.Load())
	}
}

func TestRunDemo_BoundedDuration(t *testing.T) {
	var stdout, stderr bytes.Buffer
	err := app.RunDemo(context.Background(), app.DemoOptions{
		Version:  "test-demo",
		Duration: 1500 * time.Millisecond,
	}, &stdout, &stderr)
	if err != nil {
		t.Fatalf("RunDemo failed: %v (stderr=%s)", err, stderr.String())
	}
	out := stdout.String()
	for _, want := range []string{
		"hcp2otel offline demo running",
		"prometheus metrics",
		"health / readiness",
		"demo summary: otlp received",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("demo stdout missing %q:\n%s", want, out)
		}
	}
}

func TestService_CrashRecovery_AbruptExitPreservesRunCountersAndHistograms(t *testing.T) {
	_, ts, err := fixture.StartTestServer(fixture.Options{
		RequireAuth: true,
		ValidTokens: []string{"CANARY_EXAMPLE_TOKEN_111", "CANARY_SANDBOX_TOKEN_222"},
	})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	t.Cleanup(ts.Close)

	otlpRecv := newLocalOTLPReceiver(t)
	stateDir1 := t.TempDir()
	crashDir := t.TempDir()

	// Configure a 1h state-persist interval so periodic PersistState NEVER runs.
	cfg1 := makeTwoOrgConfig(t, stateDir1, ts.URL, ts.URL, otlpRecv.URL(), true, true)
	svc1, err := app.New(cfg1,
		app.WithAdminListen("127.0.0.1:0"),
		app.WithPrometheusListen("127.0.0.1:0"),
		app.WithStatePersistInterval(1*time.Hour),
	)
	if err != nil {
		t.Fatalf("app.New svc1: %v", err)
	}
	defer func() {
		_ = svc1.Shutdown(context.Background())
	}()

	// Execute a single runs tick for both orgs WITHOUT calling Start,
	// PersistState, or Shutdown — simulating an abrupt SIGKILL immediately
	// after runs.Collector finishes draining metric deltas.
	clients := svc1.OrgClients()
	for _, org := range cfg1.Terraform.Organizations {
		oc := clients[org.EffectiveName()]
		if _, err := svc1.RunsCollector().Collect(context.Background(), org, oc.API); err != nil {
			t.Fatalf("Collect(%s): %v", org.EffectiveName(), err)
		}
	}

	view1 := svc1.SnapshotReader().Read()
	var wantCompletedA, wantCompletedB float64
	var wantHistCount uint64
	var wantHistSum float64
	for _, cp := range view1.Counters {
		if cp.Observation.Instrument == telemetry.MetricRunCompleted && cp.Observation.Scope == telemetry.ScopeOrganization {
			switch cp.Observation.OrganizationID {
			case "org-example-01":
				wantCompletedA += cp.Observation.Value
			case "org-sandbox-02":
				wantCompletedB += cp.Observation.Value
			}
		}
	}
	for _, hp := range view1.Histograms {
		if hp.Observation.Instrument == telemetry.MetricRunDuration && hp.Observation.Histogram != nil {
			wantHistCount += hp.Observation.Histogram.Count
			wantHistSum += hp.Observation.Histogram.Sum
		}
	}
	if wantCompletedA != 4 || wantCompletedB != 1 {
		t.Fatalf("pre-crash completed runs = (%v, %v), want (4, 1)", wantCompletedA, wantCompletedB)
	}
	if wantHistCount == 0 || wantHistSum <= 0 {
		t.Fatalf("expected non-empty pre-crash duration histograms, got count=%d sum=%v", wantHistCount, wantHistSum)
	}

	// Capture an exact on-disk snapshot of checkpoint.db BEFORE svc1 ever calls
	// PersistState() or Shutdown() (identical to an immediate SIGKILL crash).
	crashDBPath := filepath.Join(crashDir, checkpoint.DefaultDBFileName)
	if err := svc1.CheckpointStore().Backup(crashDBPath); err != nil {
		t.Fatalf("Backup checkpoint.db: %v", err)
	}

	// Restart a brand-new Service from crashDir (the abruptly-crashed DB).
	cfg2 := makeTwoOrgConfig(t, crashDir, ts.URL, ts.URL, otlpRecv.URL(), true, true)
	svc2, err := app.New(cfg2,
		app.WithAdminListen("127.0.0.1:0"),
		app.WithPrometheusListen("127.0.0.1:0"),
		app.WithSchedulerInitialJitter(scheduler.NoJitter),
	)
	if err != nil {
		t.Fatalf("app.New svc2 from crash snapshot: %v", err)
	}
	defer func() {
		_ = svc2.Shutdown(context.Background())
	}()

	// Even BEFORE svc2 runs any tick, both completed-run counters AND duration
	// histograms must already be fully restored from the atomic bbolt commit.
	view2 := svc2.SnapshotReader().Read()
	var gotCompletedA, gotCompletedB float64
	var gotHistCount uint64
	var gotHistSum float64
	for _, cp := range view2.Counters {
		if cp.Observation.Instrument == telemetry.MetricRunCompleted && cp.Observation.Scope == telemetry.ScopeOrganization {
			switch cp.Observation.OrganizationID {
			case "org-example-01":
				gotCompletedA += cp.Observation.Value
			case "org-sandbox-02":
				gotCompletedB += cp.Observation.Value
			}
		}
	}
	for _, hp := range view2.Histograms {
		if hp.Observation.Instrument == telemetry.MetricRunDuration && hp.Observation.Histogram != nil {
			gotHistCount += hp.Observation.Histogram.Count
			gotHistSum += hp.Observation.Histogram.Sum
		}
	}
	if gotCompletedA != wantCompletedA || gotCompletedB != wantCompletedB {
		t.Fatalf("post-crash restored completed runs = (%v, %v), want (%v, %v)", gotCompletedA, gotCompletedB, wantCompletedA, wantCompletedB)
	}
	if gotHistCount != wantHistCount || gotHistSum != wantHistSum {
		t.Fatalf("post-crash restored duration histograms = (count=%d, sum=%v), want (count=%d, sum=%v)", gotHistCount, gotHistSum, wantHistCount, wantHistSum)
	}

	// Start svc2 and let runs collector poll multiple ticks — must produce ZERO double-counting.
	if err := svc2.Start(context.Background()); err != nil {
		t.Fatalf("svc2.Start: %v", err)
	}
	waitUntil(t, 6*time.Second, "svc2 runs ticks after crash recovery", func() bool {
		var succ uint64
		for _, j := range svc2.Scheduler().Stats().Jobs {
			if j.Partition.Collector == "runs" {
				succ += j.TotalSuccesses
			}
		}
		return succ >= 4
	})

	fams2, _ := scrapePrometheus(t, svc2.PrometheusURL())
	compA2, okA2 := sumPromOrgScope(fams2, "hcp_terraform_run_completed_total", "org-example-01")
	compB2, okB2 := sumPromOrgScope(fams2, "hcp_terraform_run_completed_total", "org-sandbox-02")
	if !okA2 || compA2 != 4 || !okB2 || compB2 != 1 {
		t.Fatalf("after post-crash ticks completed runs = A(%v,%v) B(%v,%v), want 4 and 1", compA2, okA2, compB2, okB2)
	}
	view2After := svc2.SnapshotReader().Read()
	var histCountAfter uint64
	for _, hp := range view2After.Histograms {
		if hp.Observation.Instrument == telemetry.MetricRunDuration && hp.Observation.Histogram != nil {
			histCountAfter += hp.Observation.Histogram.Count
		}
	}
	if histCountAfter != wantHistCount {
		t.Fatalf("post-crash duration histogram count after replay = %d, want %d (zero double-counting)", histCountAfter, wantHistCount)
	}
}

func TestService_AuditWithoutConfiguredOrgID_ResolvesImmutableID(t *testing.T) {
	const (
		tokAPI   = "CANARY_AUDIT_RESOLVE_API_111"
		tokAudit = "CANARY_AUDIT_RESOLVE_AUD_222"
	)

	t.Run("transient_lookup_failure_creates_no_name_keyed_stream_then_recovers", func(t *testing.T) {
		fixSrv, err := fixture.NewServer(fixture.Options{
			RequireAuth: true,
			ValidTokens: []string{tokAPI, tokAudit},
		})
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}

		var failOrgLookup atomic.Bool
		failOrgLookup.Store(true)
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if failOrgLookup.Load() && r.URL.Path == "/api/v2/organizations/example-org" {
				w.Header().Set("Content-Type", "application/vnd.api+json")
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"errors":[{"status":"503","title":"Service Unavailable"}]}`))
				return
			}
			fixSrv.ServeHTTP(w, r)
		}))
		t.Cleanup(ts.Close)

		otlpRecv := newLocalOTLPReceiver(t)
		otlpEnabled := true
		insecure := true
		disabled := false
		cfg := config.Config{
			Terraform: config.TerraformConfig{
				APIURL: ts.URL,
				Organizations: []config.OrganizationConfig{
					{
						Name:  "example-org",
						ID:    "", // Explicitly omitted!
						Token: config.NewSecret(tokAPI),
						Collectors: config.OrganizationCollectorsConfig{
							Inventory:   &disabled,
							Runs:        &disabled,
							Assessments: &disabled,
							Agents:      &disabled,
						},
						Audit: config.OrganizationAuditConfig{
							Enabled:         true,
							APIURL:          ts.URL,
							Token:           config.NewSecret(tokAudit),
							Interval:        config.Duration(150 * time.Millisecond),
							InitialLookback: config.Duration(10 * 365 * 24 * time.Hour),
						},
					},
				},
			},
			OTLP: config.OTLPConfig{
				Enabled:  &otlpEnabled,
				Endpoint: otlpRecv.URL(),
				Protocol: "http/protobuf",
				Timeout:  config.Duration(3 * time.Second),
				TLS:      config.OTLPTLSConfig{Insecure: &insecure},
			},
			Prometheus: config.PrometheusConfig{Enabled: false},
			Scheduler: config.SchedulerConfig{
				RequestsPerSecond:         50,
				OrganizationRunsPerMinute: 120,
				Workers:                   2,
			},
			Checkpoint: config.CheckpointConfig{Directory: t.TempDir()},
			Admin:      config.AdminConfig{Listen: config.DefaultAdminListen},
		}

		svc, err := app.New(cfg,
			app.WithClock(auditFixtureClock{started: time.Now()}),
			app.WithAdminListen("127.0.0.1:0"),
			app.WithSchedulerInitialJitter(scheduler.NoJitter),
			app.WithTransportRetry(transport.RetryPolicy{MaxAttempts: 1}),
			app.WithOutboxDrainInterval(100*time.Millisecond),
		)
		if err != nil {
			t.Fatalf("app.New: %v", err)
		}
		if err := svc.Start(context.Background()); err != nil {
			t.Fatalf("svc.Start: %v", err)
		}
		defer func() {
			_ = svc.Shutdown(context.Background())
		}()

		// Wait for at least one failed attempt while /organizations/example-org returns 503.
		waitUntil(t, 5*time.Second, "audit org lookup transient failure recorded", func() bool {
			for _, j := range svc.Scheduler().Stats().Jobs {
				if j.TotalFailures >= 1 {
					return true
				}
			}
			return false
		})

		// Assert zero name-keyed checkpoint streams, partitions, or audit logs were created!
		streams, err := svc.CheckpointStore().ListStreams()
		if err != nil {
			t.Fatalf("ListStreams: %v", err)
		}
		for _, sk := range streams {
			if sk.Organization == "example-org" || sk.Stream == "audit" {
				t.Fatalf("unexpected audit/name-keyed stream during org-ID lookup outage: %s", sk)
			}
		}
		for _, p := range svc.SnapshotReader().Read().Partitions {
			if p.Key.OrganizationID == "example-org" {
				t.Fatalf("unexpected name-keyed partition during outage: %+v", p.Key)
			}
		}
		for _, lr := range otlpRecv.allLogs() {
			if lr.GetEventName() == "hcp.terraform.audit.action" {
				t.Fatalf("unexpected audit log emitted before org ID resolved")
			}
		}

		// Restore org metadata lookup and verify audit resolves immutable org-example-01!
		failOrgLookup.Store(false)
		waitUntil(t, 8*time.Second, "audit recovers with immutable org-example-01", func() bool {
			hasLog := false
			for _, lr := range otlpRecv.allLogs() {
				if lr.GetEventName() == "hcp.terraform.audit.action" {
					hasLog = true
					break
				}
			}
			if !hasLog {
				return false
			}
			for _, p := range svc.SnapshotReader().Read().Partitions {
				if p.Key.Collector == "audit" {
					return true
				}
			}
			return false
		})

		// Verify every audit log, audit partition, and audit checkpoint stream uses "org-example-01".
		auditLogs := 0
		for _, lr := range otlpRecv.allLogs() {
			if lr.GetEventName() != "hcp.terraform.audit.action" {
				continue
			}
			auditLogs++
			gotOrgID := otlpAttr(lr.Attributes, telemetry.AttrOrganizationID)
			if gotOrgID != "org-example-01" {
				t.Fatalf("audit log hcp.organization.id = %q, want %q", gotOrgID, "org-example-01")
			}
		}
		if auditLogs == 0 {
			t.Fatal("expected at least one audit log record after recovery")
		}

		foundAuditPart := false
		for _, p := range svc.SnapshotReader().Read().Partitions {
			if p.Key.Collector == "audit" {
				foundAuditPart = true
				if p.Key.OrganizationID != "org-example-01" {
					t.Fatalf("audit partition OrganizationID = %q, want %q", p.Key.OrganizationID, "org-example-01")
				}
			}
		}
		if !foundAuditPart {
			t.Fatal("expected audit coverage partition under org-example-01")
		}

		foundAuditStream := false
		streamsAfter, err := svc.CheckpointStore().ListStreams()
		if err != nil {
			t.Fatalf("ListStreams after recovery: %v", err)
		}
		for _, sk := range streamsAfter {
			if sk.Organization == "example-org" {
				t.Fatalf("unexpected name-keyed stream after recovery: %s", sk)
			}
			if sk.Stream == "audit" {
				foundAuditStream = true
				if sk.Organization != "org-example-01" {
					t.Fatalf("audit checkpoint stream Organization = %q, want %q", sk.Organization, "org-example-01")
				}
			}
		}
		if !foundAuditStream {
			t.Fatal("expected audit checkpoint stream under org-example-01")
		}
	})

	t.Run("correlates_with_inventory_and_runs_when_org_id_omitted", func(t *testing.T) {
		_, ts, err := fixture.StartTestServer(fixture.Options{
			RequireAuth: true,
			ValidTokens: []string{tokAPI, tokAudit},
		})
		if err != nil {
			t.Fatalf("StartTestServer: %v", err)
		}
		t.Cleanup(ts.Close)

		otlpRecv := newLocalOTLPReceiver(t)
		otlpEnabled := true
		insecure := true
		cfg := config.Config{
			Terraform: config.TerraformConfig{
				APIURL: ts.URL,
				Organizations: []config.OrganizationConfig{
					{
						Name:  "example-org",
						Alias: "example-alias",
						ID:    "", // Explicitly omitted!
						Token: config.NewSecret(tokAPI),
						Audit: config.OrganizationAuditConfig{
							Enabled:         true,
							APIURL:          ts.URL,
							Token:           config.NewSecret(tokAudit),
							Interval:        config.Duration(150 * time.Millisecond),
							InitialLookback: config.Duration(10 * 365 * 24 * time.Hour),
						},
					},
				},
			},
			OTLP: config.OTLPConfig{
				Enabled:  &otlpEnabled,
				Endpoint: otlpRecv.URL(),
				Protocol: "http/protobuf",
				Timeout:  config.Duration(3 * time.Second),
				TLS:      config.OTLPTLSConfig{Insecure: &insecure},
			},
			Prometheus: config.PrometheusConfig{Enabled: false},
			Scheduler: config.SchedulerConfig{
				RequestsPerSecond:         50,
				OrganizationRunsPerMinute: 120,
				Workers:                   4,
				InventoryInterval:         config.Duration(150 * time.Millisecond),
				RunsInterval:              config.Duration(150 * time.Millisecond),
				RunsInitialLookback:       config.Duration(10 * 365 * 24 * time.Hour),
			},
			Checkpoint: config.CheckpointConfig{Directory: t.TempDir()},
			Admin:      config.AdminConfig{Listen: config.DefaultAdminListen},
		}

		svc, err := app.New(cfg,
			app.WithClock(auditFixtureClock{started: time.Now()}),
			app.WithAdminListen("127.0.0.1:0"),
			app.WithSchedulerInitialJitter(scheduler.NoJitter),
			app.WithOutboxDrainInterval(100*time.Millisecond),
		)
		if err != nil {
			t.Fatalf("app.New: %v", err)
		}
		if err := svc.Start(context.Background()); err != nil {
			t.Fatalf("svc.Start: %v", err)
		}
		defer func() {
			_ = svc.Shutdown(context.Background())
		}()

		waitUntil(t, 8*time.Second, "inventory, runs, and audit all published under org-example-01", func() bool {
			seen := make(map[string]string)
			for _, p := range svc.SnapshotReader().Read().Partitions {
				seen[p.Key.Collector] = p.Key.OrganizationID
			}
			return seen["inventory"] == "org-example-01" &&
				seen["runs"] == "org-example-01" &&
				seen["audit"] == "org-example-01"
		})

		waitUntil(t, 5*time.Second, "audit logs exported with org-example-01", func() bool {
			for _, lr := range otlpRecv.allLogs() {
				if lr.GetEventName() == "hcp.terraform.audit.action" {
					return true
				}
			}
			return false
		})

		for _, lr := range otlpRecv.allLogs() {
			if lr.GetEventName() != "hcp.terraform.audit.action" {
				continue
			}
			gotOrgID := otlpAttr(lr.Attributes, telemetry.AttrOrganizationID)
			if gotOrgID != "org-example-01" {
				t.Fatalf("audit log hcp.organization.id = %q, want org-example-01 (never name/alias)", gotOrgID)
			}
		}
	})
}

func TestService_RunDetailsLogsSurviveOutageAndRestartViaDurableOutbox(t *testing.T) {
	const tokAPI = "synthetic-rundetail-outbox-token"

	_, ts, err := fixture.StartTestServer(fixture.Options{
		RequireAuth: true,
		ValidTokens: []string{tokAPI},
	})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	t.Cleanup(ts.Close)

	otlpRecv := newLocalOTLPReceiver(t)
	otlpRecv.setLogFailure(http.StatusServiceUnavailable)

	stateDir := t.TempDir()
	otlpEnabled := true
	insecure := true
	cfg := config.Config{
		Terraform: config.TerraformConfig{
			APIURL: ts.URL,
			Organizations: []config.OrganizationConfig{
				{
					Name:  "example-org",
					ID:    "org-example-01",
					Token: config.NewSecret(tokAPI),
					Collectors: config.OrganizationCollectorsConfig{
						RunDetails: true,
					},
				},
			},
		},
		OTLP: config.OTLPConfig{
			Enabled:  &otlpEnabled,
			Endpoint: otlpRecv.URL(),
			Protocol: "http/protobuf",
			Timeout:  config.Duration(2 * time.Second),
			TLS:      config.OTLPTLSConfig{Insecure: &insecure},
		},
		Prometheus: config.PrometheusConfig{Enabled: false},
		Scheduler: config.SchedulerConfig{
			RequestsPerSecond:         50,
			OrganizationRunsPerMinute: 120,
			Workers:                   4,
			InventoryInterval:         config.Duration(150 * time.Millisecond),
			RunsInterval:              config.Duration(150 * time.Millisecond),
			RunsInitialLookback:       config.Duration(10 * 365 * 24 * time.Hour),
			RunDetailsInterval:        config.Duration(150 * time.Millisecond),
		},
		Checkpoint: config.CheckpointConfig{Directory: stateDir},
		Admin:      config.AdminConfig{Listen: config.DefaultAdminListen},
	}

	svc1, err := app.New(cfg,
		app.WithAdminListen("127.0.0.1:0"),
		app.WithSchedulerInitialJitter(scheduler.NoJitter),
		app.WithOutboxDrainInterval(100*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("app.New(svc1): %v", err)
	}
	if err := svc1.Start(context.Background()); err != nil {
		t.Fatalf("svc1.Start: %v", err)
	}

	// Wait until rundetail has committed plan, apply, and configuration-version
	// counters/dedup IDs while OTLP /v1/logs is returning 503.
	waitUntil(t, 8*time.Second, "rundetail commits plan/apply/cv counters during log outage", func() bool {
		view := svc1.SnapshotReader().Read()
		var hasPlan, hasApply, hasCV bool
		for _, obs := range view.Counters {
			switch obs.Observation.Instrument {
			case rundetail.MetricPlanCount:
				hasPlan = true
			case rundetail.MetricApplyCount:
				hasApply = true
			case rundetail.MetricConfigVersionCount:
				hasCV = true
			}
		}
		return hasPlan && hasApply && hasCV
	})

	// Restart while OTLP logs are still down.
	if err := svc1.Shutdown(context.Background()); err != nil {
		t.Fatalf("svc1.Shutdown: %v", err)
	}
	if got := len(otlpRecv.allLogs()); got != 0 {
		t.Fatalf("expected 0 acknowledged logs while /v1/logs returned 503, got %d", got)
	}

	// Recover OTLP log receiver and restart against the same checkpoint.db.
	otlpRecv.setLogFailure(0)

	svc2, err := app.New(cfg,
		app.WithAdminListen("127.0.0.1:0"),
		app.WithSchedulerInitialJitter(scheduler.NoJitter),
		app.WithOutboxDrainInterval(100*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("app.New(svc2): %v", err)
	}
	if err := svc2.Start(context.Background()); err != nil {
		t.Fatalf("svc2.Start: %v", err)
	}
	defer func() {
		_ = svc2.Shutdown(context.Background())
	}()

	wantEvents := []string{
		"hcp.terraform.plan.status",
		"hcp.terraform.apply.status",
		"hcp.terraform.configuration_version.status",
	}
	waitUntil(t, 6*time.Second, "rundetail status logs drained from durable outbox after restart", func() bool {
		seen := make(map[string]bool, len(wantEvents))
		for _, lr := range otlpRecv.allLogs() {
			seen[lr.GetEventName()] = true
		}
		for _, name := range wantEvents {
			if !seen[name] {
				return false
			}
		}
		return svc2.Status().CheckpointOutbox == 0
	})

	for _, lr := range otlpRecv.allLogs() {
		if !slices.Contains(wantEvents, lr.GetEventName()) {
			continue
		}
		if gotOrg := otlpAttr(lr.Attributes, telemetry.AttrOrganizationID); gotOrg != "org-example-01" {
			t.Errorf("%s hcp.organization.id = %q, want org-example-01", lr.GetEventName(), gotOrg)
		}
		if gotStatus := otlpAttr(lr.Attributes, "status"); gotStatus == "" {
			t.Errorf("%s missing status attribute", lr.GetEventName())
		}
		if gotEvID := otlpAttr(lr.Attributes, "event.id"); gotEvID == "" {
			t.Errorf("%s missing event.id attribute", lr.GetEventName())
		}
	}
}

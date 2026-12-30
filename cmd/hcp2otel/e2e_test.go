package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
	collectorlogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	collectormetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	collectortracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	"google.golang.org/protobuf/proto"

	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/fixture"
)

type e2eOTLPReceiver struct {
	server *httptest.Server

	mu             sync.Mutex
	metricRequests []*collectormetricspb.ExportMetricsServiceRequest
	logRequests    []*collectorlogspb.ExportLogsServiceRequest
	traceRequests  []*collectortracepb.ExportTraceServiceRequest
	rawPayloads    []string
}

func newE2EOTLPReceiver(t *testing.T) *e2eOTLPReceiver {
	t.Helper()
	r := &e2eOTLPReceiver{}
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/metrics", func(w http.ResponseWriter, req *http.Request) {
		body, err := readE2EBody(req)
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
		writeE2EProto(w, &collectormetricspb.ExportMetricsServiceResponse{})
	})
	mux.HandleFunc("/v1/logs", func(w http.ResponseWriter, req *http.Request) {
		body, err := readE2EBody(req)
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
		r.logRequests = append(r.logRequests, &pb)
		r.rawPayloads = append(r.rawPayloads, string(body))
		r.mu.Unlock()
		writeE2EProto(w, &collectorlogspb.ExportLogsServiceResponse{})
	})
	mux.HandleFunc("/v1/traces", func(w http.ResponseWriter, req *http.Request) {
		body, err := readE2EBody(req)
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
		writeE2EProto(w, &collectortracepb.ExportTraceServiceResponse{})
	})
	r.server = httptest.NewServer(mux)
	t.Cleanup(r.server.Close)
	return r
}

func (r *e2eOTLPReceiver) URL() string { return r.server.URL }

func (r *e2eOTLPReceiver) latestMetrics() *collectormetricspb.ExportMetricsServiceRequest {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.metricRequests) == 0 {
		return nil
	}
	return r.metricRequests[len(r.metricRequests)-1]
}

func (r *e2eOTLPReceiver) metricsCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.metricRequests)
}

func (r *e2eOTLPReceiver) totalRequests() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.metricRequests) + len(r.logRequests) + len(r.traceRequests)
}

func (r *e2eOTLPReceiver) reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.metricRequests = nil
	r.logRequests = nil
	r.traceRequests = nil
	r.rawPayloads = nil
}

func (r *e2eOTLPReceiver) containsCanary(canary string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, p := range r.rawPayloads {
		if strings.Contains(p, canary) {
			return true
		}
	}
	return false
}

func readE2EBody(req *http.Request) ([]byte, error) {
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

func writeE2EProto(w http.ResponseWriter, msg proto.Message) {
	raw, _ := proto.Marshal(msg)
	w.Header().Set("Content-Type", "application/x-protobuf")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(raw)
}

func buildTestBinary(t *testing.T) string {
	t.Helper()
	binPath := filepath.Join(t.TempDir(), "hcp2otel")
	ctx, cancel := context.WithTimeout(context.Background(), e2eBuildTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "go", "build", "-trimpath", "-o", binPath, ".")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("build hcp2otel binary: %v\n%s", err, string(out))
	}
	return binPath
}

func reserveFreeLoopbackAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("allocate loopback port: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func e2eHTTPGet(url string) (int, []byte, error) {
	client := &http.Client{
		Timeout:   2 * time.Second,
		Transport: &http.Transport{DisableKeepAlives: true},
	}
	resp, err := client.Get(url) //nolint:gosec // loopback test listener
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	return resp.StatusCode, raw, err
}

func e2eScrapeProm(url string) (map[string]*dto.MetricFamily, string, error) {
	status, raw, err := e2eHTTPGet(url)
	if err != nil {
		return nil, "", err
	}
	if status != http.StatusOK {
		return nil, string(raw), fmt.Errorf("status %d", status)
	}
	parser := expfmt.NewTextParser(model.LegacyValidation)
	fams, err := parser.TextToMetricFamilies(bytes.NewReader(raw))
	if err != nil {
		return nil, string(raw), err
	}
	return fams, string(raw), nil
}

func e2eSumPromOrg(fams map[string]*dto.MetricFamily, family, orgID string) (float64, bool) {
	mf, ok := fams[family]
	if !ok {
		return 0, false
	}
	var sum float64
	found := false
	for _, m := range mf.GetMetric() {
		if e2ePromLabel(m, "scope") != string(telemetry.ScopeOrganization) {
			continue
		}
		if e2ePromLabel(m, "hcp_organization_id") != orgID {
			continue
		}
		found = true
		switch mf.GetType() {
		case dto.MetricType_GAUGE:
			sum += m.GetGauge().GetValue()
		case dto.MetricType_COUNTER:
			sum += m.GetCounter().GetValue()
		}
	}
	return sum, found
}

func e2ePromLabel(m *dto.Metric, name string) string {
	for _, lp := range m.GetLabel() {
		if lp.GetName() == name {
			return lp.GetValue()
		}
	}
	return ""
}

func e2eSumOTLPOrg(req *collectormetricspb.ExportMetricsServiceRequest, metricName, orgID string) (float64, bool) {
	if req == nil {
		return 0, false
	}
	var sum float64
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
					if e2eOTLPAttr(dp.Attributes, telemetry.AttrScope) != string(telemetry.ScopeOrganization) {
						continue
					}
					if e2eOTLPAttr(dp.Attributes, telemetry.AttrOrganizationID) != orgID {
						continue
					}
					found = true
					switch v := dp.Value.(type) {
					case *metricspb.NumberDataPoint_AsDouble:
						sum += v.AsDouble
					case *metricspb.NumberDataPoint_AsInt:
						sum += float64(v.AsInt)
					}
				}
			}
		}
	}
	return sum, found
}

func e2eOTLPAttr(attrs []*commonpb.KeyValue, key string) string {
	for _, kv := range attrs {
		if kv.GetKey() == key {
			return kv.GetValue().GetStringValue()
		}
	}
	return ""
}

// e2eWaitTimeout is the deadline for every condition wait and shutdown wait. The
// waits poll the real signal (metrics content, readiness) and return as soon as
// it holds, so a generous deadline costs nothing when the host is idle and only
// fails a genuine hang on a CPU-starved runner.
const e2eWaitTimeout = 60 * time.Second

// e2eBuildTimeout bounds compiling the binary under test on a cold, loaded host.
const e2eBuildTimeout = 5 * time.Minute

func e2eWait(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timed out after %s waiting for %s", timeout, desc)
}

type runningProc struct {
	cmd     *exec.Cmd
	stdout  bytes.Buffer
	stderr  bytes.Buffer
	done    chan struct{}
	exitErr error
}

func startBinary(t *testing.T, binPath string, extraEnv []string, args ...string) *runningProc {
	t.Helper()
	cmd := exec.Command(binPath, args...) //nolint:gosec // compiled test binary path
	cmd.Env = append(os.Environ(), extraEnv...)
	rp := &runningProc{
		cmd:  cmd,
		done: make(chan struct{}),
	}
	cmd.Stdout = &rp.stdout
	cmd.Stderr = &rp.stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("start %s: %v", binPath, err)
	}
	go func() {
		rp.exitErr = cmd.Wait()
		close(rp.done)
	}()
	t.Cleanup(func() {
		select {
		case <-rp.done:
		default:
			_ = cmd.Process.Kill()
			<-rp.done
		}
	})
	return rp
}

func (p *runningProc) stopSIGTERM(t *testing.T, timeout time.Duration) {
	t.Helper()
	if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("send SIGTERM: %v", err)
	}
	select {
	case <-p.done:
		if p.exitErr != nil {
			t.Fatalf("binary exited non-zero after SIGTERM: %v\nstdout:\n%s\nstderr:\n%s", p.exitErr, p.stdout.String(), p.stderr.String())
		}
	case <-time.After(timeout):
		_ = p.cmd.Process.Kill()
		<-p.done
		t.Fatalf("binary did not exit within %s after SIGTERM\nstdout:\n%s\nstderr:\n%s", timeout, p.stdout.String(), p.stderr.String())
	}
}

func TestBinaryE2E_DualMode_TwoOrgs_Outage_ShutdownAndRestart(t *testing.T) {
	const (
		canaryA = "CANARY_BIN_ORG_A_SECRET_111"
		canaryB = "CANARY_BIN_ORG_B_SECRET_222"
	)

	binPath := buildTestBinary(t)

	fixA, err := fixture.NewServer(fixture.Options{
		RequireAuth: true,
		ValidTokens: []string{canaryA},
	})
	if err != nil {
		t.Fatalf("NewServer A: %v", err)
	}
	tsA := httptest.NewServer(fixA)
	t.Cleanup(tsA.Close)

	fixB, err := fixture.NewServer(fixture.Options{
		RequireAuth: true,
		ValidTokens: []string{canaryB},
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

	otlpRecv := newE2EOTLPReceiver(t)
	workDir := t.TempDir()
	stateDir := filepath.Join(workDir, "state")
	tokFileA := filepath.Join(workDir, "token-a")
	if err := os.WriteFile(tokFileA, []byte(canaryA+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	adminAddr := reserveFreeLoopbackAddr(t)
	promAddr := reserveFreeLoopbackAddr(t)

	cfgPath := filepath.Join(workDir, "dual.yaml")
	cfgYAML := fmt.Sprintf(`
terraform:
  api_url: %q
  organizations:
    - name: example-org
      id: org-example-01
      principal: shared-reader
      api_url: %q
      token_file: %q
    - name: sandbox-org
      id: org-sandbox-02
      principal: shared-reader
      api_url: %q
      token_env: E2E_SANDBOX_TOKEN
otlp:
  enabled: true
  endpoint: %q
  protocol: http/protobuf
  timeout: 3s
  tls:
    insecure: true
prometheus:
  enabled: true
  listen: %q
  path: /metrics
scheduler:
  requests_per_second: 50
  organization_runs_per_minute: 120
  workers: 4
  inventory_interval: 2s
  runs_interval: 200ms
  runs_initial_lookback: 87600h
  assessments_interval: 500ms
  agents_interval: 500ms
checkpoint:
  directory: %q
admin:
  listen: %q
`, tsA.URL, tsA.URL, tokFileA, tsB.URL, otlpRecv.URL(), promAddr, stateDir, adminAddr)
	if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
		t.Fatal(err)
	}

	env := []string{"E2E_SANDBOX_TOKEN=" + canaryB}
	proc1 := startBinary(t, binPath, env, "--config", cfgPath)

	adminBase := "http://" + adminAddr
	promURL := "http://" + promAddr + "/metrics"

	// Wait for /healthz and /readyz to become healthy.
	e2eWait(t, e2eWaitTimeout, "binary1 /readyz 200 OK", func() bool {
		st, _, err := e2eHTTPGet(adminBase + "/readyz")
		return err == nil && st == http.StatusOK
	})
	hStatus, _, err := e2eHTTPGet(adminBase + "/healthz")
	if err != nil || hStatus != http.StatusOK {
		t.Fatalf("GET /healthz = (%d, %v), want (200, nil)", hStatus, err)
	}

	// Wait until BOTH Prometheus and OTLP carry both orgs' inventory and completed runs.
	e2eWait(t, e2eWaitTimeout, "binary1 dual-mode metrics in both OTLP and Prometheus", func() bool {
		latest := otlpRecv.latestMetrics()
		wsA, okA := e2eSumOTLPOrg(latest, telemetry.MetricWorkspaceCount, "org-example-01")
		wsB, okB := e2eSumOTLPOrg(latest, telemetry.MetricWorkspaceCount, "org-sandbox-02")
		compA, okCA := e2eSumOTLPOrg(latest, telemetry.MetricRunCompleted, "org-example-01")
		compB, okCB := e2eSumOTLPOrg(latest, telemetry.MetricRunCompleted, "org-sandbox-02")
		if !okA || !okB || !okCA || !okCB || wsA != 5 || wsB != 1 || compA != 4 || compB != 1 {
			return false
		}
		fams, _, err := e2eScrapeProm(promURL)
		if err != nil {
			return false
		}
		pA, pokA := e2eSumPromOrg(fams, "hcp_terraform_run_completed_total", "org-example-01")
		pB, pokB := e2eSumPromOrg(fams, "hcp_terraform_run_completed_total", "org-sandbox-02")
		return pokA && pokB && pA == 4 && pB == 1
	})

	// Exact comparison between OTLP exported metrics and Prometheus /metrics exposition.
	promFams, promRaw, err := e2eScrapeProm(promURL)
	if err != nil {
		t.Fatalf("scrape prom: %v", err)
	}
	otlpLatest := otlpRecv.latestMetrics()

	expected := []struct {
		otlp string
		prom string
		org  string
		want float64
	}{
		{telemetry.MetricWorkspaceCount, "hcp_terraform_workspace_count", "org-example-01", 5},
		{telemetry.MetricWorkspaceCount, "hcp_terraform_workspace_count", "org-sandbox-02", 1},
		{telemetry.MetricResourceCount, "hcp_terraform_resource_count", "org-example-01", 186},
		{telemetry.MetricResourceAllCount, "hcp_terraform_resource_all_count", "org-sandbox-02", 3},
		{telemetry.MetricRunActive, "hcp_terraform_run_active", "org-example-01", 1},
		{telemetry.MetricRunCompleted, "hcp_terraform_run_completed_total", "org-example-01", 4},
		{telemetry.MetricRunCompleted, "hcp_terraform_run_completed_total", "org-sandbox-02", 1},
	}
	// The sandbox has a total but no Explorer RUM value.
	if _, ok := e2eSumOTLPOrg(otlpLatest, telemetry.MetricResourceCount, "org-sandbox-02"); ok {
		t.Error("OTLP reported sandbox RUM without Explorer")
	}
	if _, ok := e2eSumPromOrg(promFams, "hcp_terraform_resource_count", "org-sandbox-02"); ok {
		t.Error("Prometheus reported sandbox RUM without Explorer")
	}

	for _, tc := range expected {
		oVal, oOK := e2eSumOTLPOrg(otlpLatest, tc.otlp, tc.org)
		pVal, pOK := e2eSumPromOrg(promFams, tc.prom, tc.org)
		if !oOK || !pOK || oVal != tc.want || pVal != tc.want || oVal != pVal {
			t.Errorf("%s[%s]: otlp=(%v,%v) prom=(%v,%v) want=%v", tc.otlp, tc.org, oVal, oOK, pVal, pOK, tc.want)
		}
	}

	// Interrupt upstream B (503) while upstream A continues serving cleanly.
	reqsABefore := fixA.Accounting().Total()
	outageB.Store(true)

	// Wait for the outage itself, not global readiness: org B's inventory
	// partition must report a failed attempt while its last success is still
	// inside the stale window (3 x inventory_interval), and org A must keep
	// polling. Only then is "retained during the outage" observable.
	e2eWait(t, e2eWaitTimeout, "org B inventory failing inside its stale window while org A continues polling", func() bool {
		st, raw, err := e2eHTTPGet(adminBase + "/status")
		if err != nil || st != http.StatusOK {
			return false
		}
		var status struct {
			Partitions []struct {
				OrganizationID string `json:"organization_id"`
				Collector      string `json:"collector"`
				Expired        bool   `json:"expired"`
				HasSuccess     bool   `json:"has_success"`
				FailureClass   string `json:"failure_class"`
			} `json:"partitions"`
		}
		if json.Unmarshal(raw, &status) != nil {
			return false
		}
		for _, p := range status.Partitions {
			if p.OrganizationID == "org-sandbox-02" && p.Collector == "inventory" {
				return p.HasSuccess && !p.Expired && p.FailureClass != "" && p.FailureClass != "none" &&
					fixA.Accounting().Total() > reqsABefore
			}
		}
		return false
	})

	// Scrape during outage must succeed and retain org B's last known workspace count.
	outageFams, _, err := e2eScrapeProm(promURL)
	if err != nil {
		t.Fatalf("scrape during outage: %v", err)
	}
	if wsB, ok := e2eSumPromOrg(outageFams, "hcp_terraform_workspace_count", "org-sandbox-02"); !ok || wsB != 1 {
		t.Fatalf("org B workspace count lost during outage: (%v, %v)", wsB, ok)
	}

	// Restore upstream B and verify recovery.
	outageB.Store(false)
	e2eWait(t, e2eWaitTimeout, "org B recovers to healthy", func() bool {
		st, raw, err := e2eHTTPGet(adminBase + "/status")
		if err != nil || st != http.StatusOK {
			return false
		}
		var status struct {
			Partitions []struct {
				OrganizationID string `json:"organization_id"`
				Collector      string `json:"collector"`
				Coverage       string `json:"coverage"`
			} `json:"partitions"`
		}
		if json.Unmarshal(raw, &status) != nil {
			return false
		}
		for _, p := range status.Partitions {
			if p.OrganizationID == "org-sandbox-02" && p.Collector == "inventory" && p.Coverage == "healthy" {
				return true
			}
		}
		return false
	})

	// Clean SIGTERM shutdown of compiled binary #1.
	proc1.stopSIGTERM(t, e2eWaitTimeout)

	// Verify zero canary leakage across stdout, stderr, Prometheus, and OTLP.
	for _, canary := range []string{canaryA, canaryB} {
		if strings.Contains(proc1.stdout.String(), canary) || strings.Contains(proc1.stderr.String(), canary) {
			t.Fatalf("canary %q leaked to subprocess output", canary)
		}
		if strings.Contains(promRaw, canary) || otlpRecv.containsCanary(canary) {
			t.Fatalf("canary %q leaked to telemetry", canary)
		}
	}

	// Restart compiled binary #2 against the EXACT SAME persistent bbolt state directory!
	otlpRecv.reset()
	proc2 := startBinary(t, binPath, env, "--config", cfgPath)

	e2eWait(t, e2eWaitTimeout, "binary2 /readyz 200 OK", func() bool {
		st, _, err := e2eHTTPGet(adminBase + "/readyz")
		return err == nil && st == http.StatusOK
	})

	// Wait until binary2 has completed fresh ticks and exported to OTLP.
	e2eWait(t, e2eWaitTimeout, "binary2 fresh ticks and OTLP export", func() bool {
		if otlpRecv.metricsCount() < 2 {
			return false
		}
		st, raw, err := e2eHTTPGet(adminBase + "/status")
		if err != nil || st != http.StatusOK {
			return false
		}
		var status struct {
			Scheduler struct {
				Jobs []struct {
					Partition struct {
						Collector string `json:"collector"`
					} `json:"Partition"`
					TotalSuccesses uint64 `json:"TotalSuccesses"`
				} `json:"Jobs"`
			} `json:"scheduler"`
		}
		if json.Unmarshal(raw, &status) != nil {
			return false
		}
		var runsSucc uint64
		for _, j := range status.Scheduler.Jobs {
			if j.Partition.Collector == "runs" {
				runsSucc += j.TotalSuccesses
			}
		}
		return runsSucc >= 4
	})

	// Assert ZERO double-counting in BOTH Prometheus AND OTLP after restart!
	promFams2, _, err := e2eScrapeProm(promURL)
	if err != nil {
		t.Fatalf("scrape binary2 prom: %v", err)
	}
	otlpLatest2 := otlpRecv.latestMetrics()

	// The sandbox has a total but no Explorer RUM value.
	if _, ok := e2eSumOTLPOrg(otlpLatest2, telemetry.MetricResourceCount, "org-sandbox-02"); ok {
		t.Error("OTLP reported sandbox RUM without Explorer")
	}
	if _, ok := e2eSumPromOrg(promFams2, "hcp_terraform_resource_count", "org-sandbox-02"); ok {
		t.Error("Prometheus reported sandbox RUM without Explorer")
	}

	for _, tc := range expected {
		oVal, oOK := e2eSumOTLPOrg(otlpLatest2, tc.otlp, tc.org)
		pVal, pOK := e2eSumPromOrg(promFams2, tc.prom, tc.org)
		if !oOK || !pOK || oVal != tc.want || pVal != tc.want || oVal != pVal {
			t.Errorf("after restart %s[%s]: otlp=(%v,%v) prom=(%v,%v) want=%v", tc.otlp, tc.org, oVal, oOK, pVal, pOK, tc.want)
		}
	}

	proc2.stopSIGTERM(t, e2eWaitTimeout)
}

func TestBinaryE2E_OTLPOnlyAndPrometheusOnlyModes(t *testing.T) {
	binPath := buildTestBinary(t)

	_, ts, err := fixture.StartTestServer(fixture.Options{
		RequireAuth: true,
		ValidTokens: []string{"tok-mode-a", "tok-mode-b"},
	})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	t.Cleanup(ts.Close)

	t.Run("otlp_only_does_not_bind_prometheus", func(t *testing.T) {
		otlpRecv := newE2EOTLPReceiver(t)
		dir := t.TempDir()
		adminAddr := reserveFreeLoopbackAddr(t)
		// Keep the listener bound so no parallel process can claim this ephemeral
		// port while the binary runs. If otlp-only mode ever tried to bind
		// prometheus.listen, promexporter.NewServer fails startup with EADDRINUSE.
		unusedPromLn, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("allocate loopback port: %v", err)
		}
		defer func() { _ = unusedPromLn.Close() }()
		unusedPromAddr := unusedPromLn.Addr().String()

		cfgPath := filepath.Join(dir, "otlp-only.yaml")
		cfgYAML := fmt.Sprintf(`
terraform:
  api_url: %q
  organizations:
    - name: example-org
      id: org-example-01
      token_env: MODE_TOK_A
    - name: sandbox-org
      id: org-sandbox-02
      token_env: MODE_TOK_B
otlp:
  enabled: true
  endpoint: %q
  protocol: http/protobuf
  tls:
    insecure: true
prometheus:
  enabled: false
  listen: %q
scheduler:
  inventory_interval: 200ms
  runs_interval: 200ms
  runs_initial_lookback: 87600h
checkpoint:
  directory: %q
admin:
  listen: %q
`, ts.URL, otlpRecv.URL(), unusedPromAddr, filepath.Join(dir, "state"), adminAddr)
		if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
			t.Fatal(err)
		}

		proc := startBinary(t, binPath, []string{"MODE_TOK_A=tok-mode-a", "MODE_TOK_B=tok-mode-b"}, "--config", cfgPath)
		e2eWait(t, e2eWaitTimeout, "otlp-only binary exports both orgs", func() bool {
			latest := otlpRecv.latestMetrics()
			wsA, okA := e2eSumOTLPOrg(latest, telemetry.MetricWorkspaceCount, "org-example-01")
			wsB, okB := e2eSumOTLPOrg(latest, telemetry.MetricWorkspaceCount, "org-sandbox-02")
			return okA && okB && wsA == 5 && wsB == 1
		})

		st, raw, err := e2eHTTPGet("http://" + adminAddr + "/status")
		if err != nil || st != http.StatusOK {
			t.Fatalf("GET /status: status=%d err=%v body=%s", st, err, string(raw))
		}
		var status struct {
			Listeners struct {
				Prometheus string `json:"prometheus"`
			} `json:"listeners"`
			Exporters struct {
				Prometheus bool `json:"prometheus"`
			} `json:"exporters"`
		}
		if err := json.Unmarshal(raw, &status); err != nil {
			t.Fatalf("decode /status: %v", err)
		}
		if status.Exporters.Prometheus || status.Listeners.Prometheus != "" {
			t.Fatalf("Prometheus must be disabled in otlp-only mode, got exporter=%v listen=%q", status.Exporters.Prometheus, status.Listeners.Prometheus)
		}

		proc.stopSIGTERM(t, e2eWaitTimeout)
	})

	t.Run("prometheus_only_disables_otlp", func(t *testing.T) {
		otlpRecv := newE2EOTLPReceiver(t)
		dir := t.TempDir()
		adminAddr := reserveFreeLoopbackAddr(t)
		promAddr := reserveFreeLoopbackAddr(t)

		cfgPath := filepath.Join(dir, "prom-only.yaml")
		cfgYAML := fmt.Sprintf(`
terraform:
  api_url: %q
  organizations:
    - name: example-org
      id: org-example-01
      token_env: MODE_TOK_A
    - name: sandbox-org
      id: org-sandbox-02
      token_env: MODE_TOK_B
otlp:
  enabled: false
  endpoint: %q
prometheus:
  enabled: true
  listen: %q
scheduler:
  inventory_interval: 200ms
  runs_interval: 200ms
  runs_initial_lookback: 87600h
checkpoint:
  directory: %q
admin:
  listen: %q
`, ts.URL, otlpRecv.URL(), promAddr, filepath.Join(dir, "state"), adminAddr)
		if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
			t.Fatal(err)
		}

		proc := startBinary(t, binPath, []string{"MODE_TOK_A=tok-mode-a", "MODE_TOK_B=tok-mode-b"}, "--config", cfgPath)
		promURL := "http://" + promAddr + "/metrics"
		e2eWait(t, e2eWaitTimeout, "prometheus-only binary serves both orgs", func() bool {
			fams, _, err := e2eScrapeProm(promURL)
			if err != nil {
				return false
			}
			wsA, okA := e2eSumPromOrg(fams, "hcp_terraform_workspace_count", "org-example-01")
			wsB, okB := e2eSumPromOrg(fams, "hcp_terraform_workspace_count", "org-sandbox-02")
			return okA && okB && wsA == 5 && wsB == 1
		})

		if got := otlpRecv.totalRequests(); got != 0 {
			t.Fatalf("expected 0 OTLP requests in prometheus-only mode, got %d", got)
		}

		proc.stopSIGTERM(t, e2eWaitTimeout)
	})
}

func TestBinaryE2E_DemoFlag(t *testing.T) {
	binPath := buildTestBinary(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	cmd := exec.CommandContext(ctx, binPath, "--demo", "--demo-duration", "1500ms") //nolint:gosec // compiled test binary path
	// Explicitly clear env to prove zero credentials are required for --demo.
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + t.TempDir()}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("hcp2otel --demo failed: %v\n%s", err, string(out))
	}
	text := string(out)
	for _, want := range []string{
		"hcp2otel offline demo running",
		"demo summary: otlp received",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("--demo output missing %q:\n%s", want, text)
		}
	}
}

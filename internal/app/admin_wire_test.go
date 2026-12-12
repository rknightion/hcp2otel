package app_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/admin"
	"github.com/rknightion/hcp2otel/internal/app"
	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/terraform/fixture"
)

func TestService_AdminStatusPage_PartialFailureZeroHCPCallsAndRedaction(t *testing.T) {
	const (
		tokExample       = "CANARY_EXAMPLE_TOKEN_111"
		tokSandbox       = "CANARY_SANDBOX_TOKEN_222"
		otlpHeaderSecret = "CANARY_OTLP_HEADER_SECRET_333"
		rawUpstreamErr   = "CANARY_UPSTREAM_RAW_ERR_444"
	)

	fixA, tsA, err := fixture.StartTestServer(fixture.Options{
		RequireAuth: true,
		ValidTokens: []string{tokExample},
	})
	if err != nil {
		t.Fatalf("StartTestServer A: %v", err)
	}
	t.Cleanup(tsA.Close)

	fixB, err := fixture.NewServer(fixture.Options{
		RequireAuth: true,
		ValidTokens: []string{tokSandbox},
	})
	if err != nil {
		t.Fatalf("NewServer B: %v", err)
	}
	var outageB atomic.Bool
	outageB.Store(true)
	tsB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if outageB.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"errors":[{"status":"503","title":"` + rawUpstreamErr + `"}]}`))
			return
		}
		fixB.ServeHTTP(w, r)
	}))
	t.Cleanup(tsB.Close)

	otlpRecv := newLocalOTLPReceiver(t)
	otlpRecv.setLogPartialReject(1, "CANARY_OTLP_PARTIAL_MSG_555")

	cfg := makeTwoOrgConfig(t, t.TempDir(), tsA.URL, tsB.URL, otlpRecv.URL(), true, false)
	cfg.OTLP.Headers = map[string]config.Secret{
		"authorization": config.NewSecret("Bearer " + otlpHeaderSecret),
	}
	// Use a long interval after immediate initial dispatch so we can verify
	// admin page loads trigger zero HCP API requests.
	cfg.Scheduler.InventoryInterval = config.Duration(30 * time.Second)
	cfg.Scheduler.RunsInterval = config.Duration(30 * time.Second)
	cfg.Scheduler.AssessmentsInterval = config.Duration(30 * time.Second)
	cfg.Scheduler.AgentsInterval = config.Duration(30 * time.Second)
	cfg.Scheduler.TokensInterval = config.Duration(30 * time.Second)

	svc, err := app.New(cfg,
		app.WithAdminListen("127.0.0.1:0"),
		app.WithSchedulerInitialJitter(scheduler.NoJitter),
		app.WithOutboxDrainInterval(100*time.Millisecond),
		app.WithOTLPMetricsInterval(250*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("app.New: %v", err)
	}

	// Before Start, ReadyzHandler must report 503 Service Unavailable.
	preRec := httptest.NewRecorder()
	svc.ReadyzHandler().ServeHTTP(preRec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if preRec.Code != http.StatusServiceUnavailable {
		t.Fatalf("pre-Start ReadyzHandler = %d, want 503", preRec.Code)
	}

	if err := svc.Start(context.Background()); err != nil {
		t.Fatalf("svc.Start: %v", err)
	}
	defer func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = svc.Shutdown(shutCtx)
	}()

	// Wait until org-example-01 is healthy, org-sandbox-02 is unavailable, and
	// outbox partial rejection has recorded export drops + parked batches.
	waitUntil(t, 8*time.Second, "partial outage, cursors, and parked batch recorded", func() bool {
		st := svc.Status()
		var hasHealthyA, hasUnavailB bool
		for _, p := range st.Partitions {
			if p.OrganizationID == "org-example-01" && p.Collector == "inventory" && p.Coverage == snapshot.CoverageHealthy {
				hasHealthyA = true
			}
			if p.OrganizationID == "org-sandbox-02" && p.Collector == "inventory" && p.Coverage == snapshot.CoverageUnavailable {
				hasUnavailB = true
			}
		}
		if !hasHealthyA || !hasUnavailB {
			return false
		}
		cpStats, err := svc.CheckpointStore().Stats()
		if err != nil {
			return false
		}
		var parked int64
		for _, s := range cpStats.Streams {
			parked += s.ParkedBatches
		}
		return parked > 0
	})

	// Snapshot upstream accounting and OTLP requests before hitting admin endpoints.
	reqsABefore := fixA.Accounting().Total()
	reqsBBefore := fixB.Accounting().Total()

	httpClient := &http.Client{
		Timeout:   5 * time.Second,
		Transport: &http.Transport{DisableKeepAlives: true},
	}

	// Verify /readyz returns 200 OK with degraded=true during partial outage.
	readyResp, err := httpClient.Get(svc.AdminURL() + "/readyz") //nolint:gosec // loopback test listener
	if err != nil {
		t.Fatalf("GET /readyz: %v", err)
	}
	assertAdminSecurityHeaders(t, readyResp)
	var readyBody struct {
		Ready    bool `json:"ready"`
		Degraded bool `json:"degraded"`
	}
	if err := json.NewDecoder(readyResp.Body).Decode(&readyBody); err != nil {
		t.Fatalf("decode /readyz: %v", err)
	}
	_ = readyResp.Body.Close()
	if readyResp.StatusCode != http.StatusOK || !readyBody.Ready || !readyBody.Degraded {
		t.Fatalf("/readyz during partial outage = (%d, %+v), want 200 ready=true degraded=true", readyResp.StatusCode, readyBody)
	}

	canaries := []string{
		tokExample,
		tokSandbox,
		otlpHeaderSecret,
		otlpRecv.URL(),
		rawUpstreamErr,
		"CANARY_OTLP_PARTIAL_MSG_555",
		"ws-ex-01",
		"run-ex-01",
	}

	// Verify HTML admin endpoints render without leaking secrets/config/errors.
	for _, path := range []string{"/", "/admin", "/status?format=html"} {
		resp, err := httpClient.Get(svc.AdminURL() + path) //nolint:gosec // loopback test listener
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		assertAdminSecurityHeaders(t, resp)
		raw, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s = %d, want 200", path, resp.StatusCode)
		}
		html := string(raw)
		for _, canary := range canaries {
			if strings.Contains(html, canary) {
				t.Fatalf("GET %s leaked canary %q", path, canary)
			}
		}
		for _, want := range []string{"example-org", "sandbox-org", "healthy", "unavailable", "Cursors by Age", "Export Failures", "partial_rejection"} {
			if !strings.Contains(html, want) {
				t.Errorf("GET %s missing expected text %q", path, want)
			}
		}
	}

	// Verify JSON status endpoints.
	for _, path := range []string{"/status", "/admin/status.json"} {
		resp, err := httpClient.Get(svc.AdminURL() + path) //nolint:gosec // loopback test listener
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		assertAdminSecurityHeaders(t, resp)
		raw, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s = %d, want 200", path, resp.StatusCode)
		}
		for _, canary := range canaries {
			if strings.Contains(string(raw), canary) {
				t.Fatalf("GET %s leaked canary %q", path, canary)
			}
		}
		var report admin.StatusReport
		if err := json.Unmarshal(raw, &report); err != nil {
			t.Fatalf("GET %s decode StatusReport: %v", path, err)
		}
		if !report.Ready || !report.Degraded {
			t.Errorf("GET %s ready=%v degraded=%v, want true/true", path, report.Ready, report.Degraded)
		}
		if len(report.Cursors) == 0 {
			t.Errorf("GET %s expected non-empty cursors", path)
		}
		if report.ExportFailures.TotalFailures == 0 || report.Drops.ParkedBatches == 0 {
			t.Errorf("GET %s expected non-zero export failures and parked batches: failures=%+v drops=%+v", path, report.ExportFailures, report.Drops)
		}
	}

	// Verify mutating methods are rejected with 405 Method Not Allowed.
	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodDelete} {
		req, err := http.NewRequest(method, svc.AdminURL()+"/", nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := httpClient.Do(req) //nolint:gosec // loopback test listener
		if err != nil {
			t.Fatalf("%s /: %v", method, err)
		}
		assertAdminSecurityHeaders(t, resp)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusMethodNotAllowed {
			t.Errorf("%s / status = %d, want 405", method, resp.StatusCode)
		}
	}

	// Verify loading /, /admin, /status, /healthz, /readyz triggered ZERO HCP calls.
	if got := fixA.Accounting().Total(); got != reqsABefore {
		t.Fatalf("fixture A request count changed during admin reads: before=%d after=%d", reqsABefore, got)
	}
	if got := fixB.Accounting().Total(); got != reqsBBefore {
		t.Fatalf("fixture B request count changed during admin reads: before=%d after=%d", reqsBBefore, got)
	}

	// Verify fatal local checkpoint store failure switches live /readyz to 503 Service Unavailable.
	if err := svc.CheckpointStore().Close(); err != nil {
		t.Fatalf("CheckpointStore.Close: %v", err)
	}
	failResp, err := (&http.Client{Transport: &http.Transport{DisableKeepAlives: true}}).Get(svc.AdminURL() + "/readyz") //nolint:gosec // loopback test listener
	if err != nil {
		t.Fatalf("GET /readyz after store close: %v", err)
	}
	assertAdminSecurityHeaders(t, failResp)
	_ = failResp.Body.Close()
	if failResp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("GET /readyz after checkpoint store close = %d, want 503", failResp.StatusCode)
	}
}

func TestService_AdminStatusPage_DisabledMode(t *testing.T) {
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
	disabled := false
	cfg.Admin.StatusPage = &disabled

	svc, err := app.New(cfg,
		app.WithAdminListen("127.0.0.1:0"),
		app.WithSchedulerInitialJitter(scheduler.NoJitter),
	)
	if err != nil {
		t.Fatalf("app.New: %v", err)
	}
	if err := svc.Start(context.Background()); err != nil {
		t.Fatalf("svc.Start: %v", err)
	}
	defer func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = svc.Shutdown(shutCtx)
	}()

	httpClient := &http.Client{
		Timeout:   5 * time.Second,
		Transport: &http.Transport{DisableKeepAlives: true},
	}

	for _, path := range []string{"/", "/admin", "/admin/status.json", "/status?format=html"} {
		resp, err := httpClient.Get(svc.AdminURL() + path) //nolint:gosec // loopback test listener
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		assertAdminSecurityHeaders(t, resp)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Errorf("disabled mode GET %s = %d, want 404", path, resp.StatusCode)
		}
	}

	for _, path := range []string{"/healthz", "/readyz", "/status"} {
		resp, err := httpClient.Get(svc.AdminURL() + path) //nolint:gosec // loopback test listener
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		assertAdminSecurityHeaders(t, resp)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Errorf("disabled mode GET %s = %d, want 200", path, resp.StatusCode)
		}
	}
}

func assertAdminSecurityHeaders(t *testing.T, resp *http.Response) {
	t.Helper()
	want := map[string]string{
		"Content-Security-Policy": "default-src 'none'; style-src 'unsafe-inline'",
		"X-Content-Type-Options":  "nosniff",
		"X-Frame-Options":         "DENY",
		"Referrer-Policy":         "no-referrer",
		"Cache-Control":           "no-store",
	}
	for k, v := range want {
		if got := resp.Header.Get(k); got != v {
			t.Errorf("header %s = %q, want %q", k, got, v)
		}
	}
}

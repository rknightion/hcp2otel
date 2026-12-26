package admin_test

import (
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/admin"
	"github.com/rknightion/hcp2otel/internal/checkpoint"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
)

type staticSchedulerReader struct {
	stats scheduler.SchedulerStats
}

func (s staticSchedulerReader) Stats() scheduler.SchedulerStats {
	return s.stats
}

func assertSecurityHeaders(t *testing.T, resp *http.Response) {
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

func TestHandler_PartialFailure_HTMLAndJSON_RedactionAndXSS(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)

	snapStore, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("snapshot.NewStore: %v", err)
	}

	// 1. Healthy org partitions.
	if err := snapStore.Publish(snapshot.PartitionUpdate{
		Key: snapshot.PartitionKey{
			Product:        "terraform",
			Host:           "app.terraform.io",
			OrganizationID: "org-healthy-01",
			Collector:      "inventory",
			Scope:          telemetry.ScopeOrganization,
		},
		Coverage:    snapshot.CoverageHealthy,
		CollectedAt: now.Add(-30 * time.Second),
		Interval:    5 * time.Minute,
		Complete:    true,
	}); err != nil {
		t.Fatalf("Publish healthy inventory: %v", err)
	}

	// 2. Degraded org: denied, unavailable, and stale partitions with raw error canaries.
	const (
		canaryPartErr1 = "CANARY_RAW_PART_ERR_111 https://api.example.com/v2/runs?tok=CANARY_HCP_TOK"
		canaryPartErr2 = "CANARY_RAW_PART_ERR_222 503 Service Unavailable at internal-host.local"
		canaryJobErr   = "CANARY_RAW_JOB_ERR_333 bearer CANARY_BEARER_TOK ops@example.com 192.0.2.10"
		canaryCursor   = "CANARY_RAW_CURSOR_TOKEN_444"
		canaryGapMsg   = "CANARY_RETENTION_DETAIL_555"
		xssOrgAlias    = `<script>alert(1)</script>" onmouseover="x"`
	)

	if err := snapStore.Publish(snapshot.PartitionUpdate{
		Key: snapshot.PartitionKey{
			Product:        "terraform",
			Host:           "app.terraform.io",
			OrganizationID: "org-degraded-02",
			Collector:      "assessments",
			Scope:          telemetry.ScopeOrganization,
		},
		Coverage:    snapshot.CoverageDenied,
		CollectedAt: now.Add(-1 * time.Minute),
		Interval:    15 * time.Minute,
		Complete:    false,
		Err:         "403 forbidden: " + canaryPartErr1,
	}); err != nil {
		t.Fatalf("Publish denied assessments: %v", err)
	}

	// Publish a stale partition (collected 20m ago with 5m interval -> threshold 15m -> expired/stale).
	if err := snapStore.Publish(snapshot.PartitionUpdate{
		Key: snapshot.PartitionKey{
			Product:        "terraform",
			Host:           "app.terraform.io",
			OrganizationID: "org-degraded-02",
			Collector:      "runs",
			Scope:          telemetry.ScopeOrganization,
		},
		Coverage:    snapshot.CoverageHealthy,
		CollectedAt: now.Add(-20 * time.Minute),
		Interval:    5 * time.Minute,
		Complete:    true,
	}); err != nil {
		t.Fatalf("Publish stale runs: %v", err)
	}
	if err := snapStore.RecordFailure(snapshot.PartitionKey{
		Product:        "terraform",
		Host:           "app.terraform.io",
		OrganizationID: "org-degraded-02",
		Collector:      "agents",
		Scope:          telemetry.ScopeOrganization,
	}, snapshot.CoverageUnavailable, 2*time.Minute, now.Add(-1*time.Minute), canaryPartErr2); err != nil {
		t.Fatalf("RecordFailure agents: %v", err)
	}

	// 3. Seed export drops and cardinality exclusions.
	if err := snapStore.AddCounter(telemetry.NewCounter(
		telemetry.MetricLogsExported,
		telemetry.ScopeGlobal,
		"",
		7,
		telemetry.Attribute{Key: telemetry.AttrComponentType, Value: "otlp_http_log_exporter"},
		telemetry.Attribute{Key: telemetry.AttrErrorType, Value: "partial_rejection"},
	)); err != nil {
		t.Fatalf("AddCounter export dropped logs: %v", err)
	}
	if err := snapStore.AddCounter(telemetry.NewCounter(
		telemetry.MetricDataPointsExported,
		telemetry.ScopeGlobal,
		"",
		3,
		telemetry.Attribute{Key: telemetry.AttrComponentType, Value: "otlp_http_metric_exporter"},
		telemetry.Attribute{Key: telemetry.AttrErrorType, Value: "timeout"},
	)); err != nil {
		t.Fatalf("AddCounter export dropped metrics: %v", err)
	}
	if err := snapStore.Publish(snapshot.PartitionUpdate{
		Key: snapshot.PartitionKey{
			Product:        "terraform",
			Host:           "app.terraform.io",
			OrganizationID: "org-healthy-01",
			Collector:      "inventory",
			Scope:          telemetry.ScopeOrganization,
		},
		Coverage:    snapshot.CoverageHealthy,
		CollectedAt: now.Add(-10 * time.Second),
		Interval:    5 * time.Minute,
		Complete:    true,
		Observations: []telemetry.Observation{
			telemetry.NewGauge(
				telemetry.MetricCardinalityExcluded,
				telemetry.ScopeOrganization,
				"org-healthy-01",
				42,
				telemetry.Attribute{Key: telemetry.AttrEntityType, Value: "workspace"},
			),
		},
	}); err != nil {
		t.Fatalf("Publish cardinality excluded: %v", err)
	}

	// 4. Checkpoint store with cursors (containing raw token canary) + outbox depth + parked batch.
	cpStore, err := checkpoint.Open(t.TempDir(), &checkpoint.Options{Clock: clk.Now})
	if err != nil {
		t.Fatalf("checkpoint.Open: %v", err)
	}
	t.Cleanup(func() { _ = cpStore.Close() })

	runsStream := checkpoint.StreamKey{
		Product:      "terraform",
		Source:       "https://app.terraform.io/api?token=CANARY_STREAM_QUERY_SECRET",
		Organization: "org-degraded-02",
		Stream:       "runs",
	}
	if _, err := cpStore.CommitPage(runsStream, checkpoint.PageCommit{
		Cursor: &checkpoint.Cursor{
			HighWaterMark:      now.Add(-25 * time.Minute),
			Token:              canaryCursor,
			RetentionGap:       true,
			RetentionGapDetail: canaryGapMsg,
			UpdatedAt:          now.Add(-10 * time.Minute),
		},
		Outbox: []checkpoint.OutboxPayload{
			{
				EventID:      "ev-1",
				Kind:         "run.transition",
				ObservedTime: now.Add(-1 * time.Minute),
			},
		},
	}); err != nil {
		t.Fatalf("CommitPage runs: %v", err)
	}
	records, err := cpStore.PeekOutbox(runsStream, 1)
	if err != nil || len(records) != 1 {
		t.Fatalf("PeekOutbox: %v (len=%d)", err, len(records))
	}
	if _, err := cpStore.ResolveOutbox(runsStream, nil, []uint64{records[0].Seq}, "partial_rejection"); err != nil {
		t.Fatalf("ResolveOutbox park: %v", err)
	}
	if _, err := cpStore.CommitPage(runsStream, checkpoint.PageCommit{
		Outbox: []checkpoint.OutboxPayload{
			{
				EventID:      "ev-2",
				Kind:         "run.transition",
				ObservedTime: now.Add(-30 * time.Second),
			},
		},
	}); err != nil {
		t.Fatalf("CommitPage pending outbox: %v", err)
	}

	// 5. Rolling budget with utilization and 429 throttling.
	budget, err := scheduler.NewBudget(scheduler.BudgetConfig{
		RequestsPerSecond: 10,
		Clock:             clk,
	})
	if err != nil {
		t.Fatalf("scheduler.NewBudget: %v", err)
	}
	for range 4 {
		if err := budget.Acquire(context.Background(), scheduler.BudgetRequest{
			Principal:    "shared-reader",
			Organization: "org-healthy-01",
			Source:       "terraform",
		}); err != nil {
			t.Fatalf("budget.Acquire: %v", err)
		}
	}
	budget.Observe(context.Background(), scheduler.RequestOutcome{
		Principal:    "shared-reader",
		Organization: "org-degraded-02",
		Source:       "terraform",
		StatusCode:   429,
		RateLimited:  true,
		RetryAfter:   30 * time.Second,
	})

	schedReader := staticSchedulerReader{
		stats: scheduler.SchedulerStats{
			Running:             true,
			Workers:             4,
			ReservedWorkers:     1,
			ActiveWorkers:       1,
			MaxCurrentBacklog:   45 * time.Second,
			MaxObservedBacklog:  90 * time.Second,
			TotalDispatches:     12,
			TotalOverrunScans:   1,
			TotalAbandonedScans: 0,
			Jobs: []scheduler.JobStatus{
				{
					ID: "terraform/app.terraform.io/org-degraded-02/assessments/organization",
					Partition: snapshot.PartitionKey{
						Product:        "terraform",
						Host:           "app.terraform.io",
						OrganizationID: "org-degraded-02",
						Collector:      "assessments",
						Scope:          telemetry.ScopeOrganization,
					},
					Organization:        xssOrgAlias,
					Principal:           "shared-reader",
					Class:               scheduler.ClassStandard,
					Interval:            15 * time.Minute,
					State:               scheduler.JobStateSuspended,
					CurrentBacklog:      45 * time.Second,
					MaxBacklog:          90 * time.Second,
					ConsecutiveFailures: 2,
					TotalRuns:           3,
					TotalSuccesses:      1,
					TotalFailures:       2,
					LastErrorClass:      scheduler.ErrorDenied,
					LastError:           canaryJobErr,
				},
			},
		},
	}

	handler := admin.NewHandler(admin.Config{
		StatusPageEnabled: true,
		Clock:             clk.Now,
		SnapshotReader:    snapStore,
		CheckpointReader:  cpStore,
		SchedulerReader:   schedReader,
		BudgetReader:      budget,
		RuntimeProvider: func() admin.RuntimeState {
			return admin.RuntimeState{
				Version:            "1.2.3-test",
				InstanceID:         "hcp2otel-synthetic-01",
				ExportMode:         "dual",
				Started:            true,
				StartedAt:          now.Add(-1 * time.Hour),
				AdminListen:        "127.0.0.1:8080",
				PrometheusListen:   "127.0.0.1:9464",
				PrometheusEnabled:  true,
				OTLPMetricsEnabled: true,
				OTLPLogsEnabled:    true,
				Organizations: []admin.OrganizationInfo{
					{Name: "healthy-org", ID: "org-healthy-01"},
					{Name: xssOrgAlias, ID: "org-degraded-02"},
				},
			}
		},
	})

	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)

	// Verify /readyz returns 200 OK with degraded=true during partial failure.
	readyResp, err := srv.Client().Get(srv.URL + "/readyz")
	if err != nil {
		t.Fatalf("GET /readyz: %v", err)
	}
	assertSecurityHeaders(t, readyResp)
	var readyBody struct {
		Ready    bool `json:"ready"`
		Degraded bool `json:"degraded"`
	}
	if err := json.NewDecoder(readyResp.Body).Decode(&readyBody); err != nil {
		t.Fatalf("decode /readyz: %v", err)
	}
	_ = readyResp.Body.Close()
	if readyResp.StatusCode != http.StatusOK || !readyBody.Ready || !readyBody.Degraded {
		t.Fatalf("GET /readyz = (%d, %+v), want 200 ready=true degraded=true", readyResp.StatusCode, readyBody)
	}

	// Verify HTML admin endpoints (/ and /admin and /status?format=html).
	for _, path := range []string{"/", "/admin", "/status?format=html"} {
		resp, err := srv.Client().Get(srv.URL + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		assertSecurityHeaders(t, resp)
		if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/html") {
			t.Errorf("GET %s Content-Type = %q, want text/html", path, ct)
		}
		rawBytes := readAllClose(t, resp)
		html := string(rawBytes)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s status = %d, want 200", path, resp.StatusCode)
		}

		if path == "/" {
			t.Run("TableScrollRegions", func(t *testing.T) {
				assertTableScrollRegions(t, html)
			})
			t.Run("LandmarksAndDropsTables", func(t *testing.T) {
				assertLandmarksAndDropsTables(t, html)
			})
		}

		// XSS escaping assertions: raw payloads MUST NOT appear; escaped payloads MUST appear.
		for _, rawXSS := range []string{`<script>alert(1)</script>`, `" onmouseover="x"`} {
			if strings.Contains(html, rawXSS) {
				t.Fatalf("GET %s contains unescaped XSS payload %q", path, rawXSS)
			}
		}
		if !strings.Contains(html, "&lt;script&gt;alert(1)&lt;/script&gt;&#34; onmouseover=&#34;x&#34;") {
			t.Fatalf("GET %s missing escaped XSS canary in output", path)
		}

		// Read-only HTML assertions: zero forms, scripts, or interactive mutation controls.
		lowerHTML := strings.ToLower(html)
		for _, forbidden := range []string{"<form", "<script", "<button", "<input", "<select", "<textarea", "javascript:", "onclick=", "onerror="} {
			if strings.Contains(lowerHTML, forbidden) {
				t.Fatalf("GET %s contains forbidden interactive/script markup %q", path, forbidden)
			}
		}

		// Required operational sections & content.
		for _, want := range []string{
			"Stale Partitions Highlighted",
			"Coverage by Organization",
			"Budget Utilization, Throttling",
			"Drops, Cardinality Exclusions",
			"Cursors by Age",
			"Export Failures",
			"healthy-org",
			"partial_rejection",
			"throttled",
			"denied",
			"unavailable",
			"42",
		} {
			if !strings.Contains(html, want) {
				t.Errorf("GET %s missing %q", path, want)
			}
		}

		// Zero canary leakage.
		for _, canary := range []string{
			canaryPartErr1, canaryPartErr2, canaryJobErr, canaryCursor, canaryGapMsg,
			"CANARY_HCP_TOK", "CANARY_BEARER_TOK", "CANARY_STREAM_QUERY_SECRET", "ops@example.com", "192.0.2.10",
		} {
			if strings.Contains(html, canary) {
				t.Fatalf("GET %s leaked sensitive canary %q", path, canary)
			}
		}
	}

	// Verify JSON status endpoints (/status and /admin/status.json).
	for _, path := range []string{"/status", "/admin/status.json"} {
		resp, err := srv.Client().Get(srv.URL + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		assertSecurityHeaders(t, resp)
		if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
			t.Errorf("GET %s Content-Type = %q, want application/json", path, ct)
		}
		rawBytes := readAllClose(t, resp)
		rawJSON := string(rawBytes)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s status = %d, want 200", path, resp.StatusCode)
		}

		for _, canary := range []string{
			canaryPartErr1, canaryPartErr2, canaryJobErr, canaryCursor, canaryGapMsg,
			"CANARY_HCP_TOK", "CANARY_BEARER_TOK", "CANARY_STREAM_QUERY_SECRET", "ops@example.com", "192.0.2.10",
		} {
			if strings.Contains(rawJSON, canary) {
				t.Fatalf("GET %s leaked sensitive canary %q", path, canary)
			}
		}

		var report admin.StatusReport
		if err := json.Unmarshal(rawBytes, &report); err != nil {
			t.Fatalf("GET %s decode StatusReport: %v", path, err)
		}
		if !report.Ready || !report.Degraded {
			t.Errorf("report ready=%v degraded=%v, want true/true", report.Ready, report.Degraded)
		}
		if len(report.StalePartitions) != 1 || report.StalePartitions[0].Collector != "runs" {
			t.Errorf("StalePartitions = %+v, want 1 stale runs partition", report.StalePartitions)
		}
		if report.Drops.ExportDroppedTotal != 10 || report.Drops.CardinalityExcludedTotal != 42 || report.Drops.ParkedBatches != 1 || report.Drops.OutboxRecords != 1 {
			t.Errorf("Drops = %+v, unexpected counts", report.Drops)
		}
		if report.ExportFailures.TotalFailures != 10 || report.ExportFailures.LastFailureClass == admin.FailureNone {
			t.Errorf("ExportFailures = %+v, unexpected", report.ExportFailures)
		}
		if len(report.Cursors) != 1 || report.Cursors[0].Stream != "runs" || !report.Cursors[0].RetentionGap || report.Cursors[0].Source != "app.terraform.io" {
			t.Errorf("Cursors = %+v, unexpected", report.Cursors)
		}
		if !report.Budget.Available || report.Budget.ThrottledBuckets != 1 || report.Budget.TotalRateLimited != 1 {
			t.Errorf("Budget = %+v, unexpected", report.Budget)
		}
	}
}

func TestHandler_DisabledMode_Methods_And_FatalReadiness(t *testing.T) {
	cpStore, err := checkpoint.Open(t.TempDir(), nil)
	if err != nil {
		t.Fatalf("checkpoint.Open: %v", err)
	}
	snapStore, err := snapshot.NewStore()
	if err != nil {
		t.Fatalf("snapshot.NewStore: %v", err)
	}

	handler := admin.NewHandler(admin.Config{
		StatusPageEnabled: false,
		SnapshotReader:    snapStore,
		CheckpointReader:  cpStore,
		SchedulerReader:   staticSchedulerReader{stats: scheduler.SchedulerStats{Running: true}},
		RuntimeProvider: func() admin.RuntimeState {
			return admin.RuntimeState{Version: "test", Started: true}
		},
	})

	// Disabled mode returns 404 on HTML routes and /admin/status.json, while /healthz, /readyz, JSON /status work.
	for _, tc := range []struct {
		path   string
		accept string
		want   int
	}{
		{path: "/", want: http.StatusNotFound},
		{path: "/admin", want: http.StatusNotFound},
		{path: "/admin/", want: http.StatusNotFound},
		{path: "/admin/status.json", want: http.StatusNotFound},
		{path: "/status?format=html", want: http.StatusNotFound},
		{path: "/status", accept: "text/html,application/xhtml+xml", want: http.StatusNotFound},
		{path: "/status", accept: "application/json", want: http.StatusOK},
		{path: "/status", want: http.StatusOK},
		{path: "/healthz", want: http.StatusOK},
		{path: "/readyz", want: http.StatusOK},
	} {
		req := httptest.NewRequest(http.MethodGet, tc.path, nil)
		if tc.accept != "" {
			req.Header.Set("Accept", tc.accept)
		}
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		resp := rec.Result()
		assertSecurityHeaders(t, resp)
		_ = resp.Body.Close()
		if resp.StatusCode != tc.want {
			t.Errorf("GET %s (Accept=%q) status = %d, want %d", tc.path, tc.accept, resp.StatusCode, tc.want)
		}
	}

	// Mutating HTTP methods must return 405 Method Not Allowed with Allow: GET, HEAD.
	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete} {
		for _, path := range []string{"/", "/admin", "/status", "/healthz", "/readyz"} {
			req := httptest.NewRequest(method, path, strings.NewReader(`{"x":1}`))
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			resp := rec.Result()
			assertSecurityHeaders(t, resp)
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusMethodNotAllowed {
				t.Errorf("%s %s status = %d, want 405", method, path, resp.StatusCode)
			}
			if allow := resp.Header.Get("Allow"); allow != "GET, HEAD" {
				t.Errorf("%s %s Allow = %q, want %q", method, path, allow, "GET, HEAD")
			}
		}
	}

	// HEAD requests succeed with empty body.
	enabledHandler := admin.NewHandler(admin.Config{
		StatusPageEnabled: true,
		SnapshotReader:    snapStore,
		CheckpointReader:  cpStore,
		SchedulerReader:   staticSchedulerReader{stats: scheduler.SchedulerStats{Running: true}},
		RuntimeProvider: func() admin.RuntimeState {
			return admin.RuntimeState{Version: "test", Started: true}
		},
	})
	for _, path := range []string{"/", "/status", "/healthz", "/readyz"} {
		req := httptest.NewRequest(http.MethodHead, path, nil)
		rec := httptest.NewRecorder()
		enabledHandler.ServeHTTP(rec, req)
		resp := rec.Result()
		assertSecurityHeaders(t, resp)
		body := readAllClose(t, resp)
		if resp.StatusCode != http.StatusOK || len(body) != 0 {
			t.Errorf("HEAD %s = (%d, len=%d), want (200, len=0)", path, resp.StatusCode, len(body))
		}
	}

	// Fatal local failure (closed checkpoint store) causes /readyz to return 503 Service Unavailable.
	if err := cpStore.Close(); err != nil {
		t.Fatalf("cpStore.Close: %v", err)
	}
	req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	rec := httptest.NewRecorder()
	enabledHandler.ServeHTTP(rec, req)
	resp := rec.Result()
	assertSecurityHeaders(t, resp)
	raw := readAllClose(t, resp)
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("GET /readyz with closed store = %d, want 503; body=%s", resp.StatusCode, string(raw))
	}
	var readyBody struct {
		Ready  bool   `json:"ready"`
		Reason string `json:"reason"`
	}
	if err := json.Unmarshal(raw, &readyBody); err != nil {
		t.Fatalf("decode /readyz 503: %v", err)
	}
	if readyBody.Ready || readyBody.Reason != "checkpoint store unavailable" {
		t.Fatalf("unexpected 503 body: %+v", readyBody)
	}
}

func TestHandler_ExportFailures_SelectsLatestByUpdatedAt(t *testing.T) {
	t1 := time.Date(2026, 12, 12, 11, 55, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(t1)

	snapStore, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("snapshot.NewStore: %v", err)
	}

	// Record an older failure whose signal ("logs") and failure class
	// ("partial_rejection") sort earlier than the subsequent failure.
	if err := snapStore.AddCounter(telemetry.NewCounter(
		telemetry.MetricLogsExported,
		telemetry.ScopeGlobal,
		"",
		2,
		telemetry.Attribute{Key: telemetry.AttrComponentType, Value: "otlp_http_log_exporter"},
		telemetry.Attribute{Key: telemetry.AttrErrorType, Value: "partial_rejection"},
	)); err != nil {
		t.Fatalf("AddCounter older failure: %v", err)
	}

	// Advance clock and record a newer failure with alphabetically later class ("timeout").
	clk.Advance(4 * time.Minute)
	if err := snapStore.AddCounter(telemetry.NewCounter(
		telemetry.MetricDataPointsExported,
		telemetry.ScopeGlobal,
		"",
		5,
		telemetry.Attribute{Key: telemetry.AttrComponentType, Value: "otlp_http_metric_exporter"},
		telemetry.Attribute{Key: telemetry.AttrErrorType, Value: "timeout"},
	)); err != nil {
		t.Fatalf("AddCounter newer failure: %v", err)
	}

	handler := admin.NewHandler(admin.Config{
		StatusPageEnabled: true,
		Clock:             clk.Now,
		SnapshotReader:    snapStore,
		SchedulerReader:   staticSchedulerReader{stats: scheduler.SchedulerStats{Running: true}},
		RuntimeProvider: func() admin.RuntimeState {
			return admin.RuntimeState{Version: "test", Started: true}
		},
	})

	// JSON status must report the more recent "timeout" failure class.
	jsonRec := httptest.NewRecorder()
	handler.ServeHTTP(jsonRec, httptest.NewRequest(http.MethodGet, "/status", nil))
	jsonResp := jsonRec.Result()
	jsonBytes := readAllClose(t, jsonResp)
	if jsonResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /status = %d, want 200", jsonResp.StatusCode)
	}
	var report admin.StatusReport
	if err := json.Unmarshal(jsonBytes, &report); err != nil {
		t.Fatalf("decode StatusReport: %v", err)
	}
	if report.ExportFailures.LastFailureClass != admin.FailureTimeout {
		t.Fatalf("JSON last_failure_class = %q, want %q", report.ExportFailures.LastFailureClass, admin.FailureTimeout)
	}

	// HTML status page must also show "timeout" as the last failure class.
	htmlRec := httptest.NewRecorder()
	handler.ServeHTTP(htmlRec, httptest.NewRequest(http.MethodGet, "/", nil))
	htmlResp := htmlRec.Result()
	html := string(readAllClose(t, htmlResp))
	if htmlResp.StatusCode != http.StatusOK {
		t.Fatalf("GET / = %d, want 200", htmlResp.StatusCode)
	}
	if !strings.Contains(html, `class <span class="mono">timeout</span>`) {
		t.Fatalf("HTML missing latest failure class \"timeout\" in summary card:\n%s", html)
	}

	// Equal-timestamp tie-breaking must be deterministic by class name ("partial_rejection" < "timeout").
	tieSnap, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("snapshot.NewStore tie: %v", err)
	}
	for _, tc := range []struct {
		instrument    string
		componentType string
		errorType     string
	}{
		{telemetry.MetricDataPointsExported, "otlp_http_metric_exporter", "timeout"},
		{telemetry.MetricLogsExported, "otlp_http_log_exporter", "partial_rejection"},
	} {
		if err := tieSnap.AddCounter(telemetry.NewCounter(
			tc.instrument,
			telemetry.ScopeGlobal,
			"",
			1,
			telemetry.Attribute{Key: telemetry.AttrComponentType, Value: tc.componentType},
			telemetry.Attribute{Key: telemetry.AttrErrorType, Value: tc.errorType},
		)); err != nil {
			t.Fatalf("AddCounter tie %s/%s: %v", tc.instrument, tc.errorType, err)
		}
	}
	tieReport := admin.BuildStatusReport(admin.Config{
		SnapshotReader: tieSnap,
		Clock:          clk.Now,
	}, clk.Now())
	if tieReport.ExportFailures.LastFailureClass != admin.FailurePartialRejection {
		t.Fatalf("tie-break last_failure_class = %q, want %q", tieReport.ExportFailures.LastFailureClass, admin.FailurePartialRejection)
	}
}

func assertTableScrollRegions(t *testing.T, page string) {
	t.Helper()
	tables, namedTabStops := 0, 0
	walkStatusHTML(t, page, func(el xml.StartElement, parents []xml.StartElement) {
		if el.Name.Local != "table" {
			return
		}
		tables++
		if len(parents) != 0 {
			wrapper := parents[len(parents)-1]
			if htmlAttr(wrapper, "tabindex") == "0" && htmlAttr(wrapper, "role") == "region" &&
				strings.TrimSpace(htmlAttr(wrapper, "aria-label")) != "" {
				namedTabStops++
			}
		}
	})
	if tables == 0 || namedTabStops != tables {
		t.Errorf("status table wrappers: %d of %d are named tab stops, want all", namedTabStops, tables)
	}
}

func assertLandmarksAndDropsTables(t *testing.T, page string) {
	t.Helper()
	main, nav := 0, 0
	navLinks := map[string]bool{}
	dropsTableNames := map[string]int{}
	walkStatusHTML(t, page, func(el xml.StartElement, parents []xml.StartElement) {
		switch el.Name.Local {
		case "main":
			main++
		case "nav":
			nav++
		case "a", "table":
			for _, parent := range parents {
				if el.Name.Local == "a" && parent.Name.Local == "nav" {
					navLinks[htmlAttr(el, "href")] = true
				}
				if el.Name.Local == "table" && parent.Name.Local == "main" {
					dropsTableNames[htmlAttr(el, "aria-label")]++
				}
			}
		}
	})
	if main != 1 || nav != 1 {
		t.Errorf("status landmarks: main=%d, nav=%d; want one of each", main, nav)
	}
	for _, href := range []string{"/healthz", "/readyz", "/status?format=json"} {
		if !navLinks[href] {
			t.Errorf("status navigation lacks a link to %s", href)
		}
	}
	for _, name := range []string{"Export drops by signal and reason", "Cardinality exclusions by entity type", "Pending outbox by stream"} {
		if count := dropsTableNames[name]; count != 1 {
			t.Errorf("main contains %d tables named %q, want one", count, name)
		}
	}
}

func walkStatusHTML(t *testing.T, page string, visit func(xml.StartElement, []xml.StartElement)) {
	t.Helper()
	decoder := xml.NewDecoder(strings.NewReader(page))
	decoder.Strict = false
	decoder.AutoClose = xml.HTMLAutoClose
	decoder.Entity = xml.HTMLEntity
	var parents []xml.StartElement
	for {
		tok, err := decoder.Token()
		if errors.Is(err, io.EOF) {
			return
		}
		if err != nil {
			t.Fatalf("parse status HTML: %v", err)
		}
		switch el := tok.(type) {
		case xml.StartElement:
			visit(el, parents)
			parents = append(parents, el.Copy())
		case xml.EndElement:
			parents = parents[:len(parents)-1]
		}
	}
}

func htmlAttr(el xml.StartElement, name string) string {
	for _, attr := range el.Attr {
		if attr.Name.Local == name {
			return attr.Value
		}
	}
	return ""
}

func readAllClose(t *testing.T, resp *http.Response) []byte {
	t.Helper()
	defer func() { _ = resp.Body.Close() }()
	var buf strings.Builder
	b := make([]byte, 4096)
	for {
		n, err := resp.Body.Read(b)
		if n > 0 {
			buf.Write(b[:n])
		}
		if err != nil {
			break
		}
	}
	return []byte(buf.String())
}

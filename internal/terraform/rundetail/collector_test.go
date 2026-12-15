package rundetail_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/rknightion/hcp2otel/internal/checkpoint"
	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/otlp"
	"github.com/rknightion/hcp2otel/internal/promexporter"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/fixture"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
	"github.com/rknightion/hcp2otel/internal/terraform/rundetail"
	"github.com/rknightion/hcp2otel/internal/terraform/runs"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

type recordingLogSink struct {
	mu     sync.Mutex
	events []otlp.LogEvent
}

func (s *recordingLogSink) ExportLogs(_ context.Context, events []otlp.LogEvent) (otlp.LogExportResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, ev := range events {
		clean, err := otlp.SanitizeLogEvent(ev, ev.ObservedTime)
		if err != nil {
			return otlp.LogExportResult{Status: otlp.LogDeliveryFailed, Submitted: len(events)}, err
		}
		s.events = append(s.events, clean)
	}
	return otlp.LogExportResult{
		Status:    otlp.LogDeliveryAccepted,
		Submitted: len(events),
		Accepted:  len(events),
	}, nil
}

func (s *recordingLogSink) Flush(context.Context) error    { return nil }
func (s *recordingLogSink) Shutdown(context.Context) error { return nil }

func (s *recordingLogSink) snapshot() []otlp.LogEvent {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.events)
}

type staticInventoryProvider struct {
	snaps map[string]inventory.OrgInventory
}

func (p *staticInventoryProvider) Snapshot(orgName string) (inventory.OrgInventory, bool) {
	s, ok := p.snaps[orgName]
	if !ok {
		return inventory.OrgInventory{}, false
	}
	return s.Clone(), true
}

func newTestClient(t *testing.T, origin, orgName string, clk *scheduler.FakeClock) *transport.Client {
	t.Helper()
	c, err := transport.NewClient(transport.ClientConfig{
		Origin:       origin,
		Organization: orgName,
		Principal:    "test-rundetail-reader",
		AuthScope:    transport.AuthScopeAPI,
		Token:        config.NewSecret("synthetic-rundetail-token"),
		Clock:        clk,
		Sleep:        clk.Sleep,
		Retry: transport.RetryPolicy{
			MaxAttempts:       1,
			DisableRetryOn429: true,
		},
	})
	if err != nil {
		t.Fatalf("NewClient(%s): %v", orgName, err)
	}
	return c
}

func newExtendedStore(t *testing.T, clk *scheduler.FakeClock) (*snapshot.Store, *telemetry.Catalogue) {
	t.Helper()
	cat, err := rundetail.ExtendCatalogue(telemetry.DefaultCatalogue())
	if err != nil {
		t.Fatalf("ExtendCatalogue: %v", err)
	}
	store, err := snapshot.NewStore(
		snapshot.WithCatalogue(cat),
		snapshot.WithClock(clk.Now),
	)
	if err != nil {
		t.Fatalf("snapshot.NewStore: %v", err)
	}
	return store, cat
}

func openTestCheckpoints(t *testing.T, clk *scheduler.FakeClock) *checkpoint.Store {
	t.Helper()
	st, err := checkpoint.Open(t.TempDir(), &checkpoint.Options{Clock: clk.Now})
	if err != nil {
		t.Fatalf("checkpoint.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func buildTestInventory(t *testing.T, orgName, orgID, host string, wsToProj map[string]string, limit int) inventory.OrgInventory {
	t.Helper()
	wsIDs := make([]string, 0, len(wsToProj))
	workspaces := make(map[string]inventory.WorkspaceRecord, len(wsToProj))
	for wsID, projID := range wsToProj {
		wsIDs = append(wsIDs, wsID)
		workspaces[wsID] = inventory.WorkspaceRecord{ID: wsID, ProjectID: projID}
	}
	slices.Sort(wsIDs)
	admitter, err := telemetry.NewEntityAdmitter(limit)
	if err != nil {
		t.Fatalf("NewEntityAdmitter: %v", err)
	}
	adm, err := admitter.Admit(orgID, wsIDs)
	if err != nil {
		t.Fatalf("Admit: %v", err)
	}
	return inventory.OrgInventory{
		OrganizationName: orgName,
		OrganizationID:   orgID,
		Host:             host,
		Workspaces:       workspaces,
		Admission:        adm,
	}
}

func mustHost(t *testing.T, rawURL string) string {
	t.Helper()
	u, err := url.Parse(rawURL)
	if err != nil || u.Host == "" {
		t.Fatalf("invalid URL %q: %v", rawURL, err)
	}
	return u.Host
}

type routeResponse struct {
	status int
	body   map[string]any
}

func startMockMetadataServer(t *testing.T, handler func(path string) routeResponse) (*httptest.Server, *[]string, *sync.Mutex) {
	t.Helper()
	var mu sync.Mutex
	var paths []string
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		paths = append(paths, r.URL.Path)
		mu.Unlock()
		res := handler(r.URL.Path)
		if res.status == 0 {
			res.status = http.StatusOK
		}
		w.Header().Set("Content-Type", "application/vnd.api+json")
		w.WriteHeader(res.status)
		if res.body != nil {
			_ = json.NewEncoder(w).Encode(res.body)
		} else {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"errors": []map[string]any{{"status": res.status, "title": http.StatusText(res.status)}},
			})
		}
	}))
	t.Cleanup(ts.Close)
	return ts, &paths, &mu
}

func counterSum(view *snapshot.ReadView, instrument string, scope telemetry.Scope, matchAttrs map[string]string) (float64, bool) {
	var total float64
	found := false
	for _, cp := range view.Counters {
		obs := cp.Observation
		if obs.Instrument != instrument || obs.Scope != scope {
			continue
		}
		if matchesAllAttrs(obs.Attributes, matchAttrs) {
			total += obs.Value
			found = true
		}
	}
	return total, found
}

func histogramByAttrs(view *snapshot.ReadView, instrument string, matchAttrs map[string]string) (*telemetry.HistogramValue, bool) {
	for _, hp := range view.Histograms {
		obs := hp.Observation
		if obs.Instrument != instrument || obs.Scope != telemetry.ScopeOrganization {
			continue
		}
		if matchesAllAttrs(obs.Attributes, matchAttrs) {
			return obs.Histogram, true
		}
	}
	return nil, false
}

func matchesAllAttrs(attrs []telemetry.Attribute, want map[string]string) bool {
	if len(want) == 0 {
		return true
	}
	have := make(map[string]string, len(attrs))
	for _, a := range attrs {
		have[a.Key] = a.Value
	}
	for k, v := range want {
		if have[k] != v {
			return false
		}
	}
	return true
}

func TestExtendCatalogueAndPrometheusCompatibility(t *testing.T) {
	cat, err := rundetail.ExtendCatalogue(nil)
	if err != nil {
		t.Fatalf("ExtendCatalogue(nil): %v", err)
	}
	// Idempotent when called again on an already-extended catalogue.
	cat2, err := rundetail.ExtendCatalogue(cat)
	if err != nil {
		t.Fatalf("ExtendCatalogue(cat): %v", err)
	}
	if len(cat2.Instruments()) != len(cat.Instruments()) {
		t.Fatalf("expected idempotent ExtendCatalogue, got %d vs %d", len(cat2.Instruments()), len(cat.Instruments()))
	}

	for _, inst := range rundetail.ExtraInstruments() {
		got, ok := cat.Lookup(inst.Name)
		if !ok {
			t.Fatalf("extended catalogue missing %q", inst.Name)
		}
		for _, dim := range got.Dimensions {
			if telemetry.IsForbiddenAttributeKey(dim.Key) {
				t.Fatalf("instrument %q uses forbidden dimension key %q", got.Name, dim.Key)
			}
			if dim.Kind != telemetry.DimensionEnum {
				t.Fatalf("instrument %q dimension %q has kind %q, want enum", got.Name, dim.Key, dim.Kind)
			}
		}
	}

	report, err := cat.EstimateSeries(telemetry.DefaultBudgetProfile())
	if err != nil {
		t.Fatalf("EstimateSeries: %v", err)
	}
	if report.TotalSeries <= 0 {
		t.Fatalf("expected positive series budget, got %d", report.TotalSeries)
	}

	clk := scheduler.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	store, _ := newExtendedStore(t, clk)
	promCol, err := promexporter.NewCollector(store)
	if err != nil {
		t.Fatalf("promexporter.NewCollector with extended catalogue: %v", err)
	}
	reg := prometheus.NewRegistry()
	if err := reg.Register(promCol); err != nil {
		t.Fatalf("register prometheus collector: %v", err)
	}
	if _, err := reg.Gather(); err != nil {
		t.Fatalf("gather prometheus metrics: %v", err)
	}
}

func TestContentAndDownloadPathGuard(t *testing.T) {
	allowed := []string{
		"/api/v2/plans/plan-synth-01",
		"/api/v2/applies/apply-synth-01",
		"/api/v2/configuration-versions/cv-synth-01",
	}
	for _, p := range allowed {
		if err := rundetail.ValidateApprovedMetadataPath(p); err != nil {
			t.Errorf("expected %q to be approved, got %v", p, err)
		}
	}

	forbidden := []string{
		"",
		" /api/v2/plans/plan-synth-01",
		"https://example.invalid/logs/123",
		"/api/v2/plans/plan-synth-01/json-output",
		"/api/v2/plans/plan-synth-01/json-output-redacted",
		"/api/v2/plans/plan-synth-01/json-schema",
		"/api/v2/runs/run-synth-01/plan/json-output",
		"/api/v2/applies/apply-synth-01/errored-state",
		"/api/v2/configuration-versions/cv-synth-01/download",
		"/api/v2/runs/run-synth-01/configuration-version/download",
		"/api/v2/configuration-versions/cv-synth-01/ingress-attributes",
		"/api/v2/configuration-versions/cv-synth-01/upload-url",
		"/api/v2/plans/plan-synth-01/log-read-url",
		"/api/v2/runs/run-synth-01",
		"/api/v2/organizations/example/runs",
	}
	for _, p := range forbidden {
		if err := rundetail.ValidateApprovedMetadataPath(p); !errors.Is(err, rundetail.ErrExcludedContentPath) {
			t.Errorf("expected ErrExcludedContentPath for %q, got %v", p, err)
		}
	}

	if _, err := rundetail.PlanPath("bad/id"); err == nil {
		t.Fatal("expected error for invalid plan ID containing slash")
	}
	if _, err := rundetail.ApplyPath(".."); err == nil {
		t.Fatal("expected error for invalid apply ID '..'")
	}
	if _, err := rundetail.ConfigVersionPath(""); err == nil {
		t.Fatal("expected error for empty configuration version ID")
	}
}

func TestIntegrationWithRunsObserverAndFixtureServer(t *testing.T) {
	baseTime := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(baseTime)

	srv, ts, err := fixture.StartTestServer(fixture.Options{
		Clock:       clk,
		RequireAuth: true,
		ValidTokens: []string{"synthetic-rundetail-token"},
	})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	defer ts.Close()

	store, cat := newExtendedStore(t, clk)
	cp := openTestCheckpoints(t, clk)
	logSink := &recordingLogSink{}

	host := mustHost(t, ts.URL)
	inv := buildTestInventory(t, "example-org", "org-example-01", host, map[string]string{
		"ws-ex-01":  "prj-ex-01",
		"ws-ex-02":  "prj-ex-01",
		"ws-ex-03":  "prj-ex-02",
		"ws-ex-04":  "prj-ex-02",
		"ws-ex-05":  "prj-ex-02",
		"ws-sbx-01": "prj-ex-03",
	}, 100)
	invProv := &staticInventoryProvider{snaps: map[string]inventory.OrgInventory{"example-org": inv}}

	var hints int
	detailCol, err := rundetail.NewCollector(rundetail.Config{
		Writer:      store,
		Checkpoints: cp,
		Inventory:   invProv,
		Catalogue:   cat,
		LogSink:     logSink,
		OnQueueActivity: func(org config.OrganizationConfig, part snapshot.PartitionKey) {
			hints++
			if part.Collector != "run_details" {
				t.Errorf("unexpected partition collector %q", part.Collector)
			}
		},
		Clock: clk.Now,
	})
	if err != nil {
		t.Fatalf("rundetail.NewCollector: %v", err)
	}

	runsCol, err := runs.NewCollector(runs.Config{
		Writer:          store,
		Checkpoints:     cp,
		Inventory:       invProv,
		Catalogue:       cat,
		InitialLookback: 4 * time.Hour,
		Observers:       []runs.ChangeObserver{detailCol},
		Clock:           clk.Now,
	})
	if err != nil {
		t.Fatalf("runs.NewCollector: %v", err)
	}

	org := config.OrganizationConfig{
		Name:   "example-org",
		ID:     "org-example-01",
		APIURL: ts.URL,
	}
	client := newTestClient(t, ts.URL, org.Name, clk)

	// runs.Collect scans fixture runs and notifies rundetail via ChangeObserver.
	runRes, err := runsCol.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("runs.Collect: %v", err)
	}
	if len(runRes.ChangedRuns) == 0 {
		t.Fatal("expected changed runs from fixture server")
	}
	if hints == 0 {
		t.Fatal("expected OnQueueActivity hint when runs changed")
	}
	if got := detailCol.PendingCount(org); got != len(runRes.ChangedRuns) {
		t.Fatalf("PendingCount = %d, want %d", got, len(runRes.ChangedRuns))
	}

	// Verify OnRunsChanged made zero plan/apply/cv HTTP requests inline.
	for _, rec := range srv.Accounting().Snapshot().History {
		if strings.HasPrefix(rec.Path, "/api/v2/plans/") ||
			strings.HasPrefix(rec.Path, "/api/v2/applies/") ||
			strings.HasPrefix(rec.Path, "/api/v2/configuration-versions/") {
			t.Fatalf("unexpected inline HTTP request during OnRunsChanged: %s", rec.Path)
		}
	}

	// Now execute the ClassDetail scheduler job.
	job := detailCol.Job(org, client, rundetail.WithJobMaxJitter(scheduler.NoJitter))
	if job.Class != scheduler.ClassDetail {
		t.Fatalf("job.Class = %q, want %q", job.Class, scheduler.ClassDetail)
	}
	if err := job.Run(context.Background(), scheduler.RunContext{Clock: clk}); err != nil {
		t.Fatalf("job.Run: %v", err)
	}
	if got := detailCol.PendingCount(org); got != 0 {
		t.Fatalf("PendingCount after job.Run = %d, want 0", got)
	}

	// Verify deduplication across runs sharing plan-ex-01 and cv-ex-01, and
	// zero content/download requests.
	reqCounts := make(map[string]int)
	for _, rec := range srv.Accounting().Snapshot().History {
		reqCounts[rec.Path]++
		for _, forbidden := range []string{"download", "json-output", "json-schema", "errored-state", "ingress-attributes", "upload-url", "log-read-url"} {
			if strings.Contains(rec.Path, forbidden) {
				t.Fatalf("forbidden content/download path requested: %s", rec.Path)
			}
		}
	}
	if reqCounts["/api/v2/plans/plan-ex-01"] != 1 {
		t.Fatalf("expected plan-ex-01 fetched once despite 4 runs referencing it, got %d", reqCounts["/api/v2/plans/plan-ex-01"])
	}
	if reqCounts["/api/v2/configuration-versions/cv-ex-01"] != 1 {
		t.Fatalf("expected cv-ex-01 fetched once despite 5 runs referencing it, got %d", reqCounts["/api/v2/configuration-versions/cv-ex-01"])
	}
	if reqCounts["/api/v2/applies/apply-ex-01"] != 1 {
		t.Fatalf("expected apply-ex-01 fetched once, got %d", reqCounts["/api/v2/applies/apply-ex-01"])
	}

	view := store.Read()
	// Fixture plans: plan-ex-01 (finished, +2 add, +1 chg), plan-ex-02 (running), plan-ex-03 (finished, +1 add).
	if v, ok := counterSum(view, rundetail.MetricPlanCount, telemetry.ScopeOrganization, map[string]string{
		telemetry.AttrStatus:     "finished",
		rundetail.AttrHasChanges: "true",
	}); !ok || v != 2 {
		t.Fatalf("finished plan count = %v (ok=%v), want 2", v, ok)
	}
	if v, ok := counterSum(view, rundetail.MetricPlanCount, telemetry.ScopeOrganization, map[string]string{
		telemetry.AttrStatus:     "running",
		rundetail.AttrHasChanges: "false",
	}); !ok || v != 1 {
		t.Fatalf("running plan count = %v (ok=%v), want 1", v, ok)
	}
	if v, ok := counterSum(view, rundetail.MetricPlanResourceChanges, telemetry.ScopeOrganization, map[string]string{
		rundetail.AttrChangeType: "addition",
	}); !ok || v != 3 {
		t.Fatalf("planned additions = %v (ok=%v), want 3", v, ok)
	}
	if v, ok := counterSum(view, rundetail.MetricPlanResourceChanges, telemetry.ScopeOrganization, map[string]string{
		rundetail.AttrChangeType: "change",
	}); !ok || v != 1 {
		t.Fatalf("planned changes = %v (ok=%v), want 1", v, ok)
	}

	// Apply: apply-ex-01 (finished, +2 add, +1 chg, execution=340s, total=340s).
	if v, ok := counterSum(view, rundetail.MetricApplyCount, telemetry.ScopeOrganization, map[string]string{
		telemetry.AttrStatus: "finished",
	}); !ok || v != 1 {
		t.Fatalf("finished apply count = %v (ok=%v), want 1", v, ok)
	}
	if v, ok := counterSum(view, rundetail.MetricApplyResourceChanges, telemetry.ScopeOrganization, map[string]string{
		rundetail.AttrChangeType: "addition",
	}); !ok || v != 2 {
		t.Fatalf("applied additions = %v (ok=%v), want 2", v, ok)
	}
	applyExec, ok := histogramByAttrs(view, rundetail.MetricApplyDuration, map[string]string{
		telemetry.AttrPhase:  "execution",
		telemetry.AttrStatus: "finished",
	})
	if !ok || applyExec.Count != 1 || applyExec.Sum != 340 {
		t.Fatalf("apply execution histogram = %+v (ok=%v), want count=1 sum=340", applyExec, ok)
	}

	// Config versions: cv-ex-01 (github/uploaded), cv-ex-02 (tfe-api/uploaded).
	if v, ok := counterSum(view, rundetail.MetricConfigVersionCount, telemetry.ScopeOrganization, map[string]string{
		rundetail.AttrSource: "github",
		telemetry.AttrStatus: "uploaded",
	}); !ok || v != 1 {
		t.Fatalf("cv github/uploaded = %v (ok=%v), want 1", v, ok)
	}

	// Restart a new rundetail.Collector with the SAME checkpoint store and feed
	// the same terminal runs again: terminal entities must NOT be re-fetched.
	beforeCount := len(srv.Accounting().Snapshot().History)
	restartedCol, err := rundetail.NewCollector(rundetail.Config{
		Writer:      store,
		Checkpoints: cp,
		Inventory:   invProv,
		Catalogue:   cat,
		Clock:       clk.Now,
	})
	if err != nil {
		t.Fatalf("restarted NewCollector: %v", err)
	}
	termOnly := make([]runs.ChangedRun, 0)
	for _, ch := range runRes.ChangedRuns {
		if ch.Run.Terminal {
			termOnly = append(termOnly, ch)
		}
	}
	if _, err := restartedCol.EnrichChanges(context.Background(), org, client, termOnly); err != nil {
		t.Fatalf("restarted EnrichChanges: %v", err)
	}
	if afterCount := len(srv.Accounting().Snapshot().History); afterCount != beforeCount {
		t.Fatalf("expected 0 HTTP requests for already-terminal entities after restart, got %d new requests", afterCount-beforeCount)
	}

	if len(logSink.snapshot()) == 0 {
		t.Fatal("expected structured log events recorded in LogSink")
	}
}

func TestEdgeCasesLifecycleErrorsUploadFailuresAndExclusions(t *testing.T) {
	baseTime := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(baseTime)

	// Mutable mock responses to simulate non-terminal -> terminal transitions
	// and transient -> recovered retries.
	var mu sync.Mutex
	plan1Status := "running"
	plan1CallCount := 0
	applyErrCalls := 0

	ts, reqPaths, pathsMu := startMockMetadataServer(t, func(path string) routeResponse {
		mu.Lock()
		defer mu.Unlock()

		switch path {
		case "/api/v2/plans/plan-trans-01":
			plan1CallCount++
			if plan1Status == "running" {
				return routeResponse{
					status: http.StatusOK,
					body: map[string]any{
						"data": map[string]any{
							"id":   "plan-trans-01",
							"type": "plans",
							"attributes": map[string]any{
								"status":       "running",
								"has-changes":  false,
								"log-read-url": "https://logs.example.invalid/secret-plan-log?token=abc",
								"status-timestamps": map[string]any{
									"queued-at":  "2026-12-12T11:50:00Z",
									"started-at": "2026-12-12T11:50:10Z",
								},
							},
							"links": map[string]any{
								"json-output": "/api/v2/plans/plan-trans-01/json-output",
							},
						},
					},
				}
			}
			return routeResponse{
				status: http.StatusOK,
				body: map[string]any{
					"data": map[string]any{
						"id":   "plan-trans-01",
						"type": "plans",
						"attributes": map[string]any{
							"status":                "finished",
							"has-changes":           true,
							"resource-additions":    3,
							"resource-changes":      2,
							"resource-destructions": 1,
							"resource-imports":      4,
							"log-read-url":          "https://logs.example.invalid/secret-plan-log?token=abc",
							"status-timestamps": map[string]any{
								"queued-at":   "2026-12-12T11:50:00Z",
								"started-at":  "2026-12-12T11:50:10Z",
								"finished-at": "2026-12-12T11:51:00Z",
							},
						},
					},
				},
			}

		case "/api/v2/plans/plan-noop-01":
			return routeResponse{
				status: http.StatusOK,
				body: map[string]any{
					"data": map[string]any{
						"id":   "plan-noop-01",
						"type": "plans",
						"attributes": map[string]any{
							"status":                "finished",
							"has-changes":           false,
							"resource-additions":    0,
							"resource-changes":      0,
							"resource-destructions": 0,
							"resource-imports":      0,
							"status-timestamps": map[string]any{
								"queued-at":   "2026-12-12T11:40:00Z",
								"started-at":  "2026-12-12T11:40:05Z",
								"finished-at": "2026-12-12T11:40:25Z",
							},
						},
					},
				},
			}

		case "/api/v2/plans/plan-errored-01":
			// Errored plan with null resource counts and out-of-order timestamps
			// (errored-at before started-at) -> must omit reversed execution/total
			// durations and omit null counts (never fabricate zeros).
			return routeResponse{
				status: http.StatusOK,
				body: map[string]any{
					"data": map[string]any{
						"id":   "plan-errored-01",
						"type": "plans",
						"attributes": map[string]any{
							"status":                "errored",
							"has-changes":           false,
							"resource-additions":    nil,
							"resource-changes":      nil,
							"resource-destructions": nil,
							"resource-imports":      nil,
							"status-timestamps": map[string]any{
								"queued-at":  "2026-12-12T11:30:00Z",
								"started-at": "2026-12-12T11:30:20Z",
								"errored-at": "2026-12-12T11:30:10Z",
							},
						},
					},
				},
			}

		case "/api/v2/applies/apply-errored-01":
			applyErrCalls++
			if applyErrCalls == 1 {
				return routeResponse{status: http.StatusServiceUnavailable}
			}
			return routeResponse{
				status: http.StatusOK,
				body: map[string]any{
					"data": map[string]any{
						"id":   "apply-errored-01",
						"type": "applies",
						"attributes": map[string]any{
							"status":                "errored",
							"resource-additions":    1,
							"resource-changes":      0,
							"resource-destructions": 2,
							"resource-imports":      0,
							"log-read-url":          "https://logs.example.invalid/apply-err",
							"status-timestamps": map[string]any{
								"queued-at":  "2026-12-12T11:31:00Z",
								"started-at": "2026-12-12T11:31:08Z",
								"errored-at": "2026-12-12T11:31:38Z",
							},
						},
					},
				},
			}

		case "/api/v2/configuration-versions/cv-fail-01":
			return routeResponse{
				status: http.StatusOK,
				body: map[string]any{
					"data": map[string]any{
						"id":   "cv-fail-01",
						"type": "configuration-versions",
						"attributes": map[string]any{
							"status":          "errored",
							"source":          "github",
							"speculative":     false,
							"auto-queue-runs": true,
							"error":           "vcs_ingress_error",
							"error-message":   "Failed to clone git repository https://tok-secret@vcs.example.invalid/org/repo.git for ops@example.invalid",
							"upload-url":      "https://archivist.example.invalid/upload/secret-tar",
							"status-timestamps": map[string]any{
								"fetching-at": "2026-12-12T11:29:00Z",
								"errored-at":  "2026-12-12T11:29:15Z",
							},
						},
						"links": map[string]any{
							"download": "/api/v2/configuration-versions/cv-fail-01/download",
						},
					},
				},
			}

		case "/api/v2/plans/plan-refresh-01":
			return routeResponse{
				status: http.StatusOK,
				body: map[string]any{
					"data": map[string]any{
						"id":   "plan-refresh-01",
						"type": "plans",
						"attributes": map[string]any{
							"status":                "finished",
							"has-changes":           true,
							"resource-additions":    0,
							"resource-changes":      2,
							"resource-destructions": 0,
							"resource-imports":      0,
						},
					},
				},
			}

		case "/api/v2/applies/apply-refresh-01":
			return routeResponse{
				status: http.StatusOK,
				body: map[string]any{
					"data": map[string]any{
						"id":   "apply-refresh-01",
						"type": "applies",
						"attributes": map[string]any{
							"status":                "finished",
							"resource-additions":    0,
							"resource-changes":      2,
							"resource-destructions": 0,
							"resource-imports":      0,
						},
					},
				},
			}

		case "/api/v2/plans/plan-destroy-01":
			return routeResponse{
				status: http.StatusOK,
				body: map[string]any{
					"data": map[string]any{
						"id":   "plan-destroy-01",
						"type": "plans",
						"attributes": map[string]any{
							"status":                "finished",
							"has-changes":           true,
							"resource-additions":    0,
							"resource-changes":      0,
							"resource-destructions": 3,
							"resource-imports":      0,
						},
					},
				},
			}

		case "/api/v2/applies/apply-destroy-01":
			return routeResponse{
				status: http.StatusOK,
				body: map[string]any{
					"data": map[string]any{
						"id":   "apply-destroy-01",
						"type": "applies",
						"attributes": map[string]any{
							"status":                "finished",
							"resource-additions":    0,
							"resource-changes":      0,
							"resource-destructions": 3,
							"resource-imports":      0,
						},
					},
				},
			}

		case "/api/v2/plans/plan-denied-01":
			return routeResponse{status: http.StatusForbidden}

		case "/api/v2/applies/apply-absent-01":
			return routeResponse{status: http.StatusNotFound}

		case "/api/v2/plans/plan-transient-only":
			return routeResponse{status: http.StatusServiceUnavailable}

		default:
			return routeResponse{status: http.StatusNotFound}
		}
	})

	store, cat := newExtendedStore(t, clk)
	cp := openTestCheckpoints(t, clk)
	logSink := &recordingLogSink{}

	col, err := rundetail.NewCollector(rundetail.Config{
		Writer:          store,
		Checkpoints:     cp,
		Catalogue:       cat,
		LogSink:         logSink,
		EmitOutboxLogs:  true,
		MaxBatchPerTick: 10,
		Clock:           clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "synth-org", ID: "org-synth-01", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.Name, clk)

	// 1) Non-terminal plan fetched twice while still "running" -> counted once.
	_, err = col.EnrichChanges(context.Background(), org, client, []runs.ChangedRun{
		{
			Kind: runs.ChangeDiscovered,
			Run: runs.RunRecord{
				ID:             "run-trans-01",
				OrganizationID: org.ID,
				WorkspaceID:    "ws-synth-01",
				ProjectID:      "prj-synth-01",
				Status:         "planning",
				PlanID:         "plan-trans-01",
			},
		},
	})
	if err != nil {
		t.Fatalf("step 1 EnrichChanges: %v", err)
	}
	_, err = col.EnrichChanges(context.Background(), org, client, []runs.ChangedRun{
		{
			Kind: runs.ChangeTransition,
			Run: runs.RunRecord{
				ID:             "run-trans-01",
				OrganizationID: org.ID,
				WorkspaceID:    "ws-synth-01",
				ProjectID:      "prj-synth-01",
				Status:         "post_plan_running",
				PlanID:         "plan-trans-01",
			},
		},
	})
	if err != nil {
		t.Fatalf("step 2 EnrichChanges: %v", err)
	}

	// Transition plan-trans-01 to finished, then enrich again -> becomes terminal.
	mu.Lock()
	plan1Status = "finished"
	mu.Unlock()

	_, err = col.EnrichChanges(context.Background(), org, client, []runs.ChangedRun{
		{
			Kind: runs.ChangeCompleted,
			Run: runs.RunRecord{
				ID:             "run-trans-01",
				OrganizationID: org.ID,
				WorkspaceID:    "ws-synth-01",
				ProjectID:      "prj-synth-01",
				Status:         "planned_and_finished",
				Terminal:       true,
				PlanID:         "plan-trans-01",
			},
		},
	})
	if err != nil {
		t.Fatalf("step 3 EnrichChanges: %v", err)
	}

	// Another run referencing plan-trans-01 must NOT re-fetch it now that it is terminal.
	mu.Lock()
	callsBefore := plan1CallCount
	mu.Unlock()
	_, err = col.EnrichChanges(context.Background(), org, client, []runs.ChangedRun{
		{
			Kind: runs.ChangeCompleted,
			Run: runs.RunRecord{
				ID:             "run-trans-02",
				OrganizationID: org.ID,
				WorkspaceID:    "ws-synth-01",
				ProjectID:      "prj-synth-01",
				Status:         "applied",
				Terminal:       true,
				PlanID:         "plan-trans-01",
			},
		},
	})
	if err != nil {
		t.Fatalf("step 4 EnrichChanges: %v", err)
	}
	mu.Lock()
	callsAfter := plan1CallCount
	mu.Unlock()
	if callsAfter != callsBefore {
		t.Fatalf("expected terminal plan-trans-01 not re-fetched, calls went %d -> %d", callsBefore, callsAfter)
	}

	// 2) Plan-only no-op + refresh-only/destroy/missing relationships + errored plan/cv/apply with transient 503.
	res, err := col.EnrichChanges(context.Background(), org, client, []runs.ChangedRun{
		{
			Kind: runs.ChangeCompleted,
			Run: runs.RunRecord{
				ID:             "run-noop-01",
				OrganizationID: org.ID,
				WorkspaceID:    "ws-synth-01",
				ProjectID:      "prj-synth-01",
				PlanOnly:       true,
				Status:         "planned_and_finished",
				Terminal:       true,
				PlanID:         "plan-noop-01",
				// No ApplyID, no ConfigurationVersionID.
			},
		},
		{
			Kind: runs.ChangeCompleted,
			Run: runs.RunRecord{
				ID:                     "run-err-01",
				OrganizationID:         org.ID,
				WorkspaceID:            "ws-synth-02",
				ProjectID:              "prj-synth-01",
				IsDestroy:              true,
				Status:                 "errored",
				Terminal:               true,
				PlanID:                 "plan-errored-01",
				ApplyID:                "apply-errored-01", // 1st call returns 503 transient!
				ConfigurationVersionID: "cv-fail-01",
			},
		},
		{
			Kind: runs.ChangeCompleted,
			Run: runs.RunRecord{
				ID:             "run-missing-rels",
				OrganizationID: org.ID,
				WorkspaceID:    "ws-synth-03",
				ProjectID:      "prj-synth-01",
				Status:         "canceled",
				Terminal:       true,
			},
		},
	})
	if err == nil {
		t.Fatal("expected transient 503 error from apply-errored-01 on first pass")
	}
	if res.Coverage != snapshot.CoveragePartial {
		t.Fatalf("expected CoveragePartial when plan/cv succeeded and apply failed transiently, got %q", res.Coverage)
	}
	if res.TransientErrorCount != 1 {
		t.Fatalf("TransientErrorCount = %d, want 1", res.TransientErrorCount)
	}
	// run-err-01 must still be preserved in the pending queue for retry!
	if got := col.PendingCount(org); got != 1 {
		t.Fatalf("PendingCount after transient failure = %d, want 1", got)
	}

	// Retry tick: plan-errored-01 and cv-fail-01 are already terminal (must not
	// be double-counted), while apply-errored-01 now succeeds!
	res2, err := col.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("retry Collect: %v", err)
	}
	if res2.Coverage != snapshot.CoverageHealthy {
		t.Fatalf("retry Coverage = %q, want healthy", res2.Coverage)
	}
	if got := col.PendingCount(org); got != 0 {
		t.Fatalf("PendingCount after retry = %d, want 0", got)
	}

	// 2b) Refresh-only and Destroy runs.
	refDestroyRes, err := col.EnrichChanges(context.Background(), org, client, []runs.ChangedRun{
		{
			Kind: runs.ChangeCompleted,
			Run: runs.RunRecord{
				ID:             "run-refresh-01",
				OrganizationID: org.ID,
				WorkspaceID:    "ws-synth-01",
				ProjectID:      "prj-synth-01",
				RefreshOnly:    true,
				Status:         "applied",
				Terminal:       true,
				PlanID:         "plan-refresh-01",
				ApplyID:        "apply-refresh-01",
			},
		},
		{
			Kind: runs.ChangeCompleted,
			Run: runs.RunRecord{
				ID:             "run-destroy-01",
				OrganizationID: org.ID,
				WorkspaceID:    "ws-synth-02",
				ProjectID:      "prj-synth-01",
				IsDestroy:      true,
				Status:         "applied",
				Terminal:       true,
				PlanID:         "plan-destroy-01",
				ApplyID:        "apply-destroy-01",
			},
		},
	})
	if err != nil {
		t.Fatalf("refresh/destroy EnrichChanges: %v", err)
	}
	if refDestroyRes.Coverage != snapshot.CoverageHealthy {
		t.Fatalf("refresh/destroy Coverage = %q, want healthy", refDestroyRes.Coverage)
	}

	// 3) 403 denied and 404 absent: no fabricated zeros, partial/denied coverage.
	deniedRes, err := col.EnrichChanges(context.Background(), org, client, []runs.ChangedRun{
		{
			Kind: runs.ChangeCompleted,
			Run: runs.RunRecord{
				ID:             "run-denied-01",
				OrganizationID: org.ID,
				WorkspaceID:    "ws-synth-04",
				PlanID:         "plan-denied-01",
				ApplyID:        "apply-absent-01",
			},
		},
	})
	if err != nil {
		t.Fatalf("denied/absent EnrichChanges returned unexpected error: %v", err)
	}
	if deniedRes.Coverage != snapshot.CoverageDenied {
		t.Fatalf("expected CoverageDenied when all reads failed with 403/404, got %q", deniedRes.Coverage)
	}
	if deniedRes.DeniedCount != 1 || deniedRes.AbsentCount != 1 {
		t.Fatalf("expected DeniedCount=1 AbsentCount=1, got denied=%d absent=%d", deniedRes.DeniedCount, deniedRes.AbsentCount)
	}

	// 3b) All-404 absent only -> CoveragePartial (incomplete), no fabricated zeros.
	absentOnlyRes, err := col.EnrichChanges(context.Background(), org, client, []runs.ChangedRun{
		{
			Kind: runs.ChangeCompleted,
			Run: runs.RunRecord{
				ID:             "run-absent-only",
				OrganizationID: org.ID,
				WorkspaceID:    "ws-synth-05",
				ApplyID:        "apply-absent-01",
			},
		},
	})
	if err != nil {
		t.Fatalf("absent-only EnrichChanges returned unexpected error: %v", err)
	}
	if absentOnlyRes.Coverage != snapshot.CoveragePartial || absentOnlyRes.AbsentCount != 1 {
		t.Fatalf("expected CoveragePartial/AbsentCount=1, got %+v", absentOnlyRes)
	}

	// 3c) All-503 transient failure -> CoverageUnavailable, run preserved in queue.
	unavailRes, err := col.EnrichChanges(context.Background(), org, client, []runs.ChangedRun{
		{
			Kind: runs.ChangeCompleted,
			Run: runs.RunRecord{
				ID:             "run-transient-only",
				OrganizationID: org.ID,
				WorkspaceID:    "ws-synth-06",
				PlanID:         "plan-transient-only",
			},
		},
	})
	if err == nil {
		t.Fatal("expected error for transient-only 503 failure")
	}
	if unavailRes.Coverage != snapshot.CoverageUnavailable || col.PendingCount(org) != 1 {
		t.Fatalf("expected CoverageUnavailable and PendingCount=1, got cov=%q pending=%d", unavailRes.Coverage, col.PendingCount(org))
	}

	// Verify no-op plan and refresh/destroy metric assertions.
	view := store.Read()
	// plan-noop-01 finished with has_changes=false (alongside plan-errored-01 errored with has_changes=false).
	if v, ok := counterSum(view, rundetail.MetricPlanCount, telemetry.ScopeOrganization, map[string]string{
		telemetry.AttrStatus:     "finished",
		rundetail.AttrHasChanges: "false",
	}); !ok || v != 1 {
		t.Fatalf("no-op finished plan count = %v (ok=%v), want 1", v, ok)
	}
	if d, ok := histogramByAttrs(view, rundetail.MetricPlanDuration, map[string]string{
		telemetry.AttrPhase:  "total",
		telemetry.AttrStatus: "finished",
	}); !ok || d.Count != 2 || d.Sum != 85 {
		t.Fatalf("finished plan total duration = %+v (ok=%v), want count=2 sum=85 (60+25)", d, ok)
	}
	// plan-trans-01 running must be 1 (not 2!).
	if v, ok := counterSum(view, rundetail.MetricPlanCount, telemetry.ScopeOrganization, map[string]string{
		telemetry.AttrStatus:     "running",
		rundetail.AttrHasChanges: "false",
	}); !ok || v != 1 {
		t.Fatalf("running plan count = %v (ok=%v), want 1", v, ok)
	}
	// plan-trans-01 (3 add, 2 chg, 1 del, 4 imp) + plan-refresh-01 (2 chg) + plan-destroy-01 (3 del).
	if v, ok := counterSum(view, rundetail.MetricPlanResourceChanges, telemetry.ScopeOrganization, map[string]string{
		rundetail.AttrChangeType: "import",
	}); !ok || v != 4 {
		t.Fatalf("planned imports = %v (ok=%v), want 4", v, ok)
	}
	if v, ok := counterSum(view, rundetail.MetricPlanResourceChanges, telemetry.ScopeOrganization, map[string]string{
		rundetail.AttrChangeType: "change",
	}); !ok || v != 4 {
		t.Fatalf("planned changes = %v (ok=%v), want 4", v, ok)
	}
	if v, ok := counterSum(view, rundetail.MetricPlanResourceChanges, telemetry.ScopeOrganization, map[string]string{
		rundetail.AttrChangeType: "destruction",
	}); !ok || v != 4 {
		t.Fatalf("planned destructions = %v (ok=%v), want 4", v, ok)
	}
	if v, ok := counterSum(view, rundetail.MetricApplyResourceChanges, telemetry.ScopeOrganization, map[string]string{
		rundetail.AttrChangeType: "destruction",
	}); !ok || v != 5 {
		t.Fatalf("applied destructions = %v (ok=%v), want 5 (2 errored + 3 destroy)", v, ok)
	}
	if v, ok := counterSum(view, rundetail.MetricApplyResourceChanges, telemetry.ScopeOrganization, map[string]string{
		rundetail.AttrChangeType: "change",
	}); !ok || v != 2 {
		t.Fatalf("applied changes = %v (ok=%v), want 2", v, ok)
	}
	// Denied/absent workspaces (ws-synth-04, ws-synth-05) must never fabricate workspace series.
	for _, wsID := range []string{"ws-synth-04", "ws-synth-05"} {
		for _, cp := range view.Counters {
			if cp.Observation.WorkspaceID == wsID {
				t.Fatalf("fabricated metric series for denied/absent workspace %q: %+v", wsID, cp.Observation)
			}
		}
	}

	// Errored plan had reversed errored-at < started-at, so only queue (20s) is recorded, NOT execution or total!
	if _, ok := histogramByAttrs(view, rundetail.MetricPlanDuration, map[string]string{
		telemetry.AttrPhase:  "execution",
		telemetry.AttrStatus: "errored",
	}); ok {
		t.Fatal("expected reversed errored plan execution duration to be omitted")
	}
	if q, ok := histogramByAttrs(view, rundetail.MetricPlanDuration, map[string]string{
		telemetry.AttrPhase:  "queue",
		telemetry.AttrStatus: "errored",
	}); !ok || q.Count != 1 || q.Sum != 20 {
		t.Fatalf("errored plan queue histogram = %+v (ok=%v), want count=1 sum=20", q, ok)
	}

	// Upload failure metric counted once with bounded reason vcs_fetch_failed.
	if v, ok := counterSum(view, rundetail.MetricConfigVersionUploadFailures, telemetry.ScopeOrganization, map[string]string{
		rundetail.AttrSource:        "github",
		rundetail.AttrFailureReason: "vcs_fetch_failed",
	}); !ok || v != 1 {
		t.Fatalf("cv upload failure count = %v (ok=%v), want 1", v, ok)
	}

	// Ensure NO raw error-message, token, URL, or email ever entered logs, outbox, or metrics!
	sensitiveNeedles := []string{"tok-secret", "vcs.example.invalid", "ops@example.invalid", "Failed to clone", "secret-tar", "secret-plan-log"}
	for _, ev := range logSink.snapshot() {
		raw, _ := json.Marshal(ev)
		for _, needle := range sensitiveNeedles {
			if strings.Contains(string(raw), needle) {
				t.Fatalf("sensitive string %q leaked into LogEvent: %s", needle, string(raw))
			}
		}
	}
	outboxRecs, err := cp.ListOutbox(100)
	if err != nil {
		t.Fatalf("ListOutbox: %v", err)
	}
	if len(outboxRecs) == 0 {
		t.Fatal("expected persisted outbox records when EmitOutboxLogs=true")
	}
	for _, ob := range outboxRecs {
		raw, _ := json.Marshal(ob.Payload)
		for _, needle := range sensitiveNeedles {
			if strings.Contains(string(raw), needle) {
				t.Fatalf("sensitive string %q leaked into checkpoint outbox: %s", needle, string(raw))
			}
		}
	}

	// Verify zero content/download paths ever requested.
	pathsMu.Lock()
	recordedPaths := slices.Clone(*reqPaths)
	pathsMu.Unlock()
	for _, p := range recordedPaths {
		if err := rundetail.ValidateApprovedMetadataPath(p); err != nil {
			t.Fatalf("unexpected non-metadata path requested: %q (%v)", p, err)
		}
	}
}

func TestBoundedBatchAndQueueLimits(t *testing.T) {
	clk := scheduler.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	ts, _, _ := startMockMetadataServer(t, func(path string) routeResponse {
		id := strings.TrimPrefix(path, "/api/v2/plans/")
		return routeResponse{
			status: http.StatusOK,
			body: map[string]any{
				"data": map[string]any{
					"id":   id,
					"type": "plans",
					"attributes": map[string]any{
						"status":      "finished",
						"has-changes": false,
					},
				},
			},
		}
	})

	store, cat := newExtendedStore(t, clk)
	col, err := rundetail.NewCollector(rundetail.Config{
		Writer:          store,
		Catalogue:       cat,
		MaxQueueSize:    3,
		MaxBatchPerTick: 2,
		Clock:           clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "bounded-org", ID: "org-bounded-01", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.Name, clk)

	// Enqueue 4 distinct runs + 1 duplicate update: MaxQueueSize=3 caps pending at 3.
	col.OnRunsChanged(context.Background(), org, []runs.ChangedRun{
		{Run: runs.RunRecord{ID: "run-1", OrganizationID: org.ID, WorkspaceID: "ws-1", PlanID: "plan-1"}},
		{Run: runs.RunRecord{ID: "run-2", OrganizationID: org.ID, WorkspaceID: "ws-1", PlanID: "plan-2"}},
		{Run: runs.RunRecord{ID: "run-3", OrganizationID: org.ID, WorkspaceID: "ws-1", PlanID: "plan-3"}},
		{Run: runs.RunRecord{ID: "run-3", OrganizationID: org.ID, WorkspaceID: "ws-1", PlanID: "plan-3", Status: "planned_and_finished"}},
		{Run: runs.RunRecord{ID: "run-4", OrganizationID: org.ID, WorkspaceID: "ws-1", PlanID: "plan-4"}},
	})
	if got := col.PendingCount(org); got != 3 {
		t.Fatalf("PendingCount = %d, want 3 (bounded by MaxQueueSize)", got)
	}

	// Tick 1 drains at most MaxBatchPerTick=2, leaving 1 deferred.
	res1, err := col.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect tick 1: %v", err)
	}
	if res1.ProcessedRuns != 2 || res1.DeferredRuns != 1 {
		t.Fatalf("tick 1 processed=%d deferred=%d, want 2/1", res1.ProcessedRuns, res1.DeferredRuns)
	}

	// Tick 2 drains the remaining 1 run.
	res2, err := col.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect tick 2: %v", err)
	}
	if res2.ProcessedRuns != 1 || res2.DeferredRuns != 0 {
		t.Fatalf("tick 2 processed=%d deferred=%d, want 1/0", res2.ProcessedRuns, res2.DeferredRuns)
	}

	// Tick 3 with empty queue publishes healthy empty partition.
	res3, err := col.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect tick 3: %v", err)
	}
	if res3.Coverage != snapshot.CoverageHealthy || res3.ProcessedRuns != 0 {
		t.Fatalf("tick 3 unexpected result: %+v", res3)
	}
}

func TestUploadFailureReasonMappingAndWorkspaceLimit(t *testing.T) {
	clk := scheduler.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	ts, _, _ := startMockMetadataServer(t, func(path string) routeResponse {
		switch path {
		case "/api/v2/configuration-versions/cv-timeout":
			return routeResponse{
				status: http.StatusOK,
				body: map[string]any{
					"data": map[string]any{
						"id":   "cv-timeout",
						"type": "configuration-versions",
						"attributes": map[string]any{
							"status":        "errored",
							"source":        "tfe-api",
							"error":         "upload_timeout",
							"error-message": "Client upload timed out after 300s",
						},
					},
				},
			}
		case "/api/v2/configuration-versions/cv-archive":
			return routeResponse{
				status: http.StatusOK,
				body: map[string]any{
					"data": map[string]any{
						"id":   "cv-archive",
						"type": "configuration-versions",
						"attributes": map[string]any{
							"status":        "errored",
							"source":        "terraform",
							"error-message": "Corrupt tar.gz archive payload",
						},
					},
				},
			}
		case "/api/v2/configuration-versions/cv-unknown":
			return routeResponse{
				status: http.StatusOK,
				body: map[string]any{
					"data": map[string]any{
						"id":   "cv-unknown",
						"type": "configuration-versions",
						"attributes": map[string]any{
							"status":        "errored",
							"source":        "custom-provider",
							"error-message": "Unexpected backend fault xyz",
						},
					},
				},
			}
		default:
			return routeResponse{status: http.StatusNotFound}
		}
	})

	store, cat := newExtendedStore(t, clk)
	zeroLimit := 0
	col, err := rundetail.NewCollector(rundetail.Config{
		Writer:         store,
		Catalogue:      cat,
		WorkspaceLimit: &zeroLimit,
		Clock:          clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "limit-org", ID: "org-limit-01", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.Name, clk)

	res, err := col.EnrichChanges(context.Background(), org, client, []runs.ChangedRun{
		{Run: runs.RunRecord{ID: "r1", OrganizationID: org.ID, WorkspaceID: "ws-1", ProjectID: "prj-1", ConfigurationVersionID: "cv-timeout"}},
		{Run: runs.RunRecord{ID: "r2", OrganizationID: org.ID, WorkspaceID: "ws-2", ProjectID: "prj-1", ConfigurationVersionID: "cv-archive"}},
		{Run: runs.RunRecord{ID: "r3", OrganizationID: org.ID, WorkspaceID: "ws-3", ProjectID: "prj-1", ConfigurationVersionID: "cv-unknown"}},
	})
	if err != nil {
		t.Fatalf("EnrichChanges: %v", err)
	}
	if len(res.ConfigVersions) != 3 {
		t.Fatalf("expected 3 config versions, got %d", len(res.ConfigVersions))
	}

	view := store.Read()
	// WorkspaceLimit=0 must suppress ScopeWorkspace series while keeping ScopeOrganization & ScopeProject complete.
	for _, cp := range view.Counters {
		if cp.Observation.Scope == telemetry.ScopeWorkspace {
			t.Fatalf("unexpected workspace-scoped series with WorkspaceLimit=0: %+v", cp.Observation)
		}
	}
	if v, ok := counterSum(view, rundetail.MetricConfigVersionUploadFailures, telemetry.ScopeProject, map[string]string{
		rundetail.AttrSource:        "tfe-api",
		rundetail.AttrFailureReason: "upload_timeout",
	}); !ok || v != 1 {
		t.Fatalf("project upload_timeout failure = %v (ok=%v), want 1", v, ok)
	}
	if v, ok := counterSum(view, rundetail.MetricConfigVersionUploadFailures, telemetry.ScopeOrganization, map[string]string{
		rundetail.AttrSource:        "terraform",
		rundetail.AttrFailureReason: "archive_invalid",
	}); !ok || v != 1 {
		t.Fatalf("org archive_invalid failure = %v (ok=%v), want 1", v, ok)
	}
	if v, ok := counterSum(view, rundetail.MetricConfigVersionUploadFailures, telemetry.ScopeOrganization, map[string]string{
		rundetail.AttrSource:        telemetry.ValueUnknown,
		rundetail.AttrFailureReason: telemetry.ValueUnknown,
	}); !ok || v != 1 {
		t.Fatalf("org unknown/unknown failure = %v (ok=%v), want 1", v, ok)
	}
}

func TestSchedulerClassDetailJobHintExecution(t *testing.T) {
	clk := scheduler.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	ts, paths, pathsMu := startMockMetadataServer(t, func(path string) routeResponse {
		return routeResponse{
			status: http.StatusOK,
			body: map[string]any{
				"data": map[string]any{
					"id":   "plan-sched-01",
					"type": "plans",
					"attributes": map[string]any{
						"status":      "finished",
						"has-changes": true,
					},
				},
			},
		}
	})

	store, cat := newExtendedStore(t, clk)
	var sched *scheduler.Scheduler
	col, err := rundetail.NewCollector(rundetail.Config{
		Writer:    store,
		Catalogue: cat,
		Interval:  5 * time.Minute,
		OnQueueActivity: func(_ config.OrganizationConfig, part snapshot.PartitionKey) {
			if sched != nil {
				_ = sched.Trigger(part)
			}
		},
		Clock: clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	sched, err = scheduler.New(scheduler.Config{
		Workers:       2,
		InitialJitter: scheduler.NoJitter,
		Clock:         clk,
	})
	if err != nil {
		t.Fatalf("scheduler.New: %v", err)
	}

	org := config.OrganizationConfig{Name: "sched-org", ID: "org-sched-01", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.Name, clk)
	job := col.Job(org, client, rundetail.WithJobMaxJitter(scheduler.NoJitter))
	if err := sched.Register(job); err != nil {
		t.Fatalf("sched.Register: %v", err)
	}
	if err := sched.Start(context.Background()); err != nil {
		t.Fatalf("sched.Start: %v", err)
	}
	defer func() { _ = sched.Shutdown(context.Background()) }()

	// Wait for initial scheduled tick to complete.
	jobID := scheduler.PartitionJobID(job.Partition)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		done := false
		for _, st := range sched.Stats().Jobs {
			if st.ID == jobID && st.TotalSuccesses >= 1 {
				done = true
				break
			}
		}
		if done {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	// Enqueue a changed run and verify hint dispatches ClassDetail job promptly.
	col.OnRunsChanged(context.Background(), org, []runs.ChangedRun{
		{
			Kind: runs.ChangeCompleted,
			Run: runs.RunRecord{
				ID:             "run-sched-01",
				OrganizationID: org.ID,
				WorkspaceID:    "ws-sched-01",
				PlanID:         "plan-sched-01",
			},
		},
	})

	deadline = time.Now().Add(2 * time.Second)
	enriched := false
	for time.Now().Before(deadline) {
		pathsMu.Lock()
		n := len(*paths)
		pathsMu.Unlock()
		if n > 0 && col.PendingCount(org) == 0 {
			enriched = true
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !enriched {
		t.Fatal("expected ClassDetail job to enrich queued run via scheduler hint")
	}
}

func TestCheckpointCommitFailureRequeuesUncommittedBatch(t *testing.T) {
	clk := scheduler.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	ts, _, _ := startMockMetadataServer(t, func(path string) routeResponse {
		id := strings.TrimPrefix(path, "/api/v2/plans/")
		return routeResponse{
			status: http.StatusOK,
			body: map[string]any{
				"data": map[string]any{
					"id":   id,
					"type": "plans",
					"attributes": map[string]any{
						"status":                "finished",
						"has-changes":           true,
						"resource-additions":    1,
						"resource-changes":      0,
						"resource-destructions": 0,
						"resource-imports":      0,
					},
				},
			},
		}
	})

	cp, err := checkpoint.Open(t.TempDir(), &checkpoint.Options{
		Clock:               clk.Now,
		MaxOutboxBytes:      1500,
		MaxTotalOutboxBytes: 1500,
	})
	if err != nil {
		t.Fatalf("checkpoint.Open: %v", err)
	}
	defer func() { _ = cp.Close() }()

	// Pre-fill global outbox budget with another stream's payload so CommitPage
	// for rundetail hits checkpoint.ErrOutboxFull.
	fillerKey := checkpoint.StreamKey{
		Product:      "terraform",
		Source:       mustHost(t, ts.URL),
		Organization: "org-outbox-01",
		Stream:       "runs",
	}
	fillerRes, err := cp.CommitPage(fillerKey, checkpoint.PageCommit{
		Outbox: []checkpoint.OutboxPayload{{
			EventID: "filler-1",
			Kind:    "run.transition",
			Body:    []byte(strings.Repeat("x", 500)),
		}},
	})
	if err != nil {
		t.Fatalf("filler CommitPage: %v", err)
	}

	store, cat := newExtendedStore(t, clk)
	col, err := rundetail.NewCollector(rundetail.Config{
		Writer:         store,
		Checkpoints:    cp,
		Catalogue:      cat,
		EmitOutboxLogs: true,
		Clock:          clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "outbox-org", ID: "org-outbox-01", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.Name, clk)

	_, err = col.EnrichChanges(context.Background(), org, client, []runs.ChangedRun{
		{Kind: runs.ChangeCompleted, Run: runs.RunRecord{ID: "run-ob-1", OrganizationID: org.ID, WorkspaceID: "ws-1", ProjectID: "prj-1", Terminal: true, PlanID: "plan-ob-1"}},
		{Kind: runs.ChangeCompleted, Run: runs.RunRecord{ID: "run-ob-2", OrganizationID: org.ID, WorkspaceID: "ws-1", ProjectID: "prj-1", Terminal: true, PlanID: "plan-ob-2"}},
	})
	if !errors.Is(err, checkpoint.ErrOutboxFull) {
		t.Fatalf("expected checkpoint.ErrOutboxFull, got %v", err)
	}
	if got := col.PendingCount(org); got != 2 {
		t.Fatalf("PendingCount after failed CommitPage = %d, want 2 (entire uncommitted batch requeued)", got)
	}
	// Verify zero counter deltas leaked when CommitPage rolled back.
	if v, ok := counterSum(store.Read(), rundetail.MetricPlanCount, telemetry.ScopeOrganization, nil); ok || v != 0 {
		t.Fatalf("expected zero committed counters after rolled-back CommitPage, got %v", v)
	}

	// Free outbox capacity and run the next collection tick.
	if _, err := cp.AckOutbox(fillerKey, fillerRes.OutboxSeqs); err != nil {
		t.Fatalf("AckOutbox: %v", err)
	}
	res2, err := col.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("retry Collect after freeing outbox: %v", err)
	}
	if res2.Coverage != snapshot.CoverageHealthy || res2.ProcessedRuns != 2 || col.PendingCount(org) != 0 {
		t.Fatalf("unexpected retry Collect result: %+v pending=%d", res2, col.PendingCount(org))
	}

	view := store.Read()
	if v, ok := counterSum(view, rundetail.MetricPlanCount, telemetry.ScopeOrganization, map[string]string{
		telemetry.AttrStatus:     "finished",
		rundetail.AttrHasChanges: "true",
	}); !ok || v != 2 {
		t.Fatalf("finished plan count after retry = %v (ok=%v), want 2", v, ok)
	}
	if v, ok := counterSum(view, rundetail.MetricPlanResourceChanges, telemetry.ScopeOrganization, map[string]string{
		rundetail.AttrChangeType: "addition",
	}); !ok || v != 2 {
		t.Fatalf("planned additions after retry = %v (ok=%v), want 2", v, ok)
	}
}

func TestMidBatchCancellationRequeuesAllUncommittedRuns(t *testing.T) {
	clk := scheduler.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))

	ctx, cancel := context.WithCancel(context.Background())
	var mu sync.Mutex
	shouldCancelOnPlanB := true

	ts, _, _ := startMockMetadataServer(t, func(path string) routeResponse {
		mu.Lock()
		doCancel := shouldCancelOnPlanB
		mu.Unlock()
		if doCancel && path == "/api/v2/plans/plan-b" {
			cancel()
		}
		id := strings.TrimPrefix(path, "/api/v2/plans/")
		return routeResponse{
			status: http.StatusOK,
			body: map[string]any{
				"data": map[string]any{
					"id":   id,
					"type": "plans",
					"attributes": map[string]any{
						"status":      "finished",
						"has-changes": false,
					},
				},
			},
		}
	})

	store, cat := newExtendedStore(t, clk)
	cp := openTestCheckpoints(t, clk)
	col, err := rundetail.NewCollector(rundetail.Config{
		Writer:      store,
		Checkpoints: cp,
		Catalogue:   cat,
		Clock:       clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "cancel-org", ID: "org-cancel-01", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.Name, clk)

	// Target order is alphabetical: plan-a (succeeds), plan-b (cancels ctx), plan-c (unvisited).
	_, err = col.EnrichChanges(ctx, org, client, []runs.ChangedRun{
		{Kind: runs.ChangeCompleted, Run: runs.RunRecord{ID: "run-1", OrganizationID: org.ID, WorkspaceID: "ws-1", PlanID: "plan-a"}},
		{Kind: runs.ChangeCompleted, Run: runs.RunRecord{ID: "run-2", OrganizationID: org.ID, WorkspaceID: "ws-1", PlanID: "plan-b"}},
		{Kind: runs.ChangeCompleted, Run: runs.RunRecord{ID: "run-3", OrganizationID: org.ID, WorkspaceID: "ws-1", PlanID: "plan-c"}},
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if got := col.PendingCount(org); got != 3 {
		t.Fatalf("PendingCount after mid-batch cancellation = %d, want 3 (all uncommitted runs requeued)", got)
	}

	mu.Lock()
	shouldCancelOnPlanB = false
	mu.Unlock()

	res, err := col.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("retry Collect with fresh context: %v", err)
	}
	if res.ProcessedRuns != 3 || len(res.Plans) != 3 || col.PendingCount(org) != 0 {
		t.Fatalf("expected all 3 plans committed on retry, got processed=%d plans=%d pending=%d", res.ProcessedRuns, len(res.Plans), col.PendingCount(org))
	}
	if v, ok := counterSum(store.Read(), rundetail.MetricPlanCount, telemetry.ScopeOrganization, map[string]string{
		telemetry.AttrStatus:     "finished",
		rundetail.AttrHasChanges: "false",
	}); !ok || v != 3 {
		t.Fatalf("finished plan count after retry = %v (ok=%v), want 3", v, ok)
	}
}

func TestDeniedCoveragePreservedAcrossIdleTicksAndRecoversOnRecheck(t *testing.T) {
	baseTime := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(baseTime)

	var mu sync.Mutex
	denyAccess := true
	planRequests := 0

	ts, _, _ := startMockMetadataServer(t, func(path string) routeResponse {
		mu.Lock()
		defer mu.Unlock()
		if path == "/api/v2/plans/plan-perm-01" {
			planRequests++
			if denyAccess {
				return routeResponse{status: http.StatusForbidden}
			}
			return routeResponse{
				status: http.StatusOK,
				body: map[string]any{
					"data": map[string]any{
						"id":   "plan-perm-01",
						"type": "plans",
						"attributes": map[string]any{
							"status":             "finished",
							"has-changes":        true,
							"resource-additions": 2,
						},
					},
				},
			}
		}
		return routeResponse{status: http.StatusNotFound}
	})

	store, cat := newExtendedStore(t, clk)
	cp := openTestCheckpoints(t, clk)
	recheckInterval := 1 * time.Hour

	col, err := rundetail.NewCollector(rundetail.Config{
		Writer:                    store,
		Checkpoints:               cp,
		Catalogue:                 cat,
		CapabilityRecheckInterval: recheckInterval,
		Clock:                     clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "perm-org", ID: "org-perm-01", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.Name, clk)

	// Tick 1: 403 denied -> CoverageDenied, LastSuccessAt remains unset.
	res1, err := col.EnrichChanges(context.Background(), org, client, []runs.ChangedRun{
		{Kind: runs.ChangeCompleted, Run: runs.RunRecord{ID: "run-perm-1", OrganizationID: org.ID, WorkspaceID: "ws-1", Terminal: true, PlanID: "plan-perm-01"}},
	})
	if err != nil {
		t.Fatalf("tick 1 EnrichChanges: %v", err)
	}
	if res1.Coverage != snapshot.CoverageDenied {
		t.Fatalf("tick 1 coverage = %q, want denied", res1.Coverage)
	}
	view1 := store.Read()
	if len(view1.Partitions) != 1 || view1.Partitions[0].Coverage != snapshot.CoverageDenied || view1.Partitions[0].HasSuccess {
		t.Fatalf("unexpected partition status after tick 1: %+v", view1.Partitions)
	}

	// Tick 2 (idle tick during cooldown): must preserve CoverageDenied and NOT
	// advance LastSuccessAt or make upstream requests.
	clk.Advance(5 * time.Minute)
	mu.Lock()
	reqsBeforeIdle := planRequests
	mu.Unlock()
	res2, err := col.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("tick 2 idle Collect: %v", err)
	}
	if res2.Coverage != snapshot.CoverageDenied {
		t.Fatalf("tick 2 coverage = %q, want denied", res2.Coverage)
	}
	mu.Lock()
	reqsAfterIdle := planRequests
	mu.Unlock()
	if reqsAfterIdle != reqsBeforeIdle {
		t.Fatalf("expected 0 upstream requests during capability recheck cooldown, got %d", reqsAfterIdle-reqsBeforeIdle)
	}
	view2 := store.Read()
	if view2.Partitions[0].Coverage != snapshot.CoverageDenied || view2.Partitions[0].HasSuccess {
		t.Fatalf("idle tick during cooldown wrongly marked partition healthy/successful: %+v", view2.Partitions[0])
	}

	// Restore permissions and advance past CapabilityRecheckInterval: retained
	// target re-probes, succeeds, and recovers to CoverageHealthy.
	mu.Lock()
	denyAccess = false
	mu.Unlock()
	clk.Advance(recheckInterval)

	res3, err := col.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("tick 3 recheck Collect: %v", err)
	}
	if res3.Coverage != snapshot.CoverageHealthy || len(res3.Plans) != 1 {
		t.Fatalf("expected recovery to CoverageHealthy with 1 plan on recheck, got %+v", res3)
	}
	view3 := store.Read()
	if view3.Partitions[0].Coverage != snapshot.CoverageHealthy || !view3.Partitions[0].HasSuccess {
		t.Fatalf("partition did not recover to healthy: %+v", view3.Partitions[0])
	}
	if v, ok := counterSum(view3, rundetail.MetricPlanResourceChanges, telemetry.ScopeOrganization, map[string]string{
		rundetail.AttrChangeType: "addition",
	}); !ok || v != 2 {
		t.Fatalf("recovered planned additions = %v (ok=%v), want 2", v, ok)
	}
}

func TestFallbackWorkspaceAdmissionEnforcedAcrossBatches(t *testing.T) {
	clk := scheduler.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	ts, _, _ := startMockMetadataServer(t, func(path string) routeResponse {
		id := strings.TrimPrefix(path, "/api/v2/plans/")
		return routeResponse{
			status: http.StatusOK,
			body: map[string]any{
				"data": map[string]any{
					"id":   id,
					"type": "plans",
					"attributes": map[string]any{
						"status":      "finished",
						"has-changes": false,
					},
				},
			},
		}
	})

	store, cat := newExtendedStore(t, clk)
	limitOne := 1
	col, err := rundetail.NewCollector(rundetail.Config{
		Writer:         store,
		Catalogue:      cat,
		Inventory:      nil,
		WorkspaceLimit: &limitOne,
		Clock:          clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "fallback-adm-org", ID: "org-fb-adm-01", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.Name, clk)

	// Batch 1: workspace A.
	if _, err := col.EnrichChanges(context.Background(), org, client, []runs.ChangedRun{
		{Kind: runs.ChangeCompleted, Run: runs.RunRecord{ID: "run-fb-1", OrganizationID: org.ID, WorkspaceID: "ws-alpha", ProjectID: "prj-shared", PlanID: "plan-fb-1"}},
	}); err != nil {
		t.Fatalf("batch 1 EnrichChanges: %v", err)
	}

	// Batch 2: workspace B (separate batch). Must NOT admit a second workspace series.
	if _, err := col.EnrichChanges(context.Background(), org, client, []runs.ChangedRun{
		{Kind: runs.ChangeCompleted, Run: runs.RunRecord{ID: "run-fb-2", OrganizationID: org.ID, WorkspaceID: "ws-beta", ProjectID: "prj-shared", PlanID: "plan-fb-2"}},
	}); err != nil {
		t.Fatalf("batch 2 EnrichChanges: %v", err)
	}

	view := store.Read()
	admittedWS := make(map[string]struct{})
	for _, cp := range view.Counters {
		if cp.Observation.Scope == telemetry.ScopeWorkspace {
			admittedWS[cp.Observation.WorkspaceID] = struct{}{}
		}
	}
	if len(admittedWS) != 1 {
		t.Fatalf("expected exactly 1 admitted workspace series across batches with WorkspaceLimit=1, got %d (%v)", len(admittedWS), admittedWS)
	}
	if _, ok := admittedWS["ws-alpha"]; !ok {
		t.Fatalf("expected ws-alpha to be the admitted workspace, got %v", admittedWS)
	}
	// Organization and project rollups must still include both batches.
	if v, ok := counterSum(view, rundetail.MetricPlanCount, telemetry.ScopeOrganization, map[string]string{
		telemetry.AttrStatus:     "finished",
		rundetail.AttrHasChanges: "false",
	}); !ok || v != 2 {
		t.Fatalf("org rollup count = %v (ok=%v), want 2", v, ok)
	}
	if v, ok := counterSum(view, rundetail.MetricPlanCount, telemetry.ScopeProject, map[string]string{
		telemetry.AttrStatus:     "finished",
		rundetail.AttrHasChanges: "false",
	}); !ok || v != 2 {
		t.Fatalf("project rollup count = %v (ok=%v), want 2", v, ok)
	}
}

type failingDeltaWriter struct {
	*snapshot.Store
	mu         sync.Mutex
	failApply  bool
	applyCalls int
}

func (w *failingDeltaWriter) ApplyDeltas(deltas ...telemetry.Observation) error {
	w.mu.Lock()
	w.applyCalls++
	shouldFail := w.failApply
	w.mu.Unlock()
	if shouldFail {
		return errors.New("injected writer ApplyDeltas failure")
	}
	return w.Store.ApplyDeltas(deltas...)
}

func TestApplyDeltasFailureRetainsAndReplaysUnappliedBundle(t *testing.T) {
	clk := scheduler.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))

	var mu sync.Mutex
	planCalls := 0
	ts, _, _ := startMockMetadataServer(t, func(path string) routeResponse {
		if path == "/api/v2/plans/plan-replay-01" {
			mu.Lock()
			planCalls++
			mu.Unlock()
			return routeResponse{
				status: http.StatusOK,
				body: map[string]any{
					"data": map[string]any{
						"id":   "plan-replay-01",
						"type": "plans",
						"attributes": map[string]any{
							"status":                "finished",
							"has-changes":           true,
							"resource-additions":    3,
							"resource-changes":      0,
							"resource-destructions": 0,
							"resource-imports":      0,
							"status-timestamps": map[string]any{
								"queued-at":   "2026-12-12T11:50:00Z",
								"started-at":  "2026-12-12T11:50:10Z",
								"finished-at": "2026-12-12T11:50:40Z",
							},
						},
					},
				},
			}
		}
		return routeResponse{status: http.StatusNotFound}
	})

	store, cat := newExtendedStore(t, clk)
	writer := &failingDeltaWriter{Store: store, failApply: true}
	cp := openTestCheckpoints(t, clk)
	logSink := &recordingLogSink{}

	col, err := rundetail.NewCollector(rundetail.Config{
		Writer:      writer,
		Checkpoints: cp,
		Catalogue:   cat,
		LogSink:     logSink,
		Clock:       clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "replay-org", ID: "org-replay-01", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.Name, clk)

	// Tick 1: CommitPage succeeds, then ApplyDeltas fails.
	_, err = col.EnrichChanges(context.Background(), org, client, []runs.ChangedRun{
		{
			Kind: runs.ChangeCompleted,
			Run: runs.RunRecord{
				ID:             "run-replay-01",
				OrganizationID: org.ID,
				WorkspaceID:    "ws-replay-01",
				ProjectID:      "prj-replay-01",
				Terminal:       true,
				PlanID:         "plan-replay-01",
			},
		},
	})
	if err == nil {
		t.Fatal("expected injected ApplyDeltas error on tick 1")
	}
	// Already-committed run must not be requeued for re-fetch, and no logs/deltas
	// should have been delivered yet.
	if got := col.PendingCount(org); got != 0 {
		t.Fatalf("PendingCount = %d, want 0 (committed run should replay via pending bundle)", got)
	}
	if len(logSink.snapshot()) != 0 {
		t.Fatalf("expected 0 log events delivered before ApplyDeltas succeeded, got %d", len(logSink.snapshot()))
	}
	if v, ok := counterSum(store.Read(), rundetail.MetricPlanCount, telemetry.ScopeOrganization, nil); ok || v != 0 {
		t.Fatalf("expected 0 counters in store before replay, got %v", v)
	}

	// Tick 2: Writer recovers; replay succeeds without re-fetching plan-replay-01.
	writer.mu.Lock()
	writer.failApply = false
	writer.mu.Unlock()

	res2, err := col.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("tick 2 replay Collect: %v", err)
	}
	if res2.Coverage != snapshot.CoverageHealthy {
		t.Fatalf("tick 2 coverage = %q, want healthy", res2.Coverage)
	}

	mu.Lock()
	calls := planCalls
	mu.Unlock()
	if calls != 1 {
		t.Fatalf("expected plan-replay-01 fetched only once (not re-fetched on replay), got %d", calls)
	}

	// Tick 3 (idle): verify zero duplicate deltas or logs.
	if _, err := col.Collect(context.Background(), org, client); err != nil {
		t.Fatalf("tick 3 idle Collect: %v", err)
	}

	view := store.Read()
	if v, ok := counterSum(view, rundetail.MetricPlanCount, telemetry.ScopeOrganization, map[string]string{
		telemetry.AttrStatus:     "finished",
		rundetail.AttrHasChanges: "true",
	}); !ok || v != 1 {
		t.Fatalf("replayed plan count = %v (ok=%v), want 1", v, ok)
	}
	if v, ok := counterSum(view, rundetail.MetricPlanResourceChanges, telemetry.ScopeOrganization, map[string]string{
		rundetail.AttrChangeType: "addition",
	}); !ok || v != 3 {
		t.Fatalf("replayed planned additions = %v (ok=%v), want 3", v, ok)
	}
	if execHist, ok := histogramByAttrs(view, rundetail.MetricPlanDuration, map[string]string{
		telemetry.AttrPhase:  "execution",
		telemetry.AttrStatus: "finished",
	}); !ok || execHist.Count != 1 || execHist.Sum != 30 {
		t.Fatalf("replayed execution histogram = %+v (ok=%v), want count=1 sum=30", execHist, ok)
	}
	if logs := logSink.snapshot(); len(logs) != 1 {
		t.Fatalf("expected 1 replayed LogEvent delivered, got %d", len(logs))
	}
}

func TestDeniedEntryClearedOnRecoveryBeforeRecheckAndWhenTerminallyDeduplicated(t *testing.T) {
	t.Run("recovers via new transition before recheck interval", func(t *testing.T) {
		clk := scheduler.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
		var mu sync.Mutex
		deny := true
		ts, _, _ := startMockMetadataServer(t, func(path string) routeResponse {
			mu.Lock()
			defer mu.Unlock()
			if path == "/api/v2/plans/plan-rec-1" {
				if deny {
					return routeResponse{status: http.StatusForbidden}
				}
				return routeResponse{
					status: http.StatusOK,
					body: map[string]any{
						"data": map[string]any{
							"id":   "plan-rec-1",
							"type": "plans",
							"attributes": map[string]any{
								"status":      "finished",
								"has-changes": false,
							},
						},
					},
				}
			}
			return routeResponse{status: http.StatusNotFound}
		})

		store, cat := newExtendedStore(t, clk)
		cp := openTestCheckpoints(t, clk)
		col, err := rundetail.NewCollector(rundetail.Config{
			Writer:                    store,
			Checkpoints:               cp,
			Catalogue:                 cat,
			CapabilityRecheckInterval: 1 * time.Hour,
			Clock:                     clk.Now,
		})
		if err != nil {
			t.Fatalf("NewCollector: %v", err)
		}

		org := config.OrganizationConfig{Name: "rec-early-org", ID: "org-rec-early", APIURL: ts.URL}
		client := newTestClient(t, ts.URL, org.Name, clk)

		res1, err := col.EnrichChanges(context.Background(), org, client, []runs.ChangedRun{
			{Kind: runs.ChangeDiscovered, Run: runs.RunRecord{ID: "R1", OrganizationID: org.ID, WorkspaceID: "ws-1", Status: "planning", PlanID: "plan-rec-1"}},
		})
		if err != nil {
			t.Fatalf("tick 1: %v", err)
		}
		if res1.Coverage != snapshot.CoverageDenied {
			t.Fatalf("tick 1 coverage = %q, want denied", res1.Coverage)
		}

		// Restore permissions and send a new run transition BEFORE CapabilityRecheckInterval.
		mu.Lock()
		deny = false
		mu.Unlock()
		clk.Advance(2 * time.Minute)

		res2, err := col.EnrichChanges(context.Background(), org, client, []runs.ChangedRun{
			{Kind: runs.ChangeCompleted, Run: runs.RunRecord{ID: "R1", OrganizationID: org.ID, WorkspaceID: "ws-1", Status: "planned_and_finished", Terminal: true, PlanID: "plan-rec-1"}},
		})
		if err != nil {
			t.Fatalf("tick 2: %v", err)
		}
		if res2.Coverage != snapshot.CoverageHealthy {
			t.Fatalf("expected CoverageHealthy immediately on recovery before recheck, got %q", res2.Coverage)
		}

		// Subsequent idle tick stays healthy.
		clk.Advance(1 * time.Minute)
		res3, err := col.Collect(context.Background(), org, client)
		if err != nil {
			t.Fatalf("tick 3 idle: %v", err)
		}
		if res3.Coverage != snapshot.CoverageHealthy {
			t.Fatalf("idle tick after recovery coverage = %q, want healthy", res3.Coverage)
		}
	})

	t.Run("recheck target already terminally deduplicated clears degraded coverage", func(t *testing.T) {
		clk := scheduler.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
		var mu sync.Mutex
		deny := true
		ts, _, _ := startMockMetadataServer(t, func(path string) routeResponse {
			mu.Lock()
			defer mu.Unlock()
			if path == "/api/v2/plans/plan-ext-1" {
				if deny {
					return routeResponse{status: http.StatusForbidden}
				}
				return routeResponse{
					status: http.StatusOK,
					body: map[string]any{
						"data": map[string]any{
							"id":   "plan-ext-1",
							"type": "plans",
							"attributes": map[string]any{
								"status":      "finished",
								"has-changes": false,
							},
						},
					},
				}
			}
			return routeResponse{status: http.StatusNotFound}
		})

		store, cat := newExtendedStore(t, clk)
		cp := openTestCheckpoints(t, clk)
		colA, err := rundetail.NewCollector(rundetail.Config{
			Writer:                    store,
			Checkpoints:               cp,
			Catalogue:                 cat,
			CapabilityRecheckInterval: 1 * time.Hour,
			Clock:                     clk.Now,
		})
		if err != nil {
			t.Fatalf("colA NewCollector: %v", err)
		}
		colB, err := rundetail.NewCollector(rundetail.Config{
			Writer:      store,
			Checkpoints: cp,
			Catalogue:   cat,
			Clock:       clk.Now,
		})
		if err != nil {
			t.Fatalf("colB NewCollector: %v", err)
		}

		org := config.OrganizationConfig{Name: "rec-dedup-org", ID: "org-rec-dedup", APIURL: ts.URL}
		client := newTestClient(t, ts.URL, org.Name, clk)

		// Tick 1 on colA: R1 gets 403 -> retained in colA's deniedMap.
		res1, err := colA.EnrichChanges(context.Background(), org, client, []runs.ChangedRun{
			{Kind: runs.ChangeCompleted, Run: runs.RunRecord{ID: "R1", OrganizationID: org.ID, WorkspaceID: "ws-1", Terminal: true, PlanID: "plan-ext-1"}},
		})
		if err != nil {
			t.Fatalf("colA tick 1: %v", err)
		}
		if res1.Coverage != snapshot.CoverageDenied {
			t.Fatalf("colA tick 1 coverage = %q, want denied", res1.Coverage)
		}

		// Another collector instance resolves plan-ext-1 in the shared checkpoint.Store.
		mu.Lock()
		deny = false
		mu.Unlock()
		if _, err := colB.EnrichChanges(context.Background(), org, client, []runs.ChangedRun{
			{Kind: runs.ChangeCompleted, Run: runs.RunRecord{ID: "R2", OrganizationID: org.ID, WorkspaceID: "ws-1", Terminal: true, PlanID: "plan-ext-1"}},
		}); err != nil {
			t.Fatalf("colB EnrichChanges: %v", err)
		}

		// Advance past CapabilityRecheckInterval so colA pops R1; terminal dedup skips
		// the HTTP fetch (succeeded == 0), yet degradedCoverage must still clear.
		clk.Advance(1 * time.Hour)
		res2, err := colA.Collect(context.Background(), org, client)
		if err != nil {
			t.Fatalf("colA recheck Collect: %v", err)
		}
		if res2.Coverage != snapshot.CoverageHealthy {
			t.Fatalf("expected CoverageHealthy after deduplicated recheck, got %q", res2.Coverage)
		}

		clk.Advance(1 * time.Minute)
		res3, err := colA.Collect(context.Background(), org, client)
		if err != nil {
			t.Fatalf("colA idle Collect after recheck: %v", err)
		}
		if res3.Coverage != snapshot.CoverageHealthy {
			t.Fatalf("idle tick after deduplicated recheck coverage = %q, want healthy", res3.Coverage)
		}
	})
}

func TestUnknownOrgIDRetryKeepsQueueOrder(t *testing.T) {
	clk := scheduler.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	ts, paths, mu := startMockMetadataServer(t, func(path string) routeResponse {
		id := strings.TrimPrefix(path, "/api/v2/plans/")
		return routeResponse{body: map[string]any{"data": map[string]any{
			"id": id, "type": "plans",
			"attributes": map[string]any{"status": "finished", "has-changes": false},
		}}}
	})
	store, cat := newExtendedStore(t, clk)
	col, err := rundetail.NewCollector(rundetail.Config{
		Writer: store, Catalogue: cat, MaxQueueSize: 10, MaxBatchPerTick: 2, Clock: clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	// Name-only organisation whose ID is not known yet: the first tick fails.
	nameOnly := config.OrganizationConfig{Name: "order-org", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, nameOnly.Name, clk)
	col.OnRunsChanged(context.Background(), nameOnly, []runs.ChangedRun{
		{Run: runs.RunRecord{ID: "run-1", WorkspaceID: "ws-1", PlanID: "plan-1"}},
		{Run: runs.RunRecord{ID: "run-2", WorkspaceID: "ws-1", PlanID: "plan-2"}},
		{Run: runs.RunRecord{ID: "run-3", WorkspaceID: "ws-1", PlanID: "plan-3"}},
	})
	if _, err := col.Collect(context.Background(), nameOnly, client); err == nil {
		t.Fatal("Collect with unknown organisation ID succeeded, want error")
	}
	if got := col.PendingCount(nameOnly); got != 3 {
		t.Fatalf("PendingCount after failed tick = %d, want 3", got)
	}

	// Once the ID is known the oldest runs are processed first.
	known := nameOnly
	known.ID = "org-order-01"
	if _, err := col.Collect(context.Background(), known, client); err != nil {
		t.Fatalf("Collect with known ID: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	want := []string{"/api/v2/plans/plan-1", "/api/v2/plans/plan-2"}
	if len(*paths) < len(want) || (*paths)[0] != want[0] || (*paths)[1] != want[1] {
		t.Fatalf("fetch order = %v, want first two %v", *paths, want)
	}
}

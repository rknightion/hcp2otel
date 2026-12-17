package app_test

import (
	"context"
	"encoding/json"
	"maps"
	"net/http"
	"testing"
	"time"

	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"

	"github.com/rknightion/hcp2otel/internal/app"
	"github.com/rknightion/hcp2otel/internal/otlp"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/terraform/fixture"
)

type exportStatus struct {
	Drops struct {
		ExportDroppedTotal uint64 `json:"export_dropped_total"`
		OutboxRecords      int64  `json:"outbox_records"`
		ParkedBatches      int64  `json:"parked_batches"`
	} `json:"drops"`
	ExportFailures struct {
		TotalFailures    uint64    `json:"total_failures"`
		LastFailureClass string    `json:"last_failure_class"`
		LastFailureAt    time.Time `json:"last_failure_at"`
	} `json:"export_failures"`
}

func readExportStatus(t *testing.T, svc *app.Service) exportStatus {
	t.Helper()
	code, raw := httpGetBytes(t, svc.AdminURL()+"/status")
	if code != http.StatusOK {
		t.Fatalf("GET /status = %d, want 200", code)
	}
	var st exportStatus
	if err := json.Unmarshal(raw, &st); err != nil {
		t.Fatalf("decode /status: %v", err)
	}
	return st
}

// A receiver that refuses every log batch must show up on /status, and the
// records must survive until the receiver accepts them.
func TestService_PermanentLogRejectionIsReportedAndRecordsSurvive(t *testing.T) {
	_, ts, err := fixture.StartTestServer(fixture.Options{
		RequireAuth: true,
		ValidTokens: []string{"CANARY_EXAMPLE_TOKEN_111", "CANARY_SANDBOX_TOKEN_222"},
	})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	t.Cleanup(ts.Close)

	otlpRecv := newLocalOTLPReceiver(t)
	otlpRecv.setLogFailure(http.StatusBadRequest)
	cfg := makeTwoOrgConfig(t, t.TempDir(), ts.URL, ts.URL, otlpRecv.URL(), true, false)
	svc, err := app.New(cfg,
		app.WithAdminListen("127.0.0.1:0"),
		app.WithSchedulerInitialJitter(scheduler.NoJitter),
		app.WithOutboxDrainInterval(50*time.Millisecond),
		app.WithOTLPOptions(otlp.WithRetryPolicy(otlp.RetryPolicy{Enabled: false})),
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

	// Inventory can send a replaceable snapshot before any durable event
	// exists. Wait for a refused run batch and verify those IDs on recovery.
	var refused map[string]bool
	waitUntil(t, 8*time.Second, "run rejection reported on /status", func() bool {
		otlpRecv.mu.Lock()
		refused = maps.Clone(otlpRecv.refusedRunIDs)
		otlpRecv.mu.Unlock()
		return len(refused) > 0 && readExportStatus(t, svc).ExportFailures.TotalFailures > 0
	})
	if refused[""] {
		t.Fatal("refused run missing event ID")
	}
	st := readExportStatus(t, svc)
	if st.ExportFailures.LastFailureClass != "rejected" || st.ExportFailures.LastFailureAt.IsZero() {
		t.Errorf("export failures = %+v, want class rejected with a time", st.ExportFailures)
	}
	if st.Drops.ExportDroppedTotal != 0 || st.Drops.ParkedBatches != 0 || st.Drops.OutboxRecords < int64(len(refused)) {
		t.Errorf("drops = %+v, want every record still in the outbox", st.Drops)
	}

	otlpRecv.setLogFailure(0)
	waitUntil(t, 8*time.Second, "retained logs delivered", func() bool {
		for _, record := range otlpRecv.allLogs() {
			if record.GetEventName() == "hcp.terraform.run.transition" {
				delete(refused, otlpAttr(record.Attributes, "event.id"))
			}
		}
		return len(refused) == 0 && readExportStatus(t, svc).Drops.OutboxRecords == 0
	})
	if st := readExportStatus(t, svc); st.Drops.ExportDroppedTotal != 0 {
		t.Errorf("dropped %d records, want 0", st.Drops.ExportDroppedTotal)
	}
}

func TestService_ResourceAttributesReachEveryOTLPSignalOnly(t *testing.T) {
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
	cfg.OTLP.ResourceAttributes = map[string]string{"team": "synthetic-team"}
	svc, err := app.New(cfg,
		app.WithAdminListen("127.0.0.1:0"),
		app.WithPrometheusListen("127.0.0.1:0"),
		app.WithSchedulerInitialJitter(scheduler.NoJitter),
		app.WithOutboxDrainInterval(50*time.Millisecond),
		app.WithOTLPMetricsInterval(100*time.Millisecond),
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

	resources := func() map[string]*resourcepb.Resource {
		otlpRecv.mu.Lock()
		defer otlpRecv.mu.Unlock()
		out := make(map[string]*resourcepb.Resource)
		if len(otlpRecv.metricRequests) > 0 {
			out["metrics"] = otlpRecv.metricRequests[0].ResourceMetrics[0].Resource
		}
		if len(otlpRecv.logRequests) > 0 {
			out["logs"] = otlpRecv.logRequests[0].ResourceLogs[0].Resource
		}
		if len(otlpRecv.traceRequests) > 0 {
			out["traces"] = otlpRecv.traceRequests[0].ResourceSpans[0].Resource
		}
		return out
	}
	waitUntil(t, 15*time.Second, "all three OTLP signals received", func() bool { return len(resources()) == 3 })
	for signal, res := range resources() {
		if got := otlpAttr(res.Attributes, "team"); got != "synthetic-team" {
			t.Errorf("%s resource team = %q, want synthetic-team", signal, got)
		}
		if got := otlpAttr(res.Attributes, "service.name"); got != "hcp2otel" {
			t.Errorf("%s resource service.name = %q, want hcp2otel", signal, got)
		}
	}

	fams, _ := scrapePrometheus(t, svc.PrometheusURL())
	for name, fam := range fams {
		for _, m := range fam.GetMetric() {
			if got := promLabel(m, "team"); got != "" {
				t.Fatalf("Prometheus family %s carries team=%q; resource attributes are for OTLP only", name, got)
			}
		}
	}
}

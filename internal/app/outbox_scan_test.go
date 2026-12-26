package app

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	logspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	"google.golang.org/protobuf/proto"

	"github.com/rknightion/hcp2otel/internal/checkpoint"
	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/otlp"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/runs"
)

func TestOutboxScanRecovery(t *testing.T) {
	// Refuse the second batch. Capture even refused IDs to check exact replay.
	var mu sync.Mutex
	var batches [][]string
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		var req logspb.ExportLogsServiceRequest
		if err != nil || proto.Unmarshal(raw, &req) != nil {
			t.Error("bad OTLP request")
			w.WriteHeader(400)
			return
		}
		var ids []string
		for _, resource := range req.ResourceLogs {
			for _, scope := range resource.ScopeLogs {
				for _, rec := range scope.LogRecords {
					for _, attr := range rec.Attributes {
						if attr.Key == telemetry.AttrEventID {
							ids = append(ids, attr.Value.GetStringValue())
						}
					}
				}
			}
		}
		mu.Lock()
		defer mu.Unlock()
		batches = append(batches, ids)
		if len(batches) == 2 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/x-protobuf")
	}))
	defer receiver.Close()
	off := false
	cfg := config.OTLPConfig{Metrics: config.OTLPSignalConfig{Enabled: &off}, Traces: config.OTLPSignalConfig{Enabled: &off}}
	cfg.Resolved.Logs = config.ResolvedOTLPSignal{Enabled: true, Endpoint: receiver.URL, Protocol: "http/protobuf", Insecure: true, Timeout: 3 * time.Second, Compression: "none"}
	res, err := telemetry.NewResource("1.0.0", "test-instance")
	if err != nil {
		t.Fatal(err)
	}
	pipe, err := otlp.NewPipeline(t.Context(), cfg, res, otlp.WithRetryPolicy(otlp.RetryPolicy{Enabled: false}))
	if err != nil {
		t.Fatal(err)
	}
	defer pipe.Shutdown(context.Background())
	dir := t.TempDir()
	key := runs.StreamKey("example.invalid", "org-test")
	var decoded, largest int
	open := func() *checkpoint.Store {
		store, err := checkpoint.Open(dir, &checkpoint.Options{FaultHooks: &checkpoint.FaultHooks{AfterOutboxPeek: func(n int) { decoded += n; largest = max(largest, n) }}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = store.Close() })
		return store
	}
	svc := Service{checkpoints: open(), otlpPipeline: pipe}
	var page checkpoint.PageCommit
	var logs, metrics []string
	for i := range 600 {
		id := fmt.Sprintf("metric-%d", i)
		metrics = append(metrics, id)
		page.Outbox = append(page.Outbox, checkpoint.OutboxPayload{EventID: id, Kind: runs.OutboxKindRunMetricDelta, Body: []byte(`[]`)})
		if i >= 300 {
			id = fmt.Sprintf("log-%d", i)
			logs = append(logs, id)
			page.Outbox = append(page.Outbox, checkpoint.OutboxPayload{EventID: id, Kind: runs.OutboxKindRunTransition})
		}
	}
	if _, err := svc.checkpoints.CommitPage(key, page); err != nil {
		t.Fatal(err)
	}
	result, err := svc.DrainOutbox(t.Context())
	if err == nil || result.AckedRecords != 128 || result.ParkedRecords != 0 {
		t.Fatalf("refusal: %+v %v", result, err)
	}
	if decoded == 0 || decoded > 300+2*256 || largest > 128 {
		t.Errorf("before refusal decoded %d envelopes (largest peek %d), want at most 812 (128 per peek)", decoded, largest)
	}
	if err := svc.checkpoints.Close(); err != nil {
		t.Fatal(err)
	}
	svc.checkpoints = open()
	decoded, largest = 0, 0
	result, err = svc.DrainOutbox(t.Context())
	if err != nil || result.AckedRecords != 172 {
		t.Fatalf("retry: %+v %v", result, err)
	}
	if decoded == 0 || decoded > 772 || largest > 128 {
		t.Errorf("retry decoded %d envelopes (largest peek %d), want at most 772 (128 per peek)", decoded, largest)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(batches) != 4 {
		t.Fatalf("got %d batches", len(batches))
	}
	for i, want := range [][]string{logs[:128], logs[128:256], logs[128:256], logs[256:]} {
		if !slices.Equal(batches[i], want) {
			t.Fatalf("batch %d out of order: %v", i, batches[i])
		}
	}
	pending, err := svc.checkpoints.PeekOutbox(key, 0)
	if err != nil || len(pending) != len(metrics) {
		t.Fatalf("pending %d: %v", len(pending), err)
	}
	for i, rec := range pending {
		if rec.Payload.EventID != metrics[i] {
			t.Fatalf("metric %d: %s", i, rec.Payload.EventID)
		}
	}
}

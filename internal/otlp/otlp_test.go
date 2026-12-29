package otlp_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	oteltrace "go.opentelemetry.io/otel/trace"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	metricpb "go.opentelemetry.io/proto/otlp/metrics/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/otlp"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
)

func boolPtr(b bool) *bool { return &b }

func newTestResource(t *testing.T) telemetry.Resource {
	t.Helper()
	res, err := telemetry.NewResource("1.2.3", "inst-test-001")
	if err != nil {
		t.Fatalf("NewResource: %v", err)
	}
	return res
}

func newTestStore(t *testing.T, res telemetry.Resource) *snapshot.Store {
	t.Helper()
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	st, err := snapshot.NewStore(
		snapshot.WithResource(res),
		snapshot.WithClock(func() time.Time { return now }),
	)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	return st
}

func populateSampleSnapshot(t *testing.T, st *snapshot.Store) {
	t.Helper()
	ts := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	err := st.Publish(snapshot.PartitionUpdate{
		Key: snapshot.PartitionKey{
			Product:        "terraform",
			Host:           "app.terraform.io",
			OrganizationID: "org-123",
			Collector:      "inventory",
			Scope:          telemetry.ScopeOrganization,
		},
		Coverage:    snapshot.CoverageHealthy,
		CollectedAt: ts,
		Interval:    5 * time.Minute,
		Complete:    true,
		Observations: []telemetry.Observation{
			telemetry.NewGauge(
				telemetry.MetricWorkspaceCount,
				telemetry.ScopeOrganization,
				"org-123",
				42,
				telemetry.Attribute{Key: telemetry.AttrExecutionMode, Value: "remote"},
				telemetry.Attribute{Key: telemetry.AttrLockState, Value: "unlocked"},
			).WithObservedAt(ts),
		},
	})
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}

	err = st.AddCounter(telemetry.NewCounter(
		telemetry.MetricRunCompleted,
		telemetry.ScopeOrganization,
		"org-123",
		3,
		telemetry.Attribute{Key: telemetry.AttrOutcome, Value: "applied"},
		telemetry.Attribute{Key: telemetry.AttrOperation, Value: "plan_apply"},
	).WithObservedAt(ts))
	if err != nil {
		t.Fatalf("AddCounter: %v", err)
	}

	err = st.RecordHistogramSample(telemetry.NewHistogram(
		telemetry.MetricRunDuration,
		telemetry.ScopeOrganization,
		"org-123",
		nil,
		telemetry.Attribute{Key: telemetry.AttrPhase, Value: "apply"},
		telemetry.Attribute{Key: telemetry.AttrOutcome, Value: "applied"},
	).WithObservedAt(ts), 12.5)
	if err != nil {
		t.Fatalf("RecordHistogramSample: %v", err)
	}
}

func testOTLPConfig(endpoint, protocol, compression string, headers map[string]config.Secret, tlsCfg config.OTLPTLSConfig) config.OTLPConfig {
	sig := config.ResolvedOTLPSignal{
		Enabled:     true,
		Endpoint:    endpoint,
		Protocol:    protocol,
		Headers:     headers,
		Timeout:     2 * time.Second,
		Compression: compression,
		Insecure:    tlsCfg.Insecure != nil && *tlsCfg.Insecure,
		CAFile:      tlsCfg.CAFile,
		CertFile:    tlsCfg.CertFile,
		KeyFile:     tlsCfg.KeyFile,
	}
	return config.OTLPConfig{
		Enabled:     boolPtr(true),
		Endpoint:    endpoint,
		Protocol:    protocol,
		Compression: compression,
		Timeout:     config.Duration(2 * time.Second),
		TLS:         tlsCfg,
		Resolved: config.OTLPResolved{
			Metrics: sig,
			Logs:    sig,
			Traces:  sig,
		},
	}
}

func attrMapFromProto(kvs []*commonpb.KeyValue) map[string]string {
	out := make(map[string]string, len(kvs))
	for _, kv := range kvs {
		out[kv.GetKey()] = kv.GetValue().GetStringValue()
	}
	return out
}

// exportedPoints returns the count of instrument for errorType. An empty
// errorType selects the successful exports.
func exportedPoints(view *snapshot.ReadView, instrument, errorType string) (float64, bool) {
	for _, cp := range view.Counters {
		if cp.Observation.Instrument != instrument {
			continue
		}
		var got string
		for _, a := range cp.Observation.Attributes {
			if a.Key == telemetry.AttrErrorType {
				got = a.Value
			}
		}
		if got == errorType {
			return cp.Observation.Value, true
		}
	}
	return 0, false
}

func TestPipeline_AllSignals_HTTPAndGRPC(t *testing.T) {
	secretHeader := "Bearer synthetic-" + "header-token-value"

	cases := []struct {
		name        string
		protocol    string
		compression string
		mtls        bool
	}{
		{name: "http_protobuf_gzip", protocol: "http/protobuf", compression: "gzip"},
		{name: "grpc_gzip", protocol: "grpc", compression: "gzip"},
		{name: "http_protobuf_mtls", protocol: "http/protobuf", compression: "none", mtls: true},
		{name: "grpc_mtls", protocol: "grpc", compression: "none", mtls: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var tlsMat testMTLSMaterial
			var srvTLS *config.OTLPTLSConfig
			var rcv *localOTLPReceiver
			if tc.mtls {
				tlsMat = generateTestMTLS(t)
				rcv = newLocalOTLPReceiver(t, tlsMat.ServerTLS)
				srvTLS = &config.OTLPTLSConfig{
					Insecure: boolPtr(false),
					CAFile:   tlsMat.CAFile,
					CertFile: tlsMat.ClientCert,
					KeyFile:  tlsMat.ClientKey,
				}
			} else {
				rcv = newLocalOTLPReceiver(t, nil)
				srvTLS = &config.OTLPTLSConfig{Insecure: boolPtr(true)}
			}

			endpoint := rcv.HTTPURL()
			if tc.protocol == "grpc" {
				endpoint = rcv.GRPCAddr()
			}

			cfg := testOTLPConfig(
				endpoint,
				tc.protocol,
				tc.compression,
				map[string]config.Secret{"x-otlp-auth": config.NewSecret(secretHeader)},
				*srvTLS,
			)

			res := newTestResource(t)
			st := newTestStore(t, res)
			populateSampleSnapshot(t, st)

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			pipe, err := otlp.NewPipeline(ctx, cfg, res, otlp.WithCounterWriter(st))
			if err != nil {
				t.Fatalf("NewPipeline: %v", err)
			}

			// 1. Export snapshot metrics.
			if err := pipe.EnqueueSnapshot(st.Read()); err != nil {
				t.Fatalf("EnqueueSnapshot: %v", err)
			}

			// 2. Export structured log event synchronously.
			srcTime := time.Date(2026, 12, 12, 11, 59, 0, 0, time.UTC)
			obsTime := time.Date(2026, 12, 12, 12, 0, 1, 0, time.UTC)
			logRes, err := pipe.ExportLogs(ctx, []otlp.LogEvent{
				{
					EventID:        "evt-run-001",
					EventName:      "hcp.terraform.run.transition",
					SourceTime:     srcTime,
					ObservedTime:   obsTime,
					OrganizationID: "org-123",
					ProjectID:      "prj-456",
					WorkspaceID:    "ws-789",
					Outcome:        "applied",
					Action:         "run.completed",
					Body:           "Run completed successfully",
				},
			})
			if err != nil {
				t.Fatalf("ExportLogs: %v", err)
			}
			if !logRes.Acknowledged() || logRes.Accepted != 1 || logRes.Status != otlp.LogDeliveryAccepted {
				t.Fatalf("unexpected LogExportResult: %+v", logRes)
			}

			// 3. Emit optional HTTP client span via HTTPTransport.
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusOK)
			}))
			defer upstream.Close()

			httpClient := &http.Client{Transport: pipe.HTTPTransport(http.DefaultTransport)}
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, upstream.URL+"/api/v2/ping", nil)
			if err != nil {
				t.Fatalf("NewRequest: %v", err)
			}
			resp, err := httpClient.Do(req)
			if err != nil {
				t.Fatalf("HTTP client Do: %v", err)
			}
			_ = resp.Body.Close()

			if err := pipe.Shutdown(ctx); err != nil {
				t.Fatalf("Shutdown: %v", err)
			}

			// Verify metrics captured with resource and all three instrument kinds.
			rms := rcv.allResourceMetrics()
			if len(rms) == 0 {
				t.Fatalf("expected captured metrics, got 0")
			}
			resAttrs := attrMapFromProto(rms[0].GetResource().GetAttributes())
			if resAttrs["service.name"] != "hcp2otel" || resAttrs["service.version"] != "1.2.3" || resAttrs["service.instance.id"] != "inst-test-001" {
				t.Fatalf("unexpected metric resource attrs: %v", resAttrs)
			}

			foundMetrics := map[string]bool{}
			for _, rm := range rms {
				for _, sm := range rm.GetScopeMetrics() {
					for _, m := range sm.GetMetrics() {
						foundMetrics[m.GetName()] = true
						switch m.GetName() {
						case telemetry.MetricWorkspaceCount:
							if g, ok := m.GetData().(*metricpb.Metric_Gauge); !ok || len(g.Gauge.GetDataPoints()) == 0 {
								t.Fatalf("workspace.count missing gauge datapoints: %T", m.GetData())
							}
						case telemetry.MetricRunCompleted:
							sum, ok := m.GetData().(*metricpb.Metric_Sum)
							if !ok || !sum.Sum.GetIsMonotonic() || sum.Sum.GetAggregationTemporality() != metricpb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE {
								t.Fatalf("run.completed not cumulative monotonic sum")
							}
							dp := sum.Sum.GetDataPoints()[0]
							if dp.GetStartTimeUnixNano() == 0 || dp.GetAsDouble() != 3 {
								t.Fatalf("unexpected run.completed dp: start=%d val=%v", dp.GetStartTimeUnixNano(), dp.GetAsDouble())
							}
						case telemetry.MetricRunDuration:
							hist, ok := m.GetData().(*metricpb.Metric_Histogram)
							if !ok || hist.Histogram.GetAggregationTemporality() != metricpb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE {
								t.Fatalf("run.duration not cumulative histogram")
							}
							dp := hist.Histogram.GetDataPoints()[0]
							if dp.GetStartTimeUnixNano() == 0 || dp.GetCount() != 1 || dp.GetSum() != 12.5 || len(dp.GetExplicitBounds()) != len(telemetry.DefaultRunDurationBuckets) {
								t.Fatalf("unexpected histogram dp: count=%d sum=%v bounds=%d", dp.GetCount(), dp.GetSum(), len(dp.GetExplicitBounds()))
							}
						}
					}
				}
			}
			for _, want := range []string{telemetry.MetricWorkspaceCount, telemetry.MetricRunCompleted, telemetry.MetricRunDuration} {
				if !foundMetrics[want] {
					t.Errorf("missing expected metric %q in %v", want, foundMetrics)
				}
			}

			// Verify logs captured with resource, timestamps, and attributes.
			recs := rcv.allLogRecords()
			if len(recs) != 1 {
				t.Fatalf("expected 1 log record, got %d", len(recs))
			}
			rec := recs[0]
			if rec.GetTimeUnixNano() != uint64(srcTime.UnixNano()) || rec.GetObservedTimeUnixNano() != uint64(obsTime.UnixNano()) {
				t.Fatalf("log timestamps mismatch: time=%d obs=%d", rec.GetTimeUnixNano(), rec.GetObservedTimeUnixNano())
			}
			if rec.GetEventName() != "hcp.terraform.run.transition" {
				t.Fatalf("event_name = %q", rec.GetEventName())
			}
			lattrs := attrMapFromProto(rec.GetAttributes())
			if lattrs["event.id"] != "evt-run-001" || lattrs[telemetry.AttrOrganizationID] != "org-123" ||
				lattrs[telemetry.AttrProjectID] != "prj-456" || lattrs[telemetry.AttrWorkspaceID] != "ws-789" ||
				lattrs[telemetry.AttrOutcome] != "applied" || lattrs["action"] != "run.completed" {
				t.Fatalf("unexpected log attributes: %v", lattrs)
			}

			// Verify HTTP client span captured.
			spans := rcv.allSpans()
			if len(spans) == 0 {
				t.Fatalf("expected at least 1 HTTP client span")
			}
			sattrs := attrMapFromProto(spans[0].GetAttributes())
			if sattrs["http.request.method"] != "GET" {
				t.Fatalf("expected http.request.method=GET on client span, got %v", sattrs)
			}

			// Verify custom auth header and compression on captured metadata.
			_, _, _, metas := rcv.SnapshotCaptured()
			sawAuth := false
			sawGzip := false
			for _, m := range metas {
				if tc.protocol == "http/protobuf" {
					if m.Headers.Get("X-Otlp-Auth") == secretHeader {
						sawAuth = true
					}
					if m.ContentEnc == "gzip" {
						sawGzip = true
					}
				} else {
					vals := m.GRPCMeta.Get("x-otlp-auth")
					if len(vals) > 0 && vals[0] == secretHeader {
						sawAuth = true
					}
				}
			}
			if !sawAuth {
				t.Errorf("expected custom auth header on OTLP receiver")
			}
			if tc.protocol == "http/protobuf" && tc.compression == "gzip" && !sawGzip {
				t.Errorf("expected Content-Encoding: gzip on HTTP OTLP requests")
			}
		})
	}
}

func TestPipeline_TracesDisabled(t *testing.T) {
	rcv := newLocalOTLPReceiver(t, nil)
	res := newTestResource(t)
	cfg := testOTLPConfig(rcv.HTTPURL(), "http/protobuf", "none", nil, config.OTLPTLSConfig{Insecure: boolPtr(true)})
	cfg.Traces.Enabled = boolPtr(false)
	cfg.Resolved.Traces.Enabled = false

	ctx := context.Background()
	pipe, err := otlp.NewPipeline(ctx, cfg, res)
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}
	if pipe.TracesEnabled() {
		t.Fatalf("expected TracesEnabled() == false")
	}

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()

	cli := &http.Client{Transport: pipe.HTTPTransport(http.DefaultTransport)}
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, upstream.URL, nil)
	resp, err := cli.Do(req)
	if err != nil {
		t.Fatalf("Do: %v", err)
	}
	_ = resp.Body.Close()

	if err := pipe.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if rcv.TracesCount() != 0 {
		t.Fatalf("expected 0 traces when disabled, got %d", rcv.TracesCount())
	}
}

func TestLogExporter_PartialRejection_HTTPAndGRPC(t *testing.T) {
	for _, protoName := range []string{"http/protobuf", "grpc"} {
		t.Run(protoName, func(t *testing.T) {
			rcv := newLocalOTLPReceiver(t, nil)
			rcv.logsBehavior = func(_ int) receiverResponseBehavior {
				return receiverResponseBehavior{
					PartialRejected: 1,
					PartialMessage:  "1 log record rejected by schema",
				}
			}

			endpoint := rcv.HTTPURL()
			if protoName == "grpc" {
				endpoint = rcv.GRPCAddr()
			}
			res := newTestResource(t)
			st := newTestStore(t, res)
			cfg := testOTLPConfig(endpoint, protoName, "none", nil, config.OTLPTLSConfig{Insecure: boolPtr(true)})

			ctx := context.Background()
			exp, err := otlp.NewLogExporter(ctx, cfg.ResolvedLogs(), false, res, otlp.WithCounterWriter(st))
			if err != nil {
				t.Fatalf("NewLogExporter: %v", err)
			}
			defer func() { _ = exp.Shutdown(ctx) }()

			result, err := exp.ExportLogs(ctx, []otlp.LogEvent{
				{EventID: "evt-1", EventName: "hcp.terraform.audit.action", OrganizationID: "org-1"},
				{EventID: "evt-2", EventName: "hcp.terraform.audit.action", OrganizationID: "org-1"},
			})
			if err == nil {
				t.Fatalf("expected PartialRejectionError, got nil")
			}
			var partial *otlp.PartialRejectionError
			if !errors.As(err, &partial) {
				t.Fatalf("expected PartialRejectionError, got %T: %v", err, err)
			}
			if result.Acknowledged() {
				t.Fatalf("partial rejection must NOT return Acknowledged()==true")
			}
			if result.Status != otlp.LogDeliveryPartialRejection || result.RejectedCount != 1 || result.Accepted != 1 {
				t.Fatalf("unexpected partial rejection result: %+v", result)
			}

			drops, ok := exportedPoints(st.Read(), telemetry.MetricLogsExported, "partial_rejection")
			if !ok || drops != 1 {
				t.Fatalf("log records refused in a partial success = %v (ok=%v), want 1", drops, ok)
			}
			if sent, _ := exportedPoints(st.Read(), telemetry.MetricLogsExported, ""); sent != 1 {
				t.Fatalf("log records exported = %v, want the 1 the receiver kept", sent)
			}
		})
	}
}

func TestLogExporter_TransportFailureAndRetries(t *testing.T) {
	secretVal := "Bearer super-secret-canary-token-not-to-leak"
	fastRetry := otlp.RetryPolicy{
		Enabled:         true,
		InitialInterval: 5 * time.Millisecond,
		MaxInterval:     15 * time.Millisecond,
		MaxElapsedTime:  200 * time.Millisecond,
		MaxAttempts:     3,
	}

	t.Run("transient_then_success_http", func(t *testing.T) {
		rcv := newLocalOTLPReceiver(t, nil)
		rcv.logsBehavior = func(call int) receiverResponseBehavior {
			if call == 1 {
				return receiverResponseBehavior{HTTPStatus: http.StatusServiceUnavailable, HTTPBody: []byte("busy")}
			}
			return receiverResponseBehavior{}
		}
		res := newTestResource(t)
		cfg := testOTLPConfig(rcv.HTTPURL(), "http/protobuf", "none", nil, config.OTLPTLSConfig{Insecure: boolPtr(true)})
		exp, err := otlp.NewLogExporter(context.Background(), cfg.ResolvedLogs(), false, res, otlp.WithRetryPolicy(fastRetry))
		if err != nil {
			t.Fatalf("NewLogExporter: %v", err)
		}
		defer func() { _ = exp.Shutdown(context.Background()) }()

		resLog, err := exp.ExportLogs(context.Background(), []otlp.LogEvent{{EventID: "e1", EventName: "audit.event", OrganizationID: "org-1"}})
		if err != nil || !resLog.Acknowledged() {
			t.Fatalf("expected retry recovery to succeed, got res=%+v err=%v", resLog, err)
		}
	})

	t.Run("retry_exhausted_http_and_secret_redacted", func(t *testing.T) {
		rcv := newLocalOTLPReceiver(t, nil)
		var attempts atomic.Int32
		rcv.logsBehavior = func(_ int) receiverResponseBehavior {
			attempts.Add(1)
			return receiverResponseBehavior{HTTPStatus: http.StatusServiceUnavailable, HTTPBody: []byte("upstream down")}
		}
		res := newTestResource(t)
		cfg := testOTLPConfig(rcv.HTTPURL(), "http/protobuf", "none", map[string]config.Secret{"Authorization": config.NewSecret(secretVal)}, config.OTLPTLSConfig{Insecure: boolPtr(true)})
		exp, err := otlp.NewLogExporter(context.Background(), cfg.ResolvedLogs(), false, res, otlp.WithRetryPolicy(fastRetry))
		if err != nil {
			t.Fatalf("NewLogExporter: %v", err)
		}
		defer func() { _ = exp.Shutdown(context.Background()) }()

		resLog, err := exp.ExportLogs(context.Background(), []otlp.LogEvent{{EventID: "e1", EventName: "audit.event", OrganizationID: "org-1"}})
		if err == nil || resLog.Acknowledged() || resLog.Status != otlp.LogDeliveryFailed {
			t.Fatalf("expected unacknowledged failure, got res=%+v err=%v", resLog, err)
		}
		if attempts.Load() != 3 {
			t.Fatalf("expected 3 bounded retry attempts, got %d", attempts.Load())
		}
		if strings.Contains(err.Error(), secretVal) {
			t.Fatalf("secret header leaked into error message: %v", err)
		}
	})

	t.Run("non_retryable_grpc_invalid_argument", func(t *testing.T) {
		rcv := newLocalOTLPReceiver(t, nil)
		var attempts atomic.Int32
		rcv.logsBehavior = func(_ int) receiverResponseBehavior {
			attempts.Add(1)
			return receiverResponseBehavior{GRPCError: status.Error(codes.InvalidArgument, "bad request")}
		}
		res := newTestResource(t)
		cfg := testOTLPConfig(rcv.GRPCAddr(), "grpc", "none", nil, config.OTLPTLSConfig{Insecure: boolPtr(true)})
		exp, err := otlp.NewLogExporter(context.Background(), cfg.ResolvedLogs(), false, res, otlp.WithRetryPolicy(fastRetry))
		if err != nil {
			t.Fatalf("NewLogExporter: %v", err)
		}
		defer func() { _ = exp.Shutdown(context.Background()) }()

		resLog, err := exp.ExportLogs(context.Background(), []otlp.LogEvent{{EventID: "e1", EventName: "audit.event", OrganizationID: "org-1"}})
		if err == nil || resLog.Acknowledged() {
			t.Fatalf("expected failure, got res=%+v err=%v", resLog, err)
		}
		if attempts.Load() != 1 {
			t.Fatalf("non-retryable error must not retry, got %d attempts", attempts.Load())
		}
	})

	t.Run("per_signal_timeout", func(t *testing.T) {
		rcv := newLocalOTLPReceiver(t, nil)
		block := make(chan struct{})
		defer close(block)
		rcv.logsBehavior = func(_ int) receiverResponseBehavior {
			return receiverResponseBehavior{BlockChan: block}
		}
		res := newTestResource(t)
		cfg := testOTLPConfig(rcv.HTTPURL(), "http/protobuf", "none", nil, config.OTLPTLSConfig{Insecure: boolPtr(true)})
		sig := cfg.ResolvedLogs()
		sig.Timeout = 40 * time.Millisecond

		exp, err := otlp.NewLogExporter(context.Background(), sig, false, res, otlp.WithRetryPolicy(otlp.RetryPolicy{Enabled: false}))
		if err != nil {
			t.Fatalf("NewLogExporter: %v", err)
		}
		defer func() { _ = exp.Shutdown(context.Background()) }()

		start := time.Now()
		resLog, err := exp.ExportLogs(context.Background(), []otlp.LogEvent{{EventID: "e1", EventName: "audit.event", OrganizationID: "org-1"}})
		if err == nil || resLog.Acknowledged() {
			t.Fatalf("expected timeout failure, got res=%+v err=%v", resLog, err)
		}
		if time.Since(start) > 500*time.Millisecond {
			t.Fatalf("per-signal timeout took too long: %v", time.Since(start))
		}
	})
}

func TestLogExporter_RetryAfterBudget(t *testing.T) {
	now := time.Now().UTC()
	for _, tc := range []struct {
		name         string
		header       string
		wantAttempts int32
	}{
		{"seconds", "60", 1},
		{"future HTTP date", now.Add(time.Minute).Format(http.TimeFormat), 1},
		{"past HTTP date", now.Add(-time.Minute).Format(http.TimeFormat), 2},
		{"duration overflow", "10000000000", 1},
		{"integer overflow", "99999999999999999999", 1},
		{"malformed overflowing prefix", "99999999999999999999oops", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var attempts atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if attempts.Add(1) == 1 {
					w.Header().Set("Retry-After", tc.header)
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				w.WriteHeader(http.StatusOK)
			}))
			t.Cleanup(srv.Close)
			cfg := testOTLPConfig(srv.URL, "http/protobuf", "none", nil, config.OTLPTLSConfig{Insecure: boolPtr(true)})
			exp, err := otlp.NewLogExporter(t.Context(), cfg.ResolvedLogs(), false, newTestResource(t), otlp.WithRetryPolicy(otlp.RetryPolicy{
				Enabled:         true,
				InitialInterval: 5 * time.Millisecond,
				MaxElapsedTime:  time.Second,
				MaxAttempts:     2,
			}))
			if err != nil {
				t.Fatalf("NewLogExporter: %v", err)
			}
			t.Cleanup(func() { _ = exp.Shutdown(context.Background()) })

			res, err := exp.ExportLogs(t.Context(), []otlp.LogEvent{{EventID: "evt-1", EventName: "audit.event", OrganizationID: "org-1"}})
			if got := attempts.Load(); got != tc.wantAttempts {
				t.Errorf("HTTP attempts = %d, want %d", got, tc.wantAttempts)
			}
			if tc.wantAttempts == 1 {
				if err == nil || res.Acknowledged() || errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "503") {
					t.Fatalf("ExportLogs = %v, %v; want original HTTP 503 without waiting for the deadline", res, err)
				}
			} else if err != nil || !res.Acknowledged() {
				t.Fatalf("ExportLogs = %v, %v; want acknowledgement after normal backoff", res, err)
			}
		})
	}
}

func TestMetrics_BackpressureAndNonBlockingScrapes(t *testing.T) {
	rcv := newLocalOTLPReceiver(t, nil)
	block := make(chan struct{})
	firstStarted := make(chan struct{})
	var once sync.Once
	rcv.metricsBehavior = func(call int) receiverResponseBehavior {
		if call == 1 {
			once.Do(func() { close(firstStarted) })
			return receiverResponseBehavior{BlockChan: block}
		}
		return receiverResponseBehavior{}
	}

	res := newTestResource(t)
	st := newTestStore(t, res)
	populateSampleSnapshot(t, st)

	cfg := testOTLPConfig(rcv.HTTPURL(), "http/protobuf", "none", nil, config.OTLPTLSConfig{Insecure: boolPtr(true)})
	sig := cfg.ResolvedMetrics()
	sig.Timeout = 2 * time.Second

	mexp, err := otlp.NewMetricsExporter(
		context.Background(),
		sig,
		false,
		res,
		otlp.WithCounterWriter(st),
		otlp.WithMetricsQueueLimits(2, 1<<20),
		otlp.WithRetryPolicy(otlp.RetryPolicy{Enabled: false}),
	)
	if err != nil {
		t.Fatalf("NewMetricsExporter: %v", err)
	}

	view := st.Read()

	// Item 1 gets popped by worker and blocks in receiver.
	if err := mexp.EnqueueSnapshot(view); err != nil {
		t.Fatalf("enqueue 1: %v", err)
	}
	<-firstStarted

	// Items 2 and 3 fill the bounded queue (capacity 2).
	if err := mexp.EnqueueSnapshot(view); err != nil {
		t.Fatalf("enqueue 2: %v", err)
	}
	if err := mexp.EnqueueSnapshot(view); err != nil {
		t.Fatalf("enqueue 3: %v", err)
	}

	// Item 4 must immediately reject without blocking and increment drop counter.
	if err := mexp.EnqueueSnapshot(view); !errors.Is(err, otlp.ErrQueueFull) {
		t.Fatalf("expected ErrQueueFull, got %v", err)
	}

	// Concurrent scrapes (st.Read()) must never block while receiver is stalled.
	scrapeStart := time.Now()
	for i := 0; i < 20; i++ {
		sv := st.Read()
		if len(sv.Gauges) == 0 {
			t.Fatalf("expected gauges in concurrent scrape")
		}
	}
	if elapsed := time.Since(scrapeStart); elapsed > 100*time.Millisecond {
		t.Fatalf("concurrent scrapes took too long while OTLP receiver stalled: %v", elapsed)
	}

	drops, ok := exportedPoints(st.Read(), telemetry.MetricDataPointsExported, "queue_full")
	if !ok || drops < 1 {
		t.Fatalf("expected queue_full drop recorded, got %v (ok=%v)", drops, ok)
	}

	// EnqueueSnapshotWait applies bounded backpressure and times out cleanly.
	waitCtx, waitCancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer waitCancel()
	if err := mexp.EnqueueSnapshotWait(waitCtx, view); !errors.Is(err, otlp.ErrQueueFull) {
		t.Fatalf("expected ErrQueueFull on wait timeout, got %v", err)
	}

	// Unblock receiver and flush remaining queued snapshots.
	close(block)
	flushCtx, flushCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer flushCancel()
	if err := mexp.Shutdown(flushCtx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if rcv.MetricsCount() != 3 {
		t.Fatalf("expected all 3 admitted snapshots exported after unblock, got %d", rcv.MetricsCount())
	}
}

func TestLogs_BufferedQueueBackpressure(t *testing.T) {
	rcv := newLocalOTLPReceiver(t, nil)
	block := make(chan struct{})
	started := make(chan struct{})
	var once sync.Once
	rcv.logsBehavior = func(call int) receiverResponseBehavior {
		if call == 1 {
			once.Do(func() { close(started) })
			return receiverResponseBehavior{BlockChan: block}
		}
		return receiverResponseBehavior{}
	}

	res := newTestResource(t)
	st := newTestStore(t, res)
	cfg := testOTLPConfig(rcv.HTTPURL(), "http/protobuf", "none", nil, config.OTLPTLSConfig{Insecure: boolPtr(true)})

	exp, err := otlp.NewLogExporter(
		context.Background(),
		cfg.ResolvedLogs(),
		false,
		res,
		otlp.WithCounterWriter(st),
		otlp.WithLogsQueueLimits(2, 1<<20, 1),
		otlp.WithRetryPolicy(otlp.RetryPolicy{Enabled: false}),
	)
	if err != nil {
		t.Fatalf("NewLogExporter: %v", err)
	}

	ev := func(id string) otlp.LogEvent {
		return otlp.LogEvent{EventID: id, EventName: "hcp.terraform.audit.action", OrganizationID: "org-1"}
	}

	if err := exp.TryEnqueueLog(ev("e1")); err != nil {
		t.Fatalf("enqueue 1: %v", err)
	}
	<-started
	if err := exp.TryEnqueueLog(ev("e2")); err != nil {
		t.Fatalf("enqueue 2: %v", err)
	}
	if err := exp.TryEnqueueLog(ev("e3")); err != nil {
		t.Fatalf("enqueue 3: %v", err)
	}
	if err := exp.TryEnqueueLog(ev("e4")); !errors.Is(err, otlp.ErrQueueFull) {
		t.Fatalf("expected ErrQueueFull, got %v", err)
	}

	drops, ok := exportedPoints(st.Read(), telemetry.MetricLogsExported, "queue_full")
	if !ok || drops != 1 {
		t.Fatalf("expected logs queue_full=1, got %v (ok=%v)", drops, ok)
	}

	close(block)
	if err := exp.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if len(rcv.allLogRecords()) != 3 {
		t.Fatalf("expected 3 buffered logs delivered after unblock, got %d", len(rcv.allLogRecords()))
	}
}

func TestRedaction_LogsAndTraces(t *testing.T) {
	rcv := newLocalOTLPReceiver(t, nil)
	res := newTestResource(t)
	cfg := testOTLPConfig(rcv.HTTPURL(), "http/protobuf", "none", nil, config.OTLPTLSConfig{Insecure: boolPtr(true)})

	ctx := context.Background()
	pipe, err := otlp.NewPipeline(ctx, cfg, res)
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}

	// Build synthetic canaries dynamically so source files hold no address/email literals.
	canaryEmail := strings.Join([]string{"canary-user", "example.invalid"}, "@")
	canaryIP := strings.Join([]string{"203", "0", "113", "99"}, ".")
	canaryBearer := "Bearer " + "CANARY_SECRET_BEARER_98765"
	canaryHCPToken := "atlasv1." + "CANARY_HCP_TOKEN_VALUE"
	canaryURL := "https://" + "svc-user:superpass" + "@vault.invalid/api/v2/runs?secret=CANARY_QUERY_SECRET"
	canaryPayload := "CANARY_RAW_STATE_CONTENT"
	canaryHiddenActor := "actor-should-be-hidden"
	canarySmuggledActor := "actor-smuggled-attr"
	canaryAllowedActor := "actor-opt-in-007"

	// 1. Disallowed actor_id + forbidden keys + inline canary patterns in log event.
	res1, err := pipe.ExportLogs(ctx, []otlp.LogEvent{
		{
			EventID:        "evt-redact-1",
			EventName:      "hcp.terraform.audit.action",
			SourceTime:     time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC),
			OrganizationID: "org-1",
			Outcome:        "applied",
			ActorID:        canaryHiddenActor,
			AllowActorIDs:  false,
			Body:           fmt.Sprintf("call from %s by %s using %s and %s via %s", canaryIP, canaryEmail, canaryBearer, canaryHCPToken, canaryURL),
			Attributes: map[string]string{
				"actor_id":      canarySmuggledActor,
				"token":         canaryHCPToken,
				"email":         canaryEmail,
				"ip_address":    canaryIP,
				"raw_payload":   canaryPayload,
				"state_content": canaryPayload,
				"plan_output":   canaryPayload,
				"variable":      canaryPayload,
				"output":        canaryPayload,
				"console_log":   canaryPayload,
				"cookie":        "session=CANARY_COOKIE",
				"authorization": canaryBearer,
				"password":      "CANARY_PASSWORD",
				"safe_note":     "workspace-checked",
			},
		},
		{
			EventID:        "evt-redact-2",
			EventName:      "hcp.terraform.audit.action",
			SourceTime:     time.Date(2026, 12, 12, 12, 0, 1, 0, time.UTC),
			OrganizationID: "org-1",
			Outcome:        "applied",
			ActorID:        canaryAllowedActor,
			AllowActorIDs:  true,
		},
	})
	if err != nil || !res1.Acknowledged() {
		t.Fatalf("ExportLogs: res=%+v err=%v", res1, err)
	}

	// 2. Trace span with forbidden keys, URL credentials, and sensitive status description.
	tr := pipe.TracerProvider().Tracer("test")
	_, sp := tr.Start(ctx, "http.call")
	sp.SetAttributes(
		attribute.String("http.request.method", "GET"),
		attribute.String("url.full", canaryURL),
		attribute.String("token", canaryHCPToken),
		attribute.String("email", canaryEmail),
		attribute.String("actor_id", canaryHiddenActor),
		attribute.String("raw_payload", canaryPayload),
		attribute.String("ip", canaryIP),
		attribute.String("cookie", "CANARY_COOKIE"),
	)
	sp.SetStatus(otelcodes.Error, "failed with "+canaryBearer+" for "+canaryEmail)
	sp.End()

	if err := pipe.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	// Marshal captured protobufs and assert zero leakage across entire serialized payloads!
	_, logReqs, traceReqs, _ := rcv.SnapshotCaptured()
	if len(logReqs) != 1 || len(traceReqs) == 0 {
		t.Fatalf("expected captured logs (%d) and traces (%d)", len(logReqs), len(traceReqs))
	}

	logBytes, _ := proto.Marshal(logReqs[0])
	traceBytes, _ := proto.Marshal(traceReqs[0])

	forbiddenSubstrings := []string{
		canaryEmail,
		canaryIP,
		"CANARY_SECRET_BEARER_98765",
		"CANARY_HCP_TOKEN_VALUE",
		"superpass",
		"CANARY_QUERY_SECRET",
		canaryPayload,
		"CANARY_COOKIE",
		"CANARY_PASSWORD",
		canaryHiddenActor,
		canarySmuggledActor,
	}
	for _, needle := range forbiddenSubstrings {
		if strings.Contains(string(logBytes), needle) {
			t.Errorf("log protobuf payload leaked forbidden string %q", needle)
		}
		if strings.Contains(string(traceBytes), needle) {
			t.Errorf("trace protobuf payload leaked forbidden string %q", needle)
		}
	}

	// Verify safe_note and opted-in actor_id survived on respective log records.
	recs := rcv.allLogRecords()
	if len(recs) != 2 {
		t.Fatalf("expected 2 log records, got %d", len(recs))
	}
	attrs0 := attrMapFromProto(recs[0].GetAttributes())
	if attrs0["safe_note"] != "workspace-checked" {
		t.Errorf("expected safe_note preserved, got %v", attrs0)
	}
	if _, hasActor := attrs0["actor_id"]; hasActor {
		t.Errorf("expected actor_id absent when AllowActorIDs=false")
	}
	attrs1 := attrMapFromProto(recs[1].GetAttributes())
	if attrs1["actor_id"] != canaryAllowedActor {
		t.Errorf("expected opted-in actor_id=%q, got %v", canaryAllowedActor, attrs1)
	}
}

func TestShutdown_FinalFlushAndBoundedDeadline(t *testing.T) {
	t.Run("final_flush_delivers_queued_signals", func(t *testing.T) {
		rcv := newLocalOTLPReceiver(t, nil)
		res := newTestResource(t)
		st := newTestStore(t, res)
		populateSampleSnapshot(t, st)
		cfg := testOTLPConfig(rcv.HTTPURL(), "http/protobuf", "none", nil, config.OTLPTLSConfig{Insecure: boolPtr(true)})

		pipe, err := otlp.NewPipeline(context.Background(), cfg, res, otlp.WithCounterWriter(st))
		if err != nil {
			t.Fatalf("NewPipeline: %v", err)
		}

		if err := pipe.EnqueueSnapshot(st.Read()); err != nil {
			t.Fatalf("EnqueueSnapshot: %v", err)
		}
		if err := pipe.TryEnqueueLog(otlp.LogEvent{EventID: "flush-1", EventName: "audit.flush", OrganizationID: "org-1"}); err != nil {
			t.Fatalf("TryEnqueueLog: %v", err)
		}
		_, sp := pipe.TracerProvider().Tracer("test").Start(context.Background(), "flush.span")
		sp.End()

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := pipe.Shutdown(ctx); err != nil {
			t.Fatalf("Shutdown: %v", err)
		}

		if rcv.MetricsCount() < 1 || rcv.LogsCount() < 1 || rcv.TracesCount() < 1 {
			t.Fatalf("expected all queued signals flushed on shutdown; got metrics=%d logs=%d traces=%d",
				rcv.MetricsCount(), rcv.LogsCount(), rcv.TracesCount())
		}
		if err := pipe.EnqueueSnapshot(st.Read()); !errors.Is(err, otlp.ErrShuttingDown) {
			t.Fatalf("expected ErrShuttingDown after shutdown, got %v", err)
		}
		if _, err := pipe.ExportLogs(context.Background(), []otlp.LogEvent{{EventID: "post", EventName: "a", OrganizationID: "o"}}); !errors.Is(err, otlp.ErrShuttingDown) {
			t.Fatalf("expected ErrShuttingDown from ExportLogs after shutdown, got %v", err)
		}
	})

	t.Run("bounded_shutdown_deadline_when_stalled", func(t *testing.T) {
		rcv := newLocalOTLPReceiver(t, nil)
		block := make(chan struct{})
		defer close(block)
		started := make(chan struct{})
		var once sync.Once
		rcv.metricsBehavior = func(_ int) receiverResponseBehavior {
			once.Do(func() { close(started) })
			return receiverResponseBehavior{BlockChan: block}
		}

		res := newTestResource(t)
		st := newTestStore(t, res)
		populateSampleSnapshot(t, st)
		cfg := testOTLPConfig(rcv.HTTPURL(), "http/protobuf", "none", nil, config.OTLPTLSConfig{Insecure: boolPtr(true)})

		mexp, err := otlp.NewMetricsExporter(
			context.Background(),
			cfg.ResolvedMetrics(),
			false,
			res,
			otlp.WithCounterWriter(st),
			otlp.WithRetryPolicy(otlp.RetryPolicy{Enabled: false}),
		)
		if err != nil {
			t.Fatalf("NewMetricsExporter: %v", err)
		}

		if err := mexp.EnqueueSnapshot(st.Read()); err != nil {
			t.Fatalf("enqueue 1: %v", err)
		}
		<-started
		if err := mexp.EnqueueSnapshot(st.Read()); err != nil {
			t.Fatalf("enqueue 2: %v", err)
		}

		start := time.Now()
		shutCtx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		err = mexp.Shutdown(shutCtx)
		elapsed := time.Since(start)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected DeadlineExceeded on stalled shutdown, got %v", err)
		}
		if elapsed > 500*time.Millisecond {
			t.Fatalf("shutdown exceeded bounded deadline: %v", elapsed)
		}
		drops, ok := exportedPoints(st.Read(), telemetry.MetricDataPointsExported, "shutdown")
		if !ok || drops < 1 {
			t.Fatalf("expected shutdown drop accounting, got %v (ok=%v)", drops, ok)
		}
	})
}

func TestPipeline_HTTPProtocolAlias(t *testing.T) {
	for _, tc := range []struct {
		name         string
		yamlProtocol string
		envProtocol  string
	}{
		{name: "canonical", yamlProtocol: "  protocol: http/protobuf\n"},
		{name: "yaml_alias", yamlProtocol: "  protocol: http\n"},
		{name: "env_alias", envProtocol: "http"},
		{name: "default"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rcv := newLocalOTLPReceiver(t, nil)
			yamlCfg := fmt.Sprintf(`
terraform:
  organizations:
    - name: example
      token_env: TEST_HCP_TOK
otlp:
  endpoint: %s
%s`, rcv.HTTPURL(), tc.yamlProtocol)
			cfg, err := config.LoadBytes([]byte(yamlCfg), config.LoadOptions{
				LookupEnv: func(k string) (string, bool) {
					switch k {
					case "TEST_HCP_TOK":
						return "tok-synthetic", true
					case "OTEL_EXPORTER_OTLP_PROTOCOL":
						return tc.envProtocol, tc.envProtocol != ""
					default:
						return "", false
					}
				},
			})
			if err != nil {
				t.Fatalf("LoadBytes: %v", err)
			}

			res := newTestResource(t)
			st := newTestStore(t, res)
			populateSampleSnapshot(t, st)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			pipe, err := otlp.NewPipeline(ctx, cfg.OTLP, res)
			if err != nil {
				t.Fatalf("NewPipeline: %v", err)
			}
			defer func() {
				if err := pipe.Shutdown(ctx); err != nil {
					t.Errorf("Shutdown: %v", err)
				}
			}()
			if err := pipe.ExportSnapshot(ctx, st.Read()); err != nil {
				t.Fatalf("ExportSnapshot: %v", err)
			}
			if got := rcv.MetricsCount(); got != 1 {
				t.Errorf("HTTP receiver decoded %d metric requests, want 1", got)
			}
		})
	}
}

func TestPipeline_PeriodicMetricsLoopAndConfigIntegration(t *testing.T) {
	rcv := newLocalOTLPReceiver(t, nil)
	yamlCfg := fmt.Sprintf(`
terraform:
  organizations:
    - name: example
      token_env: TEST_HCP_TOK
otlp:
  endpoint: %s
  protocol: http/protobuf
  compression: gzip
  timeout: 2s
  tls:
    insecure: true
  headers:
    x-api-token: ${TEST_OTLP_HDR}
`, rcv.HTTPURL())

	cfg, err := config.LoadBytes([]byte(yamlCfg), config.LoadOptions{
		LookupEnv: func(k string) (string, bool) {
			switch k {
			case "TEST_HCP_TOK":
				return "tok-synthetic", true
			case "TEST_OTLP_HDR":
				return "hdr-synthetic-secret", true
			case "OTEL_EXPORTER_OTLP_ENDPOINT":
				return "http://127.0.0.1:4318", true // overridden by YAML otlp.endpoint
			default:
				return "", false
			}
		},
	})
	if err != nil {
		t.Fatalf("LoadBytes: %v", err)
	}

	res := newTestResource(t)
	st := newTestStore(t, res)
	populateSampleSnapshot(t, st)

	pipe, err := otlp.NewPipeline(context.Background(), cfg.OTLP, res, otlp.WithCounterWriter(st))
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}

	loopCtx, loopCancel := context.WithCancel(context.Background())
	loopDone := make(chan error, 1)
	go func() {
		loopDone <- pipe.StartMetricsLoop(loopCtx, st, 15*time.Millisecond)
	}()

	deadline := time.Now().Add(2 * time.Second)
	for rcv.MetricsCount() < 2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	loopCancel()
	if err := <-loopDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled from StartMetricsLoop, got %v", err)
	}

	if rcv.MetricsCount() < 2 {
		t.Fatalf("expected periodic loop to export at least 2 snapshots, got %d", rcv.MetricsCount())
	}
	if err := pipe.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
}

func TestLogs_BufferedQueueByteLimit(t *testing.T) {
	rcv := newLocalOTLPReceiver(t, nil)
	block := make(chan struct{})
	started := make(chan struct{})
	var once sync.Once
	rcv.logsBehavior = func(call int) receiverResponseBehavior {
		if call == 1 {
			once.Do(func() { close(started) })
			return receiverResponseBehavior{BlockChan: block}
		}
		return receiverResponseBehavior{}
	}

	res := newTestResource(t)
	st := newTestStore(t, res)
	cfg := testOTLPConfig(rcv.HTTPURL(), "http/protobuf", "none", nil, config.OTLPTLSConfig{Insecure: boolPtr(true)})

	// High item limit, tight byte limit (250 bytes).
	exp, err := otlp.NewLogExporter(
		context.Background(),
		cfg.ResolvedLogs(),
		false,
		res,
		otlp.WithCounterWriter(st),
		otlp.WithLogsQueueLimits(100, 250, 1),
		otlp.WithRetryPolicy(otlp.RetryPolicy{Enabled: false}),
	)
	if err != nil {
		t.Fatalf("NewLogExporter: %v", err)
	}

	bigEv := func(id string) otlp.LogEvent {
		return otlp.LogEvent{
			EventID:        id,
			EventName:      "hcp.terraform.audit.action",
			OrganizationID: "org-1",
			Body:           strings.Repeat("a", 150),
		}
	}

	if err := exp.TryEnqueueLog(bigEv("b1")); err != nil {
		t.Fatalf("enqueue b1: %v", err)
	}
	<-started
	if err := exp.TryEnqueueLog(bigEv("b2")); err != nil {
		t.Fatalf("enqueue b2: %v", err)
	}
	// Queue already holds >200 bytes; next ~220-byte item exceeds MaxBytes=250.
	if err := exp.TryEnqueueLog(bigEv("b3")); !errors.Is(err, otlp.ErrQueueFull) {
		t.Fatalf("expected ErrQueueFull on byte limit, got %v", err)
	}

	close(block)
	if err := exp.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
}

func TestLogExporter_RejectUnexpectedHTTPResponseContentType(t *testing.T) {
	cases := []struct {
		name        string
		contentType string
		body        string
		wantAck     bool
	}{
		{name: "html_200_rejected", contentType: "text/html; charset=utf-8", body: "<html>proxy error</html>", wantAck: false},
		{name: "json_200_rejected", contentType: "application/json", body: `{"status":"ok"}`, wantAck: false},
		{name: "empty_body_text_plain_rejected", contentType: "text/plain", body: "", wantAck: false},
		{name: "missing_ct_nonempty_body_rejected", contentType: "", body: "unexpected-text", wantAck: false},
		{name: "missing_ct_empty_body_accepted", contentType: "", body: "", wantAck: true},
		{name: "protobuf_empty_body_accepted", contentType: "application/x-protobuf", body: "", wantAck: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if tc.contentType != "" {
					w.Header().Set("Content-Type", tc.contentType)
				}
				w.WriteHeader(http.StatusOK)
				if tc.body != "" {
					_, _ = w.Write([]byte(tc.body))
				}
			}))
			defer srv.Close()

			res := newTestResource(t)
			cfg := testOTLPConfig(srv.URL, "http/protobuf", "none", nil, config.OTLPTLSConfig{Insecure: boolPtr(true)})
			exp, err := otlp.NewLogExporter(context.Background(), cfg.ResolvedLogs(), false, res, otlp.WithRetryPolicy(otlp.RetryPolicy{Enabled: false}))
			if err != nil {
				t.Fatalf("NewLogExporter: %v", err)
			}
			defer func() { _ = exp.Shutdown(context.Background()) }()

			resLog, err := exp.ExportLogs(context.Background(), []otlp.LogEvent{{
				EventID:        "evt-ct-1",
				EventName:      "hcp.terraform.audit.action",
				OrganizationID: "org-1",
			}})
			if tc.wantAck {
				if err != nil || !resLog.Acknowledged() || resLog.Status != otlp.LogDeliveryAccepted {
					t.Fatalf("expected ack, got res=%+v err=%v", resLog, err)
				}
				return
			}
			if err == nil || resLog.Acknowledged() || resLog.Status != otlp.LogDeliveryFailed {
				t.Fatalf("expected LogDeliveryFailed and non-nil error, got res=%+v err=%v", resLog, err)
			}
		})
	}
}

func TestRedaction_TraceStringSliceAttributes(t *testing.T) {
	rcv := newLocalOTLPReceiver(t, nil)
	res := newTestResource(t)
	cfg := testOTLPConfig(rcv.HTTPURL(), "http/protobuf", "none", nil, config.OTLPTLSConfig{Insecure: boolPtr(true)})

	ctx := context.Background()
	pipe, err := otlp.NewPipeline(ctx, cfg, res)
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}

	canaryEmail := strings.Join([]string{"slice-user", "example.invalid"}, "@")
	canaryBearer := "Bearer " + "CANARY_SLICE_BEARER_SECRET"
	canaryForbiddenSlice := "CANARY_FORBIDDEN_SLICE_VAL"

	tr := pipe.TracerProvider().Tracer("test")
	_, sp := tr.Start(ctx, "slice.span")
	sp.SetAttributes(
		attribute.StringSlice("diagnostics", []string{"diag-ok", canaryBearer, canaryEmail}),
		attribute.StringSlice("secret_notes", []string{canaryForbiddenSlice}),
	)
	sp.AddEvent("diagnostics.event", oteltrace.WithAttributes(
		attribute.StringSlice("diagnostics", []string{"evt-ok", canaryBearer, canaryEmail}),
		attribute.StringSlice("secret_notes", []string{canaryForbiddenSlice}),
	))
	sp.End()

	if err := pipe.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	_, _, traceReqs, _ := rcv.SnapshotCaptured()
	if len(traceReqs) == 0 {
		t.Fatalf("expected captured traces")
	}
	var allTraceBytes []byte
	for _, req := range traceReqs {
		b, _ := proto.Marshal(req)
		allTraceBytes = append(allTraceBytes, b...)
	}
	payload := string(allTraceBytes)
	for _, needle := range []string{"CANARY_SLICE_BEARER_SECRET", canaryEmail, canaryForbiddenSlice} {
		if strings.Contains(payload, needle) {
			t.Errorf("trace protobuf payload leaked forbidden slice value %q", needle)
		}
	}
	for _, safe := range []string{"diag-ok", "evt-ok"} {
		if !strings.Contains(payload, safe) {
			t.Errorf("expected safe slice element %q preserved in trace payload", safe)
		}
	}
}

func TestFlush_BroadcastsToAllConcurrentWaiters(t *testing.T) {
	rcv := newLocalOTLPReceiver(t, nil)
	block := make(chan struct{})
	started := make(chan struct{})
	var once sync.Once
	rcv.metricsBehavior = func(call int) receiverResponseBehavior {
		if call == 1 {
			once.Do(func() { close(started) })
			return receiverResponseBehavior{BlockChan: block}
		}
		return receiverResponseBehavior{}
	}

	res := newTestResource(t)
	st := newTestStore(t, res)
	populateSampleSnapshot(t, st)
	cfg := testOTLPConfig(rcv.HTTPURL(), "http/protobuf", "none", nil, config.OTLPTLSConfig{Insecure: boolPtr(true)})

	mexp, err := otlp.NewMetricsExporter(
		context.Background(),
		cfg.ResolvedMetrics(),
		false,
		res,
		otlp.WithCounterWriter(st),
		otlp.WithRetryPolicy(otlp.RetryPolicy{Enabled: false}),
	)
	if err != nil {
		t.Fatalf("NewMetricsExporter: %v", err)
	}
	defer func() { _ = mexp.Shutdown(context.Background()) }()

	view := st.Read()
	if err := mexp.EnqueueSnapshot(view); err != nil {
		t.Fatalf("enqueue 1: %v", err)
	}
	<-started
	if err := mexp.EnqueueSnapshot(view); err != nil {
		t.Fatalf("enqueue 2: %v", err)
	}

	const waiters = 5
	errCh := make(chan error, waiters)
	var wg sync.WaitGroup
	wg.Add(waiters)
	for i := 0; i < waiters; i++ {
		go func() {
			defer wg.Done()
			errCh <- mexp.Flush(context.Background())
		}()
	}

	// Give waiters a moment to park in waitFlush before unblocking the receiver.
	time.Sleep(25 * time.Millisecond)
	close(block)

	doneCh := make(chan struct{})
	go func() {
		wg.Wait()
		close(doneCh)
	}()

	select {
	case <-doneCh:
	case <-time.After(2 * time.Second):
		t.Fatalf("one or more concurrent Flush waiters remained blocked")
	}
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatalf("Flush waiter returned error: %v", err)
		}
	}
}

func TestPipeline_SignalSpecificEnvEndpointRouting(t *testing.T) {
	var mu sync.Mutex
	var paths []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		paths = append(paths, r.URL.Path)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	yamlCfg := `
terraform:
  organizations:
    - name: example
      token_env: TEST_HCP_TOK
otlp:
  protocol: http/protobuf
  tls:
    insecure: true
`
	cfg, err := config.LoadBytes([]byte(yamlCfg), config.LoadOptions{
		LookupEnv: func(k string) (string, bool) {
			switch k {
			case "TEST_HCP_TOK":
				return "tok-synthetic", true
			case "OTEL_EXPORTER_OTLP_ENDPOINT":
				return srv.URL + "/base", true
			case "OTEL_EXPORTER_OTLP_LOGS_ENDPOINT":
				return srv.URL + "/custom/logs", true
			default:
				return "", false
			}
		},
	})
	if err != nil {
		t.Fatalf("LoadBytes: %v", err)
	}

	res := newTestResource(t)
	st := newTestStore(t, res)
	populateSampleSnapshot(t, st)

	ctx := context.Background()
	pipe, err := otlp.NewPipeline(ctx, cfg.OTLP, res, otlp.WithCounterWriter(st))
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}

	if err := pipe.ExportSnapshot(ctx, st.Read()); err != nil {
		t.Fatalf("ExportSnapshot: %v", err)
	}
	logRes, err := pipe.ExportLogs(ctx, []otlp.LogEvent{{
		EventID:        "evt-route-1",
		EventName:      "hcp.terraform.audit.action",
		OrganizationID: "org-1",
	}})
	if err != nil || !logRes.Acknowledged() {
		t.Fatalf("ExportLogs: res=%+v err=%v", logRes, err)
	}
	_, sp := pipe.TracerProvider().Tracer("test").Start(ctx, "route.span")
	sp.End()
	if err := pipe.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	mu.Lock()
	gotPaths := append([]string(nil), paths...)
	mu.Unlock()

	seen := map[string]bool{}
	for _, p := range gotPaths {
		seen[p] = true
	}
	if !seen["/base/v1/metrics"] {
		t.Errorf("expected base metrics path /base/v1/metrics, got %v", gotPaths)
	}
	if !seen["/custom/logs"] {
		t.Errorf("expected signal-specific logs path /custom/logs, got %v", gotPaths)
	}
	if seen["/custom/logs/v1/logs"] {
		t.Errorf("signal-specific logs endpoint must NOT double-append /v1/logs, got %v", gotPaths)
	}
	if !seen["/base/v1/traces"] {
		t.Errorf("expected base traces path /base/v1/traces, got %v", gotPaths)
	}
}

func TestMetrics_CumulativeTimestampsAdvanceAtSnapshotReadTime(t *testing.T) {
	rcv := newLocalOTLPReceiver(t, nil)
	res := newTestResource(t)

	t0 := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	t1 := t0.Add(10 * time.Second)
	t2 := t0.Add(70 * time.Second)

	cur := t0
	var mu sync.Mutex
	st, err := snapshot.NewStore(
		snapshot.WithResource(res),
		snapshot.WithClock(func() time.Time {
			mu.Lock()
			defer mu.Unlock()
			return cur
		}),
	)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	if err := st.AddCounter(telemetry.NewCounter(
		telemetry.MetricRunCompleted,
		telemetry.ScopeOrganization,
		"org-123",
		2,
		telemetry.Attribute{Key: telemetry.AttrOutcome, Value: "applied"},
		telemetry.Attribute{Key: telemetry.AttrOperation, Value: "plan_apply"},
	)); err != nil {
		t.Fatalf("AddCounter: %v", err)
	}
	if err := st.RecordHistogramSample(telemetry.NewHistogram(
		telemetry.MetricRunDuration,
		telemetry.ScopeOrganization,
		"org-123",
		nil,
		telemetry.Attribute{Key: telemetry.AttrPhase, Value: "apply"},
		telemetry.Attribute{Key: telemetry.AttrOutcome, Value: "applied"},
	), 5.0); err != nil {
		t.Fatalf("RecordHistogramSample: %v", err)
	}

	cfg := testOTLPConfig(rcv.HTTPURL(), "http/protobuf", "none", nil, config.OTLPTLSConfig{Insecure: boolPtr(true)})
	ctx := context.Background()
	pipe, err := otlp.NewPipeline(ctx, cfg, res)
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}
	defer func() { _ = pipe.Shutdown(ctx) }()

	// First export at t1, second export at t2 with NO intervening increments.
	mu.Lock()
	cur = t1
	mu.Unlock()
	if err := pipe.ExportSnapshot(ctx, st.Read()); err != nil {
		t.Fatalf("ExportSnapshot t1: %v", err)
	}

	mu.Lock()
	cur = t2
	mu.Unlock()
	if err := pipe.ExportSnapshot(ctx, st.Read()); err != nil {
		t.Fatalf("ExportSnapshot t2: %v", err)
	}

	rms := rcv.allResourceMetrics()
	if len(rms) != 2 {
		t.Fatalf("expected 2 ResourceMetrics exports, got %d", len(rms))
	}

	extractTimes := func(rm *metricpb.ResourceMetrics) (cStart, cTime, hStart, hTime uint64) {
		for _, sm := range rm.GetScopeMetrics() {
			for _, m := range sm.GetMetrics() {
				switch m.GetName() {
				case telemetry.MetricRunCompleted:
					dp := m.GetSum().GetDataPoints()[0]
					cStart, cTime = dp.GetStartTimeUnixNano(), dp.GetTimeUnixNano()
				case telemetry.MetricRunDuration:
					dp := m.GetHistogram().GetDataPoints()[0]
					hStart, hTime = dp.GetStartTimeUnixNano(), dp.GetTimeUnixNano()
				}
			}
		}
		return cStart, cTime, hStart, hTime
	}

	cStart1, cTime1, hStart1, hTime1 := extractTimes(rms[0])
	cStart2, cTime2, hStart2, hTime2 := extractTimes(rms[1])

	wantStart := uint64(t0.UnixNano())
	if cStart1 != wantStart || cStart2 != wantStart || hStart1 != wantStart || hStart2 != wantStart {
		t.Fatalf("StartTime changed across snapshots: c=(%d,%d) h=(%d,%d) want=%d", cStart1, cStart2, hStart1, hStart2, wantStart)
	}
	if cTime1 != uint64(t1.UnixNano()) || cTime2 != uint64(t2.UnixNano()) {
		t.Fatalf("counter timestamps = (%d, %d), want (%d, %d)", cTime1, cTime2, t1.UnixNano(), t2.UnixNano())
	}
	if hTime1 != uint64(t1.UnixNano()) || hTime2 != uint64(t2.UnixNano()) {
		t.Fatalf("histogram timestamps = (%d, %d), want (%d, %d)", hTime1, hTime2, t1.UnixNano(), t2.UnixNano())
	}
}

func TestRedaction_TraceSpanLinkAttributes(t *testing.T) {
	rcv := newLocalOTLPReceiver(t, nil)
	res := newTestResource(t)
	cfg := testOTLPConfig(rcv.HTTPURL(), "http/protobuf", "none", nil, config.OTLPTLSConfig{Insecure: boolPtr(true)})

	ctx := context.Background()
	pipe, err := otlp.NewPipeline(ctx, cfg, res)
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}

	canaryEmail := strings.Join([]string{"link-user", "example.invalid"}, "@")
	canaryBearer := "Bearer " + "CANARY_LINK_BEARER_SECRET"
	canaryPayload := "CANARY_LINK_RAW_PAYLOAD"

	tr := pipe.TracerProvider().Tracer("test")
	_, parent := tr.Start(ctx, "parent.span")
	parentSC := parent.SpanContext()
	parent.End()

	_, sp := tr.Start(ctx, "linked.span", oteltrace.WithLinks(oteltrace.Link{
		SpanContext: parentSC,
		Attributes: []attribute.KeyValue{
			attribute.String("link.kind", "retry"),
			attribute.String("authorization", canaryBearer),
			attribute.String("email", canaryEmail),
			attribute.String("raw_payload", canaryPayload),
			attribute.String("note", "retried with "+canaryBearer+" for "+canaryEmail),
		},
	}))
	sp.End()

	if err := pipe.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	_, _, traceReqs, _ := rcv.SnapshotCaptured()
	if len(traceReqs) == 0 {
		t.Fatalf("expected captured trace requests")
	}
	var rawBytes []byte
	for _, req := range traceReqs {
		b, _ := proto.Marshal(req)
		rawBytes = append(rawBytes, b...)
	}
	payload := string(rawBytes)
	for _, needle := range []string{"CANARY_LINK_BEARER_SECRET", canaryEmail, canaryPayload} {
		if strings.Contains(payload, needle) {
			t.Errorf("trace protobuf payload leaked span link secret %q", needle)
		}
	}
	if !strings.Contains(payload, "retry") {
		t.Errorf("expected safe span link attribute 'retry' preserved")
	}
}

func TestRedaction_TraceURLAndServerAddressIPLiteralsAndPathTokens(t *testing.T) {
	rcv := newLocalOTLPReceiver(t, nil)
	res := newTestResource(t)
	cfg := testOTLPConfig(rcv.HTTPURL(), "http/protobuf", "none", nil, config.OTLPTLSConfig{Insecure: boolPtr(true)})

	ctx := context.Background()
	pipe, err := otlp.NewPipeline(ctx, cfg, res)
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}

	ip4 := strings.Join([]string{"198", "51", "100", "10"}, ".")
	ip6 := strings.Join([]string{"2001", "db8", "", "1"}, ":")
	pathTok := "tok-" + "CANARY_URL_PATH_TOKEN"
	v6Tok := "atlasv1." + "CANARY_V6_PATH_TOKEN"

	tr := pipe.TracerProvider().Tracer("test")
	_, sp := tr.Start(ctx, "http.ip.span")
	sp.SetAttributes(
		attribute.String("server.address", ip4),
		attribute.String("url.path", "/api/v2/"+pathTok),
		attribute.String("url.full", "https://"+ip4+"/api/v2/"+pathTok),
	)
	sp.End()

	_, sp6 := tr.Start(ctx, "http.ipv6.span")
	sp6.SetAttributes(
		attribute.String("server.address", ip6),
		attribute.String("url.full", "https://["+ip6+"]:8443/api/v2/"+v6Tok),
	)
	sp6.End()

	if err := pipe.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	_, _, traceReqs, _ := rcv.SnapshotCaptured()
	if len(traceReqs) == 0 {
		t.Fatalf("expected captured trace requests")
	}
	var rawBytes []byte
	for _, req := range traceReqs {
		b, _ := proto.Marshal(req)
		rawBytes = append(rawBytes, b...)
	}
	payload := string(rawBytes)
	for _, needle := range []string{ip4, ip6, "CANARY_URL_PATH_TOKEN", "CANARY_V6_PATH_TOKEN"} {
		if strings.Contains(payload, needle) {
			t.Errorf("trace protobuf payload leaked sensitive URL/IP value %q", needle)
		}
	}
}

func TestExportSnapshot_OrdersAfterQueuedViews(t *testing.T) {
	rcv := newLocalOTLPReceiver(t, nil)
	block := make(chan struct{})
	started := make(chan struct{})
	var once, releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(block) }) }
	t.Cleanup(release)
	rcv.metricsBehavior = func(call int) receiverResponseBehavior {
		if call == 1 {
			once.Do(func() { close(started) })
			return receiverResponseBehavior{BlockChan: block}
		}
		return receiverResponseBehavior{}
	}

	res := newTestResource(t)
	t0 := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	cur := t0
	var clockMu sync.Mutex
	st, err := snapshot.NewStore(
		snapshot.WithResource(res),
		snapshot.WithClock(func() time.Time {
			clockMu.Lock()
			defer clockMu.Unlock()
			return cur
		}),
	)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	populateSampleSnapshot(t, st)
	setClock := func(d time.Duration) {
		clockMu.Lock()
		cur = t0.Add(d)
		clockMu.Unlock()
	}

	cfg := testOTLPConfig(rcv.HTTPURL(), "http/protobuf", "none", nil, config.OTLPTLSConfig{Insecure: boolPtr(true)})
	mexp, err := otlp.NewMetricsExporter(
		context.Background(),
		cfg.ResolvedMetrics(),
		false,
		res,
		otlp.WithCounterWriter(st),
		otlp.WithRetryPolicy(otlp.RetryPolicy{Enabled: false}),
		otlp.WithMetricsQueueLimits(256, 1<<20),
	)
	if err != nil {
		t.Fatalf("NewMetricsExporter: %v", err)
	}
	defer func() { _ = mexp.Shutdown(context.Background()) }()

	// View 1 is in flight (blocked at the receiver), view 2 is queued behind it.
	setClock(10 * time.Second)
	if err := mexp.EnqueueSnapshot(st.Read()); err != nil {
		t.Fatalf("enqueue 1: %v", err)
	}
	<-started
	// Many queued views give the final export many chances to take the exporter's
	// internal lock ahead of the worker, so an unordered final export is caught
	// reliably rather than occasionally.
	const queued = 100
	for i := 1; i <= queued; i++ {
		setClock(time.Duration(10+i) * time.Second)
		if err := mexp.EnqueueSnapshot(st.Read()); err != nil {
			t.Fatalf("enqueue %d: %v", i+1, err)
		}
	}

	// The final, newest view is exported directly while the worker still holds
	// older views.
	setClock(time.Duration(10+queued+1) * time.Second)
	final := st.Read()
	finalDone := make(chan error, 1)
	go func() { finalDone <- mexp.ExportSnapshot(context.Background(), final) }()

	time.Sleep(100 * time.Millisecond)
	release()
	if err := <-finalDone; err != nil {
		t.Fatalf("final ExportSnapshot: %v", err)
	}
	if err := mexp.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	rms := rcv.allResourceMetrics()
	if len(rms) != queued+2 {
		t.Fatalf("expected %d exports, got %d", queued+2, len(rms))
	}
	var prev uint64
	for i, rm := range rms {
		var ts uint64
		for _, sm := range rm.GetScopeMetrics() {
			for _, m := range sm.GetMetrics() {
				if m.GetName() == telemetry.MetricRunCompleted {
					ts = m.GetSum().GetDataPoints()[0].GetTimeUnixNano()
				}
			}
		}
		if ts == 0 || ts <= prev {
			t.Fatalf("export %d has sample time %d, not after previous %d: final view overtook queued views", i, ts, prev)
		}
		prev = ts
	}
}

package otlp_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/otlp"
	"github.com/rknightion/hcp2otel/internal/telemetry"
)

// The SDK exporters report a partial success as an error whose type is internal
// to them. The records the receiver kept must still count as exported.
func TestExportedCountsPartialSuccess(t *testing.T) {
	for _, tc := range []struct {
		name         string
		behavior     receiverResponseBehavior
		wantRejected float64
	}{
		{"accepted", receiverResponseBehavior{}, 0},
		{"one refused", receiverResponseBehavior{PartialRejected: 1, PartialMessage: "synthetic (9 of 9) refusal"}, 1},
		{"warning only", receiverResponseBehavior{PartialMessage: "synthetic warning"}, 0},
	} {
		for _, protocol := range []string{"http/protobuf", "grpc"} {
			t.Run(tc.name+" "+protocol, func(t *testing.T) {
				ctx := context.Background()
				rcv := newLocalOTLPReceiver(t, nil)
				answer := func(int) receiverResponseBehavior { return tc.behavior }
				rcv.metricsBehavior, rcv.tracesBehavior = answer, answer
				endpoint := rcv.HTTPURL()
				if protocol == "grpc" {
					endpoint = rcv.GRPCAddr()
				}
				res := newTestResource(t)
				st := newTestStore(t, res)
				populateSampleSnapshot(t, st)
				cfg := testOTLPConfig(endpoint, protocol, "none", nil, config.OTLPTLSConfig{Insecure: boolPtr(true)})
				cfg.Traces.Enabled = boolPtr(true)
				pipe, err := otlp.NewPipeline(ctx, cfg, res, otlp.WithCounterWriter(st))
				if err != nil {
					t.Fatalf("NewPipeline: %v", err)
				}
				defer func() { _ = pipe.Shutdown(ctx) }()

				_ = pipe.ExportSnapshot(ctx, st.Read())
				upstream := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
				defer upstream.Close()
				client := &http.Client{Transport: pipe.HTTPTransport(http.DefaultTransport)}
				for range 2 {
					resp, err := client.Get(upstream.URL)
					if err != nil {
						t.Fatal(err)
					}
					_, _ = io.Copy(io.Discard, resp.Body)
					_ = resp.Body.Close()
				}
				_ = pipe.ForceFlush(ctx)

				var points int
				rcv.mu.Lock()
				for _, m := range rcv.metricsReqs[0].GetResourceMetrics()[0].GetScopeMetrics()[0].GetMetrics() {
					points += len(m.GetGauge().GetDataPoints()) + len(m.GetSum().GetDataPoints()) + len(m.GetHistogram().GetDataPoints())
				}
				rcv.mu.Unlock()
				// The two requests above make 2 spans.
				for instrument, submitted := range map[string]float64{
					telemetry.MetricDataPointsExported: float64(points),
					telemetry.MetricSpansExported:      2,
				} {
					sent, _ := exportedPoints(st.Read(), instrument, "")
					rejected, _ := exportedPoints(st.Read(), instrument, "partial_rejection")
					if rejected != tc.wantRejected || sent != submitted-tc.wantRejected {
						t.Errorf("%s: exported %v and rejected %v, want %v and %v", instrument, sent, rejected, submitted-tc.wantRejected, tc.wantRejected)
					}
				}
			})
		}
	}
}

// The HTTP conventions type the status code and the port as integers.
func TestRequestMetricUsesConventionAttributeTypes(t *testing.T) {
	ctx := context.Background()
	rcv := newLocalOTLPReceiver(t, nil)
	res := newTestResource(t)
	st := newTestStore(t, res)
	if err := st.RecordHistogramSample(telemetry.NewHistogram(telemetry.MetricRequestDuration, telemetry.ScopeGlobal, "", nil,
		telemetry.Attribute{Key: telemetry.AttrRouteTemplate, Value: "organizations"},
		telemetry.Attribute{Key: telemetry.AttrRequestMethod, Value: "GET"},
		telemetry.Attribute{Key: telemetry.AttrServerAddress, Value: "api.example"},
		telemetry.Attribute{Key: telemetry.AttrServerPort, Value: "443"},
		telemetry.Attribute{Key: telemetry.AttrResponseStatus, Value: "503"},
		telemetry.Attribute{Key: telemetry.AttrErrorType, Value: "503"},
	), time.Second.Seconds()); err != nil {
		t.Fatal(err)
	}
	cfg := testOTLPConfig(rcv.HTTPURL(), "http/protobuf", "none", nil, config.OTLPTLSConfig{Insecure: boolPtr(true)})
	exp, err := otlp.NewMetricsExporter(ctx, cfg.ResolvedMetrics(), false, res)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = exp.Shutdown(ctx) }()
	if err := exp.ExportSnapshot(ctx, st.Read()); err != nil {
		t.Fatal(err)
	}

	rcv.mu.Lock()
	defer rcv.mu.Unlock()
	metric := rcv.metricsReqs[0].GetResourceMetrics()[0].GetScopeMetrics()[0].GetMetrics()[0]
	ints := map[string]int64{}
	strs := map[string]string{}
	for _, kv := range metric.GetHistogram().GetDataPoints()[0].GetAttributes() {
		ints[kv.GetKey()], strs[kv.GetKey()] = kv.GetValue().GetIntValue(), kv.GetValue().GetStringValue()
	}
	if ints["http.response.status_code"] != 503 || ints["server.port"] != 443 {
		t.Errorf("integer attributes = %v, want status 503 and port 443", ints)
	}
	if strs["error.type"] != "503" || strs["server.address"] != "api.example" {
		t.Errorf("string attributes = %v, want error.type 503 and server.address api.example", strs)
	}
}

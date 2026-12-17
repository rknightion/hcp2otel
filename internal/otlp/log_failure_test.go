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

func TestExportLogs_CountsFailedDeliveriesByReason(t *testing.T) {
	status := func(code int) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "synthetic refusal", code) }
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()

	for _, tc := range []struct {
		name    string
		ctx     context.Context
		handler http.HandlerFunc
		want    map[string]float64
	}{
		{"permanent refusal", context.Background(), status(http.StatusBadRequest), map[string]float64{"rejected": 1}},
		{"receiver down", context.Background(), status(http.StatusServiceUnavailable), map[string]float64{"unavailable": 1}},
		{"no answer", context.Background(), func(_ http.ResponseWriter, r *http.Request) {
			// The server only notices that the client left once the body is read.
			_, _ = io.Copy(io.Discard, r.Body)
			<-r.Context().Done()
		}, map[string]float64{"timeout": 1}},
		{"caller canceled", canceled, status(http.StatusBadRequest), map[string]float64{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(tc.handler)
			t.Cleanup(srv.Close)
			res := newTestResource(t)
			st := newTestStore(t, res)
			cfg := testOTLPConfig(srv.URL, "http/protobuf", "none", nil, config.OTLPTLSConfig{Insecure: boolPtr(true)})
			sig := cfg.ResolvedLogs()
			sig.Timeout = 300 * time.Millisecond
			exp, err := otlp.NewLogExporter(context.Background(), sig, false, res,
				otlp.WithCounterWriter(st), otlp.WithRetryPolicy(otlp.RetryPolicy{Enabled: false}))
			if err != nil {
				t.Fatalf("NewLogExporter: %v", err)
			}
			t.Cleanup(func() { _ = exp.Shutdown(context.Background()) })

			now := time.Now().UTC()
			if _, err := exp.ExportLogs(tc.ctx, []otlp.LogEvent{{
				EventID: "evt-1", EventName: "hcp.terraform.run.transition", SourceTime: now, ObservedTime: now,
				OrganizationID: "org-synth-01", Action: "run_transition", Severity: otlp.SeverityInfo, Body: "synthetic",
			}}); err == nil {
				t.Fatal("ExportLogs succeeded, want a delivery error")
			}

			got := map[string]float64{}
			for _, cp := range st.Read().Counters {
				switch cp.Observation.Instrument {
				case telemetry.MetricExportDropped:
					t.Errorf("a retained batch was counted as dropped: %+v", cp.Observation)
				case telemetry.MetricExportFailed:
					for _, a := range cp.Observation.Attributes {
						if a.Key == telemetry.AttrReason {
							got[a.Value] = cp.Observation.Value
						}
					}
				}
			}
			if len(got) != len(tc.want) {
				t.Fatalf("failures = %v, want %v", got, tc.want)
			}
			for reason, n := range tc.want {
				if got[reason] != n {
					t.Errorf("failures = %v, want %v", got, tc.want)
				}
			}
		})
	}
}

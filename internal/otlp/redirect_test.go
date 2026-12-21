package otlp_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/otlp"
)

// The OTLP/HTTP exporters deliver only to the configured endpoint: a redirect
// response is an export failure and its Location is never requested.
func TestHTTPExporters_DoNotFollowRedirects(t *testing.T) {
	noRetry := otlp.WithRetryPolicy(otlp.RetryPolicy{Enabled: false})

	exports := map[string]func(t *testing.T, cfg config.OTLPConfig) error{
		"logs": func(t *testing.T, cfg config.OTLPConfig) error {
			exp, err := otlp.NewLogExporter(context.Background(), cfg.ResolvedLogs(), false, newTestResource(t), noRetry)
			if err != nil {
				t.Fatalf("NewLogExporter: %v", err)
			}
			t.Cleanup(func() { _ = exp.Shutdown(context.Background()) })
			_, err = exp.ExportLogs(context.Background(), []otlp.LogEvent{{
				EventID:        "evt-redirect-1",
				EventName:      "hcp.terraform.audit.action",
				OrganizationID: "org-1",
			}})
			return err
		},
		"metrics": func(t *testing.T, cfg config.OTLPConfig) error {
			res := newTestResource(t)
			store := newTestStore(t, res)
			populateSampleSnapshot(t, store)
			exp, err := otlp.NewMetricsExporter(context.Background(), cfg.ResolvedMetrics(), false, res, noRetry)
			if err != nil {
				t.Fatalf("NewMetricsExporter: %v", err)
			}
			t.Cleanup(func() { _ = exp.Shutdown(context.Background()) })
			return exp.ExportSnapshot(context.Background(), store.Read())
		},
		"traces": func(t *testing.T, cfg config.OTLPConfig) error {
			tp, err := otlp.NewTraceProvider(context.Background(), cfg.ResolvedTraces(), false, newTestResource(t), noRetry)
			if err != nil {
				t.Fatalf("NewTraceProvider: %v", err)
			}
			t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
			_, span := tp.TracerProvider().Tracer("redirect-test").Start(context.Background(), "op")
			span.End()
			return tp.ForceFlush(context.Background())
		},
	}

	for signal, export := range exports {
		t.Run(signal, func(t *testing.T) {
			var redirected, followed atomic.Int64
			target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				followed.Add(1)
				w.Header().Set("Content-Type", "application/x-protobuf")
			}))
			defer target.Close()
			endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				redirected.Add(1)
				http.Redirect(w, r, target.URL+r.URL.Path, http.StatusTemporaryRedirect)
			}))
			defer endpoint.Close()

			cfg := testOTLPConfig(endpoint.URL, "http/protobuf", "none", nil, config.OTLPTLSConfig{Insecure: boolPtr(true)})
			if err := export(t, cfg); err == nil {
				t.Error("export of a redirected request succeeded, want an error")
			}
			if redirected.Load() == 0 {
				t.Fatal("configured endpoint received no request")
			}
			if n := followed.Load(); n != 0 {
				t.Errorf("redirect target received %d requests, want 0", n)
			}
		})
	}
}

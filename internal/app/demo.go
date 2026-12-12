package app

import (
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"time"

	collectorlogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	collectormetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	collectortracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/protobuf/proto"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/terraform/fixture"
)

// DemoOptions configures the self-contained offline demonstration mode.
type DemoOptions struct {
	Version          string
	AdminListen      string
	PrometheusListen string
	Duration         time.Duration
}

type demoOTLPStats struct {
	metricBatches atomic.Int64
	metricPoints  atomic.Int64
	logBatches    atomic.Int64
	logRecords    atomic.Int64
	traceBatches  atomic.Int64
	traceSpans    atomic.Int64
}

// RunDemo runs a self-contained offline demonstration using synthetic
// two-organisation fixture data, a local OTLP HTTP/protobuf receiver, a
// Prometheus /metrics listener, and the private admin health/readiness/status
// listener. It requires zero credentials and makes zero external network calls.
func RunDemo(ctx context.Context, opts DemoOptions, stdout, stderr io.Writer) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if stdout == nil {
		stdout = io.Discard
	}
	if stderr == nil {
		stderr = io.Discard
	}
	version := opts.Version
	if version == "" {
		version = defaultVersion
	}

	const (
		demoTokenExample = "demo-synthetic-token-example"
		demoTokenSandbox = "demo-synthetic-token-sandbox"
	)

	// 1. Start local synthetic HCP Terraform fixture server on loopback.
	fixSrv, err := fixture.NewServer(fixture.Options{
		RequireAuth: true,
		ValidTokens: []string{demoTokenExample, demoTokenSandbox},
	})
	if err != nil {
		return fmt.Errorf("demo: create synthetic fixture server: %w", err)
	}
	fixLn, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		return fmt.Errorf("demo: listen synthetic upstream: %w", err)
	}
	fixHTTP := &http.Server{
		Handler:           fixSrv,
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		_ = fixHTTP.Serve(fixLn)
	}()
	defer func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = fixHTTP.Shutdown(shutCtx)
	}()

	// 2. Start local OTLP HTTP/protobuf receiver on loopback.
	var otlpStats demoOTLPStats
	otlpLn, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		return fmt.Errorf("demo: listen local otlp receiver: %w", err)
	}
	otlpHTTP := &http.Server{
		Handler:           newDemoOTLPHandler(&otlpStats),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		_ = otlpHTTP.Serve(otlpLn)
	}()
	defer func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = otlpHTTP.Shutdown(shutCtx)
	}()

	// 3. Create ephemeral temporary checkpoint directory.
	stateDir, err := os.MkdirTemp("", "hcp2otel-demo-*")
	if err != nil {
		return fmt.Errorf("demo: create temp state directory: %w", err)
	}
	defer func() {
		_ = os.RemoveAll(stateDir)
	}()

	upstreamURL := "http://" + fixLn.Addr().String()
	otlpURL := "http://" + otlpLn.Addr().String()

	otlpEnabled := true
	insecure := true
	cfg := config.Config{
		Terraform: config.TerraformConfig{
			APIURL: upstreamURL,
			Organizations: []config.OrganizationConfig{
				{
					Name:      "example-org",
					ID:        "org-example-01",
					Principal: "demo-reader",
					Token:     config.NewSecret(demoTokenExample),
					Collectors: config.OrganizationCollectorsConfig{
						Tokens: true,
					},
				},
				{
					Name:      "sandbox-org",
					ID:        "org-sandbox-02",
					Principal: "demo-reader",
					Token:     config.NewSecret(demoTokenSandbox),
				},
			},
		},
		OTLP: config.OTLPConfig{
			Enabled:  &otlpEnabled,
			Endpoint: otlpURL,
			Protocol: "http/protobuf",
			TLS:      config.OTLPTLSConfig{Insecure: &insecure},
		},
		Prometheus: config.PrometheusConfig{
			Enabled: true,
			Listen:  config.DefaultPrometheusListen,
			Path:    config.DefaultPrometheusPath,
		},
		Scheduler: config.SchedulerConfig{
			InventoryInterval:   config.Duration(5 * time.Second),
			RunsInterval:        config.Duration(5 * time.Second),
			RunsInitialLookback: config.Duration(10 * 365 * 24 * time.Hour),
			AssessmentsInterval: config.Duration(15 * time.Second),
			AgentsInterval:      config.Duration(10 * time.Second),
			TokensInterval:      config.Duration(30 * time.Second),
		},
		Checkpoint: config.CheckpointConfig{
			Directory: stateDir,
		},
		Admin: config.AdminConfig{
			Listen: config.DefaultAdminListen,
		},
	}

	adminListen := strings.TrimSpace(opts.AdminListen)
	if adminListen == "" {
		adminListen = "127.0.0.1:0"
	}
	promListen := strings.TrimSpace(opts.PrometheusListen)
	if promListen == "" {
		promListen = "127.0.0.1:0"
	}

	logger := slog.New(slog.NewTextHandler(stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	svc, err := New(cfg,
		WithVersion(version),
		WithLogger(logger),
		WithAdminListen(adminListen),
		WithPrometheusListen(promListen),
		WithSchedulerInitialJitter(scheduler.NoJitter),
		WithOTLPMetricsInterval(1*time.Second),
		WithOutboxDrainInterval(500*time.Millisecond),
	)
	if err != nil {
		return fmt.Errorf("demo: initialize service: %w", err)
	}

	runCtx := ctx
	var cancel context.CancelFunc
	if opts.Duration > 0 {
		runCtx, cancel = context.WithTimeout(ctx, opts.Duration)
		defer cancel()
	}

	if err := svc.Start(runCtx); err != nil {
		return fmt.Errorf("demo: start service: %w", err)
	}

	_, _ = fmt.Fprintf(stdout, "hcp2otel offline demo running (synthetic data only; zero external calls)\n")
	_, _ = fmt.Fprintf(stdout, "  synthetic upstream : %s (example-org, sandbox-org)\n", upstreamURL)
	_, _ = fmt.Fprintf(stdout, "  local otlp receiver: %s\n", otlpURL)
	_, _ = fmt.Fprintf(stdout, "  prometheus metrics : %s\n", svc.PrometheusURL())
	_, _ = fmt.Fprintf(stdout, "  health / readiness : %s/healthz  %s/readyz  %s/status\n", svc.AdminURL(), svc.AdminURL(), svc.AdminURL())
	if opts.Duration > 0 {
		_, _ = fmt.Fprintf(stdout, "  running for %s...\n", opts.Duration)
	} else {
		_, _ = fmt.Fprintf(stdout, "  press Ctrl-C to stop\n")
	}

	select {
	case <-runCtx.Done():
	case err := <-svc.fatalErrCh:
		shutCtx, shutCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer shutCancel()
		return errors.Join(err, svc.Shutdown(shutCtx))
	}

	shutCtx, shutCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutCancel()
	if err := svc.Shutdown(shutCtx); err != nil {
		return fmt.Errorf("demo: shutdown service: %w", err)
	}

	_, _ = fmt.Fprintf(stdout, "demo summary: otlp received %d metric batch(es) (%d metrics), %d log batch(es) (%d records), %d trace batch(es) (%d spans)\n",
		otlpStats.metricBatches.Load(),
		otlpStats.metricPoints.Load(),
		otlpStats.logBatches.Load(),
		otlpStats.logRecords.Load(),
		otlpStats.traceBatches.Load(),
		otlpStats.traceSpans.Load(),
	)
	return nil
}

func newDemoOTLPHandler(stats *demoOTLPStats) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/metrics", func(w http.ResponseWriter, r *http.Request) {
		body, ok := readDemoOTLPBody(w, r)
		if !ok {
			return
		}
		var req collectormetricspb.ExportMetricsServiceRequest
		if err := proto.Unmarshal(body, &req); err != nil {
			http.Error(w, "invalid metrics protobuf", http.StatusBadRequest)
			return
		}
		var metricsCount int64
		for _, rm := range req.ResourceMetrics {
			for _, sm := range rm.ScopeMetrics {
				metricsCount += int64(len(sm.Metrics))
			}
		}
		stats.metricBatches.Add(1)
		stats.metricPoints.Add(metricsCount)
		writeDemoOTLPResponse(w, &collectormetricspb.ExportMetricsServiceResponse{})
	})
	mux.HandleFunc("/v1/logs", func(w http.ResponseWriter, r *http.Request) {
		body, ok := readDemoOTLPBody(w, r)
		if !ok {
			return
		}
		var req collectorlogspb.ExportLogsServiceRequest
		if err := proto.Unmarshal(body, &req); err != nil {
			http.Error(w, "invalid logs protobuf", http.StatusBadRequest)
			return
		}
		var logCount int64
		for _, rl := range req.ResourceLogs {
			for _, sl := range rl.ScopeLogs {
				logCount += int64(len(sl.LogRecords))
			}
		}
		stats.logBatches.Add(1)
		stats.logRecords.Add(logCount)
		writeDemoOTLPResponse(w, &collectorlogspb.ExportLogsServiceResponse{})
	})
	mux.HandleFunc("/v1/traces", func(w http.ResponseWriter, r *http.Request) {
		body, ok := readDemoOTLPBody(w, r)
		if !ok {
			return
		}
		var req collectortracepb.ExportTraceServiceRequest
		if err := proto.Unmarshal(body, &req); err != nil {
			http.Error(w, "invalid traces protobuf", http.StatusBadRequest)
			return
		}
		var spanCount int64
		for _, rt := range req.ResourceSpans {
			for _, st := range rt.ScopeSpans {
				spanCount += int64(len(st.Spans))
			}
		}
		stats.traceBatches.Add(1)
		stats.traceSpans.Add(spanCount)
		writeDemoOTLPResponse(w, &collectortracepb.ExportTraceServiceResponse{})
	})
	return mux
}

func readDemoOTLPBody(w http.ResponseWriter, r *http.Request) ([]byte, bool) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return nil, false
	}
	reader := io.LimitReader(r.Body, 16<<20)
	if strings.EqualFold(r.Header.Get("Content-Encoding"), "gzip") {
		gz, err := gzip.NewReader(reader)
		if err != nil {
			http.Error(w, "invalid gzip body", http.StatusBadRequest)
			return nil, false
		}
		defer func() { _ = gz.Close() }()
		reader = io.LimitReader(gz, 32<<20)
	}
	body, err := io.ReadAll(reader)
	if err != nil {
		http.Error(w, "read body failed", http.StatusBadRequest)
		return nil, false
	}
	return body, true
}

func writeDemoOTLPResponse(w http.ResponseWriter, msg proto.Message) {
	raw, err := proto.Marshal(msg)
	if err != nil {
		http.Error(w, "encode response failed", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/x-protobuf")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(raw)
}

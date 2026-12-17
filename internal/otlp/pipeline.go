package otlp

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
)

// Pipeline coordinates enabled OTLP metrics, logs, and optional self-tracing
// exporters constructed from a validated [config.OTLPConfig] and
// [telemetry.Resource].
type Pipeline struct {
	metrics *MetricsExporter
	logs    *LogExporter
	traces  *TraceProvider
}

var (
	_ MetricsSink = (*Pipeline)(nil)
	_ LogSink     = (*Pipeline)(nil)
	_ TraceSink   = (*Pipeline)(nil)
)

// NewPipeline initializes enabled OTLP signal exporters from cfg and res.
// Signals whose resolved configuration is disabled are not started.
func NewPipeline(ctx context.Context, cfg config.OTLPConfig, res telemetry.Resource, opts ...Option) (*Pipeline, error) {
	if err := res.Validate(); err != nil {
		return nil, err
	}

	opts = append([]Option{withResourceAttributes(cfg.ResourceAttributes)}, opts...)

	p := &Pipeline{}

	if cfg.MetricsEnabled() {
		sig := cfg.ResolvedMetrics()
		sigSpecific := sig.EndpointSignalSpecific || strings.TrimSpace(cfg.Metrics.Endpoint) != ""
		m, err := NewMetricsExporter(ctx, sig, sigSpecific, res, opts...)
		if err != nil {
			_ = p.Shutdown(ctx)
			return nil, err
		}
		p.metrics = m
	}

	if cfg.LogsEnabled() {
		sig := cfg.ResolvedLogs()
		sigSpecific := sig.EndpointSignalSpecific || strings.TrimSpace(cfg.Logs.Endpoint) != ""
		l, err := NewLogExporter(ctx, sig, sigSpecific, res, opts...)
		if err != nil {
			_ = p.Shutdown(ctx)
			return nil, err
		}
		p.logs = l
	}

	if cfg.TracesEnabled() {
		sig := cfg.ResolvedTraces()
		sigSpecific := sig.EndpointSignalSpecific || strings.TrimSpace(cfg.Traces.Endpoint) != ""
		t, err := NewTraceProvider(ctx, sig, sigSpecific, res, opts...)
		if err != nil {
			_ = p.Shutdown(ctx)
			return nil, err
		}
		p.traces = t
	}

	return p, nil
}

// MetricsEnabled reports whether OTLP metrics export is active.
func (p *Pipeline) MetricsEnabled() bool {
	return p != nil && p.metrics != nil
}

// LogsEnabled reports whether OTLP logs export is active.
func (p *Pipeline) LogsEnabled() bool {
	return p != nil && p.logs != nil
}

// TracesEnabled reports whether OTLP self tracing is active.
func (p *Pipeline) TracesEnabled() bool {
	return p != nil && p.traces != nil && p.traces.Enabled()
}

// MetricsExporter returns the underlying metrics exporter, or nil when disabled.
func (p *Pipeline) MetricsExporter() *MetricsExporter {
	if p == nil {
		return nil
	}
	return p.metrics
}

// LogExporter returns the underlying logs exporter, or nil when disabled.
func (p *Pipeline) LogExporter() *LogExporter {
	if p == nil {
		return nil
	}
	return p.logs
}

// ExportSnapshot synchronously exports an immutable snapshot view.
func (p *Pipeline) ExportSnapshot(ctx context.Context, view *snapshot.ReadView) error {
	if !p.MetricsEnabled() {
		return ErrMetricsDisabled
	}
	return p.metrics.ExportSnapshot(ctx, view)
}

// EnqueueSnapshot enqueues an immutable snapshot view without blocking.
func (p *Pipeline) EnqueueSnapshot(view *snapshot.ReadView) error {
	if !p.MetricsEnabled() {
		return ErrMetricsDisabled
	}
	return p.metrics.EnqueueSnapshot(view)
}

// EnqueueSnapshotWait enqueues an immutable snapshot view with context-bounded
// backpressure.
func (p *Pipeline) EnqueueSnapshotWait(ctx context.Context, view *snapshot.ReadView) error {
	if !p.MetricsEnabled() {
		return ErrMetricsDisabled
	}
	return p.metrics.EnqueueSnapshotWait(ctx, view)
}

// StartMetricsLoop periodically reads immutable snapshot views and enqueues
// them for non-blocking OTLP export until ctx is canceled.
func (p *Pipeline) StartMetricsLoop(ctx context.Context, reader snapshot.Reader, interval time.Duration) error {
	if !p.MetricsEnabled() {
		return ErrMetricsDisabled
	}
	return p.metrics.StartMetricsLoop(ctx, reader, interval)
}

// ExportLogs synchronously exports a batch of structured log events and returns
// a [LogExportResult] distinguishing full acceptance from partial rejection and
// transport failure.
func (p *Pipeline) ExportLogs(ctx context.Context, events []LogEvent) (LogExportResult, error) {
	if !p.LogsEnabled() {
		return LogExportResult{Status: LogDeliveryFailed, Submitted: len(events)}, ErrLogsDisabled
	}
	return p.logs.ExportLogs(ctx, events)
}

// TryEnqueueLog enqueues a single event onto the bounded non-durable log
// buffer without blocking.
func (p *Pipeline) TryEnqueueLog(ev LogEvent) error {
	if !p.LogsEnabled() {
		return ErrLogsDisabled
	}
	return p.logs.TryEnqueueLog(ev)
}

// EnqueueLog enqueues a single event onto the bounded non-durable log buffer
// with context-bounded backpressure.
func (p *Pipeline) EnqueueLog(ctx context.Context, ev LogEvent) error {
	if !p.LogsEnabled() {
		return ErrLogsDisabled
	}
	return p.logs.EnqueueLog(ctx, ev)
}

// TracerProvider returns the active [trace.TracerProvider], or a no-op provider
// when self tracing is disabled.
func (p *Pipeline) TracerProvider() trace.TracerProvider {
	if p == nil || p.traces == nil {
		return tracenoop.NewTracerProvider()
	}
	return p.traces.TracerProvider()
}

// HTTPTransport wraps base with OpenTelemetry HTTP client span instrumentation
// when tracing is enabled.
func (p *Pipeline) HTTPTransport(base http.RoundTripper) http.RoundTripper {
	if p == nil || p.traces == nil {
		if base == nil {
			return http.DefaultTransport
		}
		return base
	}
	return p.traces.HTTPTransport(base)
}

// Flush flushes queued metrics and buffered logs within the deadline of ctx.
func (p *Pipeline) Flush(ctx context.Context) error {
	return p.ForceFlush(ctx)
}

// ForceFlush flushes queued metrics, buffered logs, and pending trace spans
// within the deadline of ctx.
func (p *Pipeline) ForceFlush(ctx context.Context) error {
	var errs []error
	if p.metrics != nil {
		if err := p.metrics.Flush(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	if p.logs != nil {
		if err := p.logs.Flush(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	if p.traces != nil {
		if err := p.traces.ForceFlush(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// Shutdown stops admission on all signals, performs a bounded final flush
// within ctx, and closes underlying network connections.
func (p *Pipeline) Shutdown(ctx context.Context) error {
	if p == nil {
		return nil
	}
	var errs []error
	if p.metrics != nil {
		if err := p.metrics.Shutdown(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	if p.logs != nil {
		if err := p.logs.Shutdown(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	if p.traces != nil {
		if err := p.traces.Shutdown(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

package otlp

import (
	"context"
	"fmt"
	"net/http"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	otelsemconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/grpc/credentials"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/telemetry"
)

// TraceProvider manages optional OpenTelemetry self tracing for outbound HTTP
// client requests. When disabled, it returns a no-op [trace.TracerProvider] and
// leaves HTTP transports unwrapped.
type TraceProvider struct {
	enabled  bool
	provider *sdktrace.TracerProvider
	noop     trace.TracerProvider
}

// NewTraceProvider constructs a [TraceProvider] from the resolved OTLP traces
// configuration and resource identity. When sig.Enabled is false, a no-op
// provider is returned without opening any network connections.
func NewTraceProvider(
	ctx context.Context,
	sig config.ResolvedOTLPSignal,
	signalSpecificEndpoint bool,
	res telemetry.Resource,
	opts ...Option,
) (*TraceProvider, error) {
	if !sig.Enabled {
		return &TraceProvider{
			enabled: false,
			noop:    tracenoop.NewTracerProvider(),
		}, nil
	}
	cfg := defaultPipelineOptions()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	otelRes, _, err := toOTELResource(res, telemetry.Resource{}, cfg.resourceAttrs)
	if err != nil {
		return nil, err
	}

	exp, err := buildTraceSDKExporter(ctx, sig, signalSpecificEndpoint, cfg.retryPolicy.normalized())
	if err != nil {
		return nil, err
	}

	wrapped := &sanitizingSpanExporter{
		inner: exp,
		exported: newExportCounter(cfg.counterWriter, telemetry.MetricSpansExported, sig,
			otelsemconv.OTelComponentTypeOtlpHTTPSpanExporter, otelsemconv.OTelComponentTypeOtlpGRPCSpanExporter),
	}

	timeout := effectiveTimeout(sig.Timeout)
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithResource(otelRes),
		sdktrace.WithBatcher(
			wrapped,
			sdktrace.WithExportTimeout(timeout),
			sdktrace.WithMaxQueueSize(cfg.tracesQueueSize),
			sdktrace.WithMaxExportBatchSize(cfg.tracesBatchSize),
		),
	)

	return &TraceProvider{
		enabled:  true,
		provider: tp,
		noop:     tracenoop.NewTracerProvider(),
	}, nil
}

func buildTraceSDKExporter(
	ctx context.Context,
	sig config.ResolvedOTLPSignal,
	signalSpecificEndpoint bool,
	retry RetryPolicy,
) (*otlptrace.Exporter, error) {
	proto, comp, err := validateProtocolAndCompression(sig)
	if err != nil {
		return nil, err
	}
	headers := extractHeaders(sig.Headers)
	timeout := effectiveTimeout(sig.Timeout)

	switch proto {
	case "http/protobuf":
		u, insecure, err := resolveHTTPTarget(sig, "/v1/traces", signalSpecificEndpoint)
		if err != nil {
			return nil, err
		}
		client, _, err := newHTTPClient(sig, insecure, timeout)
		if err != nil {
			return nil, err
		}
		httpOpts := []otlptracehttp.Option{
			otlptracehttp.WithHTTPClient(client),
			otlptracehttp.WithEndpointURL(u.String()),
			otlptracehttp.WithTimeout(timeout),
			otlptracehttp.WithRetry(otlptracehttp.RetryConfig{
				Enabled:         retry.Enabled,
				InitialInterval: retry.InitialInterval,
				MaxInterval:     retry.MaxInterval,
				MaxElapsedTime:  retry.MaxElapsedTime,
			}),
		}
		if len(headers) > 0 {
			httpOpts = append(httpOpts, otlptracehttp.WithHeaders(headers))
		}
		if comp == "gzip" {
			httpOpts = append(httpOpts, otlptracehttp.WithCompression(otlptracehttp.GzipCompression))
		} else {
			httpOpts = append(httpOpts, otlptracehttp.WithCompression(otlptracehttp.NoCompression))
		}
		if insecure {
			httpOpts = append(httpOpts, otlptracehttp.WithInsecure())
		}
		return otlptracehttp.New(ctx, httpOpts...)

	case "grpc":
		target, insecure, err := resolveGRPCTarget(sig)
		if err != nil {
			return nil, err
		}
		grpcOpts := []otlptracegrpc.Option{
			otlptracegrpc.WithEndpoint(target),
			otlptracegrpc.WithTimeout(timeout),
			otlptracegrpc.WithRetry(otlptracegrpc.RetryConfig{
				Enabled:         retry.Enabled,
				InitialInterval: retry.InitialInterval,
				MaxInterval:     retry.MaxInterval,
				MaxElapsedTime:  retry.MaxElapsedTime,
			}),
		}
		if len(headers) > 0 {
			grpcOpts = append(grpcOpts, otlptracegrpc.WithHeaders(headers))
		}
		if comp == "gzip" {
			grpcOpts = append(grpcOpts, otlptracegrpc.WithCompressor("gzip"))
		}
		if insecure {
			grpcOpts = append(grpcOpts, otlptracegrpc.WithInsecure())
		} else if tlsCfg, err := buildTLSConfig(sig); err != nil {
			return nil, err
		} else if tlsCfg != nil {
			grpcOpts = append(grpcOpts, otlptracegrpc.WithTLSCredentials(credentials.NewTLS(tlsCfg)))
		}
		return otlptracegrpc.New(ctx, grpcOpts...)

	default:
		return nil, fmt.Errorf("%w: unsupported protocol %q", ErrInvalidConfig, proto)
	}
}

// Enabled reports whether OTLP self tracing is active.
func (t *TraceProvider) Enabled() bool {
	return t != nil && t.enabled
}

// TracerProvider returns the active [trace.TracerProvider], or a no-op provider
// when self tracing is disabled.
func (t *TraceProvider) TracerProvider() trace.TracerProvider {
	if t != nil && t.enabled && t.provider != nil {
		return t.provider
	}
	return tracenoop.NewTracerProvider()
}

// HTTPTransport wraps base with OpenTelemetry HTTP client span instrumentation
// when tracing is enabled. When disabled, it returns base (or
// [http.DefaultTransport] if base is nil).
func (t *TraceProvider) HTTPTransport(base http.RoundTripper) http.RoundTripper {
	if base == nil {
		base = http.DefaultTransport
	}
	if !t.Enabled() {
		return base
	}
	return otelhttp.NewTransport(
		base,
		otelhttp.WithTracerProvider(t.provider),
		otelhttp.WithMeterProvider(metricnoop.NewMeterProvider()),
	)
}

// ForceFlush flushes pending spans within the deadline of ctx.
func (t *TraceProvider) ForceFlush(ctx context.Context) error {
	if t == nil || !t.enabled || t.provider == nil {
		return nil
	}
	return t.provider.ForceFlush(ctx)
}

// Shutdown flushes pending spans and shuts down the underlying trace exporter.
func (t *TraceProvider) Shutdown(ctx context.Context) error {
	if t == nil || !t.enabled || t.provider == nil {
		return nil
	}
	return t.provider.Shutdown(ctx)
}

type sanitizingSpanExporter struct {
	inner    sdktrace.SpanExporter
	exported exportCounter
}

func (e *sanitizingSpanExporter) ExportSpans(ctx context.Context, spans []sdktrace.ReadOnlySpan) error {
	if len(spans) == 0 {
		return nil
	}
	sanitized := make([]sdktrace.ReadOnlySpan, len(spans))
	for i, s := range spans {
		sanitized[i] = sanitizeSpan(s)
	}
	err := e.inner.ExportSpans(ctx, sanitized)
	e.exported.finished(len(spans), err, false)
	if err != nil {
		return fmt.Errorf("otlp traces export failed: %s", SanitizeErrorMessage(err.Error()))
	}
	return nil
}

func (e *sanitizingSpanExporter) Shutdown(ctx context.Context) error {
	return e.inner.Shutdown(ctx)
}

type sanitizedReadOnlySpan struct {
	sdktrace.ReadOnlySpan
	name   string
	attrs  []attribute.KeyValue
	links  []sdktrace.Link
	events []sdktrace.Event
	status sdktrace.Status
}

func (s *sanitizedReadOnlySpan) Name() string {
	return s.name
}

func (s *sanitizedReadOnlySpan) Attributes() []attribute.KeyValue {
	return s.attrs
}

func (s *sanitizedReadOnlySpan) Links() []sdktrace.Link {
	return s.links
}

func (s *sanitizedReadOnlySpan) Events() []sdktrace.Event {
	return s.events
}

func (s *sanitizedReadOnlySpan) Status() sdktrace.Status {
	return s.status
}

func sanitizeSpan(raw sdktrace.ReadOnlySpan) sdktrace.ReadOnlySpan {
	if raw == nil {
		return nil
	}
	rawLinks := raw.Links()
	var links []sdktrace.Link
	if len(rawLinks) > 0 {
		links = make([]sdktrace.Link, len(rawLinks))
		for i, lk := range rawLinks {
			lk.Attributes = SanitizeTraceAttributes(lk.Attributes)
			links[i] = lk
		}
	}
	rawEvents := raw.Events()
	var events []sdktrace.Event
	if len(rawEvents) > 0 {
		events = make([]sdktrace.Event, len(rawEvents))
		for i, ev := range rawEvents {
			ev.Name = SanitizeErrorMessage(ev.Name)
			ev.Attributes = SanitizeTraceAttributes(ev.Attributes)
			events[i] = ev
		}
	}
	st := raw.Status()
	st.Description = SanitizeErrorMessage(st.Description)

	return &sanitizedReadOnlySpan{
		ReadOnlySpan: raw,
		name:         SanitizeErrorMessage(raw.Name()),
		attrs:        SanitizeTraceAttributes(raw.Attributes()),
		links:        links,
		events:       events,
		status:       st,
	}
}

package otlp

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"time"

	"go.opentelemetry.io/otel/trace"

	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
)

const (
	defaultMetricsQueueItems = 16
	defaultMetricsQueueBytes = 16 << 20 // 16 MiB
	defaultLogsQueueItems    = 1024
	defaultLogsQueueBytes    = 8 << 20 // 8 MiB
	defaultLogsBatchSize     = 128
	defaultTracesQueueSize   = 2048
	defaultTracesBatchSize   = 512

	defaultRetryInitialInterval = 500 * time.Millisecond
	defaultRetryMaxInterval     = 5 * time.Second
	defaultRetryMaxElapsedTime  = 30 * time.Second
	defaultRetryMaxAttempts     = 4
)

// Sentinel errors returned by OTLP exporters and pipelines.
var (
	ErrInvalidConfig   = errors.New("invalid otlp exporter configuration")
	ErrShuttingDown    = errors.New("otlp exporter is shutting down")
	ErrQueueFull       = errors.New("otlp export queue is full")
	ErrMetricsDisabled = errors.New("otlp metrics export is disabled")
	ErrLogsDisabled    = errors.New("otlp logs export is disabled")
	ErrInvalidEvent    = errors.New("invalid log event")
)

// CounterWriter records cumulative hcp2otel.export.dropped deltas into the
// shared snapshot store without blocking scrapes.
type CounterWriter interface {
	AddCounter(obs telemetry.Observation) error
}

// MetricsSink exports immutable snapshot views and manages bounded metric
// queueing and lifecycle.
type MetricsSink interface {
	ExportSnapshot(ctx context.Context, view *snapshot.ReadView) error
	EnqueueSnapshot(view *snapshot.ReadView) error
	EnqueueSnapshotWait(ctx context.Context, view *snapshot.ReadView) error
	Flush(ctx context.Context) error
	Shutdown(ctx context.Context) error
}

// LogSink delivers structured operational and audit events over OTLP logs.
type LogSink interface {
	ExportLogs(ctx context.Context, events []LogEvent) (LogExportResult, error)
	Flush(ctx context.Context) error
	Shutdown(ctx context.Context) error
}

// TraceSink provides optional self-tracing instrumentation.
type TraceSink interface {
	TracerProvider() trace.TracerProvider
	HTTPTransport(base http.RoundTripper) http.RoundTripper
	ForceFlush(ctx context.Context) error
	Shutdown(ctx context.Context) error
}

// RetryPolicy bounds retries on transient OTLP export failures.
type RetryPolicy struct {
	Enabled         bool
	InitialInterval time.Duration
	MaxInterval     time.Duration
	MaxElapsedTime  time.Duration
	MaxAttempts     int
}

func defaultRetryPolicy() RetryPolicy {
	return RetryPolicy{
		Enabled:         true,
		InitialInterval: defaultRetryInitialInterval,
		MaxInterval:     defaultRetryMaxInterval,
		MaxElapsedTime:  defaultRetryMaxElapsedTime,
		MaxAttempts:     defaultRetryMaxAttempts,
	}
}

func (p RetryPolicy) normalized() RetryPolicy {
	if !p.Enabled {
		return RetryPolicy{Enabled: false, MaxAttempts: 1}
	}
	out := p
	if out.InitialInterval <= 0 {
		out.InitialInterval = defaultRetryInitialInterval
	}
	if out.MaxInterval <= 0 {
		out.MaxInterval = defaultRetryMaxInterval
	}
	if out.MaxInterval < out.InitialInterval {
		out.MaxInterval = out.InitialInterval
	}
	if out.MaxElapsedTime <= 0 {
		out.MaxElapsedTime = defaultRetryMaxElapsedTime
	}
	if out.MaxAttempts <= 0 {
		out.MaxAttempts = defaultRetryMaxAttempts
	}
	return out
}

type pipelineOptions struct {
	catalogue         *telemetry.Catalogue
	counterWriter     CounterWriter
	retryPolicy       RetryPolicy
	hasRetryPolicy    bool
	metricsQueueItems int
	metricsQueueBytes int64
	logsQueueItems    int
	logsQueueBytes    int64
	logsBatchSize     int
	tracesQueueSize   int
	tracesBatchSize   int
	clock             func() time.Time
	resourceAttrs     []telemetry.Attribute
}

func defaultPipelineOptions() pipelineOptions {
	return pipelineOptions{
		catalogue:         telemetry.DefaultCatalogue(),
		retryPolicy:       defaultRetryPolicy(),
		metricsQueueItems: defaultMetricsQueueItems,
		metricsQueueBytes: defaultMetricsQueueBytes,
		logsQueueItems:    defaultLogsQueueItems,
		logsQueueBytes:    defaultLogsQueueBytes,
		logsBatchSize:     defaultLogsBatchSize,
		tracesQueueSize:   defaultTracesQueueSize,
		tracesBatchSize:   defaultTracesBatchSize,
		clock:             time.Now,
	}
}

// Option configures a [Pipeline], [MetricsExporter], [LogExporter], or [TraceProvider].
type Option func(*pipelineOptions)

// WithCatalogue sets the telemetry catalogue used to resolve metric instrument
// metadata (description and unit) during OTLP export.
func WithCatalogue(cat *telemetry.Catalogue) Option {
	return func(o *pipelineOptions) {
		if cat != nil {
			o.catalogue = cat
		}
	}
}

// WithCounterWriter wires a [CounterWriter] (typically *snapshot.Store) to
// receive hcp2otel.export.dropped and hcp2otel.export.failed increments.
func WithCounterWriter(w CounterWriter) Option {
	return func(o *pipelineOptions) {
		o.counterWriter = w
	}
}

// withResourceAttributes adds static attributes to the OTLP resource of every
// signal. They never become Prometheus labels.
func withResourceAttributes(attrs map[string]string) Option {
	return func(o *pipelineOptions) {
		o.resourceAttrs = make([]telemetry.Attribute, 0, len(attrs))
		for _, k := range slices.Sorted(maps.Keys(attrs)) {
			o.resourceAttrs = append(o.resourceAttrs, telemetry.Attribute{Key: k, Value: attrs[k]})
		}
	}
}

// WithRetryPolicy overrides the bounded retry settings for OTLP exporters.
func WithRetryPolicy(policy RetryPolicy) Option {
	return func(o *pipelineOptions) {
		o.retryPolicy = policy
		o.hasRetryPolicy = true
	}
}

// WithMetricsQueueLimits configures the bounded in-memory queue capacity for
// asynchronous snapshot metric exports.
func WithMetricsQueueLimits(maxItems int, maxBytes int64) Option {
	return func(o *pipelineOptions) {
		if maxItems > 0 {
			o.metricsQueueItems = maxItems
		}
		if maxBytes > 0 {
			o.metricsQueueBytes = maxBytes
		}
	}
}

// WithLogsQueueLimits configures the bounded in-memory queue capacity and
// batch size for non-durable buffered log dispatch.
func WithLogsQueueLimits(maxItems int, maxBytes int64, batchSize int) Option {
	return func(o *pipelineOptions) {
		if maxItems > 0 {
			o.logsQueueItems = maxItems
		}
		if maxBytes > 0 {
			o.logsQueueBytes = maxBytes
		}
		if batchSize > 0 {
			o.logsBatchSize = batchSize
		}
	}
}

// WithTracesQueueLimits configures the bounded queue and batch size for
// optional self-tracing spans.
func WithTracesQueueLimits(maxQueueSize, maxBatchSize int) Option {
	return func(o *pipelineOptions) {
		if maxQueueSize > 0 {
			o.tracesQueueSize = maxQueueSize
		}
		if maxBatchSize > 0 {
			o.tracesBatchSize = maxBatchSize
		}
	}
}

// WithClock overrides the clock used for fallback observation timestamps.
func WithClock(clock func() time.Time) Option {
	return func(o *pipelineOptions) {
		if clock != nil {
			o.clock = clock
		}
	}
}

// LogSeverity mirrors OpenTelemetry log severity numbers.
type LogSeverity int32

const (
	SeverityUnspecified LogSeverity = 0
	SeverityInfo        LogSeverity = 9
	SeverityWarn        LogSeverity = 13
	SeverityError       LogSeverity = 17
)

// LogEvent represents a structured operational or audit event for OTLP export.
type LogEvent struct {
	// EventID is a stable, deterministic identifier used for downstream
	// deduplication across crash-and-replay deliveries. Required.
	EventID string
	// EventName identifies the event schema/category (e.g.
	// "hcp.terraform.run.transition" or "hcp.terraform.audit.action"). Required.
	EventName string
	// SourceTime records when the event occurred at the upstream source.
	SourceTime time.Time
	// ObservedTime records when hcp2otel observed the event.
	ObservedTime time.Time
	// OrganizationID is the immutable organisation identifier. Required.
	OrganizationID string
	// ProjectID and WorkspaceID are optional scoped entity identifiers.
	ProjectID   string
	WorkspaceID string
	// Outcome records the normalized event outcome (e.g. "applied", "errored").
	Outcome string
	// Action records the optional normalized action verb.
	Action string
	// ActorID is an optional actor identifier that is stripped unless
	// AllowActorIDs is explicitly true for the originating organisation.
	ActorID string
	// AllowActorIDs opts in to exporting ActorID for this event.
	AllowActorIDs bool
	// Severity overrides the default Info severity when non-zero.
	Severity LogSeverity
	// Body holds an optional short summary message (sanitized before export).
	Body string
	// Attributes holds optional extra structured attributes (sanitized before export).
	Attributes map[string]string
}

// LogDeliveryStatus classifies the outcome of an [LogSink.ExportLogs] call.
type LogDeliveryStatus string

const (
	// LogDeliveryAccepted indicates every record in the batch was accepted with
	// no partial rejection error or count.
	LogDeliveryAccepted LogDeliveryStatus = "accepted"
	// LogDeliveryPartialRejection indicates the receiver accepted the RPC/HTTP
	// request but reported rejected records or an error message in PartialSuccess.
	LogDeliveryPartialRejection LogDeliveryStatus = "partial_rejection"
	// LogDeliveryFailed indicates a transport error, timeout, or non-2xx/non-OK
	// rejection where no records may be acknowledged.
	LogDeliveryFailed LogDeliveryStatus = "failed"
)

// PartialRejectionError is returned when an OTLP receiver returns a
// PartialSuccess response with RejectedItems > 0 or a non-empty error message.
type PartialRejectionError struct {
	Signal        string
	Submitted     int
	RejectedCount int64
	Message       string
}

// Error implements the error interface with a sanitized summary.
func (e *PartialRejectionError) Error() string {
	if e.Message != "" {
		return fmt.Sprintf("otlp %s partial rejection: %d/%d rejected (%s)", e.Signal, e.RejectedCount, e.Submitted, e.Message)
	}
	return fmt.Sprintf("otlp %s partial rejection: %d/%d rejected", e.Signal, e.RejectedCount, e.Submitted)
}

// LogExportResult describes the delivery result for a batch of [LogEvent] values.
// Durable outbox callers must check Acknowledged() before retiring records.
type LogExportResult struct {
	Status        LogDeliveryStatus
	Submitted     int
	Accepted      int
	RejectedCount int64
	ErrorMessage  string
}

// Acknowledged reports whether all submitted records were accepted without
// partial rejection or failure.
func (r LogExportResult) Acknowledged() bool {
	return r.Status == LogDeliveryAccepted && r.RejectedCount == 0 && r.ErrorMessage == ""
}

func recordDrop(w CounterWriter, signal, reason string, count int64) {
	recordExportCounter(w, telemetry.MetricExportDropped, signal, reason, count)
}

// recordFailure counts one failed delivery of a batch that the caller keeps.
func recordFailure(w CounterWriter, signal, reason string) {
	recordExportCounter(w, telemetry.MetricExportFailed, signal, reason, 1)
}

func recordExportCounter(w CounterWriter, instrument, signal, reason string, count int64) {
	if w == nil || count <= 0 {
		return
	}
	obs := telemetry.NewCounter(
		instrument,
		telemetry.ScopeGlobal,
		"",
		float64(count),
		telemetry.Attribute{Key: telemetry.AttrSignal, Value: signal},
		telemetry.Attribute{Key: telemetry.AttrReason, Value: reason},
	)
	_ = w.AddCounter(obs)
}

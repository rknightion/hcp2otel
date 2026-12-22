package otlp

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/rknightion/hcp2otel/internal/config"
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

// CounterWriter records the otel.sdk.exporter counters into the shared snapshot
// store without blocking scrapes.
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
// receive the otel.sdk.exporter counters. The SDK exporters used here do not
// record them.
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

// exportCounter counts the records of one signal whose export has finished, as
// the otel.sdk.exporter metrics define it: a success carries no error.type, and
// a batch counts once, after its retries. A record lost in the queue of the
// exporter counts as failed.
type exportCounter struct {
	writer        CounterWriter
	instrument    string
	componentType string
}

func newExportCounter(w CounterWriter, instrument string, sig config.ResolvedOTLPSignal, httpType, grpcType attribute.KeyValue) exportCounter {
	componentType := httpType
	if sig.Protocol == "grpc" {
		componentType = grpcType
	}
	return exportCounter{writer: w, instrument: instrument, componentType: componentType.Value.AsString()}
}

func (c exportCounter) succeeded(count int) {
	c.add(count)
}

func (c exportCounter) failed(errorType string, count int) {
	c.add(count, telemetry.Attribute{Key: telemetry.AttrErrorType, Value: errorType})
}

// partiallyRejected counts a batch the receiver took without rejected of its
// records. A receiver may also send a warning and reject nothing.
func (c exportCounter) partiallyRejected(submitted int, rejected int64) {
	lost := int(min(max(rejected, 0), int64(submitted)))
	c.failed("partial_rejection", lost)
	c.succeeded(submitted - lost)
}

// finished counts a batch sent with one of the SDK exporters.
func (c exportCounter) finished(submitted int, err error, shuttingDown bool) {
	var rejected int64
	switch reason := dropReasonFromError(err); {
	case err == nil:
		c.succeeded(submitted)
	case shuttingDown:
		c.failed("shutdown", submitted)
	case reason == "partial_rejection":
		if m := sdkPartialSuccess.FindStringSubmatch(err.Error()); m != nil {
			rejected, _ = strconv.ParseInt(m[1], 10, 64)
		}
		c.partiallyRejected(submitted, rejected)
	default:
		c.failed(reason, submitted)
	}
}

// sdkPartialSuccess finds the rejected count in the partial success error of the
// SDK exporters, whose type is internal to them.
var sdkPartialSuccess = regexp.MustCompile(`\((\d+) [a-z ]+ rejected\)`)

func (c exportCounter) add(count int, attrs ...telemetry.Attribute) {
	if c.writer == nil || count <= 0 {
		return
	}
	attrs = append(attrs, telemetry.Attribute{Key: telemetry.AttrComponentType, Value: c.componentType})
	_ = c.writer.AddCounter(telemetry.NewCounter(c.instrument, telemetry.ScopeGlobal, "", float64(count), attrs...))
}

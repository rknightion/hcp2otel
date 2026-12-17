package otlp

import (
	"bytes"
	"cmp"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"mime"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	collectorlogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logpb "go.opentelemetry.io/proto/otlp/logs/v1"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	grpcgzip "google.golang.org/grpc/encoding/gzip"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/telemetry"
)

const maxLogHTTPResponseBytes = 4 << 20 // 4 MiB

type logTransport interface {
	send(ctx context.Context, req *collectorlogspb.ExportLogsServiceRequest) (*collectorlogspb.ExportLogsServiceResponse, error)
	close() error
}

// LogExporter delivers structured operational and audit events over OTLP logs
// (http/protobuf or gRPC). It provides both a synchronous acknowledged path
// ([LogExporter.ExportLogs]) for durable outbox consumers and a bounded
// in-memory queue ([LogExporter.TryEnqueueLog], [LogExporter.EnqueueLog]) for
// non-durable buffered dispatch.
type LogExporter struct {
	transport     logTransport
	resource      telemetry.Resource
	resourceAttrs []telemetry.Attribute
	counterWriter CounterWriter
	timeout       time.Duration
	retry         RetryPolicy
	clock         func() time.Time
	batchSize     int
	queue         *boundedQueue[LogEvent]

	mu           sync.Mutex
	shutdownCtx  context.Context
	closed       bool
	workerCancel context.CancelFunc
	done         chan struct{}
	stopOnce     sync.Once
}

// NewLogExporter constructs a [LogExporter] from the resolved OTLP logs
// configuration and resource identity.
func NewLogExporter(
	ctx context.Context,
	sig config.ResolvedOTLPSignal,
	signalSpecificEndpoint bool,
	res telemetry.Resource,
	opts ...Option,
) (*LogExporter, error) {
	_ = ctx
	if !sig.Enabled {
		return nil, ErrLogsDisabled
	}
	cfg := defaultPipelineOptions()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if err := res.Validate(); err != nil {
		return nil, fmt.Errorf("%w: invalid resource: %w", ErrInvalidConfig, err)
	}
	transport, err := buildLogTransport(sig, signalSpecificEndpoint)
	if err != nil {
		return nil, err
	}

	workerCtx, workerCancel := context.WithCancel(context.Background())
	l := &LogExporter{
		transport:     transport,
		resource:      res,
		resourceAttrs: cfg.resourceAttrs,
		counterWriter: cfg.counterWriter,
		timeout:       effectiveTimeout(sig.Timeout),
		retry:         cfg.retryPolicy.normalized(),
		clock:         cfg.clock,
		batchSize:     max(1, cfg.logsBatchSize),
		queue:         newBoundedQueue[LogEvent](cfg.logsQueueItems, cfg.logsQueueBytes),
		workerCancel:  workerCancel,
		done:          make(chan struct{}),
	}
	go l.runWorker(workerCtx)
	return l, nil
}

func buildLogTransport(sig config.ResolvedOTLPSignal, signalSpecificEndpoint bool) (logTransport, error) {
	protoName, comp, err := validateProtocolAndCompression(sig)
	if err != nil {
		return nil, err
	}
	headers := extractHeaders(sig.Headers)
	timeout := effectiveTimeout(sig.Timeout)

	switch protoName {
	case "http/protobuf":
		u, isInsecure, err := resolveHTTPTarget(sig, "/v1/logs", signalSpecificEndpoint)
		if err != nil {
			return nil, err
		}
		tr := &http.Transport{
			Proxy: http.ProxyFromEnvironment,
			DialContext: (&net.Dialer{
				Timeout:   30 * time.Second,
				KeepAlive: 30 * time.Second,
			}).DialContext,
			ForceAttemptHTTP2:     true,
			MaxIdleConns:          32,
			IdleConnTimeout:       90 * time.Second,
			TLSHandshakeTimeout:   10 * time.Second,
			ExpectContinueTimeout: 1 * time.Second,
		}
		if !isInsecure {
			tlsCfg, err := buildTLSConfig(sig)
			if err != nil {
				return nil, err
			}
			if tlsCfg != nil {
				tr.TLSClientConfig = tlsCfg
			}
		}
		return &httpLogTransport{
			endpoint:    u.String(),
			headers:     headers,
			compression: comp,
			client: &http.Client{
				Transport: tr,
				Timeout:   timeout,
			},
			transport: tr,
		}, nil

	case "grpc":
		target, isInsecure, err := resolveGRPCTarget(sig)
		if err != nil {
			return nil, err
		}
		var creds credentials.TransportCredentials
		if isInsecure {
			creds = insecure.NewCredentials()
		} else {
			tlsCfg, err := buildTLSConfig(sig)
			if err != nil {
				return nil, err
			}
			if tlsCfg != nil {
				creds = credentials.NewTLS(tlsCfg)
			} else {
				creds = credentials.NewTLS(nil)
			}
		}
		conn, err := grpc.NewClient(target, grpc.WithTransportCredentials(creds))
		if err != nil {
			return nil, fmt.Errorf("create otlp grpc logs client: %w", err)
		}
		return &grpcLogTransport{
			conn:        conn,
			client:      collectorlogspb.NewLogsServiceClient(conn),
			headers:     headers,
			compression: comp,
		}, nil

	default:
		return nil, fmt.Errorf("%w: unsupported protocol %q", ErrInvalidConfig, protoName)
	}
}

// ExportLogs synchronously sanitizes, serializes, and transmits a batch of
// [LogEvent] records, inspecting OTLP PartialSuccess responses.
//
// Callers backing a durable outbox must only acknowledge/retire pending records
// when result.Acknowledged() is true. Partial rejections return a
// [*PartialRejectionError] and increment hcp2otel.export.dropped with
// reason=partial_rejection. Other delivery failures return an error without
// acknowledgement so the outbox retains the batch, and increment
// hcp2otel.export.failed.
func (l *LogExporter) ExportLogs(ctx context.Context, events []LogEvent) (LogExportResult, error) {
	if len(events) == 0 {
		return LogExportResult{Status: LogDeliveryAccepted}, nil
	}

	l.mu.Lock()
	closed := l.closed
	l.mu.Unlock()
	if closed {
		return LogExportResult{Status: LogDeliveryFailed, Submitted: len(events)}, ErrShuttingDown
	}

	now := l.clock().UTC()
	sanitized := make([]LogEvent, 0, len(events))
	for i, ev := range events {
		clean, err := SanitizeLogEvent(ev, now)
		if err != nil {
			recordDrop(l.counterWriter, "logs", "invalid", int64(len(events)))
			return LogExportResult{
				Status:    LogDeliveryFailed,
				Submitted: len(events),
			}, fmt.Errorf("event[%d]: %w", i, err)
		}
		sanitized = append(sanitized, clean)
	}

	res, err := l.sendSanitizedBatch(ctx, sanitized)
	// Partial rejections are already counted as drops, and a canceled caller is
	// not a delivery failure.
	if err != nil && res.Status == LogDeliveryFailed && !errors.Is(ctx.Err(), context.Canceled) {
		recordFailure(l.counterWriter, "logs", exportFailureReason(err))
	}
	return res, err
}

func (l *LogExporter) sendSanitizedBatch(ctx context.Context, sanitized []LogEvent) (LogExportResult, error) {
	pbReq := buildExportLogsRequest(l.resource, l.resourceAttrs, sanitized)

	exportCtx, cancel := context.WithTimeout(ctx, l.timeout)
	defer cancel()

	resp, err := l.sendWithRetry(exportCtx, pbReq)
	if err != nil {
		return LogExportResult{
			Status:    LogDeliveryFailed,
			Submitted: len(sanitized),
		}, err
	}

	if resp != nil && resp.PartialSuccess != nil {
		rejected := resp.PartialSuccess.GetRejectedLogRecords()
		rawMsg := resp.PartialSuccess.GetErrorMessage()
		if rejected > 0 || rawMsg != "" {
			cleanMsg := SanitizeErrorMessage(rawMsg)
			accepted := len(sanitized)
			if rejected > 0 {
				if rejected >= int64(accepted) {
					accepted = 0
				} else {
					accepted -= int(rejected)
				}
			}
			dropCount := max(int64(1), rejected)
			recordDrop(l.counterWriter, "logs", "partial_rejection", dropCount)
			partialErr := &PartialRejectionError{
				Signal:        "logs",
				Submitted:     len(sanitized),
				RejectedCount: rejected,
				Message:       cleanMsg,
			}
			return LogExportResult{
				Status:        LogDeliveryPartialRejection,
				Submitted:     len(sanitized),
				Accepted:      accepted,
				RejectedCount: rejected,
				ErrorMessage:  cleanMsg,
			}, partialErr
		}
	}

	return LogExportResult{
		Status:    LogDeliveryAccepted,
		Submitted: len(sanitized),
		Accepted:  len(sanitized),
	}, nil
}

// TryEnqueueLog places a single event onto the bounded non-durable log buffer
// without blocking. Drops with hcp2otel.export.dropped (reason=queue_full) when
// the queue is full.
func (l *LogExporter) TryEnqueueLog(ev LogEvent) error {
	clean, err := SanitizeLogEvent(ev, l.clock().UTC())
	if err != nil {
		recordDrop(l.counterWriter, "logs", "invalid", 1)
		return err
	}
	if err := l.queue.tryPush(clean, estimateLogEventBytes(clean)); err != nil {
		reason := "queue_full"
		if errors.Is(err, ErrShuttingDown) {
			reason = "shutdown"
		}
		recordDrop(l.counterWriter, "logs", reason, 1)
		return err
	}
	return nil
}

// EnqueueLog places a single event onto the bounded non-durable log buffer,
// applying explicit backpressure until queue space is available or ctx expires.
func (l *LogExporter) EnqueueLog(ctx context.Context, ev LogEvent) error {
	clean, err := SanitizeLogEvent(ev, l.clock().UTC())
	if err != nil {
		recordDrop(l.counterWriter, "logs", "invalid", 1)
		return err
	}
	if err := l.queue.pushWait(ctx, clean, estimateLogEventBytes(clean)); err != nil {
		reason := "queue_full"
		if errors.Is(err, ErrShuttingDown) {
			reason = "shutdown"
		} else if errors.Is(err, context.DeadlineExceeded) {
			reason = "timeout"
		}
		recordDrop(l.counterWriter, "logs", reason, 1)
		return err
	}
	return nil
}

// Flush waits until all previously enqueued buffered log events have been
// processed or ctx expires.
func (l *LogExporter) Flush(ctx context.Context) error {
	return l.queue.waitFlush(ctx)
}

// Shutdown stops admitting new buffered or synchronous log batches, drains
// buffered log events within the deadline of ctx, and closes underlying network
// connections.
func (l *LogExporter) Shutdown(ctx context.Context) error {
	var shutdownErr error
	l.stopOnce.Do(func() {
		l.mu.Lock()
		l.closed = true
		l.shutdownCtx = ctx
		l.mu.Unlock()

		l.queue.beginShutdown()

		select {
		case <-l.done:
		case <-ctx.Done():
			l.workerCancel()
			<-l.done
			shutdownErr = errors.Join(shutdownErr, ctx.Err())
		}

		if err := l.transport.close(); err != nil {
			shutdownErr = errors.Join(shutdownErr, err)
		}
	})
	return shutdownErr
}

func (l *LogExporter) runWorker(workerCtx context.Context) {
	defer close(l.done)
	for {
		batch, ok := l.queue.popBatch(l.batchSize)
		if !ok {
			return
		}
		exportCtx := l.effectiveWorkerContext(workerCtx)
		if exportCtx.Err() != nil {
			recordDrop(l.counterWriter, "logs", "shutdown", int64(len(batch)))
			l.queue.markCompleted(uint64(len(batch)))
			continue
		}
		if _, err := l.sendSanitizedBatch(exportCtx, batch); err != nil {
			// Partial rejections already recorded drop counts in sendSanitizedBatch.
			var partial *PartialRejectionError
			if !errors.As(err, &partial) {
				reason := dropReasonFromError(err)
				if errors.Is(exportCtx.Err(), context.DeadlineExceeded) || errors.Is(exportCtx.Err(), context.Canceled) {
					reason = "shutdown"
				}
				recordDrop(l.counterWriter, "logs", reason, int64(len(batch)))
			}
		}
		l.queue.markCompleted(uint64(len(batch)))

		if l.effectiveWorkerContext(workerCtx).Err() != nil {
			if rem := l.queue.drainRemaining(); len(rem) > 0 {
				recordDrop(l.counterWriter, "logs", "shutdown", int64(len(rem)))
			}
			return
		}
	}
}

func (l *LogExporter) effectiveWorkerContext(fallback context.Context) context.Context {
	l.mu.Lock()
	sCtx := l.shutdownCtx
	l.mu.Unlock()
	if sCtx != nil {
		return sCtx
	}
	return fallback
}

func (l *LogExporter) sendWithRetry(
	ctx context.Context,
	req *collectorlogspb.ExportLogsServiceRequest,
) (*collectorlogspb.ExportLogsServiceResponse, error) {
	maxAttempts := max(1, l.retry.MaxAttempts)
	start := time.Now()
	backoff := l.retry.InitialInterval
	if backoff <= 0 {
		backoff = defaultRetryInitialInterval
	}

	var lastErr error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if ctx.Err() != nil {
			if lastErr != nil {
				return nil, fmt.Errorf("%w: %w", ctx.Err(), lastErr)
			}
			return nil, ctx.Err()
		}

		resp, err := l.transport.send(ctx, req)
		if err == nil {
			return resp, nil
		}
		lastErr = err

		var rErr *retryableLogError
		if !l.retry.Enabled || attempt == maxAttempts || !errors.As(err, &rErr) {
			break
		}

		delay := backoff
		if rErr.throttle > delay {
			delay = rErr.throttle
		}
		// Apply bounded jitter (±20%) when not throttled by server.
		if rErr.throttle == 0 && delay > 0 {
			jitter := time.Duration(float64(delay) * (0.8 + 0.4*rand.Float64())) //nolint:gosec // backoff jitter does not require crypto rand
			delay = jitter
		}
		if l.retry.MaxElapsedTime > 0 && time.Since(start)+delay > l.retry.MaxElapsedTime {
			break
		}

		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, fmt.Errorf("%w: %w", ctx.Err(), lastErr)
		case <-timer.C:
		}

		backoff = min(l.retry.MaxInterval, time.Duration(float64(backoff)*2))
	}

	return nil, lastErr
}

func buildExportLogsRequest(res telemetry.Resource, resourceAttrs []telemetry.Attribute, events []LogEvent) *collectorlogspb.ExportLogsServiceRequest {
	records := make([]*logpb.LogRecord, 0, len(events))
	for _, ev := range events {
		sev := ev.Severity
		if sev == SeverityUnspecified {
			sev = SeverityInfo
		}
		body := ev.Body
		if body == "" {
			body = ev.EventName
		}

		attrs := make([]telemetry.Attribute, 0, len(ev.Attributes)+7)
		attrs = append(attrs,
			telemetry.Attribute{Key: "event.id", Value: ev.EventID},
			telemetry.Attribute{Key: telemetry.AttrOrganizationID, Value: ev.OrganizationID},
		)
		if ev.ProjectID != "" {
			attrs = append(attrs, telemetry.Attribute{Key: telemetry.AttrProjectID, Value: ev.ProjectID})
		}
		if ev.WorkspaceID != "" {
			attrs = append(attrs, telemetry.Attribute{Key: telemetry.AttrWorkspaceID, Value: ev.WorkspaceID})
		}
		if ev.Outcome != "" {
			attrs = append(attrs, telemetry.Attribute{Key: telemetry.AttrOutcome, Value: ev.Outcome})
		}
		if ev.Action != "" {
			attrs = append(attrs, telemetry.Attribute{Key: "action", Value: ev.Action})
		}
		if ev.AllowActorIDs && ev.ActorID != "" {
			attrs = append(attrs, telemetry.Attribute{Key: "actor_id", Value: ev.ActorID})
		}
		for k, v := range ev.Attributes {
			attrs = append(attrs, telemetry.Attribute{Key: k, Value: v})
		}
		slices.SortFunc(attrs, func(a, b telemetry.Attribute) int {
			return cmp.Compare(a.Key, b.Key)
		})

		pbAttrs := make([]*commonpb.KeyValue, len(attrs))
		for i, a := range attrs {
			pbAttrs[i] = &commonpb.KeyValue{
				Key: a.Key,
				Value: &commonpb.AnyValue{
					Value: &commonpb.AnyValue_StringValue{StringValue: a.Value},
				},
			}
		}

		records = append(records, &logpb.LogRecord{
			TimeUnixNano:         timeToUnixNano(ev.SourceTime),
			ObservedTimeUnixNano: timeToUnixNano(ev.ObservedTime),
			SeverityNumber:       logpb.SeverityNumber(sev),
			SeverityText:         severityText(sev),
			EventName:            ev.EventName,
			Body: &commonpb.AnyValue{
				Value: &commonpb.AnyValue_StringValue{StringValue: body},
			},
			Attributes: pbAttrs,
		})
	}

	return &collectorlogspb.ExportLogsServiceRequest{
		ResourceLogs: []*logpb.ResourceLogs{
			{
				Resource: toProtoResource(res, resourceAttrs),
				ScopeLogs: []*logpb.ScopeLogs{
					{
						Scope: &commonpb.InstrumentationScope{
							Name:    "github.com/rknightion/hcp2otel",
							Version: res.ServiceVersion,
						},
						LogRecords: records,
					},
				},
			},
		},
	}
}

func severityText(s LogSeverity) string {
	switch {
	case s >= SeverityError:
		return "ERROR"
	case s >= SeverityWarn:
		return "WARN"
	default:
		return "INFO"
	}
}

func timeToUnixNano(t time.Time) uint64 {
	if t.IsZero() {
		return 0
	}
	ns := t.UTC().UnixNano()
	if ns <= 0 {
		return 0
	}
	return uint64(ns)
}

func estimateLogEventBytes(ev LogEvent) int64 {
	size := int64(len(ev.EventID) + len(ev.EventName) + len(ev.OrganizationID) + len(ev.ProjectID) + len(ev.WorkspaceID) + len(ev.Outcome) + len(ev.Action) + len(ev.ActorID) + len(ev.Body) + 64)
	for k, v := range ev.Attributes {
		size += int64(len(k) + len(v) + 16)
	}
	return size
}

type retryableLogError struct {
	throttle time.Duration
	timeout  bool
	err      error
}

func (e *retryableLogError) Error() string {
	return e.err.Error()
}

func (e *retryableLogError) Unwrap() error {
	return e.err
}

type httpLogTransport struct {
	endpoint    string
	headers     map[string]string
	compression string
	client      *http.Client
	transport   *http.Transport
}

func (t *httpLogTransport) send(ctx context.Context, req *collectorlogspb.ExportLogsServiceRequest) (*collectorlogspb.ExportLogsServiceResponse, error) {
	raw, err := proto.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("marshal otlp logs request: %w", err)
	}

	payload := raw
	if t.compression == "gzip" {
		var buf bytes.Buffer
		gz := gzip.NewWriter(&buf)
		if _, err := gz.Write(raw); err != nil {
			return nil, fmt.Errorf("gzip otlp logs request: %w", err)
		}
		if err := gz.Close(); err != nil {
			return nil, fmt.Errorf("gzip close otlp logs request: %w", err)
		}
		payload = buf.Bytes()
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, t.endpoint, bytes.NewReader(payload))
	if err != nil {
		return nil, fmt.Errorf("build otlp logs request: %w", err)
	}
	for k, v := range t.headers {
		httpReq.Header.Set(k, v)
	}
	httpReq.Header.Set("Content-Type", "application/x-protobuf")
	if t.compression == "gzip" {
		httpReq.Header.Set("Content-Encoding", "gzip")
	}

	resp, err := t.client.Do(httpReq) //nolint:gosec // URL validated by config and resolveHTTPTarget
	if err != nil {
		var urlErr *url.Error
		if errors.As(err, &urlErr) && (urlErr.Timeout() || urlErr.Temporary()) {
			return nil, &retryableLogError{
				timeout: urlErr.Timeout(),
				err:     fmt.Errorf("otlp http logs request failed: %s", SanitizeErrorMessage(err.Error())),
			}
		}
		if ctx.Err() == nil {
			return nil, &retryableLogError{err: fmt.Errorf("otlp http logs transport error: %s", SanitizeErrorMessage(err.Error()))}
		}
		return nil, fmt.Errorf("otlp http logs request canceled: %w", err)
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	respBytes, readErr := io.ReadAll(io.LimitReader(resp.Body, maxLogHTTPResponseBytes))
	if readErr != nil {
		return nil, &retryableLogError{err: fmt.Errorf("read otlp logs response: %w", readErr)}
	}

	if resp.StatusCode >= 200 && resp.StatusCode <= 299 {
		ct := resp.Header.Get("Content-Type")
		if ct != "" && !isProtobufMediaType(ct) {
			return nil, fmt.Errorf("unexpected otlp logs response content-type %q", ct)
		}
		if len(respBytes) == 0 {
			return &collectorlogspb.ExportLogsServiceResponse{}, nil
		}
		if !isProtobufMediaType(ct) {
			return nil, fmt.Errorf("unexpected otlp logs response with missing content-type for non-empty body")
		}
		var pbResp collectorlogspb.ExportLogsServiceResponse
		if err := proto.Unmarshal(respBytes, &pbResp); err != nil {
			return nil, fmt.Errorf("decode otlp logs response: %w", err)
		}
		return &pbResp, nil
	}

	msg := SanitizeErrorMessage(string(respBytes))
	statusErr := fmt.Errorf("otlp http logs rejected (%s): %s", resp.Status, msg)
	switch resp.StatusCode {
	case http.StatusTooManyRequests, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return nil, &retryableLogError{
			throttle: parseRetryAfterHeader(resp.Header.Get("Retry-After")),
			err:      statusErr,
		}
	default:
		return nil, statusErr
	}
}

func (t *httpLogTransport) close() error {
	t.transport.CloseIdleConnections()
	return nil
}

func isProtobufMediaType(contentType string) bool {
	mediatype, _, err := mime.ParseMediaType(contentType)
	if err != nil {
		return false
	}
	return strings.EqualFold(mediatype, "application/x-protobuf")
}

func parseRetryAfterHeader(raw string) time.Duration {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0
	}
	if secs, err := strconv.Atoi(raw); err == nil && secs > 0 {
		if secs > math.MaxInt64/int(time.Second) {
			return 0
		}
		return time.Duration(secs) * time.Second
	}
	return 0
}

type grpcLogTransport struct {
	conn        *grpc.ClientConn
	client      collectorlogspb.LogsServiceClient
	headers     map[string]string
	compression string
}

func (t *grpcLogTransport) send(ctx context.Context, req *collectorlogspb.ExportLogsServiceRequest) (*collectorlogspb.ExportLogsServiceResponse, error) {
	if len(t.headers) > 0 {
		md := metadata.New(t.headers)
		if existing, ok := metadata.FromOutgoingContext(ctx); ok {
			md = metadata.Join(existing, md)
		}
		ctx = metadata.NewOutgoingContext(ctx, md)
	}

	var callOpts []grpc.CallOption
	if t.compression == "gzip" {
		callOpts = append(callOpts, grpc.UseCompressor(grpcgzip.Name))
	}

	resp, err := t.client.Export(ctx, req, callOpts...)
	if err == nil {
		return resp, nil
	}

	st := status.Convert(err)
	cleanErr := fmt.Errorf("otlp grpc logs error (%s): %s", st.Code(), SanitizeErrorMessage(st.Message()))
	if retryable, throttle := isRetryableGRPCStatus(st); retryable {
		return nil, &retryableLogError{throttle: throttle, timeout: st.Code() == codes.DeadlineExceeded, err: cleanErr}
	}
	return nil, cleanErr
}

func (t *grpcLogTransport) close() error {
	return t.conn.Close()
}

func isRetryableGRPCStatus(st *status.Status) (bool, time.Duration) {
	switch st.Code() {
	case codes.Unavailable, codes.DeadlineExceeded, codes.Aborted, codes.OutOfRange, codes.DataLoss:
		return true, extractGRPCRetryDelay(st)
	case codes.ResourceExhausted:
		d := extractGRPCRetryDelay(st)
		return d > 0, d
	default:
		return false, 0
	}
}

func extractGRPCRetryDelay(st *status.Status) time.Duration {
	for _, d := range st.Details() {
		if ri, ok := d.(*errdetails.RetryInfo); ok && ri.RetryDelay != nil {
			return ri.RetryDelay.AsDuration()
		}
	}
	return 0
}

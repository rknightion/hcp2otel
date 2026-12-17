package otlp

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/sdk/instrumentation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/grpc/credentials"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
)

type queuedMetricBatch struct {
	view       *snapshot.ReadView
	pointCount int
}

// MetricsExporter exports immutable [snapshot.ReadView] snapshots to an OTLP
// metrics endpoint over http/protobuf or gRPC, backed by a bounded queue that
// never blocks snapshot readers or Prometheus scrapes.
type MetricsExporter struct {
	exporter      sdkmetric.Exporter
	resource      telemetry.Resource
	resourceAttrs []telemetry.Attribute
	catalogue     *telemetry.Catalogue
	counterWriter CounterWriter
	timeout       time.Duration
	queue         *boundedQueue[queuedMetricBatch]

	mu          sync.Mutex
	shutdownCtx context.Context
	closed      bool

	workerCancel context.CancelFunc
	done         chan struct{}
	stopOnce     sync.Once
}

// NewMetricsExporter constructs a [MetricsExporter] from the resolved OTLP
// metrics configuration and resource identity.
func NewMetricsExporter(
	ctx context.Context,
	sig config.ResolvedOTLPSignal,
	signalSpecificEndpoint bool,
	res telemetry.Resource,
	opts ...Option,
) (*MetricsExporter, error) {
	if !sig.Enabled {
		return nil, ErrMetricsDisabled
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
	exp, err := buildMetricSDKExporter(ctx, sig, signalSpecificEndpoint, cfg.retryPolicy.normalized())
	if err != nil {
		return nil, err
	}

	workerCtx, workerCancel := context.WithCancel(context.Background())
	m := &MetricsExporter{
		exporter:      exp,
		resource:      res,
		resourceAttrs: cfg.resourceAttrs,
		catalogue:     cfg.catalogue,
		counterWriter: cfg.counterWriter,
		timeout:       effectiveTimeout(sig.Timeout),
		queue:         newBoundedQueue[queuedMetricBatch](cfg.metricsQueueItems, cfg.metricsQueueBytes),
		workerCancel:  workerCancel,
		done:          make(chan struct{}),
	}
	go m.runWorker(workerCtx)
	return m, nil
}

func buildMetricSDKExporter(
	ctx context.Context,
	sig config.ResolvedOTLPSignal,
	signalSpecificEndpoint bool,
	retry RetryPolicy,
) (sdkmetric.Exporter, error) {
	proto, comp, err := validateProtocolAndCompression(sig)
	if err != nil {
		return nil, err
	}
	headers := extractHeaders(sig.Headers)
	timeout := effectiveTimeout(sig.Timeout)

	switch proto {
	case "http/protobuf":
		u, insecure, err := resolveHTTPTarget(sig, "/v1/metrics", signalSpecificEndpoint)
		if err != nil {
			return nil, err
		}
		httpOpts := []otlpmetrichttp.Option{
			otlpmetrichttp.WithEndpointURL(u.String()),
			otlpmetrichttp.WithTimeout(timeout),
			otlpmetrichttp.WithRetry(otlpmetrichttp.RetryConfig{
				Enabled:         retry.Enabled,
				InitialInterval: retry.InitialInterval,
				MaxInterval:     retry.MaxInterval,
				MaxElapsedTime:  retry.MaxElapsedTime,
			}),
		}
		if len(headers) > 0 {
			httpOpts = append(httpOpts, otlpmetrichttp.WithHeaders(headers))
		}
		if comp == "gzip" {
			httpOpts = append(httpOpts, otlpmetrichttp.WithCompression(otlpmetrichttp.GzipCompression))
		} else {
			httpOpts = append(httpOpts, otlpmetrichttp.WithCompression(otlpmetrichttp.NoCompression))
		}
		if insecure {
			httpOpts = append(httpOpts, otlpmetrichttp.WithInsecure())
		} else if tlsCfg, err := buildTLSConfig(sig); err != nil {
			return nil, err
		} else if tlsCfg != nil {
			httpOpts = append(httpOpts, otlpmetrichttp.WithTLSClientConfig(tlsCfg))
		}
		return otlpmetrichttp.New(ctx, httpOpts...)

	case "grpc":
		target, insecure, err := resolveGRPCTarget(sig)
		if err != nil {
			return nil, err
		}
		grpcOpts := []otlpmetricgrpc.Option{
			otlpmetricgrpc.WithEndpoint(target),
			otlpmetricgrpc.WithTimeout(timeout),
			otlpmetricgrpc.WithRetry(otlpmetricgrpc.RetryConfig{
				Enabled:         retry.Enabled,
				InitialInterval: retry.InitialInterval,
				MaxInterval:     retry.MaxInterval,
				MaxElapsedTime:  retry.MaxElapsedTime,
			}),
		}
		if len(headers) > 0 {
			grpcOpts = append(grpcOpts, otlpmetricgrpc.WithHeaders(headers))
		}
		if comp == "gzip" {
			grpcOpts = append(grpcOpts, otlpmetricgrpc.WithCompressor("gzip"))
		}
		if insecure {
			grpcOpts = append(grpcOpts, otlpmetricgrpc.WithInsecure())
		} else if tlsCfg, err := buildTLSConfig(sig); err != nil {
			return nil, err
		} else if tlsCfg != nil {
			grpcOpts = append(grpcOpts, otlpmetricgrpc.WithTLSCredentials(credentials.NewTLS(tlsCfg)))
		}
		return otlpmetricgrpc.New(ctx, grpcOpts...)

	default:
		return nil, fmt.Errorf("%w: unsupported protocol %q", ErrInvalidConfig, proto)
	}
}

// ExportSnapshot synchronously translates and exports an immutable snapshot
// view using the configured per-signal export timeout. It first waits, bounded
// by ctx, for views already queued to finish exporting so that this newer view
// cannot reach the backend ahead of older ones and be rejected as out of order.
func (m *MetricsExporter) ExportSnapshot(ctx context.Context, view *snapshot.ReadView) error {
	if view == nil {
		return nil
	}
	m.mu.Lock()
	closed := m.closed
	m.mu.Unlock()
	if closed {
		return ErrShuttingDown
	}
	if err := m.queue.waitFlush(ctx); err != nil {
		return err
	}

	rm, points, err := BuildResourceMetrics(view, m.resource, m.catalogue, m.resourceAttrs...)
	if err != nil {
		recordDrop(m.counterWriter, "metrics", "invalid", int64(max(1, countViewPoints(view))))
		return err
	}
	if points == 0 {
		return nil
	}

	exportCtx, cancel := context.WithTimeout(ctx, m.timeout)
	defer cancel()

	if err := m.exporter.Export(exportCtx, rm); err != nil {
		recordDrop(m.counterWriter, "metrics", dropReasonFromError(err), int64(points))
		return fmt.Errorf("otlp metrics export failed: %s", SanitizeErrorMessage(err.Error()))
	}
	return nil
}

// EnqueueSnapshot places an immutable snapshot view onto the bounded async
// export queue without blocking. If the queue is full, the snapshot is dropped
// and hcp2otel.export.dropped (signal=metrics, reason=queue_full) is recorded.
func (m *MetricsExporter) EnqueueSnapshot(view *snapshot.ReadView) error {
	if view == nil {
		return nil
	}
	points := countViewPoints(view)
	err := m.queue.tryPush(queuedMetricBatch{view: view, pointCount: points}, estimateReadViewBytes(view))
	if err != nil {
		reason := "queue_full"
		if errors.Is(err, ErrShuttingDown) {
			reason = "shutdown"
		}
		recordDrop(m.counterWriter, "metrics", reason, int64(max(1, points)))
		return err
	}
	return nil
}

// EnqueueSnapshotWait places an immutable snapshot view onto the bounded async
// export queue, applying bounded backpressure until space is available or ctx
// expires.
func (m *MetricsExporter) EnqueueSnapshotWait(ctx context.Context, view *snapshot.ReadView) error {
	if view == nil {
		return nil
	}
	points := countViewPoints(view)
	err := m.queue.pushWait(ctx, queuedMetricBatch{view: view, pointCount: points}, estimateReadViewBytes(view))
	if err != nil {
		reason := "queue_full"
		if errors.Is(err, ErrShuttingDown) {
			reason = "shutdown"
		} else if errors.Is(err, context.DeadlineExceeded) {
			reason = "timeout"
		}
		recordDrop(m.counterWriter, "metrics", reason, int64(max(1, points)))
		return err
	}
	return nil
}

// StartMetricsLoop periodically reads immutable views from reader and enqueues
// them for non-blocking OTLP export until ctx is canceled.
func (m *MetricsExporter) StartMetricsLoop(ctx context.Context, reader snapshot.Reader, interval time.Duration) error {
	if reader == nil {
		return fmt.Errorf("%w: snapshot reader must not be nil", ErrInvalidConfig)
	}
	if interval <= 0 {
		return fmt.Errorf("%w: metrics export interval must be positive", ErrInvalidConfig)
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			view := reader.Read()
			_ = m.EnqueueSnapshot(view)
		}
	}
}

// Flush waits until all previously enqueued metric snapshots have finished
// exporting or ctx expires.
func (m *MetricsExporter) Flush(ctx context.Context) error {
	if err := m.queue.waitFlush(ctx); err != nil {
		return err
	}
	return m.exporter.ForceFlush(ctx)
}

// Shutdown stops admitting new snapshots, flushes queued snapshots within the
// deadline of ctx, and shuts down the underlying OTLP metric exporter.
func (m *MetricsExporter) Shutdown(ctx context.Context) error {
	var shutdownErr error
	m.stopOnce.Do(func() {
		m.mu.Lock()
		m.closed = true
		m.shutdownCtx = ctx
		m.mu.Unlock()

		m.queue.beginShutdown()

		select {
		case <-m.done:
		case <-ctx.Done():
			m.workerCancel()
			<-m.done
			shutdownErr = errors.Join(shutdownErr, ctx.Err())
		}

		if err := m.exporter.Shutdown(ctx); err != nil {
			shutdownErr = errors.Join(shutdownErr, err)
		}
	})
	return shutdownErr
}

func (m *MetricsExporter) runWorker(workerCtx context.Context) {
	defer close(m.done)
	for {
		batch, ok := m.queue.popBatch(1)
		if !ok {
			return
		}
		for _, item := range batch {
			exportCtx := m.effectiveWorkerContext(workerCtx)
			if exportCtx.Err() != nil {
				recordDrop(m.counterWriter, "metrics", "shutdown", int64(max(1, item.pointCount)))
				m.queue.markCompleted(1)
				continue
			}
			m.exportQueuedItem(exportCtx, item)
			m.queue.markCompleted(1)
		}
		if m.effectiveWorkerContext(workerCtx).Err() != nil {
			for _, rem := range m.queue.drainRemaining() {
				recordDrop(m.counterWriter, "metrics", "shutdown", int64(max(1, rem.pointCount)))
			}
			return
		}
	}
}

func (m *MetricsExporter) effectiveWorkerContext(fallback context.Context) context.Context {
	m.mu.Lock()
	sCtx := m.shutdownCtx
	m.mu.Unlock()
	if sCtx != nil {
		return sCtx
	}
	return fallback
}

func (m *MetricsExporter) exportQueuedItem(ctx context.Context, item queuedMetricBatch) {
	rm, points, err := BuildResourceMetrics(item.view, m.resource, m.catalogue, m.resourceAttrs...)
	if err != nil {
		recordDrop(m.counterWriter, "metrics", "invalid", int64(max(1, item.pointCount)))
		return
	}
	if points == 0 {
		return
	}
	exportCtx, cancel := context.WithTimeout(ctx, m.timeout)
	defer cancel()

	if err := m.exporter.Export(exportCtx, rm); err != nil {
		reason := dropReasonFromError(err)
		if errors.Is(ctx.Err(), context.DeadlineExceeded) || errors.Is(ctx.Err(), context.Canceled) {
			reason = "shutdown"
		}
		recordDrop(m.counterWriter, "metrics", reason, int64(points))
	}
}

// BuildResourceMetrics converts an immutable [snapshot.ReadView] into an OTLP
// [metricdata.ResourceMetrics] payload, returning the converted metrics and
// total number of data points.
func BuildResourceMetrics(
	view *snapshot.ReadView,
	fallbackRes telemetry.Resource,
	cat *telemetry.Catalogue,
	resourceAttrs ...telemetry.Attribute,
) (*metricdata.ResourceMetrics, int, error) {
	if view == nil {
		return nil, 0, fmt.Errorf("%w: snapshot view must not be nil", ErrInvalidConfig)
	}
	if cat == nil {
		cat = telemetry.DefaultCatalogue()
	}
	otelRes, effectiveRes, err := toOTELResource(view.Resource, fallbackRes, resourceAttrs)
	if err != nil {
		return nil, 0, err
	}

	gaugeGroups := make(map[string][]metricdata.DataPoint[float64])
	counterGroups := make(map[string][]metricdata.DataPoint[float64])
	histogramGroups := make(map[string][]metricdata.HistogramDataPoint[float64])
	pointCount := 0

	// Gauges carry the export (view generation) time, not the collection time:
	// each export re-sends the latest snapshot value, and a Prometheus-compatible
	// backend would otherwise hold one sample per collection and go empty between
	// collections for slow collectors. Staleness is reported by
	// hcp2otel_collection_age_seconds. This applies to every family, including
	// native HCP metrics, whose upstream sample time stays in the snapshot only.
	for _, g := range view.Gauges {
		t := view.GeneratedAt.UTC()
		if t.IsZero() {
			t = g.ObservedAt
		}
		gaugeGroups[g.Instrument] = append(gaugeGroups[g.Instrument], metricdata.DataPoint[float64]{
			Attributes: toOTELAttributes(g.AllAttributes()),
			Time:       t,
			Value:      g.Value,
		})
		pointCount++
	}

	for _, c := range view.Counters {
		t := cumulativeSampleTime(view.GeneratedAt, c.UpdatedAt, c.StartTime)
		counterGroups[c.Observation.Instrument] = append(counterGroups[c.Observation.Instrument], metricdata.DataPoint[float64]{
			Attributes: toOTELAttributes(c.Observation.AllAttributes()),
			StartTime:  c.StartTime,
			Time:       t,
			Value:      c.Observation.Value,
		})
		pointCount++
	}

	for _, h := range view.Histograms {
		if h.Observation.Histogram == nil {
			continue
		}
		t := cumulativeSampleTime(view.GeneratedAt, h.UpdatedAt, h.StartTime)
		histogramGroups[h.Observation.Instrument] = append(histogramGroups[h.Observation.Instrument], metricdata.HistogramDataPoint[float64]{
			Attributes:   toOTELAttributes(h.Observation.AllAttributes()),
			StartTime:    h.StartTime,
			Time:         t,
			Count:        h.Observation.Histogram.Count,
			Sum:          h.Observation.Histogram.Sum,
			Bounds:       slices.Clone(h.Buckets),
			BucketCounts: slices.Clone(h.Observation.Histogram.BucketCounts),
		})
		pointCount++
	}

	metricsList := make([]metricdata.Metrics, 0, len(gaugeGroups)+len(counterGroups)+len(histogramGroups))

	for name, pts := range gaugeGroups {
		desc, unit := lookupInstrumentMeta(cat, name)
		metricsList = append(metricsList, metricdata.Metrics{
			Name:        name,
			Description: desc,
			Unit:        unit,
			Data:        metricdata.Gauge[float64]{DataPoints: pts},
		})
	}
	for name, pts := range counterGroups {
		desc, unit := lookupInstrumentMeta(cat, name)
		metricsList = append(metricsList, metricdata.Metrics{
			Name:        name,
			Description: desc,
			Unit:        unit,
			Data: metricdata.Sum[float64]{
				DataPoints:  pts,
				Temporality: metricdata.CumulativeTemporality,
				IsMonotonic: true,
			},
		})
	}
	for name, pts := range histogramGroups {
		desc, unit := lookupInstrumentMeta(cat, name)
		metricsList = append(metricsList, metricdata.Metrics{
			Name:        name,
			Description: desc,
			Unit:        unit,
			Data: metricdata.Histogram[float64]{
				DataPoints:  pts,
				Temporality: metricdata.CumulativeTemporality,
			},
		})
	}

	slices.SortFunc(metricsList, func(a, b metricdata.Metrics) int {
		return cmp.Compare(a.Name, b.Name)
	})

	rm := &metricdata.ResourceMetrics{
		Resource: otelRes,
		ScopeMetrics: []metricdata.ScopeMetrics{
			{
				Scope: instrumentation.Scope{
					Name:    "github.com/rknightion/hcp2otel",
					Version: effectiveRes.ServiceVersion,
				},
				Metrics: metricsList,
			},
		},
	}
	return rm, pointCount, nil
}

func lookupInstrumentMeta(cat *telemetry.Catalogue, name string) (string, string) {
	if cat == nil {
		return "", ""
	}
	inst, ok := cat.Lookup(name)
	if !ok {
		return "", ""
	}
	return inst.Description, inst.Unit
}

func toOTELAttributes(attrs []telemetry.Attribute) attribute.Set {
	if len(attrs) == 0 {
		return attribute.NewSet()
	}
	kvs := make([]attribute.KeyValue, len(attrs))
	for i, a := range attrs {
		kvs[i] = attribute.String(a.Key, a.Value)
	}
	return attribute.NewSet(kvs...)
}

func countViewPoints(view *snapshot.ReadView) int {
	if view == nil {
		return 0
	}
	return len(view.Gauges) + len(view.Counters) + len(view.Histograms)
}

func estimateReadViewBytes(view *snapshot.ReadView) int64 {
	if view == nil {
		return 0
	}
	return int64(256 + len(view.Gauges)*128 + len(view.Counters)*128 + len(view.Histograms)*256)
}

func effectiveTimeout(d time.Duration) time.Duration {
	if d <= 0 {
		return config.DefaultOTLPTimeout
	}
	return d
}

func cumulativeSampleTime(generatedAt, updatedAt, startTime time.Time) time.Time {
	t := generatedAt
	if t.IsZero() {
		t = updatedAt
	}
	if t.IsZero() {
		t = time.Now().UTC()
	} else {
		t = t.UTC()
	}
	if !startTime.IsZero() && t.Before(startTime) {
		t = startTime.UTC()
	}
	return t
}

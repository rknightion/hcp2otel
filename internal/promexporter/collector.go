package promexporter

import (
	"cmp"
	"errors"
	"fmt"
	"slices"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/telemetry/semconv"
)

const (
	// TargetInfoMetricName is the Prometheus metric family exporting the
	// process OpenTelemetry resource identity with a constant value of 1.
	TargetInfoMetricName = "hcp2otel_target_info"

	targetInfoOTLPName = semconv.Hcp2otelTargetInfoName
)

var (
	// ErrNilReader indicates a nil snapshot.Reader was supplied.
	ErrNilReader = errors.New("snapshot reader must not be nil")
	// ErrNilCatalogue indicates the snapshot reader returned a nil telemetry catalogue.
	ErrNilCatalogue = errors.New("snapshot reader catalogue must not be nil")
	// ErrInvalidConfig indicates invalid exporter or server configuration.
	ErrInvalidConfig = errors.New("invalid prometheus exporter configuration")
	// ErrDisabled indicates a server was constructed with prometheus.enabled=false.
	ErrDisabled = errors.New("prometheus exporter is disabled")
	// ErrCollision indicates a Prometheus metric family, series, or label collision.
	ErrCollision = errors.New("prometheus metric or label collision")
)

type collectorOptions struct {
	resource    telemetry.Resource
	hasResource bool
	targetInfo  bool
}

// CollectorOption configures a Collector constructed by NewCollector.
type CollectorOption func(*collectorOptions)

// WithResource sets an explicit OpenTelemetry resource identity for
// hcp2otel_target_info, overriding any resource attached to snapshot.ReadView.
func WithResource(res telemetry.Resource) CollectorOption {
	return func(o *collectorOptions) {
		o.resource = res
		o.hasResource = true
	}
}

// WithTargetInfo controls whether hcp2otel_target_info is emitted when a
// resource identity is available (default true).
func WithTargetInfo(enabled bool) CollectorOption {
	return func(o *collectorOptions) {
		o.targetInfo = enabled
	}
}

type labelBinding struct {
	otlpKey   string
	promLabel string
}

type metricSpec struct {
	inst      telemetry.Instrument
	tr        telemetry.PrometheusTranslation
	desc      *prometheus.Desc
	otlpKeys  []string
	dimKeySet map[string]struct{}
}

// Collector implements prometheus.Collector backed exclusively by an immutable
// snapshot.Reader. Scrapes never trigger upstream calls or mutate counters.
type Collector struct {
	reader         snapshot.Reader
	catalogue      *telemetry.Catalogue
	specs          map[string]metricSpec
	specOrder      []metricSpec
	targetInfo     bool
	targetInfoDesc *prometheus.Desc
	targetInfoKeys []string
	resource       telemetry.Resource
	hasResource    bool
}

var _ prometheus.Collector = (*Collector)(nil)

// NewCollector validates the reader's telemetry catalogue against Prometheus
// translation and collision rules and returns a checked prometheus.Collector.
func NewCollector(reader snapshot.Reader, opts ...CollectorOption) (*Collector, error) {
	if reader == nil {
		return nil, ErrNilReader
	}
	cat := reader.Catalogue()
	if cat == nil {
		return nil, ErrNilCatalogue
	}

	cfg := collectorOptions{
		targetInfo: true,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.hasResource {
		if err := cfg.resource.Validate(); err != nil {
			return nil, fmt.Errorf("%w: %w", ErrInvalidConfig, err)
		}
	}

	instruments := cat.Instruments()
	collisionCheckSet := instruments
	if cfg.targetInfo {
		collisionCheckSet = append(slices.Clone(instruments), telemetry.Instrument{
			Name:          targetInfoOTLPName,
			Description:   semconv.Hcp2otelTargetInfoDescription,
			Kind:          telemetry.KindGauge,
			AllowedScopes: []telemetry.Scope{telemetry.ScopeGlobal},
			Dimensions: []telemetry.DimensionSpec{
				{Key: telemetry.AttrServiceName},
				{Key: telemetry.AttrServiceVersion},
				{Key: telemetry.AttrServiceInstanceID},
			},
		})
	}
	if err := telemetry.CheckPrometheusCollisions(collisionCheckSet); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrCollision, err)
	}

	specs := make(map[string]metricSpec, len(instruments))
	specOrder := make([]metricSpec, 0, len(instruments))

	for _, inst := range instruments {
		tr, ok := cat.Prometheus(inst.Name)
		if !ok {
			return nil, fmt.Errorf("%w: missing prometheus translation for %q", ErrInvalidConfig, inst.Name)
		}
		bindings := make([]labelBinding, 0, len(tr.LabelMap))
		for otlpKey, promLabel := range tr.LabelMap {
			sanitized, err := telemetry.SanitizePrometheusLabel(otlpKey)
			if err != nil {
				return nil, fmt.Errorf("%w: instrument %q label %q: %w", ErrCollision, inst.Name, otlpKey, err)
			}
			if sanitized != promLabel {
				return nil, fmt.Errorf("%w: instrument %q label %q translated to %q, expected %q", ErrInvalidConfig, inst.Name, otlpKey, promLabel, sanitized)
			}
			bindings = append(bindings, labelBinding{otlpKey: otlpKey, promLabel: promLabel})
		}
		slices.SortFunc(bindings, func(a, b labelBinding) int {
			return cmp.Compare(a.promLabel, b.promLabel)
		})

		promLabels := make([]string, len(bindings))
		otlpKeys := make([]string, len(bindings))
		for i, b := range bindings {
			promLabels[i] = b.promLabel
			otlpKeys[i] = b.otlpKey
		}

		dimKeySet := make(map[string]struct{}, len(inst.Dimensions))
		for _, d := range inst.Dimensions {
			dimKeySet[d.Key] = struct{}{}
		}

		desc := prometheus.NewDesc(tr.FamilyName, inst.Description, promLabels, nil)
		spec := metricSpec{
			inst:      inst,
			tr:        tr,
			desc:      desc,
			otlpKeys:  otlpKeys,
			dimKeySet: dimKeySet,
		}
		specs[inst.Name] = spec
		specOrder = append(specOrder, spec)
	}

	var targetInfoDesc *prometheus.Desc
	var targetInfoKeys []string
	if cfg.targetInfo {
		targetInfoLabels, tiKeys, err := buildTargetInfoLabels()
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrInvalidConfig, err)
		}
		targetInfoDesc = prometheus.NewDesc(
			TargetInfoMetricName,
			"Target resource identity for the hcp2otel exporter.",
			targetInfoLabels,
			nil,
		)
		targetInfoKeys = tiKeys
	}

	c := &Collector{
		reader:         reader,
		catalogue:      cat,
		specs:          specs,
		specOrder:      specOrder,
		targetInfo:     cfg.targetInfo,
		targetInfoDesc: targetInfoDesc,
		targetInfoKeys: targetInfoKeys,
		resource:       cfg.resource,
		hasResource:    cfg.hasResource,
	}

	// Validate all descriptors up front so invalid names or descriptor collisions
	// fail fast at construction time.
	if err := prometheus.NewPedanticRegistry().Register(c); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrCollision, err)
	}

	return c, nil
}

func buildTargetInfoLabels() (promLabels []string, otlpKeys []string, err error) {
	raw := []string{
		telemetry.AttrServiceInstanceID,
		telemetry.AttrServiceName,
		telemetry.AttrServiceVersion,
	}
	bindings := make([]labelBinding, 0, len(raw))
	for _, k := range raw {
		p, err := telemetry.SanitizePrometheusLabel(k)
		if err != nil {
			return nil, nil, err
		}
		bindings = append(bindings, labelBinding{otlpKey: k, promLabel: p})
	}
	slices.SortFunc(bindings, func(a, b labelBinding) int {
		return cmp.Compare(a.promLabel, b.promLabel)
	})
	promLabels = make([]string, len(bindings))
	otlpKeys = make([]string, len(bindings))
	for i, b := range bindings {
		promLabels[i] = b.promLabel
		otlpKeys[i] = b.otlpKey
	}
	return promLabels, otlpKeys, nil
}

// NewRegistry creates an isolated prometheus.Registry containing only collector.
// It never uses prometheus.DefaultRegisterer.
func NewRegistry(collector *Collector) (*prometheus.Registry, error) {
	if collector == nil {
		return nil, fmt.Errorf("%w: collector must not be nil", ErrInvalidConfig)
	}
	reg := prometheus.NewRegistry()
	if err := reg.Register(collector); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrCollision, err)
	}
	return reg, nil
}

// Describe sends all catalogue descriptors (and target info if enabled) to ch.
func (c *Collector) Describe(ch chan<- *prometheus.Desc) {
	if c.targetInfoDesc != nil {
		ch <- c.targetInfoDesc
	}
	for _, spec := range c.specOrder {
		ch <- spec.desc
	}
}

// Collect reads a single immutable snapshot.ReadView and translates gauges,
// cumulative counters, cumulative histograms, and target resource identity into
// Prometheus metrics without mutating state or calling upstream APIs.
func (c *Collector) Collect(ch chan<- prometheus.Metric) {
	view := c.reader.Read()
	if view == nil {
		return
	}

	if c.targetInfo && c.targetInfoDesc != nil {
		c.collectTargetInfo(ch, view.Resource)
	}

	for _, obs := range view.Gauges {
		c.collectScalar(ch, obs, prometheus.GaugeValue, telemetry.KindGauge)
	}

	for _, cp := range view.Counters {
		c.collectScalar(ch, cp.Observation, prometheus.CounterValue, telemetry.KindCounter)
	}

	for _, hp := range view.Histograms {
		c.collectHistogram(ch, hp)
	}
}

func (c *Collector) collectTargetInfo(ch chan<- prometheus.Metric, viewRes telemetry.Resource) {
	res := viewRes
	if c.hasResource {
		res = c.resource
	}
	if res.ServiceName == "" && res.ServiceVersion == "" && res.ServiceInstanceID == "" {
		return
	}
	if err := res.Validate(); err != nil {
		ch <- prometheus.NewInvalidMetric(c.targetInfoDesc, err)
		return
	}
	labels, err := res.PrometheusLabels()
	if err != nil {
		ch <- prometheus.NewInvalidMetric(c.targetInfoDesc, err)
		return
	}
	vals := make([]string, len(c.targetInfoKeys))
	for i, key := range c.targetInfoKeys {
		promKey, err := telemetry.SanitizePrometheusLabel(key)
		if err != nil {
			ch <- prometheus.NewInvalidMetric(c.targetInfoDesc, err)
			return
		}
		for _, lbl := range labels {
			if lbl.Key == promKey {
				vals[i] = lbl.Value
				break
			}
		}
	}
	m, err := prometheus.NewConstMetric(c.targetInfoDesc, prometheus.GaugeValue, 1, vals...)
	if err != nil {
		ch <- prometheus.NewInvalidMetric(c.targetInfoDesc, err)
		return
	}
	ch <- m
}

func (c *Collector) collectScalar(
	ch chan<- prometheus.Metric,
	obs telemetry.Observation,
	valType prometheus.ValueType,
	wantKind telemetry.InstrumentKind,
) {
	spec, ok := c.specs[obs.Instrument]
	if !ok {
		desc := prometheus.NewInvalidDesc(fmt.Errorf("%w: %q", telemetry.ErrUnknownInstrument, obs.Instrument))
		ch <- prometheus.NewInvalidMetric(desc, fmt.Errorf("%w: %q", telemetry.ErrUnknownInstrument, obs.Instrument))
		return
	}
	if spec.inst.Kind != wantKind {
		err := fmt.Errorf("instrument %q has kind %s, expected %s", obs.Instrument, spec.inst.Kind, wantKind)
		ch <- prometheus.NewInvalidMetric(spec.desc, err)
		return
	}
	vals, err := extractLabelValues(spec, obs)
	if err != nil {
		ch <- prometheus.NewInvalidMetric(spec.desc, err)
		return
	}
	m, err := prometheus.NewConstMetric(spec.desc, valType, obs.Value, vals...)
	if err != nil {
		ch <- prometheus.NewInvalidMetric(spec.desc, err)
		return
	}
	ch <- m
}

func (c *Collector) collectHistogram(ch chan<- prometheus.Metric, hp snapshot.HistogramPoint) {
	obs := hp.Observation
	spec, ok := c.specs[obs.Instrument]
	if !ok {
		err := fmt.Errorf("%w: %q", telemetry.ErrUnknownInstrument, obs.Instrument)
		ch <- prometheus.NewInvalidMetric(prometheus.NewInvalidDesc(err), err)
		return
	}
	if spec.inst.Kind != telemetry.KindHistogram {
		err := fmt.Errorf("instrument %q has kind %s, expected histogram", obs.Instrument, spec.inst.Kind)
		ch <- prometheus.NewInvalidMetric(spec.desc, err)
		return
	}
	if obs.Histogram == nil {
		ch <- prometheus.NewInvalidMetric(spec.desc, fmt.Errorf("%w: histogram observation missing Histogram value", telemetry.ErrInvalidValue))
		return
	}
	boundCount := len(hp.Buckets)
	cum := obs.Histogram.CumulativeCounts()
	if boundCount == 0 || len(cum) != boundCount+1 {
		err := fmt.Errorf("%w: histogram bucket counts length %d does not match %d bounds + 1", telemetry.ErrInvalidValue, len(cum), boundCount)
		ch <- prometheus.NewInvalidMetric(spec.desc, err)
		return
	}
	vals, err := extractLabelValues(spec, obs)
	if err != nil {
		ch <- prometheus.NewInvalidMetric(spec.desc, err)
		return
	}

	buckets := make(map[float64]uint64, boundCount)
	for i, upper := range hp.Buckets {
		buckets[upper] = cum[i]
	}

	m, err := prometheus.NewConstHistogram(spec.desc, obs.Histogram.Count, obs.Histogram.Sum, buckets, vals...)
	if err != nil {
		ch <- prometheus.NewInvalidMetric(spec.desc, err)
		return
	}
	ch <- m
}

func extractLabelValues(spec metricSpec, obs telemetry.Observation) ([]string, error) {
	for _, a := range obs.Attributes {
		if _, ok := spec.dimKeySet[a.Key]; !ok {
			return nil, fmt.Errorf("%w: attribute %q is not declared on instrument %q", telemetry.ErrUnknownAttribute, a.Key, obs.Instrument)
		}
	}

	vals := make([]string, len(spec.otlpKeys))
	for i, key := range spec.otlpKeys {
		switch key {
		case telemetry.AttrScope:
			vals[i] = obs.Scope.String()
		case telemetry.AttrOrganizationID:
			vals[i] = obs.OrganizationID
		case telemetry.AttrProjectID:
			vals[i] = obs.ProjectID
		case telemetry.AttrWorkspaceID:
			vals[i] = obs.WorkspaceID
		default:
			for _, a := range obs.Attributes {
				if a.Key == key {
					vals[i] = a.Value
					break
				}
			}
		}
	}
	return vals, nil
}

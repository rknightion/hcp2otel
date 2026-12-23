package telemetry

import (
	"cmp"
	"fmt"
	"math"
	"slices"
	"time"
)

// HistogramValue holds an explicit-bucket histogram sample set.
// BucketCounts stores non-cumulative per-bucket counts of length len(buckets)+1,
// where the final element is the (+Inf) overflow bucket.
type HistogramValue struct {
	Count        uint64
	Sum          float64
	BucketCounts []uint64
}

// NewHistogramValue constructs a HistogramValue for the given ascending bucket
// bounds and records each sample.
func NewHistogramValue(buckets []float64, samples ...float64) (*HistogramValue, error) {
	if err := validateBuckets(buckets); err != nil {
		return nil, err
	}
	h := &HistogramValue{
		BucketCounts: make([]uint64, len(buckets)+1),
	}
	for _, s := range samples {
		if err := h.Observe(buckets, s); err != nil {
			return nil, err
		}
	}
	return h, nil
}

// Observe records a single non-negative finite sample into h according to buckets.
func (h *HistogramValue) Observe(buckets []float64, sample float64) error {
	if math.IsNaN(sample) || math.IsInf(sample, 0) || sample < 0 {
		return fmt.Errorf("%w: histogram sample must be finite and non-negative, got %v", ErrInvalidValue, sample)
	}
	if len(h.BucketCounts) != len(buckets)+1 {
		return fmt.Errorf("%w: histogram bucket counts length %d does not match %d bounds + 1", ErrInvalidValue, len(h.BucketCounts), len(buckets))
	}
	idx := len(buckets)
	for i, bound := range buckets {
		if sample <= bound {
			idx = i
			break
		}
	}
	h.BucketCounts[idx]++
	h.Count++
	h.Sum += sample
	return nil
}

// CumulativeCounts returns cumulative bucket counts suitable for Prometheus
// exposition (_bucket series with le bounds).
func (h *HistogramValue) CumulativeCounts() []uint64 {
	if h == nil {
		return nil
	}
	cum := make([]uint64, len(h.BucketCounts))
	var running uint64
	for i, c := range h.BucketCounts {
		running += c
		cum[i] = running
	}
	return cum
}

// Clone returns a deep copy of h.
func (h *HistogramValue) Clone() *HistogramValue {
	if h == nil {
		return nil
	}
	return &HistogramValue{
		Count:        h.Count,
		Sum:          h.Sum,
		BucketCounts: slices.Clone(h.BucketCounts),
	}
}

// Observation is a single typed, scoped metric measurement emitted by a
// collector and consumed by snapshot stores, OTLP exporters and Prometheus
// scrape handlers.
//
// Generic observations do not require a Terraform workspace: ScopeGlobal and
// ScopeOrganization observations leave WorkspaceID empty.
type Observation struct {
	Instrument     string
	Scope          Scope
	OrganizationID string
	ProjectID      string
	WorkspaceID    string
	Attributes     []Attribute
	Value          float64
	Histogram      *HistogramValue
	ObservedAt     time.Time
}

// CompareObservationSeries orders observations by series identity, comparing
// attributes in their supplied order and ignoring sample values and times.
func CompareObservationSeries(a, b Observation) int {
	if c := cmp.Compare(a.Instrument, b.Instrument); c != 0 {
		return c
	}
	if c := cmp.Compare(a.Scope, b.Scope); c != 0 {
		return c
	}
	if c := cmp.Compare(a.OrganizationID, b.OrganizationID); c != 0 {
		return c
	}
	if c := cmp.Compare(a.ProjectID, b.ProjectID); c != 0 {
		return c
	}
	if c := cmp.Compare(a.WorkspaceID, b.WorkspaceID); c != 0 {
		return c
	}
	n := min(len(a.Attributes), len(b.Attributes))
	for i := 0; i < n; i++ {
		if c := cmp.Compare(a.Attributes[i].Key, b.Attributes[i].Key); c != 0 {
			return c
		}
		if c := cmp.Compare(a.Attributes[i].Value, b.Attributes[i].Value); c != 0 {
			return c
		}
	}
	return cmp.Compare(len(a.Attributes), len(b.Attributes))
}

// NewGauge creates a gauge Observation with sorted extra attributes.
func NewGauge(instrument string, scope Scope, orgID string, value float64, attrs ...Attribute) Observation {
	return Observation{
		Instrument:     instrument,
		Scope:          scope,
		OrganizationID: orgID,
		Attributes:     canonicalAttributes(attrs),
		Value:          value,
	}
}

// NewCounter creates a counter Observation with sorted extra attributes.
func NewCounter(instrument string, scope Scope, orgID string, value float64, attrs ...Attribute) Observation {
	return Observation{
		Instrument:     instrument,
		Scope:          scope,
		OrganizationID: orgID,
		Attributes:     canonicalAttributes(attrs),
		Value:          value,
	}
}

// NewHistogram creates a histogram Observation with sorted extra attributes.
func NewHistogram(instrument string, scope Scope, orgID string, hist *HistogramValue, attrs ...Attribute) Observation {
	return Observation{
		Instrument:     instrument,
		Scope:          scope,
		OrganizationID: orgID,
		Attributes:     canonicalAttributes(attrs),
		Histogram:      hist.Clone(),
	}
}

// WithProject returns a copy of o with ProjectID set.
func (o Observation) WithProject(projectID string) Observation {
	o.ProjectID = projectID
	return o
}

// WithWorkspace returns a copy of o with WorkspaceID set.
func (o Observation) WithWorkspace(workspaceID string) Observation {
	o.WorkspaceID = workspaceID
	return o
}

// WithObservedAt returns a copy of o with ObservedAt normalized to UTC.
func (o Observation) WithObservedAt(t time.Time) Observation {
	if !t.IsZero() {
		o.ObservedAt = t.UTC()
	}
	return o
}

// AllAttributes returns the complete, deterministically sorted OTLP attribute
// list for o, combining structural scope/entity attributes with extra Attributes.
func (o Observation) AllAttributes() []Attribute {
	attrs := make([]Attribute, 0, len(o.Attributes)+4)
	if o.Scope != "" {
		attrs = append(attrs, Attribute{Key: AttrScope, Value: o.Scope.String()})
	}
	if o.OrganizationID != "" {
		attrs = append(attrs, Attribute{Key: AttrOrganizationID, Value: o.OrganizationID})
	}
	if o.ProjectID != "" {
		attrs = append(attrs, Attribute{Key: AttrProjectID, Value: o.ProjectID})
	}
	if o.WorkspaceID != "" {
		attrs = append(attrs, Attribute{Key: AttrWorkspaceID, Value: o.WorkspaceID})
	}
	attrs = append(attrs, o.Attributes...)
	return canonicalAttributes(attrs)
}

// PrometheusLabels returns AllAttributes with keys translated to Prometheus
// label syntax, sorted by Prometheus label name.
func (o Observation) PrometheusLabels() ([]Attribute, error) {
	all := o.AllAttributes()
	out := make([]Attribute, len(all))
	for i, a := range all {
		key, err := SanitizePrometheusLabel(a.Key)
		if err != nil {
			return nil, err
		}
		out[i] = Attribute{Key: key, Value: a.Value}
	}
	return canonicalAttributes(out), nil
}

// Clone returns a deep copy of o.
func (o Observation) Clone() Observation {
	o.Attributes = slices.Clone(o.Attributes)
	o.Histogram = o.Histogram.Clone()
	return o
}

func canonicalAttributes(attrs []Attribute) []Attribute {
	if len(attrs) == 0 {
		return nil
	}
	out := slices.Clone(attrs)
	slices.SortFunc(out, func(a, b Attribute) int {
		if c := cmp.Compare(a.Key, b.Key); c != 0 {
			return c
		}
		return cmp.Compare(a.Value, b.Value)
	})
	return out
}

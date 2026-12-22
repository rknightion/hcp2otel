package snapshot

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/rknightion/hcp2otel/internal/telemetry"
)

// DefaultStaleMultiplier is the default number of scheduled collector intervals
// after which unrefreshed gauge observations expire.
const DefaultStaleMultiplier = 3

// Sentinel errors returned by snapshot store configuration, partition
// publication and cumulative event updates.
var (
	ErrInvalidConfig          = errors.New("invalid snapshot store configuration")
	ErrInvalidPartition       = errors.New("invalid snapshot partition")
	ErrInvalidObservationKind = errors.New("invalid observation kind for operation")
	ErrDuplicateSeries        = errors.New("duplicate metric series")
	ErrReservedInstrument     = errors.New("reserved exporter freshness instrument")
	ErrScopeMismatch          = errors.New("observation scope or organization does not match partition")
	ErrIncompatibleBuckets    = errors.New("incompatible histogram bucket boundaries")
)

// Coverage describes the visibility and freshness state of a collector partition.
type Coverage string

const (
	CoverageHealthy     Coverage = "healthy"
	CoveragePartial     Coverage = "partial"
	CoverageStale       Coverage = "stale"
	CoverageDenied      Coverage = "denied"
	CoverageUnavailable Coverage = "unavailable"
	CoverageUnknown     Coverage = "unknown"
)

// IsValid reports whether c is a recognized coverage state.
func (c Coverage) IsValid() bool {
	switch c {
	case CoverageHealthy, CoveragePartial, CoverageStale, CoverageDenied, CoverageUnavailable, CoverageUnknown:
		return true
	default:
		return false
	}
}

// String returns the canonical coverage state name.
func (c Coverage) String() string { return string(c) }

// coverageSeverity ranks coverage states from healthiest (0) to most severe so
// multi-partition collector rollups never mask a degraded partition as healthy.
func coverageSeverity(c Coverage) int {
	switch c {
	case CoverageHealthy:
		return 0
	case CoverageUnknown:
		return 1
	case CoveragePartial:
		return 2
	case CoverageStale:
		return 3
	case CoverageUnavailable:
		return 4
	case CoverageDenied:
		return 5
	default:
		return 1
	}
}

// Clock returns the current time for freshness evaluation and start timestamps.
type Clock func() time.Time

// PartitionKey uniquely identifies a collector snapshot partition.
type PartitionKey struct {
	Product        string
	Host           string
	OrganizationID string
	Collector      string
	Scope          telemetry.Scope
}

// Validate checks that all partition key fields satisfy structural and safety
// constraints.
func (k PartitionKey) Validate() error {
	if err := telemetry.ValidateSafeValue(k.Product); err != nil {
		return fmt.Errorf("%w: product: %w", ErrInvalidPartition, err)
	}
	if err := telemetry.ValidateSafeValue(k.Host); err != nil {
		return fmt.Errorf("%w: host: %w", ErrInvalidPartition, err)
	}
	if err := telemetry.ValidateSafeValue(k.Collector); err != nil {
		return fmt.Errorf("%w: collector: %w", ErrInvalidPartition, err)
	}
	if !k.Scope.IsValid() {
		return fmt.Errorf("%w: invalid scope %q", ErrInvalidPartition, k.Scope)
	}
	if k.Scope == telemetry.ScopeGlobal {
		if k.OrganizationID != "" {
			return fmt.Errorf("%w: global partition must not set organization ID", ErrInvalidPartition)
		}
		return nil
	}
	if err := telemetry.ValidateSafeValue(k.OrganizationID); err != nil {
		return fmt.Errorf("%w: organization ID: %w", ErrInvalidPartition, err)
	}
	return nil
}

func comparePartitionKey(a, b PartitionKey) int {
	if c := cmp.Compare(a.Product, b.Product); c != 0 {
		return c
	}
	if c := cmp.Compare(a.Host, b.Host); c != 0 {
		return c
	}
	if c := cmp.Compare(a.OrganizationID, b.OrganizationID); c != 0 {
		return c
	}
	if c := cmp.Compare(a.Collector, b.Collector); c != 0 {
		return c
	}
	return cmp.Compare(a.Scope, b.Scope)
}

// PartitionUpdate carries the result of one collector scan for a partition.
type PartitionUpdate struct {
	Key          PartitionKey
	Observations []telemetry.Observation
	Coverage     Coverage
	CollectedAt  time.Time
	Interval     time.Duration
	Complete     bool
	Err          string
}

// PartitionStatus describes the current freshness, coverage and generation
// metadata of a single partition at the time a ReadView was produced.
type PartitionStatus struct {
	Key              PartitionKey
	Coverage         Coverage
	ReportedCoverage Coverage
	Interval         time.Duration
	HasSuccess       bool
	LastSuccessAt    time.Time
	LastAttemptAt    time.Time
	Age              time.Duration
	ExpiresAt        time.Time
	Expired          bool
	Generation       uint64
	ObservationCount int
	RetainedCount    int
	LastError        string
}

// CounterPoint is an immutable cumulative counter reading shared across all
// exporters. StartTime records the accumulation epoch so readers can detect
// counter resets across restarts.
type CounterPoint struct {
	Observation telemetry.Observation `json:"observation"`
	StartTime   time.Time             `json:"start_time"`
	UpdatedAt   time.Time             `json:"updated_at"`
}

// Clone returns a deep copy of c.
func (c CounterPoint) Clone() CounterPoint {
	return CounterPoint{
		Observation: c.Observation.Clone(),
		StartTime:   c.StartTime,
		UpdatedAt:   c.UpdatedAt,
	}
}

// HistogramPoint is an immutable cumulative explicit-bucket histogram reading
// shared across all exporters.
type HistogramPoint struct {
	Observation telemetry.Observation `json:"observation"`
	Buckets     []float64             `json:"buckets,omitempty"`
	StartTime   time.Time             `json:"start_time"`
	UpdatedAt   time.Time             `json:"updated_at"`
}

// Clone returns a deep copy of h.
func (h HistogramPoint) Clone() HistogramPoint {
	return HistogramPoint{
		Observation: h.Observation.Clone(),
		Buckets:     slices.Clone(h.Buckets),
		StartTime:   h.StartTime,
		UpdatedAt:   h.UpdatedAt,
	}
}

// StateVersion is the CumulativeState schema written by this build.
const StateVersion = 1

// CumulativeState is a serializable snapshot of all cumulative counters and
// histograms, used to persist and restore cumulative totals across restarts
// without double-counting.
type CumulativeState struct {
	// Version is the persisted-state schema. It is 0 for state written before
	// the organisation name was kept out of hcp_organization_id, and
	// StateVersion for state written by this build.
	Version        int              `json:"version,omitempty"`
	StoreStartedAt time.Time        `json:"store_started_at"`
	Counters       []CounterPoint   `json:"counters,omitempty"`
	Histograms     []HistogramPoint `json:"histograms,omitempty"`
}

// ReadView is an immutable point-in-time snapshot consumed by OTLP export,
// Prometheus scrape exposition and admin status endpoints.
//
// Gauges contains all active (non-expired) partition gauges merged with
// synthesized collector freshness and coverage gauges
// (hcp2otel.collection.age, io.m7kni.exporter.collector.last_success.timestamp and
// hcp2otel.collection.status), deterministically sorted and deduplicated.
type ReadView struct {
	GeneratedAt time.Time
	Generation  uint64
	Resource    telemetry.Resource
	Gauges      []telemetry.Observation
	Counters    []CounterPoint
	Histograms  []HistogramPoint
	Partitions  []PartitionStatus
}

// Reader consumes immutable snapshots and cumulative event instruments without
// performing upstream calls or mutating shared state.
type Reader interface {
	Read() *ReadView
	ReadAt(now time.Time) *ReadView
	Catalogue() *telemetry.Catalogue
}

// Writer publishes collector snapshot partitions and records cumulative event
// instrument updates.
type Writer interface {
	Publish(update PartitionUpdate) error
	RecordFailure(key PartitionKey, coverage Coverage, interval time.Duration, collectedAt time.Time, errMsg string) error
	RemovePartition(key PartitionKey) bool
	AddCounter(obs telemetry.Observation) error
	RecordHistogram(obs telemetry.Observation) error
	RecordHistogramSample(base telemetry.Observation, sample float64) error
	ApplyDeltas(deltas ...telemetry.Observation) error
}

// seriesKey builds an unambiguous, collision-free canonical key identifying a
// single metric time series (instrument, scope, entity IDs and sorted extra
// attributes).
func seriesKey(obs telemetry.Observation) string {
	attrs := sortedAttributes(obs.Attributes)
	var b strings.Builder
	writeField := func(s string) {
		b.WriteString(strconv.Itoa(len(s)))
		b.WriteByte(':')
		b.WriteString(s)
		b.WriteByte('|')
	}
	writeField(obs.Instrument)
	writeField(obs.Scope.String())
	writeField(obs.OrganizationID)
	writeField(obs.ProjectID)
	writeField(obs.WorkspaceID)
	for _, a := range attrs {
		writeField(a.Key)
		writeField(a.Value)
	}
	return b.String()
}

func sortedAttributes(attrs []telemetry.Attribute) []telemetry.Attribute {
	if len(attrs) == 0 {
		return nil
	}
	out := slices.Clone(attrs)
	slices.SortFunc(out, func(a, b telemetry.Attribute) int {
		if c := cmp.Compare(a.Key, b.Key); c != 0 {
			return c
		}
		return cmp.Compare(a.Value, b.Value)
	})
	return out
}

func compareObservation(a, b telemetry.Observation) int {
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

func isReservedFreshnessInstrument(name string) bool {
	switch name {
	case telemetry.MetricCollectionAge, telemetry.MetricCollectionLastSuccess, telemetry.MetricCollectionStatus, telemetry.MetricCollectionFailure:
		return true
	default:
		return false
	}
}

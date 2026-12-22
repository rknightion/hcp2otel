package snapshot

import (
	"maps"
	"slices"
	"time"

	"github.com/rknightion/hcp2otel/internal/telemetry"
)

// RecordCollection adds one finished collection to the shared duration histogram
// and its errors to the shared error counter. class is the failure class of the
// collection, empty when it succeeded, and errorCounts holds the errors it met by
// class. An empty organizationID records at global scope, because the ID of an
// organisation configured by name is not known until inventory has read it.
func (s *Store) RecordCollection(organizationID, collector, class string, duration time.Duration, errorCounts map[string]int) error {
	scope := telemetry.ScopeOrganization
	if organizationID == "" {
		scope = telemetry.ScopeGlobal
	}
	name := telemetry.Attribute{Key: telemetry.AttrCollector, Value: s.normalizeCollector(collector)}

	attrs := []telemetry.Attribute{name}
	if class != "" {
		attrs = append(attrs, collectionErrorType(class))
	}
	hist, err := telemetry.NewHistogramValue(telemetry.CollectionDurationBuckets, duration.Seconds())
	if err != nil {
		return err
	}
	deltas := []telemetry.Observation{
		telemetry.NewHistogram(telemetry.MetricCollectionDuration, scope, organizationID, hist, attrs...),
	}
	for _, c := range slices.Sorted(maps.Keys(errorCounts)) {
		deltas = append(deltas, telemetry.NewCounter(telemetry.MetricCollectionErrors, scope, organizationID,
			float64(errorCounts[c]), name, collectionErrorType(c)))
	}
	return s.ApplyDeltas(deltas...)
}

func collectionErrorType(class string) telemetry.Attribute {
	if !slices.Contains(telemetry.CollectionErrorTypes, class) {
		class = telemetry.ValueUnknown
	}
	return telemetry.Attribute{Key: telemetry.AttrErrorType, Value: class}
}

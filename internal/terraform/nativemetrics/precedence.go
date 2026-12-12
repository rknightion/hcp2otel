package nativemetrics

import (
	"fmt"
	"maps"
	"time"

	"github.com/rknightion/hcp2otel/internal/snapshot"
)

// OverlapPolicy controls how native HCP metrics that overlap with core API
// collectors are handled.
type OverlapPolicy string

const (
	// OverlapPreferAPI (default) suppresses overlapping native families whenever
	// the corresponding API collector partition for the organisation is healthy
	// and fresh in the snapshot store, falling back to native metrics when the
	// API collector is absent, denied, unavailable, partial or stale.
	OverlapPreferAPI OverlapPolicy = "prefer_api"

	// OverlapEmitNative always emits overlapping native metrics under the
	// distinct hcp.terraform.native.* namespace alongside API observations.
	OverlapEmitNative OverlapPolicy = "emit_native"

	// OverlapSuppressOverlapping unconditionally suppresses overlapping native
	// metrics regardless of API collector health, exporting native-only signals.
	OverlapSuppressOverlapping OverlapPolicy = "suppress_overlapping"
)

// IsValid reports whether p is a recognized OverlapPolicy (including empty default).
func (p OverlapPolicy) IsValid() bool {
	switch p {
	case "", OverlapPreferAPI, OverlapEmitNative, OverlapSuppressOverlapping:
		return true
	default:
		return false
	}
}

// Effective returns p or OverlapPreferAPI when p is empty.
func (p OverlapPolicy) Effective() OverlapPolicy {
	if p == "" {
		return OverlapPreferAPI
	}
	return p
}

// OverlapDecision captures per-collector API health evaluated from a
// snapshot.Reader at scrape time and decides whether each native metric family
// should be emitted.
type OverlapDecision struct {
	Policy            OverlapPolicy
	HealthyCollectors map[string]bool
}

// ResolveOverlap evaluates the current health of overlapping API collector
// partitions for orgID from reader at now under policy.
func ResolveOverlap(reader snapshot.Reader, orgID string, now time.Time, policy OverlapPolicy) (OverlapDecision, error) {
	if !policy.IsValid() {
		return OverlapDecision{}, fmt.Errorf("invalid overlap policy %q", policy)
	}
	eff := policy.Effective()
	decision := OverlapDecision{
		Policy:            eff,
		HealthyCollectors: make(map[string]bool),
	}
	if eff != OverlapPreferAPI || reader == nil || orgID == "" {
		return decision, nil
	}

	var view *snapshot.ReadView
	if now.IsZero() {
		view = reader.Read()
	} else {
		view = reader.ReadAt(now)
	}
	if view == nil {
		return decision, nil
	}

	sawCollector := make(map[string]bool)
	healthyCollector := make(map[string]bool)
	for _, st := range view.Partitions {
		if st.Key.OrganizationID != orgID || st.Key.Collector == "" || st.Key.Collector == CollectorName {
			continue
		}
		c := st.Key.Collector
		if !sawCollector[c] {
			sawCollector[c] = true
			healthyCollector[c] = true
		}
		if st.Expired || !st.HasSuccess || st.Coverage != snapshot.CoverageHealthy {
			healthyCollector[c] = false
		}
	}
	for c, healthy := range healthyCollector {
		if sawCollector[c] && healthy {
			decision.HealthyCollectors[c] = true
		}
	}
	return decision, nil
}

// ShouldEmit reports whether a parsed native metric family should be emitted
// given this overlap decision.
func (d OverlapDecision) ShouldEmit(spec FamilySpec) bool {
	if !spec.Overlapping {
		return true
	}
	switch d.Policy.Effective() {
	case OverlapEmitNative:
		return true
	case OverlapSuppressOverlapping:
		return false
	default:
		return !d.HealthyCollectors[spec.APICollector]
	}
}

// Clone returns a copy of d.
func (d OverlapDecision) Clone() OverlapDecision {
	return OverlapDecision{
		Policy:            d.Policy,
		HealthyCollectors: maps.Clone(d.HealthyCollectors),
	}
}

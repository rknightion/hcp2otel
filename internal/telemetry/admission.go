package telemetry

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"
)

// DefaultWorkspaceLimit is the default per-organization cap on admitted
// workspace-scoped series.
const DefaultWorkspaceLimit = 1000

// EntityAdmitter deterministically admits up to Limit visible entity IDs per
// organization in stable SHA-256 hash order, independent of input ordering.
type EntityAdmitter struct {
	limit int
}

// NewEntityAdmitter returns an EntityAdmitter for the given per-organization
// limit. A limit of 0 disables entity-scoped series while preserving complete
// organization and project rollups.
func NewEntityAdmitter(limit int) (*EntityAdmitter, error) {
	if limit < 0 {
		return nil, fmt.Errorf("%w: cardinality limit must be >= 0, got %d", ErrInvalidLimit, limit)
	}
	return &EntityAdmitter{limit: limit}, nil
}

// Limit returns the configured per-organization admission cap.
func (a *EntityAdmitter) Limit() int {
	return a.limit
}

// AdmissionResult records the outcome of stable hash-ordered entity admission
// for one organization.
type AdmissionResult struct {
	OrganizationID string
	Limit          int
	TotalCount     int
	AdmittedCount  int
	ExcludedCount  int

	admittedIDs []string
	admittedSet map[string]struct{}
}

// IsAdmitted reports whether entityID was admitted for entity-scoped series.
func (r AdmissionResult) IsAdmitted(entityID string) bool {
	_, ok := r.admittedSet[entityID]
	return ok
}

// AdmittedIDs returns the admitted entity IDs in deterministic hash-rank order.
func (r AdmissionResult) AdmittedIDs() []string {
	return slices.Clone(r.admittedIDs)
}

// ExcludedObservation builds the organization-scoped hcp2otel.cardinality.excluded
// observation for this admission result.
func (r AdmissionResult) ExcludedObservation(entityType string, observedAt time.Time) Observation {
	return NewGauge(
		MetricCardinalityExcluded,
		ScopeOrganization,
		r.OrganizationID,
		float64(r.ExcludedCount),
		Attribute{Key: AttrEntityType, Value: entityType},
	).WithObservedAt(observedAt)
}

type rankedEntity struct {
	id   string
	hash [sha256.Size]byte
}

func entityHash(orgID, entityID string) [sha256.Size]byte {
	h := sha256.New()
	_, _ = h.Write([]byte(orgID))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(entityID))
	var out [sha256.Size]byte
	h.Sum(out[:0])
	return out
}

// Admit deduplicates entityIDs, ranks them by SHA-256(orgID || 0x00 || entityID)
// with lexical tie-breaking, and admits the first Limit IDs.
func (a *EntityAdmitter) Admit(orgID string, entityIDs []string) (AdmissionResult, error) {
	if err := ValidateSafeValue(orgID); err != nil {
		return AdmissionResult{}, fmt.Errorf("organization ID: %w", err)
	}

	unique := make(map[string]struct{}, len(entityIDs))
	ranked := make([]rankedEntity, 0, len(entityIDs))
	for _, id := range entityIDs {
		if err := ValidateSafeValue(id); err != nil {
			return AdmissionResult{}, fmt.Errorf("entity ID: %w", err)
		}
		if _, dup := unique[id]; dup {
			continue
		}
		unique[id] = struct{}{}
		ranked = append(ranked, rankedEntity{
			id:   id,
			hash: entityHash(orgID, id),
		})
	}

	slices.SortFunc(ranked, func(x, y rankedEntity) int {
		if c := bytes.Compare(x.hash[:], y.hash[:]); c != 0 {
			return c
		}
		return cmp.Compare(x.id, y.id)
	})

	total := len(ranked)
	admitCount := min(a.limit, total)

	admittedIDs := make([]string, admitCount)
	admittedSet := make(map[string]struct{}, admitCount)
	for i := 0; i < admitCount; i++ {
		admittedIDs[i] = ranked[i].id
		admittedSet[ranked[i].id] = struct{}{}
	}

	return AdmissionResult{
		OrganizationID: orgID,
		Limit:          a.limit,
		TotalCount:     total,
		AdmittedCount:  admitCount,
		ExcludedCount:  total - admitCount,
		admittedIDs:    admittedIDs,
		admittedSet:    admittedSet,
	}, nil
}

// EntityPoint is one entity-level measurement fed into scoped rollup aggregation.
type EntityPoint struct {
	OrganizationID string
	ProjectID      string
	EntityID       string
	Attributes     []Attribute
	Value          float64
}

type rollupBucket struct {
	scope       Scope
	projectID   string
	workspaceID string
	attrs       []Attribute
	value       float64
}

func attrKeyString(attrs []Attribute) string {
	if len(attrs) == 0 {
		return ""
	}
	var b strings.Builder
	for i, a := range attrs {
		if i > 0 {
			b.WriteByte(0)
		}
		b.WriteString(a.Key)
		b.WriteByte('=')
		b.WriteString(a.Value)
	}
	return b.String()
}

// BuildWorkspaceRollups aggregates workspace-level EntityPoints for one
// organization into:
//  1. Complete organization-scoped rollups (summing every visible workspace).
//  2. Complete project-scoped rollups (summing every visible workspace with a ProjectID).
//  3. Workspace-scoped observations restricted to the admitter's stably admitted set.
//  4. One hcp2otel.cardinality.excluded observation reporting the exact overflow count.
//
// Every input point and every emitted observation is validated against cat so
// forbidden attributes (such as run_id) or invalid dimensions fail immediately,
// even for workspaces that would otherwise be excluded by the cardinality limit.
func BuildWorkspaceRollups(
	cat *Catalogue,
	instrument string,
	orgID string,
	admitter *EntityAdmitter,
	points []EntityPoint,
	observedAt time.Time,
) ([]Observation, AdmissionResult, error) {
	if cat == nil {
		return nil, AdmissionResult{}, fmt.Errorf("%w: catalogue must not be nil", ErrInvalidInstrument)
	}
	if admitter == nil {
		return nil, AdmissionResult{}, fmt.Errorf("%w: admitter must not be nil", ErrInvalidLimit)
	}
	inst, ok := cat.Lookup(instrument)
	if !ok {
		return nil, AdmissionResult{}, fmt.Errorf("%w: %q", ErrUnknownInstrument, instrument)
	}
	if inst.Kind == KindHistogram {
		return nil, AdmissionResult{}, fmt.Errorf("%w: workspace rollups do not support histograms (%q)", ErrInvalidInstrument, instrument)
	}
	if !slices.Contains(inst.AllowedScopes, ScopeWorkspace) {
		return nil, AdmissionResult{}, fmt.Errorf("%w: instrument %q does not allow workspace scope", ErrInvalidScope, instrument)
	}
	if err := ValidateSafeValue(orgID); err != nil {
		return nil, AdmissionResult{}, fmt.Errorf("organization ID: %w", err)
	}

	entityIDs := make([]string, 0, len(points))
	canonicalPoints := make([]EntityPoint, len(points))
	for i, pt := range points {
		if pt.OrganizationID != orgID {
			return nil, AdmissionResult{}, fmt.Errorf("%w: point organization %q does not match rollup organization %q", ErrInvalidScope, pt.OrganizationID, orgID)
		}
		if err := ValidateSafeValue(pt.EntityID); err != nil {
			return nil, AdmissionResult{}, fmt.Errorf("workspace ID: %w", err)
		}
		if pt.ProjectID != "" {
			if err := ValidateSafeValue(pt.ProjectID); err != nil {
				return nil, AdmissionResult{}, fmt.Errorf("project ID: %w", err)
			}
		}
		if math.IsNaN(pt.Value) || math.IsInf(pt.Value, 0) {
			return nil, AdmissionResult{}, fmt.Errorf("%w: point value must be finite, got %v", ErrInvalidValue, pt.Value)
		}
		if inst.Kind == KindCounter && pt.Value < 0 {
			return nil, AdmissionResult{}, fmt.Errorf("%w: counter point value must be >= 0, got %v", ErrInvalidValue, pt.Value)
		}
		attrs := canonicalAttributes(pt.Attributes)
		// Validate every point's attributes before admission so forbidden keys
		// on excluded workspaces are never silently dropped.
		if err := validateObservationAttributes(inst, cat.dimsByName[instrument], attrs); err != nil {
			return nil, AdmissionResult{}, fmt.Errorf("instrument %q: %w", instrument, err)
		}
		pt.Attributes = attrs
		canonicalPoints[i] = pt
		entityIDs = append(entityIDs, pt.EntityID)
	}

	admission, err := admitter.Admit(orgID, entityIDs)
	if err != nil {
		return nil, AdmissionResult{}, err
	}

	orgBuckets := make(map[string]*rollupBucket)
	projBuckets := make(map[string]*rollupBucket)
	wsBuckets := make(map[string]*rollupBucket)

	for _, pt := range canonicalPoints {
		ak := attrKeyString(pt.Attributes)

		if slices.Contains(inst.AllowedScopes, ScopeOrganization) {
			if b, exists := orgBuckets[ak]; exists {
				b.value += pt.Value
			} else {
				orgBuckets[ak] = &rollupBucket{
					scope: ScopeOrganization,
					attrs: pt.Attributes,
					value: pt.Value,
				}
			}
		}

		if pt.ProjectID != "" && slices.Contains(inst.AllowedScopes, ScopeProject) {
			pk := pt.ProjectID + "\x01" + ak
			if b, exists := projBuckets[pk]; exists {
				b.value += pt.Value
			} else {
				projBuckets[pk] = &rollupBucket{
					scope:     ScopeProject,
					projectID: pt.ProjectID,
					attrs:     pt.Attributes,
					value:     pt.Value,
				}
			}
		}

		if admission.IsAdmitted(pt.EntityID) {
			wk := pt.EntityID + "\x01" + pt.ProjectID + "\x01" + ak
			if b, exists := wsBuckets[wk]; exists {
				b.value += pt.Value
			} else {
				wsBuckets[wk] = &rollupBucket{
					scope:       ScopeWorkspace,
					projectID:   pt.ProjectID,
					workspaceID: pt.EntityID,
					attrs:       pt.Attributes,
					value:       pt.Value,
				}
			}
		}
	}

	out := make([]Observation, 0, len(orgBuckets)+len(projBuckets)+len(wsBuckets)+1)
	appendSorted := func(m map[string]*rollupBucket) error {
		keys := make([]string, 0, len(m))
		for k := range m {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			b := m[k]
			obs := Observation{
				Instrument:     instrument,
				Scope:          b.scope,
				OrganizationID: orgID,
				ProjectID:      b.projectID,
				WorkspaceID:    b.workspaceID,
				Attributes:     b.attrs,
				Value:          b.value,
			}.WithObservedAt(observedAt)
			if err := cat.ValidateObservation(obs); err != nil {
				return err
			}
			out = append(out, obs)
		}
		return nil
	}

	if err := appendSorted(orgBuckets); err != nil {
		return nil, AdmissionResult{}, err
	}
	if err := appendSorted(projBuckets); err != nil {
		return nil, AdmissionResult{}, err
	}
	if err := appendSorted(wsBuckets); err != nil {
		return nil, AdmissionResult{}, err
	}

	excludedObs := admission.ExcludedObservation("workspace", observedAt)
	if err := cat.ValidateObservation(excludedObs); err != nil {
		return nil, AdmissionResult{}, err
	}
	out = append(out, excludedObs)

	return out, admission, nil
}

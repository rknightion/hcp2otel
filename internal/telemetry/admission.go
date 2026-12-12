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
// for one organization. Compute one AdmissionResult from the complete visible
// entity inventory and pass it to BuildWorkspaceRollupsWithAdmission across all
// metric families for that organization, then emit overflow once via
// ExcludedObservation.
type AdmissionResult struct {
	OrganizationID string
	Limit          int
	TotalCount     int
	AdmittedCount  int
	ExcludedCount  int

	admittedIDs []string
	admittedSet map[string]struct{}
}

// Validate checks that r is a well-formed AdmissionResult produced by Admit.
func (r AdmissionResult) Validate() error {
	if err := ValidateSafeValue(r.OrganizationID); err != nil {
		return fmt.Errorf("%w: admission organization ID: %w", ErrInvalidScope, err)
	}
	if r.Limit < 0 {
		return fmt.Errorf("%w: admission limit must be >= 0, got %d", ErrInvalidLimit, r.Limit)
	}
	if r.TotalCount < 0 || r.AdmittedCount < 0 || r.ExcludedCount < 0 {
		return fmt.Errorf("%w: admission counts must be >= 0", ErrInvalidLimit)
	}
	if r.AdmittedCount > r.Limit || r.AdmittedCount > r.TotalCount {
		return fmt.Errorf("%w: admitted count %d exceeds limit %d or total %d", ErrInvalidLimit, r.AdmittedCount, r.Limit, r.TotalCount)
	}
	if r.ExcludedCount != r.TotalCount-r.AdmittedCount {
		return fmt.Errorf("%w: excluded count %d does not match total %d - admitted %d", ErrInvalidLimit, r.ExcludedCount, r.TotalCount, r.AdmittedCount)
	}
	if len(r.admittedIDs) != r.AdmittedCount || len(r.admittedSet) != r.AdmittedCount {
		return fmt.Errorf("%w: admission result is not properly initialized", ErrInvalidLimit)
	}
	return nil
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

func hasRequiredDimensions(inst Instrument) bool {
	for _, d := range inst.Dimensions {
		if d.Required {
			return true
		}
	}
	return false
}

// BuildWorkspaceRollupsWithAdmission aggregates workspace-level EntityPoints
// for one instrument using a precomputed, organization-wide AdmissionResult:
//  1. Complete organization-scoped rollups (summing every visible workspace).
//  2. Complete project-scoped rollups (summing every visible workspace with a ProjectID).
//  3. Workspace-scoped observations restricted strictly to admission.IsAdmitted.
//
// Admission is NOT recomputed from points, and hcp2otel.cardinality.excluded is
// NOT emitted here so multiple metric families covering different workspace
// subsets share one consistent admitted workspace set and emit a single
// organization-wide overflow observation via admission.ExcludedObservation.
//
// When points is empty (a valid empty collection) and ScopeOrganization is
// allowed:
//   - If emptyDefaultAttrs are supplied, one zero-valued organization-scoped
//     observation is emitted per unique validated attribute set.
//   - Otherwise, if the instrument has no required extra dimensions (such as
//     MetricResourceCount), one explicit zero-valued organization-scoped
//     observation is emitted so a known zero stays distinct from missing data.
//
// Every input point and every emitted observation is validated against cat so
// forbidden attributes (such as run_id) or invalid dimensions fail immediately,
// even for workspaces omitted by the admission limit.
func BuildWorkspaceRollupsWithAdmission(
	cat *Catalogue,
	instrument string,
	admission AdmissionResult,
	points []EntityPoint,
	observedAt time.Time,
	emptyDefaultAttrs ...[]Attribute,
) ([]Observation, error) {
	if cat == nil {
		return nil, fmt.Errorf("%w: catalogue must not be nil", ErrInvalidInstrument)
	}
	if err := admission.Validate(); err != nil {
		return nil, err
	}
	inst, ok := cat.Lookup(instrument)
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrUnknownInstrument, instrument)
	}
	if inst.Kind == KindHistogram {
		return nil, fmt.Errorf("%w: workspace rollups do not support histograms (%q)", ErrInvalidInstrument, instrument)
	}
	if !slices.Contains(inst.AllowedScopes, ScopeWorkspace) {
		return nil, fmt.Errorf("%w: instrument %q does not allow workspace scope", ErrInvalidScope, instrument)
	}

	orgID := admission.OrganizationID
	dimIndex := cat.dimsByName[instrument]

	canonicalPoints := make([]EntityPoint, len(points))
	for i, pt := range points {
		if pt.OrganizationID != orgID {
			return nil, fmt.Errorf("%w: point organization %q does not match rollup organization %q", ErrInvalidScope, pt.OrganizationID, orgID)
		}
		if err := ValidateSafeValue(pt.EntityID); err != nil {
			return nil, fmt.Errorf("workspace ID: %w", err)
		}
		if pt.ProjectID != "" {
			if err := ValidateSafeValue(pt.ProjectID); err != nil {
				return nil, fmt.Errorf("project ID: %w", err)
			}
		}
		if math.IsNaN(pt.Value) || math.IsInf(pt.Value, 0) {
			return nil, fmt.Errorf("%w: point value must be finite, got %v", ErrInvalidValue, pt.Value)
		}
		if inst.Kind == KindCounter && pt.Value < 0 {
			return nil, fmt.Errorf("%w: counter point value must be >= 0, got %v", ErrInvalidValue, pt.Value)
		}
		attrs := canonicalAttributes(pt.Attributes)
		// Validate every point's attributes before admission so forbidden keys
		// on excluded workspaces are never silently dropped.
		if err := validateObservationAttributes(inst, dimIndex, attrs); err != nil {
			return nil, fmt.Errorf("instrument %q: %w", instrument, err)
		}
		pt.Attributes = attrs
		canonicalPoints[i] = pt
	}

	orgBuckets := make(map[string]*rollupBucket)
	projBuckets := make(map[string]*rollupBucket)
	wsBuckets := make(map[string]*rollupBucket)

	allowOrg := slices.Contains(inst.AllowedScopes, ScopeOrganization)
	allowProj := slices.Contains(inst.AllowedScopes, ScopeProject)

	if len(canonicalPoints) == 0 && allowOrg {
		switch {
		case len(emptyDefaultAttrs) > 0:
			for _, rawAttrs := range emptyDefaultAttrs {
				attrs := canonicalAttributes(rawAttrs)
				if err := validateObservationAttributes(inst, dimIndex, attrs); err != nil {
					return nil, fmt.Errorf("instrument %q: %w", instrument, err)
				}
				ak := attrKeyString(attrs)
				if _, exists := orgBuckets[ak]; !exists {
					orgBuckets[ak] = &rollupBucket{
						scope: ScopeOrganization,
						attrs: attrs,
						value: 0,
					}
				}
			}
		case !hasRequiredDimensions(inst):
			orgBuckets[""] = &rollupBucket{
				scope: ScopeOrganization,
				value: 0,
			}
		}
	}

	for _, pt := range canonicalPoints {
		ak := attrKeyString(pt.Attributes)

		if allowOrg {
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

		if pt.ProjectID != "" && allowProj {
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

	out := make([]Observation, 0, len(orgBuckets)+len(projBuckets)+len(wsBuckets))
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
		return nil, err
	}
	if err := appendSorted(projBuckets); err != nil {
		return nil, err
	}
	if err := appendSorted(wsBuckets); err != nil {
		return nil, err
	}

	return out, nil
}

// BuildWorkspaceRollups is a convenience wrapper for standalone single-family
// rollups that computes admission from points' entity IDs, delegates to
// BuildWorkspaceRollupsWithAdmission and appends one
// hcp2otel.cardinality.excluded observation.
//
// Collectors emitting multiple workspace-scoped metric families for the same
// organization should instead compute AdmissionResult once from the complete
// visible workspace inventory via admitter.Admit, call
// BuildWorkspaceRollupsWithAdmission for each family, and emit
// admission.ExcludedObservation("workspace", observedAt) once.
func BuildWorkspaceRollups(
	cat *Catalogue,
	instrument string,
	orgID string,
	admitter *EntityAdmitter,
	points []EntityPoint,
	observedAt time.Time,
	emptyDefaultAttrs ...[]Attribute,
) ([]Observation, AdmissionResult, error) {
	if admitter == nil {
		return nil, AdmissionResult{}, fmt.Errorf("%w: admitter must not be nil", ErrInvalidLimit)
	}
	entityIDs := make([]string, len(points))
	for i, pt := range points {
		entityIDs[i] = pt.EntityID
	}
	admission, err := admitter.Admit(orgID, entityIDs)
	if err != nil {
		return nil, AdmissionResult{}, err
	}
	out, err := BuildWorkspaceRollupsWithAdmission(cat, instrument, admission, points, observedAt, emptyDefaultAttrs...)
	if err != nil {
		return nil, AdmissionResult{}, err
	}
	excludedObs := admission.ExcludedObservation("workspace", observedAt)
	if err := cat.ValidateObservation(excludedObs); err != nil {
		return nil, AdmissionResult{}, err
	}
	out = append(out, excludedObs)
	return out, admission, nil
}

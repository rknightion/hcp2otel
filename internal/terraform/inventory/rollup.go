package inventory

import (
	"slices"
	"strings"
	"time"

	"github.com/rknightion/hcp2otel/internal/telemetry"
)

// countRollup counts workspaces per attribute set at organisation and project
// scope. Workspace-scoped series are deliberately not produced.
type countRollup struct {
	orgID string
	org   map[string]*countBucket
	proj  map[string]*countBucket
}

type countBucket struct {
	projectID string
	attrs     []telemetry.Attribute
	value     float64
}

func newCountRollup(orgID string) *countRollup {
	return &countRollup{orgID: orgID, org: map[string]*countBucket{}, proj: map[string]*countBucket{}}
}

func bucketKey(projectID string, attrs []telemetry.Attribute) string {
	var b strings.Builder
	b.WriteString(projectID)
	for _, a := range attrs {
		b.WriteByte(0)
		b.WriteString(a.Key)
		b.WriteByte(1)
		b.WriteString(a.Value)
	}
	return b.String()
}

func (r *countRollup) bump(m map[string]*countBucket, projectID string, attrs []telemetry.Attribute) {
	k := bucketKey(projectID, attrs)
	b, ok := m[k]
	if !ok {
		b = &countBucket{projectID: projectID, attrs: attrs}
		m[k] = b
	}
	b.value++
}

// add counts one workspace carrying attrs; a workspace without a project is
// counted at organisation scope only.
func (r *countRollup) add(projectID string, attrs ...telemetry.Attribute) {
	slices.SortFunc(attrs, func(a, b telemetry.Attribute) int { return strings.Compare(a.Key, b.Key) })
	r.bump(r.org, "", attrs)
	if projectID != "" {
		r.bump(r.proj, projectID, attrs)
	}
}

// zeroOnly turns the rollup into a single explicit zero organisation point.
func (r *countRollup) zeroOnly() {
	for _, b := range r.org {
		b.value = 0
	}
	r.proj = map[string]*countBucket{}
}

func (r *countRollup) observations(metric string, at time.Time) ([]telemetry.Observation, error) {
	var out []telemetry.Observation
	emit := func(scope telemetry.Scope, m map[string]*countBucket) {
		keys := make([]string, 0, len(m))
		for k := range m {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			b := m[k]
			out = append(out, telemetry.Observation{
				Instrument:     metric,
				Scope:          scope,
				OrganizationID: r.orgID,
				ProjectID:      b.projectID,
				Attributes:     b.attrs,
				Value:          b.value,
			}.WithObservedAt(at))
		}
	}
	emit(telemetry.ScopeOrganization, r.org)
	emit(telemetry.ScopeProject, r.proj)
	return out, nil
}

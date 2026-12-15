package nativemetrics

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"

	"github.com/rknightion/hcp2otel/internal/telemetry"
)

// DefaultMaxSampleAge is the maximum allowed age for upstream Prometheus
// samples carrying an explicit sample timestamp before they are dropped as stale.
const DefaultMaxSampleAge = 5 * time.Minute

const maxRecordedAnomalies = 64

// ErrInvalidConfig indicates an invalid nativemetrics parser or collector configuration.
var ErrInvalidConfig = errors.New("invalid native metrics configuration")

// ParseOptions configures Prometheus text exposition parsing and normalization.
type ParseOptions struct {
	// OrganizationID is the expected HCP Terraform organisation ID for this
	// scrape (e.g. "org-example-01"). Samples with a conflicting organization_id
	// label are dropped.
	OrganizationID string
	// Now is the evaluation timestamp used for sample age checks and as the
	// fallback ObservedAt when a sample carries no explicit timestamp.
	Now time.Time
	// MaxSampleAge bounds how old a sample with an explicit Prometheus timestamp
	// may be before it is rejected as stale. Zero defaults to DefaultMaxSampleAge;
	// negative disables age rejection while preserving source sample timestamps.
	MaxSampleAge time.Duration
	// Catalogue is the validated telemetry catalogue (defaults to
	// DefaultCatalogueWithExtra()).
	Catalogue *telemetry.Catalogue
}

// ParseStats summarizes anomalies, dropped samples, and source sample age
// observed while parsing a single Prometheus exposition payload.
type ParseStats struct {
	ParsedFamilies         int
	AcceptedSamples        int
	UnknownFamiliesDropped int
	// UnmatchedFamilies counts terraform_ families that no mapping recognises
	// and that are not documented as deliberately unmapped: a rename signal.
	UnmatchedFamilies int
	// SupersededFamiliesDropped counts older-name families dropped because the
	// same payload carried the documented-name family for the same instrument.
	SupersededFamiliesDropped int
	TypeMismatchesDropped     int
	ExtraLabelsDropped        int
	ForbiddenLabelsDropped    int
	CrossOrgSamplesDropped    int
	InvalidSamplesDropped     int
	StaleSamplesDropped       int
	DuplicateSeriesDropped    int
	HasExplicitTimestamps     bool
	OldestSampleAge           time.Duration
	NewestSampleAge           time.Duration
	OldestSampleAt            time.Time
	Anomalies                 []string
}

func (s *ParseStats) recordAnomaly(msg string) {
	if len(s.Anomalies) < maxRecordedAnomalies {
		s.Anomalies = append(s.Anomalies, msg)
	}
}

// ParsedSample is one validated, normalized, deduplicated native metric sample
// prior to overlap filtering, counter delta calculation, and scope rollup.
type ParsedSample struct {
	Family            FamilySpec
	SourceKey         string
	Observation       telemetry.Observation
	ExplicitTimestamp bool
}

// ParseResult holds the deduplicated normalized samples and diagnostics from
// parsing one Prometheus text exposition payload.
type ParseResult struct {
	Samples []ParsedSample
	Stats   ParseStats
}

// ParseExposition parses a Prometheus text exposition payload, enforces the
// native metric family allowlist and dimension hygiene rules, rejects stale
// samples older than MaxSampleAge while preserving source sample age, and
// deduplicates duplicate series deterministically without double counting.
func ParseExposition(body []byte, opts ParseOptions) (*ParseResult, error) {
	cat := opts.Catalogue
	if cat == nil {
		var err error
		cat, err = DefaultCatalogueWithExtra()
		if err != nil {
			return nil, err
		}
	} else if err := validateSupportedCatalogue(cat); err != nil {
		return nil, err
	}

	now := opts.Now.UTC()
	if opts.Now.IsZero() {
		now = time.Now().UTC()
	}

	maxAge := opts.MaxSampleAge
	if maxAge == 0 {
		maxAge = DefaultMaxSampleAge
	}

	expectedOrg := strings.TrimSpace(opts.OrganizationID)
	if expectedOrg != "" {
		if err := telemetry.ValidateSafeValue(expectedOrg); err != nil {
			return nil, fmt.Errorf("%w: organization ID: %w", ErrInvalidConfig, err)
		}
	}

	reader := bytes.NewReader(body)
	if len(body) > 0 && body[len(body)-1] != '\n' {
		normalized := make([]byte, len(body)+1)
		copy(normalized, body)
		normalized[len(body)] = '\n'
		reader = bytes.NewReader(normalized)
	}
	parser := expfmt.NewTextParser(model.UTF8Validation)
	families, err := parser.TextToMetricFamilies(reader)
	if err != nil {
		return nil, fmt.Errorf("parse prometheus exposition: %w", err)
	}

	res := &ParseResult{}
	familyNames := make([]string, 0, len(families))
	for name := range families {
		familyNames = append(familyNames, name)
	}
	slices.Sort(familyNames)
	res.Stats.ParsedFamilies = len(familyNames)

	dedup := make(map[string]ParsedSample)

	// When a payload serves both a documented name and an older name for one
	// instrument, keep the documented family so the series are not counted twice.
	documentedInstruments := make(map[string]struct{})
	for _, famName := range familyNames {
		if spec, ok := LookupFamily(famName); ok && spec.Canonical != "" && families[famName].GetType() == spec.ExpectedType {
			documentedInstruments[spec.InstrumentName] = struct{}{}
		}
	}

	for _, famName := range familyNames {
		mf := families[famName]
		if mf == nil {
			continue
		}
		spec, allowed := LookupFamily(famName)
		if allowed && spec.Canonical == "" {
			if _, dup := documentedInstruments[spec.InstrumentName]; dup {
				res.Stats.SupersededFamiliesDropped++
				res.Stats.recordAnomaly(fmt.Sprintf("dropped metric family %q superseded by its documented name", famName))
				continue
			}
		}
		if !allowed {
			if _, known := knownUnmappedFamilies[famName]; !known && strings.HasPrefix(famName, unmatchedFamilyPrefix) {
				res.Stats.UnmatchedFamilies++
			}
			res.Stats.UnknownFamiliesDropped++
			res.Stats.recordAnomaly(fmt.Sprintf("dropped unallowlisted metric family %q", famName))
			continue
		}
		if mf.GetType() != spec.ExpectedType {
			res.Stats.TypeMismatchesDropped++
			res.Stats.recordAnomaly(fmt.Sprintf("dropped metric family %q with unexpected type %s (want %s)", famName, mf.GetType(), spec.ExpectedType))
			continue
		}

		allowedLabels := make(map[string]struct{}, len(spec.AllowedSourceLabels))
		for _, k := range spec.AllowedSourceLabels {
			allowedLabels[k] = struct{}{}
		}

		for _, m := range mf.GetMetric() {
			if m == nil {
				continue
			}
			sample, ok := parseSingleMetric(spec, allowedLabels, m, expectedOrg, now, maxAge, cat, &res.Stats)
			if !ok {
				continue
			}

			key := sample.SourceKey
			if prev, exists := dedup[key]; exists {
				res.Stats.DuplicateSeriesDropped++
				res.Stats.recordAnomaly(fmt.Sprintf("deduplicated duplicate series for %q", spec.SourceName))
				if shouldReplaceDuplicate(prev, sample) {
					dedup[key] = sample
				}
				continue
			}
			dedup[key] = sample
		}
	}

	samples := make([]ParsedSample, 0, len(dedup))
	for _, s := range dedup {
		samples = append(samples, s)
	}
	slices.SortFunc(samples, compareParsedSample)

	for _, s := range samples {
		res.Stats.AcceptedSamples++
		if s.ExplicitTimestamp {
			age := now.Sub(s.Observation.ObservedAt)
			if age < 0 {
				age = 0
			}
			if !res.Stats.HasExplicitTimestamps {
				res.Stats.HasExplicitTimestamps = true
				res.Stats.OldestSampleAge = age
				res.Stats.NewestSampleAge = age
				res.Stats.OldestSampleAt = s.Observation.ObservedAt
			} else {
				if age > res.Stats.OldestSampleAge {
					res.Stats.OldestSampleAge = age
					res.Stats.OldestSampleAt = s.Observation.ObservedAt
				}
				if age < res.Stats.NewestSampleAge {
					res.Stats.NewestSampleAge = age
				}
			}
		}
	}

	res.Samples = samples
	return res, nil
}

func parseSingleMetric(
	spec FamilySpec,
	allowedLabels map[string]struct{},
	m *dto.Metric,
	expectedOrg string,
	now time.Time,
	maxAge time.Duration,
	cat *telemetry.Catalogue,
	stats *ParseStats,
) (ParsedSample, bool) {
	val, ok := extractMetricValue(spec.ExpectedType, m)
	if !ok {
		stats.InvalidSamplesDropped++
		stats.recordAnomaly(fmt.Sprintf("dropped invalid value in %q", spec.SourceName))
		return ParsedSample{}, false
	}
	if math.IsNaN(val) || math.IsInf(val, 0) {
		stats.InvalidSamplesDropped++
		stats.recordAnomaly(fmt.Sprintf("dropped non-finite value in %q", spec.SourceName))
		return ParsedSample{}, false
	}
	if spec.ExpectedType == dto.MetricType_COUNTER && val < 0 {
		stats.InvalidSamplesDropped++
		stats.recordAnomaly(fmt.Sprintf("dropped negative counter value in %q", spec.SourceName))
		return ParsedSample{}, false
	}

	sampleTime := now
	explicitTS := false
	if m.TimestampMs != nil {
		explicitTS = true
		sampleTime = time.UnixMilli(*m.TimestampMs).UTC()
		if sampleTime.After(now) {
			if sampleTime.Sub(now) > time.Second {
				stats.recordAnomaly(fmt.Sprintf("clamped future sample timestamp for %q", spec.SourceName))
			}
			sampleTime = now
		}
		if maxAge > 0 && now.Sub(sampleTime) > maxAge {
			stats.StaleSamplesDropped++
			stats.recordAnomaly(fmt.Sprintf("dropped stale sample for %q (age=%s > max=%s)", spec.SourceName, now.Sub(sampleTime).Round(time.Second), maxAge))
			return ParsedSample{}, false
		}
	}

	labels := make(map[string]string, len(allowedLabels))
	for _, lp := range m.GetLabel() {
		if lp == nil {
			continue
		}
		k := strings.TrimSpace(lp.GetName())
		if k == "" {
			continue
		}
		if telemetry.IsForbiddenAttributeKey(k) {
			stats.ForbiddenLabelsDropped++
			stats.recordAnomaly(fmt.Sprintf("dropped forbidden label %q on %q", k, spec.SourceName))
			continue
		}
		if _, ok := allowedLabels[k]; !ok {
			if renamed, has := labelRenames[k]; has {
				if _, ok := allowedLabels[renamed]; ok {
					k = renamed
				}
			}
		}
		if _, ok := allowedLabels[k]; !ok {
			stats.ExtraLabelsDropped++
			stats.recordAnomaly(fmt.Sprintf("dropped unexpected extra label %q on %q", k, spec.SourceName))
			continue
		}
		// Keep first occurrence if Prometheus exposition repeats a label key.
		if _, dup := labels[k]; !dup {
			labels[k] = lp.GetValue()
		}
	}

	orgID := strings.TrimSpace(labels["organization_id"])
	if expectedOrg != "" {
		if orgID != "" && orgID != expectedOrg {
			stats.CrossOrgSamplesDropped++
			stats.recordAnomaly(fmt.Sprintf("dropped cross-organization sample on %q", spec.SourceName))
			return ParsedSample{}, false
		}
		orgID = expectedOrg
	}
	if err := telemetry.ValidateSafeValue(orgID); err != nil {
		stats.InvalidSamplesDropped++
		stats.recordAnomaly(fmt.Sprintf("dropped sample with invalid organization_id on %q", spec.SourceName))
		return ParsedSample{}, false
	}

	obs, ok := buildObservationForFamily(spec, orgID, labels, val, sampleTime, stats)
	if !ok {
		return ParsedSample{}, false
	}
	if err := cat.ValidateObservation(obs); err != nil {
		stats.InvalidSamplesDropped++
		stats.recordAnomaly(fmt.Sprintf("dropped invalid observation on %q: %v", spec.SourceName, err))
		return ParsedSample{}, false
	}

	return ParsedSample{
		Family:            spec,
		SourceKey:         sourceSeriesKey(spec, orgID, labels),
		Observation:       obs,
		ExplicitTimestamp: explicitTS,
	}, true
}

func extractMetricValue(kind dto.MetricType, m *dto.Metric) (float64, bool) {
	switch kind {
	case dto.MetricType_GAUGE:
		if m.GetGauge() == nil {
			return 0, false
		}
		return m.GetGauge().GetValue(), true
	case dto.MetricType_COUNTER:
		if m.GetCounter() == nil {
			return 0, false
		}
		return m.GetCounter().GetValue(), true
	default:
		return 0, false
	}
}

func buildObservationForFamily(
	spec FamilySpec,
	orgID string,
	labels map[string]string,
	val float64,
	sampleTime time.Time,
	stats *ParseStats,
) (telemetry.Observation, bool) {
	switch spec.canonicalSource() {
	case "terraform_tfc_agents":
		pool := strings.TrimSpace(labels["agent_pool_id"])
		if pool == "" {
			pool = telemetry.ValueUnknown
		} else if err := telemetry.ValidateSafeValue(pool); err != nil {
			stats.InvalidSamplesDropped++
			stats.recordAnomaly(fmt.Sprintf("dropped sample with invalid agent_pool_id on %q", spec.SourceName))
			return telemetry.Observation{}, false
		}
		status := normalizeEnum(telemetry.AgentStatuses, labels["status"])
		return telemetry.NewGauge(
			spec.InstrumentName,
			telemetry.ScopeOrganization,
			orgID,
			val,
			telemetry.Attribute{Key: telemetry.AttrPool, Value: pool},
			telemetry.Attribute{Key: telemetry.AttrStatus, Value: status},
		).WithObservedAt(sampleTime), true

	case "terraform_workspace_current_run_status_count":
		project, scope, ok := resolveProjectScope(labels["project"], spec.SourceName, stats)
		if !ok {
			return telemetry.Observation{}, false
		}
		status := normalizeEnum(WorkspaceRunStatuses, labels["status"])
		obs := telemetry.NewGauge(
			spec.InstrumentName,
			scope,
			orgID,
			val,
			telemetry.Attribute{Key: telemetry.AttrStatus, Value: status},
		).WithObservedAt(sampleTime)
		if project != "" {
			obs = obs.WithProject(project)
		}
		return obs, true

	case "terraform_run_transitions_total":
		phase := normalizeEnum(telemetry.ActiveRunPhases, labels["phase"])
		return telemetry.NewCounter(
			spec.InstrumentName,
			telemetry.ScopeOrganization,
			orgID,
			val,
			telemetry.Attribute{Key: telemetry.AttrPhase, Value: phase},
		).WithObservedAt(sampleTime), true

	case "terraform_runs_completed_total":
		status := normalizeEnum(telemetry.RunOutcomes, labels["status"])
		return telemetry.NewCounter(
			spec.InstrumentName,
			telemetry.ScopeOrganization,
			orgID,
			val,
			telemetry.Attribute{Key: telemetry.AttrStatus, Value: status},
		).WithObservedAt(sampleTime), true

	case "terraform_concurrent_remote_run_count":
		project, scope, ok := resolveProjectScope(labels["project"], spec.SourceName, stats)
		if !ok {
			return telemetry.Observation{}, false
		}
		obs := telemetry.NewGauge(
			spec.InstrumentName,
			scope,
			orgID,
			val,
		).WithObservedAt(sampleTime)
		if project != "" {
			obs = obs.WithProject(project)
		}
		return obs, true

	case "terraform_workspace_managed_resources":
		project, workspace, scope, ok := resolveWorkspaceScope(labels["project"], labels["workspace"], spec.SourceName, stats)
		if !ok {
			return telemetry.Observation{}, false
		}
		obs := telemetry.NewGauge(
			spec.InstrumentName,
			scope,
			orgID,
			val,
		).WithObservedAt(sampleTime)
		if project != "" {
			obs = obs.WithProject(project)
		}
		if workspace != "" {
			obs = obs.WithWorkspace(workspace)
		}
		return obs, true

	case "terraform_projects":
		return telemetry.NewGauge(
			spec.InstrumentName,
			telemetry.ScopeOrganization,
			orgID,
			val,
		).WithObservedAt(sampleTime), true

	case "terraform_stacks_billable_resources":
		return telemetry.NewGauge(
			spec.InstrumentName,
			telemetry.ScopeOrganization,
			orgID,
			val,
		).WithObservedAt(sampleTime), true

	case "terraform_vcs_ingress_request_total", "terraform_vcs_egress_request_total":
		project, workspace, scope, ok := resolveWorkspaceScope(labels["project"], labels["workspace"], spec.SourceName, stats)
		if !ok {
			return telemetry.Observation{}, false
		}
		provider := normalizeEnum(VCSProviders, labels["vcs_provider"])
		statusClass := normalizeStatusClass(labels["status"])
		obs := telemetry.NewCounter(
			spec.InstrumentName,
			scope,
			orgID,
			val,
			telemetry.Attribute{Key: AttrVCSProvider, Value: provider},
			telemetry.Attribute{Key: telemetry.AttrStatusClass, Value: statusClass},
		).WithObservedAt(sampleTime)
		if project != "" {
			obs = obs.WithProject(project)
		}
		if workspace != "" {
			obs = obs.WithWorkspace(workspace)
		}
		return obs, true

	case "terraform_team_token_age_count":
		bucket := normalizeTeamTokenAgeBucket(labels["age_bucket"])
		return telemetry.NewGauge(
			spec.InstrumentName,
			telemetry.ScopeOrganization,
			orgID,
			val,
			telemetry.Attribute{Key: AttrAgeBucket, Value: bucket},
		).WithObservedAt(sampleTime), true

	default:
		stats.UnknownFamiliesDropped++
		return telemetry.Observation{}, false
	}
}

func resolveProjectScope(rawProject, familyName string, stats *ParseStats) (project string, scope telemetry.Scope, ok bool) {
	project = strings.TrimSpace(rawProject)
	if project == "" {
		return "", telemetry.ScopeOrganization, true
	}
	if err := telemetry.ValidateSafeValue(project); err != nil {
		stats.InvalidSamplesDropped++
		stats.recordAnomaly(fmt.Sprintf("dropped sample with invalid project label on %q", familyName))
		return "", "", false
	}
	return project, telemetry.ScopeProject, true
}

func resolveWorkspaceScope(rawProject, rawWorkspace, familyName string, stats *ParseStats) (project, workspace string, scope telemetry.Scope, ok bool) {
	project = strings.TrimSpace(rawProject)
	if project != "" {
		if err := telemetry.ValidateSafeValue(project); err != nil {
			stats.InvalidSamplesDropped++
			stats.recordAnomaly(fmt.Sprintf("dropped sample with invalid project label on %q", familyName))
			return "", "", "", false
		}
	}
	workspace = strings.TrimSpace(rawWorkspace)
	if workspace != "" {
		if err := telemetry.ValidateSafeValue(workspace); err != nil {
			stats.InvalidSamplesDropped++
			stats.recordAnomaly(fmt.Sprintf("dropped sample with invalid workspace label on %q", familyName))
			return "", "", "", false
		}
		return project, workspace, telemetry.ScopeWorkspace, true
	}
	if project != "" {
		return project, "", telemetry.ScopeProject, true
	}
	return "", "", telemetry.ScopeOrganization, true
}

func shouldReplaceDuplicate(prev, next ParsedSample) bool {
	if next.ExplicitTimestamp && !prev.ExplicitTimestamp {
		return true
	}
	if !next.ExplicitTimestamp && prev.ExplicitTimestamp {
		return false
	}
	return next.Observation.ObservedAt.After(prev.Observation.ObservedAt)
}

func sourceSeriesKey(spec FamilySpec, orgID string, labels map[string]string) string {
	keys := slices.Clone(spec.AllowedSourceLabels)
	slices.Sort(keys)

	var b strings.Builder
	writeField := func(s string) {
		b.WriteString(strconv.Itoa(len(s)))
		b.WriteByte(':')
		b.WriteString(s)
		b.WriteByte('|')
	}
	writeField(spec.SourceName)
	for _, k := range keys {
		writeField(k)
		if k == "organization_id" {
			writeField(orgID)
			continue
		}
		writeField(strings.TrimSpace(labels[k]))
	}
	return b.String()
}

func normalizedSampleKey(obs telemetry.Observation) string {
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
	for _, a := range obs.Attributes {
		writeField(a.Key)
		writeField(a.Value)
	}
	return b.String()
}

func compareParsedSample(a, b ParsedSample) int {
	if c := compareObservation(a.Observation, b.Observation); c != 0 {
		return c
	}
	return cmp.Compare(a.SourceKey, b.SourceKey)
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

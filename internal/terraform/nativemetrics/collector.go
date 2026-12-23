package nativemetrics

import (
	"context"
	"fmt"
	"maps"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	dto "github.com/prometheus/client_model/go"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

// NativeMetricsFetcher is the minimal read-only transport interface satisfied
// by *transport.NativeMetricsClient.
type NativeMetricsFetcher interface {
	GetNativeMetrics(ctx context.Context, orgID string, opts ...transport.RequestOption) (*transport.NativeMetricsResponse, error)
	Origin() string
	Organization() string
	Principal() string
}

var _ NativeMetricsFetcher = (*transport.NativeMetricsClient)(nil)

// Config configures a native HCP Terraform metrics Collector.
type Config struct {
	// Client is the dedicated read-only native metrics transport client
	// (AuthScopeNativeMetrics). Required.
	Client NativeMetricsFetcher
	// OrganizationID is the immutable HCP Terraform organisation ID passed to
	// /telemetry/hcpt/{organization_id}/metrics. Required.
	OrganizationID string
	// OrganizationName optionally overrides Client.Organization() for scheduler
	// fairness grouping.
	OrganizationName string
	// Principal optionally overrides Client.Principal().
	Principal string
	// Product overrides the partition key product (defaults to "terraform").
	Product string
	// Host overrides the partition key host (defaults to the host from Client.Origin()).
	Host string
	// Interval sets the target polling interval (defaults to config.DefaultNativeMetricsInterval).
	Interval time.Duration
	// MaxSampleAge bounds how old a sample with an explicit Prometheus timestamp
	// may be before it is rejected as stale. Zero defaults to DefaultMaxSampleAge;
	// negative disables stale-sample age rejection while preserving timestamps.
	MaxSampleAge time.Duration
	// StaleMultiplier bounds how many polling intervals a retained gauge sample's
	// explicit timestamp may lag before it is omitted so older samples do not
	// expire unrelated fresh gauges in the snapshot partition. Defaults to
	// snapshot.DefaultStaleMultiplier (3).
	StaleMultiplier int
	// OverlapPolicy controls precedence with API collectors (defaults to OverlapPreferAPI).
	OverlapPolicy OverlapPolicy
	// WorkspaceLimit caps workspace-scoped series per organisation (defaults to
	// telemetry.DefaultWorkspaceLimit when nil and Admitter is nil).
	WorkspaceLimit *int
	// Admitter optionally supplies a pre-built EntityAdmitter (overrides WorkspaceLimit).
	Admitter *telemetry.EntityAdmitter
	// Catalogue optionally supplies a validated telemetry catalogue containing
	// ExtraInstruments() (defaults to DefaultCatalogueWithExtra()).
	Catalogue *telemetry.Catalogue
	// Reader is used to evaluate API collector health for OverlapPreferAPI. If
	// nil and Writer implements snapshot.Reader (such as *snapshot.Store), Writer
	// is used automatically.
	Reader snapshot.Reader
	// Writer receives published gauge partitions and counter deltas (e.g. *snapshot.Store).
	Writer snapshot.Writer
	// Clock supplies the current UTC time (defaults to time.Now).
	Clock func() time.Time
}

// ScrapeResult summarizes the outcome of a single native metrics scrape.
type ScrapeResult struct {
	Partition                     snapshot.PartitionKey
	CollectedAt                   time.Time
	Coverage                      snapshot.Coverage
	Overlap                       OverlapDecision
	OverlappingFamiliesSuppressed int
	Gauges                        []telemetry.Observation
	CounterDeltas                 []telemetry.Observation
	Stats                         ParseStats
}

type counterRemover interface {
	RemoveCounters(organizationID, instrument string) int
}

type counterRetainer interface {
	RetainCounters(organizationID, instrument string, keep func(obs telemetry.Observation) bool) int
}

type counterBaseline struct {
	instrument string
	prevValue  float64
	emitted    bool
}

// Collector scrapes /telemetry/hcpt/{organization_id}/metrics via a read-only
// NativeMetricsClient, enforces allowlisting, dimension hygiene, deduplication,
// sample-age checks, and API overlap precedence, and publishes gauges and
// monotonic counter deltas into a snapshot.Writer.
type Collector struct {
	client          NativeMetricsFetcher
	orgID           string
	orgName         string
	principal       string
	partitionKey    snapshot.PartitionKey
	interval        time.Duration
	maxSampleAge    time.Duration
	staleMultiplier int
	overlapPolicy   OverlapPolicy
	admitter        *telemetry.EntityAdmitter
	catalogue       *telemetry.Catalogue
	reader          snapshot.Reader
	writer          snapshot.Writer
	clock           func() time.Time

	scrapeMu     sync.Mutex
	mu           sync.Mutex
	prevCounters map[string]counterBaseline
}

// NewCollector validates cfg and constructs a native metrics Collector.
func NewCollector(cfg Config) (*Collector, error) {
	if cfg.Client == nil {
		return nil, fmt.Errorf("%w: client must not be nil", ErrInvalidConfig)
	}
	orgID := strings.TrimSpace(cfg.OrganizationID)
	if err := telemetry.ValidateSafeValue(orgID); err != nil {
		return nil, fmt.Errorf("%w: organization ID: %w", ErrInvalidConfig, err)
	}
	if !cfg.OverlapPolicy.IsValid() {
		return nil, fmt.Errorf("%w: invalid overlap policy %q", ErrInvalidConfig, cfg.OverlapPolicy)
	}

	orgName := strings.TrimSpace(cfg.OrganizationName)
	if orgName == "" {
		orgName = strings.TrimSpace(cfg.Client.Organization())
	}
	if orgName == "" {
		orgName = orgID
	}

	principal := strings.TrimSpace(cfg.Principal)
	if principal == "" {
		principal = strings.TrimSpace(cfg.Client.Principal())
	}
	if principal == "" {
		principal = config.DefaultPrincipal
	}

	product := strings.TrimSpace(cfg.Product)
	if product == "" {
		product = "terraform"
	}
	host := strings.TrimSpace(cfg.Host)
	if host == "" {
		host = hostFromOrigin(cfg.Client.Origin())
	}

	partKey := snapshot.PartitionKey{
		Product:        product,
		Host:           host,
		OrganizationID: orgID,
		Collector:      CollectorName,
		Scope:          telemetry.ScopeOrganization,
	}
	if err := partKey.Validate(); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidConfig, err)
	}

	interval := cfg.Interval
	if interval <= 0 {
		interval = config.DefaultNativeMetricsInterval
	}

	maxSampleAge := cfg.MaxSampleAge
	if maxSampleAge == 0 {
		maxSampleAge = DefaultMaxSampleAge
	}

	staleMultiplier := cfg.StaleMultiplier
	if staleMultiplier <= 0 {
		staleMultiplier = snapshot.DefaultStaleMultiplier
	}

	cat := cfg.Catalogue
	if cat == nil {
		var err error
		cat, err = DefaultCatalogueWithExtra()
		if err != nil {
			return nil, err
		}
	} else if err := validateSupportedCatalogue(cat); err != nil {
		return nil, err
	}

	admitter := cfg.Admitter
	if admitter == nil {
		limit := telemetry.DefaultWorkspaceLimit
		if cfg.WorkspaceLimit != nil {
			limit = *cfg.WorkspaceLimit
		}
		var err error
		admitter, err = telemetry.NewEntityAdmitter(limit)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrInvalidConfig, err)
		}
	}

	reader := cfg.Reader
	if reader == nil && cfg.Writer != nil {
		if r, ok := cfg.Writer.(snapshot.Reader); ok {
			reader = r
		}
	}

	clk := cfg.Clock
	if clk == nil {
		clk = time.Now
	}

	return &Collector{
		client:          cfg.Client,
		orgID:           orgID,
		orgName:         orgName,
		principal:       principal,
		partitionKey:    partKey,
		interval:        interval,
		maxSampleAge:    maxSampleAge,
		staleMultiplier: staleMultiplier,
		overlapPolicy:   cfg.OverlapPolicy.Effective(),
		admitter:        admitter,
		catalogue:       cat,
		reader:          reader,
		writer:          cfg.Writer,
		clock:           clk,
		prevCounters:    make(map[string]counterBaseline),
	}, nil
}

// PartitionKey returns the snapshot PartitionKey owned by this collector.
func (c *Collector) PartitionKey() snapshot.PartitionKey {
	return c.partitionKey
}

// CollectOnce performs one read-only GET scrape of HCP native metrics, parses
// and normalizes the exposition, resolves overlap precedence against healthy
// API partitions, computes monotonic counter deltas, and publishes the result to
// the configured snapshot.Writer.
func (c *Collector) CollectOnce(ctx context.Context) (*ScrapeResult, error) {
	return c.collectWithClock(ctx, c.clock)
}

func (c *Collector) collectWithClock(ctx context.Context, nowFn func() time.Time) (*ScrapeResult, error) {
	c.scrapeMu.Lock()
	defer c.scrapeMu.Unlock()

	if nowFn == nil {
		nowFn = c.clock
	}
	now := nowFn().UTC()

	resp, err := c.client.GetNativeMetrics(ctx, c.orgID)
	if err != nil {
		cov := failureCoverageForError(err)
		if c.writer != nil {
			_ = c.writer.RecordFailure(c.partitionKey, cov, c.interval, now, err.Error())
		}
		return nil, err
	}

	decision, err := ResolveOverlap(c.reader, c.orgID, now, c.overlapPolicy)
	if err != nil {
		return nil, err
	}

	parsed, err := ParseExposition(resp.Body, ParseOptions{
		OrganizationID: c.orgID,
		Now:            now,
		MaxSampleAge:   c.maxSampleAge,
		Catalogue:      c.catalogue,
	})
	if err != nil {
		if c.writer != nil {
			_ = c.writer.RecordFailure(c.partitionKey, snapshot.CoverageUnavailable, c.interval, now, err.Error())
		}
		return nil, err
	}

	staged := c.snapshotBaselines()
	mat, err := c.materialize(parsed, decision, staged, now)
	if err != nil {
		if c.writer != nil {
			_ = c.writer.RecordFailure(c.partitionKey, snapshot.CoverageUnavailable, c.interval, now, err.Error())
		}
		return nil, err
	}

	coverage := classifyScrapeCoverage(parsed, mat)
	// Always publish the unmatched-family count, including an explicit zero, so
	// a later non-zero value is a visible change rather than a new series.
	published := append(slices.Clone(mat.gauges), telemetry.NewGauge(
		MetricNativeFamiliesUnmatched,
		telemetry.ScopeOrganization,
		c.orgID,
		float64(parsed.Stats.UnmatchedFamilies),
	).WithObservedAt(now))
	slices.SortFunc(published, telemetry.CompareObservationSeries)
	collectedAt := now
	if mat.hasRetainedGaugeTS && !mat.oldestRetainedGaugeAt.IsZero() {
		collectedAt = mat.oldestRetainedGaugeAt
	}

	if c.writer != nil {
		if err := c.writer.Publish(snapshot.PartitionUpdate{
			Key:          c.partitionKey,
			Observations: published,
			Coverage:     coverage,
			CollectedAt:  collectedAt,
			Interval:     c.interval,
			Complete:     true,
		}); err != nil {
			return nil, err
		}
		if len(mat.counterDeltas) > 0 {
			if err := c.writer.ApplyDeltas(mat.counterDeltas...); err != nil {
				return nil, err
			}
		}
		if remover, ok := c.writer.(counterRemover); ok {
			for _, instName := range mat.suppressedCounters {
				remover.RemoveCounters(c.orgID, instName)
			}
		}
		if retainer, ok := c.writer.(counterRetainer); ok {
			for _, instName := range mat.emittedWorkspaceCounters {
				retainer.RetainCounters(c.orgID, instName, func(obs telemetry.Observation) bool {
					if obs.Scope != telemetry.ScopeWorkspace {
						return true
					}
					return mat.admission.IsAdmitted(obs.WorkspaceID)
				})
			}
		}
	}

	c.commitBaselines(staged)

	stats := parsed.Stats
	stats.StaleSamplesDropped += mat.expiredGauges

	return &ScrapeResult{
		Partition:                     c.partitionKey,
		CollectedAt:                   collectedAt,
		Coverage:                      coverage,
		Overlap:                       decision,
		OverlappingFamiliesSuppressed: mat.suppressed,
		Gauges:                        mat.gauges,
		CounterDeltas:                 mat.counterDeltas,
		Stats:                         stats,
	}, nil
}

func (c *Collector) snapshotBaselines() map[string]counterBaseline {
	c.mu.Lock()
	defer c.mu.Unlock()
	return maps.Clone(c.prevCounters)
}

func (c *Collector) commitBaselines(staged map[string]counterBaseline) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.prevCounters = staged
}

type materializeResult struct {
	gauges                   []telemetry.Observation
	counterDeltas            []telemetry.Observation
	suppressed               int
	suppressedCounters       []string
	emittedWorkspaceCounters []string
	admission                telemetry.AdmissionResult
	expiredGauges            int
	hasRetainedGaugeTS       bool
	oldestRetainedGaugeAt    time.Time
}

func (c *Collector) materialize(
	parsed *ParseResult,
	decision OverlapDecision,
	staged map[string]counterBaseline,
	now time.Time,
) (materializeResult, error) {
	byFamily := make(map[string][]ParsedSample)
	for _, s := range parsed.Samples {
		byFamily[s.Family.SourceName] = append(byFamily[s.Family.SourceName], s)
	}

	suppressedSet := make(map[string]struct{})
	var suppressedCounters []string
	var emittedWorkspaceCounters []string
	for _, spec := range everyFamilySpec {
		if spec.ExpectedType != dto.MetricType_COUNTER {
			continue
		}
		if !decision.ShouldEmit(spec) {
			suppressedCounters = append(suppressedCounters, spec.InstrumentName)
			suppressedSet[spec.InstrumentName] = struct{}{}
			continue
		}
		if isWorkspaceScopedCounter(spec.canonicalSource()) {
			emittedWorkspaceCounters = append(emittedWorkspaceCounters, spec.InstrumentName)
		}
	}
	for k, st := range staged {
		if _, isSuppressed := suppressedSet[st.instrument]; isSuppressed {
			st.emitted = false
			staged[k] = st
		}
	}

	familyNames := make([]string, 0, len(byFamily))
	for name := range byFamily {
		familyNames = append(familyNames, name)
	}
	slices.Sort(familyNames)

	staleWindow := time.Duration(c.staleMultiplier) * c.interval
	retainedByFamily := make(map[string][]ParsedSample, len(familyNames))
	wsIDs := make([]string, 0)
	var suppressed int
	var expiredGauges int
	var hasRetainedGaugeTS bool
	var oldestRetainedGaugeAt time.Time

	for _, famName := range familyNames {
		samples := byFamily[famName]
		spec := samples[0].Family
		if !decision.ShouldEmit(spec) {
			suppressed++
			// Keep counter baselines current while suppressed so an eventual
			// fallback to native metrics never double-counts prior totals.
			if spec.ExpectedType == dto.MetricType_COUNTER {
				for _, s := range samples {
					recordSuppressedCounter(staged, s)
				}
			}
			continue
		}

		if spec.ExpectedType == dto.MetricType_GAUGE {
			kept := make([]ParsedSample, 0, len(samples))
			for _, s := range samples {
				if s.ExplicitTimestamp && staleWindow > 0 && now.Sub(s.Observation.ObservedAt) > staleWindow {
					expiredGauges++
					continue
				}
				kept = append(kept, s)
				if s.ExplicitTimestamp {
					if !hasRetainedGaugeTS || s.Observation.ObservedAt.Before(oldestRetainedGaugeAt) {
						hasRetainedGaugeTS = true
						oldestRetainedGaugeAt = s.Observation.ObservedAt
					}
				}
				if s.Observation.WorkspaceID != "" {
					wsIDs = append(wsIDs, s.Observation.WorkspaceID)
				}
			}
			if len(kept) > 0 {
				retainedByFamily[famName] = kept
			}
			continue
		}

		for _, s := range samples {
			if s.Observation.WorkspaceID != "" {
				wsIDs = append(wsIDs, s.Observation.WorkspaceID)
			}
		}
		retainedByFamily[famName] = samples
	}

	admission, err := c.admitter.Admit(c.orgID, wsIDs)
	if err != nil {
		return materializeResult{}, err
	}

	var gauges []telemetry.Observation
	var counterDeltas []telemetry.Observation

	for _, famName := range familyNames {
		samples, ok := retainedByFamily[famName]
		if !ok || len(samples) == 0 {
			continue
		}
		spec := samples[0].Family
		switch spec.ExpectedType {
		case dto.MetricType_GAUGE:
			built, err := c.materializeGaugeFamily(spec, samples, admission)
			if err != nil {
				return materializeResult{}, err
			}
			gauges = append(gauges, built...)

		case dto.MetricType_COUNTER:
			built, err := c.materializeCounterFamily(spec, samples, admission, staged)
			if err != nil {
				return materializeResult{}, err
			}
			counterDeltas = append(counterDeltas, built...)
		}
	}

	slices.SortFunc(gauges, telemetry.CompareObservationSeries)
	slices.SortFunc(counterDeltas, telemetry.CompareObservationSeries)
	return materializeResult{
		gauges:                   gauges,
		counterDeltas:            counterDeltas,
		suppressed:               suppressed,
		suppressedCounters:       suppressedCounters,
		emittedWorkspaceCounters: emittedWorkspaceCounters,
		admission:                admission,
		expiredGauges:            expiredGauges,
		hasRetainedGaugeTS:       hasRetainedGaugeTS,
		oldestRetainedGaugeAt:    oldestRetainedGaugeAt,
	}, nil
}

func isWorkspaceScopedCounter(sourceName string) bool {
	return sourceName == "terraform_vcs_ingress_request_total" ||
		sourceName == "terraform_vcs_egress_request_total"
}

func (c *Collector) materializeGaugeFamily(
	spec FamilySpec,
	samples []ParsedSample,
	admission telemetry.AdmissionResult,
) ([]telemetry.Observation, error) {
	switch spec.canonicalSource() {
	case "terraform_workspace_current_run_status_count", "terraform_concurrent_remote_run_count":
		return materializeProjectRollups(samples, c.catalogue)
	case "terraform_workspace_managed_resources":
		return materializeWorkspaceRollups(spec, samples, admission, c.catalogue)
	default:
		raw := make([]telemetry.Observation, 0, len(samples))
		for _, s := range samples {
			if err := c.catalogue.ValidateObservation(s.Observation); err != nil {
				return nil, err
			}
			raw = append(raw, s.Observation)
		}
		return aggregateObservationsByKey(raw), nil
	}
}

func (c *Collector) materializeCounterFamily(
	spec FamilySpec,
	samples []ParsedSample,
	admission telemetry.AdmissionResult,
	staged map[string]counterBaseline,
) ([]telemetry.Observation, error) {
	var workspaceDeltas []ParsedSample
	var directDeltas []telemetry.Observation

	for _, s := range samples {
		delta, emit := computeCounterDelta(staged, s)
		if !emit {
			continue
		}
		obs := s.Observation.Clone()
		obs.Value = delta
		if obs.WorkspaceID != "" {
			sCopy := s
			sCopy.Observation = obs
			workspaceDeltas = append(workspaceDeltas, sCopy)
		} else {
			if err := c.catalogue.ValidateObservation(obs); err != nil {
				return nil, err
			}
			directDeltas = append(directDeltas, obs)
		}
	}

	directDeltas = aggregateObservationsByKey(directDeltas)
	if len(workspaceDeltas) > 0 {
		rolled, err := materializeWorkspaceRollups(spec, workspaceDeltas, admission, c.catalogue)
		if err != nil {
			return nil, err
		}
		directDeltas = append(directDeltas, rolled...)
	}
	return directDeltas, nil
}

func recordSuppressedCounter(staged map[string]counterBaseline, s ParsedSample) {
	staged[s.SourceKey] = counterBaseline{
		instrument: s.Family.InstrumentName,
		prevValue:  s.Observation.Value,
		emitted:    false,
	}
}

func computeCounterDelta(staged map[string]counterBaseline, s ParsedSample) (delta float64, emit bool) {
	prev, seen := staged[s.SourceKey]
	if !seen {
		staged[s.SourceKey] = counterBaseline{
			instrument: s.Family.InstrumentName,
			prevValue:  s.Observation.Value,
			emitted:    true,
		}
		return s.Observation.Value, true
	}
	var diff float64
	if s.Observation.Value < prev.prevValue {
		// Upstream counter reset: count the post-reset cumulative value.
		diff = s.Observation.Value
	} else {
		diff = s.Observation.Value - prev.prevValue
	}
	staged[s.SourceKey] = counterBaseline{
		instrument: s.Family.InstrumentName,
		prevValue:  s.Observation.Value,
		emitted:    true,
	}
	if !prev.emitted {
		return diff, true
	}
	if diff == 0 {
		return 0, false
	}
	return diff, true
}

func aggregateObservationsByKey(in []telemetry.Observation) []telemetry.Observation {
	if len(in) <= 1 {
		return in
	}
	byKey := make(map[string]telemetry.Observation, len(in))
	keys := make([]string, 0, len(in))
	for _, obs := range in {
		k := normalizedSampleKey(obs)
		prev, exists := byKey[k]
		if !exists {
			byKey[k] = obs.Clone()
			keys = append(keys, k)
			continue
		}
		prev.Value += obs.Value
		if !obs.ObservedAt.IsZero() && (prev.ObservedAt.IsZero() || obs.ObservedAt.Before(prev.ObservedAt)) {
			prev.ObservedAt = obs.ObservedAt
		}
		byKey[k] = prev
	}
	out := make([]telemetry.Observation, 0, len(keys))
	for _, k := range keys {
		out = append(out, byKey[k])
	}
	return out
}

func materializeProjectRollups(samples []ParsedSample, cat *telemetry.Catalogue) ([]telemetry.Observation, error) {
	type orgBucket struct {
		obs        telemetry.Observation
		oldestTime time.Time
	}

	raw := make([]telemetry.Observation, 0, len(samples))
	for _, s := range samples {
		if err := cat.ValidateObservation(s.Observation); err != nil {
			return nil, err
		}
		raw = append(raw, s.Observation)
	}
	deduped := aggregateObservationsByKey(raw)

	out := make([]telemetry.Observation, 0, len(deduped)*2)
	explicitOrg := make(map[string]struct{})
	orgAgg := make(map[string]*orgBucket)

	for _, obs := range deduped {
		out = append(out, obs)
		ak := attrKey(obs.Attributes)
		if obs.Scope == telemetry.ScopeOrganization {
			explicitOrg[ak] = struct{}{}
			continue
		}
		if obs.Scope == telemetry.ScopeProject {
			b, exists := orgAgg[ak]
			if !exists {
				aggObs := telemetry.NewGauge(
					obs.Instrument,
					telemetry.ScopeOrganization,
					obs.OrganizationID,
					obs.Value,
					obs.Attributes...,
				).WithObservedAt(obs.ObservedAt)
				orgAgg[ak] = &orgBucket{obs: aggObs, oldestTime: obs.ObservedAt}
			} else {
				b.obs.Value += obs.Value
				if obs.ObservedAt.Before(b.oldestTime) {
					b.oldestTime = obs.ObservedAt
					b.obs.ObservedAt = b.oldestTime
				}
			}
		}
	}

	keys := make([]string, 0, len(orgAgg))
	for k := range orgAgg {
		if _, hasExplicit := explicitOrg[k]; hasExplicit {
			continue
		}
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		obs := orgAgg[k].obs
		if err := cat.ValidateObservation(obs); err != nil {
			return nil, err
		}
		out = append(out, obs)
	}

	return out, nil
}

func materializeWorkspaceRollups(
	spec FamilySpec,
	samples []ParsedSample,
	admission telemetry.AdmissionResult,
	cat *telemetry.Catalogue,
) ([]telemetry.Observation, error) {
	points := make([]telemetry.EntityPoint, 0, len(samples))
	direct := make([]telemetry.Observation, 0)
	wsTime := make(map[string]time.Time, len(samples))
	var oldest time.Time

	for _, s := range samples {
		if s.Observation.WorkspaceID == "" {
			if err := cat.ValidateObservation(s.Observation); err != nil {
				return nil, err
			}
			direct = append(direct, s.Observation)
			continue
		}
		if oldest.IsZero() || s.Observation.ObservedAt.Before(oldest) {
			oldest = s.Observation.ObservedAt
		}
		if prev, ok := wsTime[s.Observation.WorkspaceID]; !ok || s.Observation.ObservedAt.Before(prev) {
			wsTime[s.Observation.WorkspaceID] = s.Observation.ObservedAt
		}
		points = append(points, telemetry.EntityPoint{
			OrganizationID: s.Observation.OrganizationID,
			ProjectID:      s.Observation.ProjectID,
			EntityID:       s.Observation.WorkspaceID,
			Attributes:     s.Observation.Attributes,
			Value:          s.Observation.Value,
		})
	}

	if len(points) == 0 {
		return aggregateObservationsByKey(direct), nil
	}

	rolled, err := telemetry.BuildWorkspaceRollupsWithAdmission(
		cat,
		spec.InstrumentName,
		admission,
		points,
		oldest,
	)
	if err != nil {
		return nil, err
	}
	for i := range rolled {
		if rolled[i].Scope == telemetry.ScopeWorkspace {
			if ts, ok := wsTime[rolled[i].WorkspaceID]; ok && !ts.IsZero() {
				rolled[i].ObservedAt = ts
			}
		}
	}

	direct = aggregateObservationsByKey(direct)
	if len(direct) > 0 {
		seen := make(map[string]struct{}, len(rolled))
		for _, o := range rolled {
			seen[normalizedSampleKey(o)] = struct{}{}
		}
		for _, d := range direct {
			if _, exists := seen[normalizedSampleKey(d)]; !exists {
				rolled = append(rolled, d)
			}
		}
	}
	return rolled, nil
}

func attrKey(attrs []telemetry.Attribute) string {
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

func classifyScrapeCoverage(parsed *ParseResult, mat materializeResult) snapshot.Coverage {
	totalStale := parsed.Stats.StaleSamplesDropped + mat.expiredGauges
	if len(mat.gauges) == 0 && len(mat.counterDeltas) == 0 && totalStale > 0 {
		return snapshot.CoverageStale
	}
	if totalStale > 0 ||
		parsed.Stats.InvalidSamplesDropped > 0 ||
		parsed.Stats.CrossOrgSamplesDropped > 0 ||
		parsed.Stats.TypeMismatchesDropped > 0 {
		return snapshot.CoveragePartial
	}
	return snapshot.CoverageHealthy
}

func failureCoverageForError(err error) snapshot.Coverage {
	switch transport.ErrorClassOf(err) {
	case transport.ClassDenied, transport.ClassHidden:
		return snapshot.CoverageDenied
	default:
		return snapshot.CoverageUnavailable
	}
}

func hostFromOrigin(origin string) string {
	trimmed := strings.TrimSpace(origin)
	if trimmed == "" {
		return "api.cloud.hashicorp.com"
	}
	u, err := url.Parse(trimmed)
	if err != nil || u.Host == "" {
		return "api.cloud.hashicorp.com"
	}
	return u.Host
}

// JobOption customizes the scheduler.Job built by Collector.NewJob.
type JobOption func(*scheduler.Job)

// WithJobTimeout overrides the per-execution timeout on the scheduled job.
func WithJobTimeout(d time.Duration) JobOption {
	return func(j *scheduler.Job) {
		j.Timeout = d
	}
}

// WithJobMaxJitter overrides the startup jitter on the scheduled job
// (for example scheduler.NoJitter in deterministic tests).
func WithJobMaxJitter(d time.Duration) JobOption {
	return func(j *scheduler.Job) {
		j.MaxJitter = d
	}
}

// NewJob builds a ClassStandard scheduler.Job that scrapes native metrics into
// the collector's configured snapshot.Writer on the configured interval.
func (c *Collector) NewJob(opts ...JobOption) scheduler.Job {
	job := scheduler.Job{
		Partition:    c.partitionKey,
		Organization: c.orgName,
		Principal:    c.principal,
		Class:        scheduler.ClassStandard,
		Interval:     c.interval,
		Run: func(ctx context.Context, rc scheduler.RunContext) error {
			var nowFn func() time.Time
			if rc.Clock != nil {
				nowFn = rc.Clock.Now
			}
			_, err := c.collectWithClock(ctx, nowFn)
			return err
		},
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&job)
		}
	}
	return job
}

// ResetCounterBaselines clears any tracked cumulative counter baselines (useful
// only when resetting test state).
func (c *Collector) ResetCounterBaselines() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.prevCounters = make(map[string]counterBaseline)
}

// CounterBaselinesSnapshot returns a copy of the tracked cumulative counter
// baselines for diagnostic inspection.
func (c *Collector) CounterBaselinesSnapshot() map[string]float64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make(map[string]float64, len(c.prevCounters))
	for k, v := range c.prevCounters {
		out[k] = v.prevValue
	}
	return out
}

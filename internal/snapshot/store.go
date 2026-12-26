package snapshot

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/rknightion/hcp2otel/internal/telemetry"
)

var (
	_ Reader = (*Store)(nil)
	_ Writer = (*Store)(nil)
)

type storeConfig struct {
	catalogue       *telemetry.Catalogue
	clock           Clock
	staleMultiplier int
	resource        telemetry.Resource
	hasResource     bool
	jobSuccess      map[PartitionKey]time.Time
}

// Option configures a Store created with NewStore.
type Option func(*storeConfig)

// WithCatalogue configures the validated telemetry catalogue used to verify
// every published gauge, counter and histogram observation.
func WithCatalogue(cat *telemetry.Catalogue) Option {
	return func(c *storeConfig) {
		c.catalogue = cat
	}
}

// WithClock configures the time source used for start timestamps, default
// observation timestamps and stale gauge expiry evaluation.
func WithClock(clock Clock) Option {
	return func(c *storeConfig) {
		c.clock = clock
	}
}

// WithScheduledCollections makes the last-success gauge wait for RecordJobSuccess.
// For standalone stores a complete publication is the collection itself.
func WithScheduledCollections() Option {
	return func(c *storeConfig) {
		c.jobSuccess = make(map[PartitionKey]time.Time)
	}
}

// WithStaleMultiplier configures how many scheduled intervals elapse before
// unrefreshed gauge observations expire. Defaults to DefaultStaleMultiplier (3).
func WithStaleMultiplier(multiplier int) Option {
	return func(c *storeConfig) {
		c.staleMultiplier = multiplier
	}
}

// WithResource attaches a validated OpenTelemetry resource identity to every
// ReadView produced by the store.
func WithResource(res telemetry.Resource) Option {
	return func(c *storeConfig) {
		c.resource = res
		c.hasResource = true
	}
}

type partitionRecord struct {
	key              PartitionKey
	observations     []telemetry.Observation // immutable once stored
	reportedCoverage Coverage
	interval         time.Duration
	lastSuccessAt    time.Time
	lastAttemptAt    time.Time
	generation       uint64
	lastError        string
}

type counterRecord struct {
	obs       telemetry.Observation // template with canonical attributes; Value holds cumulative total
	startTime time.Time
	updatedAt time.Time
}

type histogramRecord struct {
	obs       telemetry.Observation // template with canonical attributes; Histogram holds cumulative counts/sum
	buckets   []float64
	startTime time.Time
	updatedAt time.Time
}

// Store merges completed snapshot partitions, enforces stale gauge expiry,
// synthesizes collector freshness and coverage metrics and maintains cumulative
// event counters and histograms shared across all readers.
type Store struct {
	catalogue          *telemetry.Catalogue
	clock              Clock
	staleMultiplier    int
	resource           telemetry.Resource
	startedAt          time.Time
	collectorDim       telemetry.DimensionSpec
	hasCollectorDim    bool
	hasLastSuccess     bool
	hasStatusMetric    bool
	statusCoverageVals []string

	hasFailureMetric bool
	failureClassVals []string

	mu         sync.RWMutex
	generation uint64
	partitions map[PartitionKey]*partitionRecord
	// failureClass holds the scheduler's last job result class per partition. It is
	// in-memory only and absent (none) until a job has reported after a restart.
	failureClass map[PartitionKey]string
	jobSuccess   map[PartitionKey]time.Time
	// orgIDResolver maps a configured organisation name to its immutable ID (empty
	// while unknown). Scheduler jobs of name-only organisations are keyed by name
	// until the ID is learned, but partitions are published under the ID.
	orgIDResolver func(name string) string
	counters      map[string]*counterRecord
	histograms    map[string]*histogramRecord
}

// NewStore creates a new Store with the given options.
func NewStore(opts ...Option) (*Store, error) {
	cfg := storeConfig{
		catalogue:       telemetry.DefaultCatalogue(),
		clock:           time.Now,
		staleMultiplier: DefaultStaleMultiplier,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.catalogue == nil {
		return nil, fmt.Errorf("%w: catalogue must not be nil", ErrInvalidConfig)
	}
	if cfg.clock == nil {
		return nil, fmt.Errorf("%w: clock must not be nil", ErrInvalidConfig)
	}
	if cfg.staleMultiplier < 1 {
		return nil, fmt.Errorf("%w: stale multiplier must be >= 1, got %d", ErrInvalidConfig, cfg.staleMultiplier)
	}
	if cfg.hasResource {
		if err := cfg.resource.Validate(); err != nil {
			return nil, fmt.Errorf("%w: %w", ErrInvalidConfig, err)
		}
	}

	_, hasLastSuccess := cfg.catalogue.Lookup(telemetry.MetricCollectionLastSuccess)

	var collectorDim telemetry.DimensionSpec
	var hasCollectorDim bool
	var statusCoverageVals []string
	statusInst, hasStatus := cfg.catalogue.Lookup(telemetry.MetricCollectionStatus)
	if hasStatus {
		for _, d := range statusInst.Dimensions {
			switch d.Key {
			case telemetry.AttrCollector:
				collectorDim = d
				hasCollectorDim = true
			case telemetry.AttrCoverage:
				statusCoverageVals = slices.Clone(d.AllowedValues)
			}
		}
	}

	var failureClassVals []string
	failureInst, hasFailure := cfg.catalogue.Lookup(telemetry.MetricCollectionFailure)
	if hasFailure {
		for _, d := range failureInst.Dimensions {
			if d.Key == telemetry.AttrFailureClass {
				failureClassVals = slices.Clone(d.AllowedValues)
			}
		}
	}

	return &Store{
		hasFailureMetric:   hasFailure,
		failureClassVals:   failureClassVals,
		failureClass:       make(map[PartitionKey]string),
		jobSuccess:         cfg.jobSuccess,
		catalogue:          cfg.catalogue,
		clock:              cfg.clock,
		staleMultiplier:    cfg.staleMultiplier,
		resource:           cfg.resource,
		startedAt:          cfg.clock().UTC(),
		collectorDim:       collectorDim,
		hasCollectorDim:    hasCollectorDim,
		hasLastSuccess:     hasLastSuccess,
		hasStatusMetric:    hasStatus,
		statusCoverageVals: statusCoverageVals,
		partitions:         make(map[PartitionKey]*partitionRecord),
		counters:           make(map[string]*counterRecord),
		histograms:         make(map[string]*histogramRecord),
	}, nil
}

// Catalogue returns the immutable telemetry catalogue used by the store.
func (s *Store) Catalogue() *telemetry.Catalogue {
	return s.catalogue
}

// StartedAt returns the store's UTC start timestamp (the initial cumulative
// counter reset epoch).
func (s *Store) StartedAt() time.Time {
	return s.startedAt
}

func (s *Store) now() time.Time {
	return s.clock().UTC()
}

// Publish validates update against the telemetry catalogue and updates the
// target partition atomically.
//
// Validation runs completely before any state mutation. If validation fails,
// the prior partition generation remains untouched.
//
// When update.Complete is true and update.Coverage is CoverageHealthy or
// CoveragePartial, the partition's gauge observations are replaced atomically
// (removing any disappeared entities) and LastSuccessAt advances. When
// update.Complete is true with CoverageDenied, CoverageUnavailable,
// CoverageStale or CoverageUnknown, the partition's gauge observations are
// replaced without advancing LastSuccessAt so unknown values are not fabricated
// as zero and staleness remains visible. When update.Complete is false, the
// prior good generation's gauge observations and LastSuccessAt are retained
// intact while reported coverage and last attempt metadata are updated.
func (s *Store) Publish(update PartitionUpdate) error {
	if err := update.Key.Validate(); err != nil {
		return err
	}
	if update.Interval <= 0 {
		return fmt.Errorf("%w: interval must be > 0, got %v", ErrInvalidPartition, update.Interval)
	}
	if !update.Coverage.IsValid() {
		return fmt.Errorf("%w: invalid coverage %q", ErrInvalidPartition, update.Coverage)
	}
	if !update.Complete && update.Coverage == CoverageHealthy {
		return fmt.Errorf("%w: incomplete partition cannot report healthy coverage", ErrInvalidPartition)
	}

	collectedAt := update.CollectedAt.UTC()
	if update.CollectedAt.IsZero() {
		collectedAt = s.now()
	}

	canonicalObs, err := s.validatePartitionObservations(update.Key, update.Observations, collectedAt)
	if err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	prev := s.partitions[update.Key]
	next := &partitionRecord{
		key:              update.Key,
		reportedCoverage: update.Coverage,
		interval:         update.Interval,
		lastAttemptAt:    collectedAt,
		lastError:        update.Err,
	}

	if prev != nil {
		next.observations = prev.observations
		next.lastSuccessAt = prev.lastSuccessAt
		next.generation = prev.generation
	}

	if update.Complete {
		next.observations = canonicalObs
		next.generation++
		if update.Coverage == CoverageHealthy || update.Coverage == CoveragePartial {
			next.lastSuccessAt = collectedAt
		}
	}

	s.partitions[update.Key] = next
	s.generation++
	return nil
}

// RecordFailure records an incomplete or failed scan for key, preserving any
// prior good generation's gauge observations intact while updating coverage and
// diagnostic metadata.
func (s *Store) RecordFailure(
	key PartitionKey,
	coverage Coverage,
	interval time.Duration,
	collectedAt time.Time,
	errMsg string,
) error {
	return s.Publish(PartitionUpdate{
		Key:         key,
		Coverage:    coverage,
		CollectedAt: collectedAt,
		Interval:    interval,
		Complete:    false,
		Err:         errMsg,
	})
}

// RemovePartition deletes a partition from the store. It returns true if the
// partition existed.
func (s *Store) RemovePartition(key PartitionKey) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.partitions[key]; !ok {
		return false
	}
	delete(s.partitions, key)
	delete(s.jobSuccess, key)
	delete(s.failureClass, key)
	s.generation++
	return true
}

// RecordJobSuccess records completion under the published partition key without
// refreshing its data. A failed job may already have published a new snapshot.
func (s *Store) RecordJobSuccess(key PartitionKey, completedAt time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.jobSuccess != nil && completedAt.After(s.jobSuccess[key]) {
		s.jobSuccess[key] = completedAt
	}
}

// RecordFailureClass records the scheduler's failure class for the partition's
// last job run (a scheduler.ErrorKind string; empty means the run succeeded).
// It feeds the hcp2otel.collection.failure gauge and is not persisted.
func (s *Store) RecordFailureClass(key PartitionKey, class string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if class == "" || class == failureClassNone {
		delete(s.failureClass, key)
		return
	}
	s.failureClass[key] = class
}

// SetOrganizationIDResolver sets the lookup used to re-key failure classes that
// the scheduler reported under a configured organisation name onto the immutable
// organisation ID. While the resolver returns "" the class is simply not
// attributed: a name is never published as an organisation ID.
func (s *Store) SetOrganizationIDResolver(resolve func(name string) string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.orgIDResolver = resolve
}

const failureClassNone = "none"

// failureClassSeverity ranks scheduler failure classes so a collector rollup
// reports the class that most needs attention: unavailable (a stable capability
// answer) ranks lowest of the failures, so it never hides a transient or denied
// partition of the same collector.
func failureClassSeverity(class string) int {
	switch class {
	case "unavailable":
		return 1
	case "canceled":
		return 2
	case "rate_limited":
		return 3
	case "transient", telemetry.ValueUnknown:
		return 4
	case "permanent":
		return 5
	case "denied":
		return 6
	default:
		return 0
	}
}

// RemoveCounters deletes all cumulative counter series matching organizationID
// and instrument from the store and returns the number of removed series.
func (s *Store) RemoveCounters(organizationID, instrument string) int {
	return s.RetainCounters(organizationID, instrument, nil)
}

// RetainCounters evaluates keep against every cumulative counter series
// matching organizationID and instrument, deleting any series for which keep
// returns false (or all matching series when keep is nil) and returning the
// number of removed series.
func (s *Store) RetainCounters(organizationID, instrument string, keep func(obs telemetry.Observation) bool) int {
	s.mu.Lock()
	defer s.mu.Unlock()

	removed := 0
	for k, rec := range s.counters {
		if rec.obs.OrganizationID != organizationID || rec.obs.Instrument != instrument {
			continue
		}
		if keep == nil || !keep(rec.obs.Clone()) {
			delete(s.counters, k)
			removed++
		}
	}
	if removed > 0 {
		s.generation++
	}
	return removed
}

func (s *Store) validatePartitionObservations(
	key PartitionKey,
	observations []telemetry.Observation,
	collectedAt time.Time,
) ([]telemetry.Observation, error) {
	if len(observations) == 0 {
		return nil, nil
	}

	seen := make(map[string]struct{}, len(observations))
	out := make([]telemetry.Observation, 0, len(observations))

	for i, raw := range observations {
		obs := canonicalizeObservation(raw, collectedAt)
		if isReservedFreshnessInstrument(obs.Instrument) {
			return nil, fmt.Errorf("observation[%d]: %w: %q is managed by the snapshot store", i, ErrReservedInstrument, obs.Instrument)
		}
		if err := s.catalogue.ValidateObservation(obs); err != nil {
			return nil, fmt.Errorf("observation[%d]: %w", i, err)
		}
		inst, ok := s.catalogue.Lookup(obs.Instrument)
		if !ok {
			return nil, fmt.Errorf("observation[%d]: %w: %q", i, telemetry.ErrUnknownInstrument, obs.Instrument)
		}
		if inst.Kind != telemetry.KindGauge {
			return nil, fmt.Errorf("observation[%d]: %w: partition only accepts gauge instruments, got %q (%s)", i, ErrInvalidObservationKind, obs.Instrument, inst.Kind)
		}
		if err := validatePartitionOwnership(key, obs); err != nil {
			return nil, fmt.Errorf("observation[%d]: %w", i, err)
		}
		sk := seriesKey(obs)
		if _, dup := seen[sk]; dup {
			return nil, fmt.Errorf("observation[%d]: %w: instrument %q", i, ErrDuplicateSeries, obs.Instrument)
		}
		seen[sk] = struct{}{}
		out = append(out, obs)
	}

	slices.SortFunc(out, telemetry.CompareObservationSeries)
	return out, nil
}

func validatePartitionOwnership(key PartitionKey, obs telemetry.Observation) error {
	if key.Scope == telemetry.ScopeGlobal {
		if obs.Scope != telemetry.ScopeGlobal || obs.OrganizationID != "" {
			return fmt.Errorf("%w: global partition cannot carry %s observation for org %q", ErrScopeMismatch, obs.Scope, obs.OrganizationID)
		}
		return nil
	}
	if obs.OrganizationID != key.OrganizationID {
		return fmt.Errorf("%w: observation org %q does not match partition org %q", ErrScopeMismatch, obs.OrganizationID, key.OrganizationID)
	}
	return nil
}

func canonicalizeObservation(raw telemetry.Observation, fallbackTime time.Time) telemetry.Observation {
	obs := raw.Clone()
	obs.Attributes = sortedAttributes(obs.Attributes)
	if obs.ObservedAt.IsZero() {
		obs.ObservedAt = fallbackTime.UTC()
	} else {
		obs.ObservedAt = obs.ObservedAt.UTC()
	}
	return obs
}

// AddCounter validates a counter delta observation and adds its value to the
// cumulative counter series.
func (s *Store) AddCounter(obs telemetry.Observation) error {
	now := s.now()
	prepared, sk, err := s.prepareCounterObservation(obs, now)
	if err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.addCounterLocked(sk, prepared)
	s.generation++
	return nil
}

// RecordHistogram validates a histogram delta observation and merges its count,
// sum and bucket counts into the cumulative histogram series.
func (s *Store) RecordHistogram(obs telemetry.Observation) error {
	now := s.now()
	prepared, buckets, sk, err := s.prepareHistogramObservation(obs, now)
	if err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.addHistogramLocked(sk, prepared, buckets)
	s.generation++
	return nil
}

// RecordHistogramSample records a single non-negative sample into the
// cumulative histogram identified by base's instrument, scope, entity IDs and
// attributes.
func (s *Store) RecordHistogramSample(base telemetry.Observation, sample float64) error {
	inst, ok := s.catalogue.Lookup(base.Instrument)
	if !ok {
		return fmt.Errorf("%w: %q", telemetry.ErrUnknownInstrument, base.Instrument)
	}
	if inst.Kind != telemetry.KindHistogram {
		return fmt.Errorf("%w: instrument %q is %s, want histogram", ErrInvalidObservationKind, base.Instrument, inst.Kind)
	}
	if base.Value != 0 || base.Histogram != nil {
		return fmt.Errorf("%w: base histogram observation must not pre-set Value or Histogram", telemetry.ErrInvalidValue)
	}
	hv, err := telemetry.NewHistogramValue(inst.Buckets, sample)
	if err != nil {
		return fmt.Errorf("instrument %q: %w", base.Instrument, err)
	}
	obs := base.Clone()
	obs.Histogram = hv
	return s.RecordHistogram(obs)
}

type preparedDelta struct {
	kind    telemetry.InstrumentKind
	sk      string
	obs     telemetry.Observation
	buckets []float64
}

// ApplyDeltas validates every counter and histogram delta before atomically
// applying the entire batch under a single lock acquisition. If any delta is
// invalid, no state is modified.
func (s *Store) ApplyDeltas(deltas ...telemetry.Observation) error {
	if len(deltas) == 0 {
		return nil
	}

	now := s.now()
	prepared := make([]preparedDelta, 0, len(deltas))

	for i, raw := range deltas {
		inst, ok := s.catalogue.Lookup(raw.Instrument)
		if !ok {
			return fmt.Errorf("delta[%d]: %w: %q", i, telemetry.ErrUnknownInstrument, raw.Instrument)
		}
		switch inst.Kind {
		case telemetry.KindCounter:
			obs, sk, err := s.prepareCounterObservation(raw, now)
			if err != nil {
				return fmt.Errorf("delta[%d]: %w", i, err)
			}
			prepared = append(prepared, preparedDelta{kind: telemetry.KindCounter, sk: sk, obs: obs})
		case telemetry.KindHistogram:
			obs, buckets, sk, err := s.prepareHistogramObservation(raw, now)
			if err != nil {
				return fmt.Errorf("delta[%d]: %w", i, err)
			}
			prepared = append(prepared, preparedDelta{kind: telemetry.KindHistogram, sk: sk, obs: obs, buckets: buckets})
		default:
			return fmt.Errorf("delta[%d]: %w: ApplyDeltas only accepts counters and histograms, got %q (%s)", i, ErrInvalidObservationKind, raw.Instrument, inst.Kind)
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	for _, d := range prepared {
		switch d.kind {
		case telemetry.KindCounter:
			s.addCounterLocked(d.sk, d.obs)
		case telemetry.KindHistogram:
			s.addHistogramLocked(d.sk, d.obs, d.buckets)
		}
	}
	s.generation++
	return nil
}

// SeedCounter sets a cumulative counter series to an exact restored value and
// start time (typically from persisted checkpoint state on startup) without
// double-counting. If startTime is zero, the store's StartedAt is used.
func (s *Store) SeedCounter(obs telemetry.Observation, startTime time.Time) error {
	now := s.now()
	prepared, sk, err := s.prepareCounterObservation(obs, now)
	if err != nil {
		return err
	}
	st := startTime.UTC()
	if startTime.IsZero() {
		st = s.startedAt
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.counters[sk] = &counterRecord{
		obs:       prepared,
		startTime: st,
		updatedAt: prepared.ObservedAt,
	}
	s.generation++
	return nil
}

// SeedHistogram sets a cumulative histogram series to an exact restored value
// and start time (typically from persisted checkpoint state on startup) without
// double-counting. The persisted bucket boundaries must exactly match the
// catalogue instrument's bounds or ErrIncompatibleBuckets is returned. If
// startTime is zero, the store's StartedAt is used.
func (s *Store) SeedHistogram(obs telemetry.Observation, buckets []float64, startTime time.Time) error {
	now := s.now()
	prepared, expectedBuckets, sk, err := s.prepareHistogramObservation(obs, now)
	if err != nil {
		return err
	}
	if err := validateHistogramBounds(prepared.Instrument, buckets, expectedBuckets); err != nil {
		return err
	}
	st := startTime.UTC()
	if startTime.IsZero() {
		st = s.startedAt
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.histograms[sk] = &histogramRecord{
		obs:       prepared,
		buckets:   expectedBuckets,
		startTime: st,
		updatedAt: prepared.ObservedAt,
	}
	s.generation++
	return nil
}

// ExportState returns a deep-copied, serializable snapshot of all cumulative
// counters and histograms currently held by the store.
func (s *Store) ExportState() CumulativeState {
	s.mu.RLock()
	counters := make([]CounterPoint, 0, len(s.counters))
	for _, rec := range s.counters {
		counters = append(counters, CounterPoint{
			Observation: rec.obs.Clone(),
			StartTime:   rec.startTime,
			UpdatedAt:   rec.updatedAt,
		})
	}
	histograms := make([]HistogramPoint, 0, len(s.histograms))
	for _, rec := range s.histograms {
		histograms = append(histograms, HistogramPoint{
			Observation: rec.obs.Clone(),
			Buckets:     slices.Clone(rec.buckets),
			StartTime:   rec.startTime,
			UpdatedAt:   rec.updatedAt,
		})
	}
	s.mu.RUnlock()

	slices.SortFunc(counters, func(a, b CounterPoint) int {
		return telemetry.CompareObservationSeries(a.Observation, b.Observation)
	})
	slices.SortFunc(histograms, func(a, b HistogramPoint) int {
		return telemetry.CompareObservationSeries(a.Observation, b.Observation)
	})

	return CumulativeState{
		Version:        StateVersion,
		StoreStartedAt: s.startedAt,
		Counters:       counters,
		Histograms:     histograms,
	}
}

// retiredCounters are counters that 0.2 and earlier builds persisted and this one
// no longer has. Their replacements count something else, so the old totals are
// dropped. Without this an upgrade fails at startup, because any other unknown
// name in the state is an error. Remove it once no 0.2 state can be upgraded.
var retiredCounters = []string{"hcp2otel.request.count", "hcp2otel.export.dropped", "hcp2otel.export.failed"}

// RestoreState validates every counter and histogram in state and atomically
// replaces the store's cumulative state, preserving each series' original start
// time without double-counting. If validation fails, no state is modified.
func (s *Store) RestoreState(state CumulativeState) error {
	_, err := s.RestoreStateExcluding(state, nil)
	return err
}

// RestoreStateExcluding is RestoreState that first discards every persisted
// counter and histogram whose organisation ID is in excludeOrgIDs, and returns
// how many series it discarded. This is a one-off migration: builds before the
// organisation name was kept out of hcp_organization_id persisted
// name-labelled series, so only state older than StateVersion is filtered.
// State written by this build is restored whole, because an id can legitimately
// equal the organisation name.
//
// Series of retiredCounters are left out in any version and not counted.
func (s *Store) RestoreStateExcluding(state CumulativeState, excludeOrgIDs map[string]struct{}) (int, error) {
	now := s.now()
	fallbackStart := state.StoreStartedAt.UTC()
	if state.StoreStartedAt.IsZero() {
		fallbackStart = s.startedAt
	}

	dropped := 0
	if state.Version >= StateVersion {
		excludeOrgIDs = nil
	}
	nextCounters := make(map[string]*counterRecord, len(state.Counters))
	for i, cp := range state.Counters {
		if slices.Contains(retiredCounters, cp.Observation.Instrument) {
			continue
		}
		if _, drop := excludeOrgIDs[cp.Observation.OrganizationID]; drop {
			dropped++
			continue
		}
		fallbackUpdated := cp.UpdatedAt.UTC()
		if cp.UpdatedAt.IsZero() {
			fallbackUpdated = now
		}
		obs, sk, err := s.prepareCounterObservation(cp.Observation, fallbackUpdated)
		if err != nil {
			return 0, fmt.Errorf("counter[%d]: %w", i, err)
		}
		if _, dup := nextCounters[sk]; dup {
			return 0, fmt.Errorf("counter[%d]: %w: instrument %q", i, ErrDuplicateSeries, obs.Instrument)
		}
		st := cp.StartTime.UTC()
		if cp.StartTime.IsZero() {
			st = fallbackStart
		}
		updatedAt := cp.UpdatedAt.UTC()
		if cp.UpdatedAt.IsZero() {
			updatedAt = obs.ObservedAt
		}
		nextCounters[sk] = &counterRecord{
			obs:       obs,
			startTime: st,
			updatedAt: updatedAt,
		}
	}

	nextHistograms := make(map[string]*histogramRecord, len(state.Histograms))
	for i, hp := range state.Histograms {
		if _, drop := excludeOrgIDs[hp.Observation.OrganizationID]; drop {
			dropped++
			continue
		}
		fallbackUpdated := hp.UpdatedAt.UTC()
		if hp.UpdatedAt.IsZero() {
			fallbackUpdated = now
		}
		obs, buckets, sk, err := s.prepareHistogramObservation(hp.Observation, fallbackUpdated)
		if err != nil {
			return 0, fmt.Errorf("histogram[%d]: %w", i, err)
		}
		if err := validateHistogramBounds(obs.Instrument, hp.Buckets, buckets); err != nil {
			return 0, fmt.Errorf("histogram[%d]: %w", i, err)
		}
		if _, dup := nextHistograms[sk]; dup {
			return 0, fmt.Errorf("histogram[%d]: %w: instrument %q", i, ErrDuplicateSeries, obs.Instrument)
		}
		st := hp.StartTime.UTC()
		if hp.StartTime.IsZero() {
			st = fallbackStart
		}
		updatedAt := hp.UpdatedAt.UTC()
		if hp.UpdatedAt.IsZero() {
			updatedAt = obs.ObservedAt
		}
		nextHistograms[sk] = &histogramRecord{
			obs:       obs,
			buckets:   buckets,
			startTime: st,
			updatedAt: updatedAt,
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.counters = nextCounters
	s.histograms = nextHistograms
	s.generation++
	return dropped, nil
}

func (s *Store) prepareCounterObservation(raw telemetry.Observation, fallbackTime time.Time) (telemetry.Observation, string, error) {
	obs := canonicalizeObservation(raw, fallbackTime)
	if err := s.catalogue.ValidateObservation(obs); err != nil {
		return telemetry.Observation{}, "", err
	}
	inst, ok := s.catalogue.Lookup(obs.Instrument)
	if !ok {
		return telemetry.Observation{}, "", fmt.Errorf("%w: %q", telemetry.ErrUnknownInstrument, obs.Instrument)
	}
	if inst.Kind != telemetry.KindCounter {
		return telemetry.Observation{}, "", fmt.Errorf("%w: instrument %q is %s, want counter", ErrInvalidObservationKind, obs.Instrument, inst.Kind)
	}
	return obs, seriesKey(obs), nil
}

func (s *Store) prepareHistogramObservation(raw telemetry.Observation, fallbackTime time.Time) (telemetry.Observation, []float64, string, error) {
	obs := canonicalizeObservation(raw, fallbackTime)
	if err := s.catalogue.ValidateObservation(obs); err != nil {
		return telemetry.Observation{}, nil, "", err
	}
	inst, ok := s.catalogue.Lookup(obs.Instrument)
	if !ok {
		return telemetry.Observation{}, nil, "", fmt.Errorf("%w: %q", telemetry.ErrUnknownInstrument, obs.Instrument)
	}
	if inst.Kind != telemetry.KindHistogram {
		return telemetry.Observation{}, nil, "", fmt.Errorf("%w: instrument %q is %s, want histogram", ErrInvalidObservationKind, obs.Instrument, inst.Kind)
	}
	return obs, inst.Buckets, seriesKey(obs), nil
}

func validateHistogramBounds(instrument string, persisted, expected []float64) error {
	if len(persisted) == 0 {
		return fmt.Errorf("%w: missing persisted bucket bounds for %q (want %v)", ErrIncompatibleBuckets, instrument, expected)
	}
	if !slices.Equal(persisted, expected) {
		return fmt.Errorf("%w: persisted bucket bounds %v do not match catalogue bounds %v for %q", ErrIncompatibleBuckets, persisted, expected, instrument)
	}
	return nil
}

func (s *Store) addCounterLocked(sk string, delta telemetry.Observation) {
	if existing, ok := s.counters[sk]; ok {
		existing.obs.Value += delta.Value
		if delta.ObservedAt.After(existing.updatedAt) {
			existing.updatedAt = delta.ObservedAt
		}
		return
	}
	s.counters[sk] = &counterRecord{
		obs:       delta,
		startTime: s.startedAt,
		updatedAt: delta.ObservedAt,
	}
}

func (s *Store) addHistogramLocked(sk string, delta telemetry.Observation, buckets []float64) {
	if existing, ok := s.histograms[sk]; ok {
		existing.obs.Histogram.Count += delta.Histogram.Count
		existing.obs.Histogram.Sum += delta.Histogram.Sum
		for i, c := range delta.Histogram.BucketCounts {
			existing.obs.Histogram.BucketCounts[i] += c
		}
		if delta.ObservedAt.After(existing.updatedAt) {
			existing.updatedAt = delta.ObservedAt
		}
		return
	}
	s.histograms[sk] = &histogramRecord{
		obs:       delta,
		buckets:   buckets,
		startTime: s.startedAt,
		updatedAt: delta.ObservedAt,
	}
}

// Read returns an immutable point-in-time ReadView evaluated at the store's
// current clock time.
func (s *Store) Read() *ReadView {
	return s.ReadAt(s.now())
}

// ReadAt returns an immutable point-in-time ReadView evaluated at now. If now
// is zero, the store's clock is used.
//
// ReadAt never mutates shared state, never triggers upstream work and exposes
// identical cumulative totals and histograms to every reader.
func (s *Store) ReadAt(now time.Time) *ReadView {
	if now.IsZero() {
		now = s.now()
	} else {
		now = now.UTC()
	}

	// Snapshot immutable partition pointers and cumulative values under a brief
	// read lock, then assemble and sort the ReadView completely lock-free.
	s.mu.RLock()
	gen := s.generation
	partitions := make([]*partitionRecord, 0, len(s.partitions))
	for _, p := range s.partitions {
		partitions = append(partitions, p)
	}
	jobSuccess := maps.Clone(s.jobSuccess)
	rawFailureClasses := maps.Clone(s.failureClass)
	resolveOrgID := s.orgIDResolver
	counters := make([]CounterPoint, 0, len(s.counters))
	for _, rec := range s.counters {
		obs := rec.obs.Clone()
		obs.ObservedAt = now
		counters = append(counters, CounterPoint{
			Observation: obs,
			StartTime:   rec.startTime,
			UpdatedAt:   rec.updatedAt,
		})
	}
	histograms := make([]HistogramPoint, 0, len(s.histograms))
	for _, rec := range s.histograms {
		obs := rec.obs.Clone()
		obs.ObservedAt = now
		histograms = append(histograms, HistogramPoint{
			Observation: obs,
			Buckets:     slices.Clone(rec.buckets),
			StartTime:   rec.startTime,
			UpdatedAt:   rec.updatedAt,
		})
	}
	s.mu.RUnlock()

	failureClasses := make(map[PartitionKey]string, len(rawFailureClasses))
	for k, class := range rawFailureClasses {
		if resolveOrgID != nil {
			if id := resolveOrgID(k.OrganizationID); id != "" {
				k.OrganizationID = id
			}
		}
		if failureClassSeverity(class) >= failureClassSeverity(failureClasses[k]) {
			failureClasses[k] = class
		}
	}

	slices.SortFunc(partitions, func(a, b *partitionRecord) int {
		return comparePartitionKey(a.key, b.key)
	})

	type mergedGauge struct {
		obs telemetry.Observation
		at  time.Time
		gen uint64
	}
	mergedGauges := make(map[string]mergedGauge)
	statuses := make([]PartitionStatus, 0, len(partitions))

	type collectorRollupKey struct {
		orgID     string
		collector string
	}
	type collectorRollup struct {
		coverage      Coverage
		failureClass  string
		oldestSuccess time.Time
	}
	rollups := make(map[collectorRollupKey]*collectorRollup)

	for _, p := range partitions {
		st := s.evaluatePartition(p, now)
		statuses = append(statuses, st)

		if !st.Expired {
			for _, obs := range p.observations {
				sk := seriesKey(obs)
				prev, exists := mergedGauges[sk]
				if !exists || obs.ObservedAt.After(prev.at) || (obs.ObservedAt.Equal(prev.at) && p.generation >= prev.gen) {
					mergedGauges[sk] = mergedGauge{
						obs: obs.Clone(),
						at:  obs.ObservedAt,
						gen: p.generation,
					}
				}
			}
		}

		if p.key.OrganizationID != "" {
			rk := collectorRollupKey{
				orgID:     p.key.OrganizationID,
				collector: s.normalizeCollector(p.key.Collector),
			}
			success := st.LastSuccessAt
			if jobSuccess != nil {
				success = jobSuccess[p.key]
			}
			fc := failureClasses[p.key]
			r, exists := rollups[rk]
			if !exists {
				r = &collectorRollup{
					failureClass:  fc,
					coverage:      st.Coverage,
					oldestSuccess: success,
				}
				rollups[rk] = r
			} else {
				if coverageSeverity(st.Coverage) > coverageSeverity(r.coverage) {
					r.coverage = st.Coverage
				}
				if failureClassSeverity(fc) > failureClassSeverity(r.failureClass) {
					r.failureClass = fc
				}
				// Zero sorts first: every partition must have succeeded.
				if success.Before(r.oldestSuccess) {
					r.oldestSuccess = success
				}
			}
		}
	}

	// Synthesize org-scoped collector freshness and coverage gauges.
	rollupKeys := make([]collectorRollupKey, 0, len(rollups))
	for k := range rollups {
		rollupKeys = append(rollupKeys, k)
	}
	slices.SortFunc(rollupKeys, func(a, b collectorRollupKey) int {
		if c := cmp.Compare(a.orgID, b.orgID); c != 0 {
			return c
		}
		return cmp.Compare(a.collector, b.collector)
	})

	freshnessObs := make([]telemetry.Observation, 0, len(rollupKeys)*(len(s.statusCoverageVals)+len(s.failureClassVals)+1))
	for _, rk := range rollupKeys {
		r := rollups[rk]
		collectorAttr := telemetry.Attribute{Key: telemetry.AttrCollector, Value: rk.collector}

		if s.hasLastSuccess && !r.oldestSuccess.IsZero() {
			freshnessObs = append(freshnessObs,
				telemetry.NewGauge(
					telemetry.MetricCollectionLastSuccess,
					telemetry.ScopeOrganization,
					rk.orgID,
					unixSecondsFloat(r.oldestSuccess),
					collectorAttr,
				).WithObservedAt(now),
			)
		}

		if s.hasStatusMetric {
			for _, state := range s.statusCoverageVals {
				val := 0.0
				if state == string(r.coverage) {
					val = 1.0
				}
				freshnessObs = append(freshnessObs,
					telemetry.NewGauge(
						telemetry.MetricCollectionStatus,
						telemetry.ScopeOrganization,
						rk.orgID,
						val,
						collectorAttr,
						telemetry.Attribute{Key: telemetry.AttrCoverage, Value: state},
					).WithObservedAt(now),
				)
			}
		}

		if s.hasFailureMetric {
			active := r.failureClass
			if active == "" {
				active = failureClassNone
			}
			if !slices.Contains(s.failureClassVals, active) {
				active = telemetry.ValueUnknown
			}
			for _, class := range s.failureClassVals {
				val := 0.0
				if class == active {
					val = 1.0
				}
				freshnessObs = append(freshnessObs,
					telemetry.NewGauge(
						telemetry.MetricCollectionFailure,
						telemetry.ScopeOrganization,
						rk.orgID,
						val,
						collectorAttr,
						telemetry.Attribute{Key: telemetry.AttrFailureClass, Value: class},
					).WithObservedAt(now),
				)
			}
		}
	}

	gauges := make([]telemetry.Observation, 0, len(mergedGauges)+len(freshnessObs))
	for _, mg := range mergedGauges {
		gauges = append(gauges, mg.obs)
	}
	gauges = append(gauges, freshnessObs...)
	slices.SortFunc(gauges, telemetry.CompareObservationSeries)

	slices.SortFunc(counters, func(a, b CounterPoint) int {
		return telemetry.CompareObservationSeries(a.Observation, b.Observation)
	})
	slices.SortFunc(histograms, func(a, b HistogramPoint) int {
		return telemetry.CompareObservationSeries(a.Observation, b.Observation)
	})

	return &ReadView{
		GeneratedAt: now,
		Generation:  gen,
		Resource:    s.resource,
		Gauges:      gauges,
		Counters:    counters,
		Histograms:  histograms,
		Partitions:  statuses,
	}
}

func (s *Store) evaluatePartition(p *partitionRecord, now time.Time) PartitionStatus {
	maxAge := time.Duration(s.staleMultiplier) * p.interval
	hasSuccess := !p.lastSuccessAt.IsZero()

	var age time.Duration
	var expiresAt time.Time
	expired := true
	if hasSuccess {
		age = now.Sub(p.lastSuccessAt)
		if age < 0 {
			age = 0
		}
		expiresAt = p.lastSuccessAt.Add(maxAge)
		expired = now.After(expiresAt)
	}

	effective := p.reportedCoverage
	switch p.reportedCoverage {
	case CoverageHealthy, CoverageUnknown:
		if expired {
			effective = CoverageStale
		}
	case CoveragePartial:
		if hasSuccess {
			if expired {
				effective = CoverageStale
			}
		} else if !p.lastAttemptAt.IsZero() && now.After(p.lastAttemptAt.Add(maxAge)) {
			effective = CoverageStale
		}
	case CoverageUnavailable:
		if !p.lastAttemptAt.IsZero() && now.After(p.lastAttemptAt.Add(maxAge)) {
			effective = CoverageStale
		}
	case CoverageDenied, CoverageStale:
		// Denied reads are intentionally suspended until the next capability check,
		// so keep reporting denied; stale stays stale.
	}

	activeCount := 0
	if !expired {
		activeCount = len(p.observations)
	}

	return PartitionStatus{
		Key:              p.key,
		Coverage:         effective,
		ReportedCoverage: p.reportedCoverage,
		Interval:         p.interval,
		HasSuccess:       hasSuccess,
		LastSuccessAt:    p.lastSuccessAt,
		LastAttemptAt:    p.lastAttemptAt,
		Age:              age,
		ExpiresAt:        expiresAt,
		Expired:          expired,
		Generation:       p.generation,
		ObservationCount: activeCount,
		RetainedCount:    len(p.observations),
		LastError:        p.lastError,
	}
}

func (s *Store) normalizeCollector(name string) string {
	if s.hasCollectorDim {
		return s.collectorDim.Normalize(name)
	}
	return telemetry.ValueUnknown
}

func unixSecondsFloat(t time.Time) float64 {
	return float64(t.Unix()) + float64(t.Nanosecond())/1e9
}

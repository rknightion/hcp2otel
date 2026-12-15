package rundetail

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/rknightion/hcp2otel/internal/checkpoint"
	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/otlp"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
	"github.com/rknightion/hcp2otel/internal/terraform/orgid"
	"github.com/rknightion/hcp2otel/internal/terraform/runs"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

const maxInMemoryDedupEntries = 100_000

var _ runs.ChangeObserver = (*Collector)(nil)

type entityKind string

const (
	entityPlan          entityKind = "plan"
	entityApply         entityKind = "apply"
	entityConfigVersion entityKind = "cv"
)

type pendingBundle struct {
	deltas              []telemetry.Observation
	logEvents           []otlp.LogEvent
	newFallbackAdmitted []string
}

type orgRuntimeState struct {
	opMu sync.Mutex

	metaMu        sync.RWMutex
	resolvedOrgID string
	resolvedHost  string

	queueMu    sync.Mutex
	queueOrder []string
	queueMap   map[string]runs.ChangedRun

	deniedOrder      []string
	deniedMap        map[string]runs.ChangedRun
	recheckAfter     time.Time
	degradedCoverage snapshot.Coverage
	degradedErrMsg   string

	pending *pendingBundle

	fallbackAdmitted    []string
	fallbackAdmittedSet map[string]struct{}

	dedupMu    sync.Mutex
	dedupSet   map[string]struct{}
	dedupOrder []string
}

func newOrgRuntimeState() *orgRuntimeState {
	return &orgRuntimeState{
		queueMap:            make(map[string]runs.ChangedRun),
		deniedMap:           make(map[string]runs.ChangedRun),
		fallbackAdmittedSet: make(map[string]struct{}),
		dedupSet:            make(map[string]struct{}),
	}
}

func (s *orgRuntimeState) enqueue(changes []runs.ChangedRun, maxQueue int) bool {
	if len(changes) == 0 {
		return false
	}
	s.queueMu.Lock()
	defer s.queueMu.Unlock()

	added := false
	for _, ch := range changes {
		if ch.Run.ID == "" {
			continue
		}
		if prev, exists := s.queueMap[ch.Run.ID]; exists {
			s.queueMap[ch.Run.ID] = mergeChangedRun(prev, ch)
			added = true
			continue
		}
		if maxQueue > 0 && len(s.queueOrder) >= maxQueue {
			oldest := s.queueOrder[0]
			s.queueOrder = s.queueOrder[1:]
			delete(s.queueMap, oldest)
		}
		s.queueOrder = append(s.queueOrder, ch.Run.ID)
		s.queueMap[ch.Run.ID] = ch.Clone()
		added = true
	}
	return added
}

func (s *orgRuntimeState) dequeueBatch(maxBatch int) ([]runs.ChangedRun, int) {
	s.queueMu.Lock()
	defer s.queueMu.Unlock()

	if len(s.queueOrder) == 0 {
		return nil, 0
	}
	n := len(s.queueOrder)
	if maxBatch > 0 && n > maxBatch {
		n = maxBatch
	}
	batch := make([]runs.ChangedRun, 0, n)
	for i := range n {
		id := s.queueOrder[i]
		if ch, ok := s.queueMap[id]; ok {
			batch = append(batch, ch)
			delete(s.queueMap, id)
		}
	}
	s.queueOrder = s.queueOrder[n:]
	if len(s.queueOrder) == 0 {
		s.queueOrder = nil
	}
	return batch, len(s.queueOrder)
}

func (s *orgRuntimeState) requeueFront(items []runs.ChangedRun, maxQueue int) {
	if len(items) == 0 {
		return
	}
	s.queueMu.Lock()
	defer s.queueMu.Unlock()

	// Prepend failed/interrupted items ahead of newly queued work while
	// preserving any newer transition that arrived while CollectAt was running.
	var prepended []string
	for _, ch := range items {
		if ch.Run.ID == "" {
			continue
		}
		if existing, exists := s.queueMap[ch.Run.ID]; exists {
			s.queueMap[ch.Run.ID] = mergeChangedRun(ch, existing)
			continue
		}
		s.queueMap[ch.Run.ID] = ch.Clone()
		prepended = append(prepended, ch.Run.ID)
	}
	if len(prepended) == 0 {
		return
	}
	combined := make([]string, 0, len(prepended)+len(s.queueOrder))
	combined = append(combined, prepended...)
	combined = append(combined, s.queueOrder...)
	if maxQueue > 0 && len(combined) > maxQueue {
		for _, dropped := range combined[maxQueue:] {
			delete(s.queueMap, dropped)
		}
		combined = combined[:maxQueue]
	}
	s.queueOrder = combined
}

func (s *orgRuntimeState) queueLen() int {
	s.queueMu.Lock()
	defer s.queueMu.Unlock()
	return len(s.queueOrder)
}

func (s *orgRuntimeState) retainDenied(items []runs.ChangedRun, maxRetain int) {
	if len(items) == 0 {
		return
	}
	for _, ch := range items {
		if ch.Run.ID == "" {
			continue
		}
		if prev, exists := s.deniedMap[ch.Run.ID]; exists {
			s.deniedMap[ch.Run.ID] = mergeChangedRun(prev, ch)
			continue
		}
		if maxRetain > 0 && len(s.deniedOrder) >= maxRetain {
			oldest := s.deniedOrder[0]
			s.deniedOrder = s.deniedOrder[1:]
			delete(s.deniedMap, oldest)
		}
		s.deniedOrder = append(s.deniedOrder, ch.Run.ID)
		s.deniedMap[ch.Run.ID] = ch.Clone()
	}
}

func (s *orgRuntimeState) popDeniedRecheck(maxItems int, exclude map[string]struct{}) []runs.ChangedRun {
	if len(s.deniedOrder) == 0 || maxItems <= 0 {
		return nil
	}
	var out []runs.ChangedRun
	var remaining []string
	for _, id := range s.deniedOrder {
		if _, skip := exclude[id]; skip {
			remaining = append(remaining, id)
			continue
		}
		if len(out) >= maxItems {
			remaining = append(remaining, id)
			continue
		}
		if ch, ok := s.deniedMap[id]; ok {
			out = append(out, ch)
			delete(s.deniedMap, id)
		}
	}
	s.deniedOrder = remaining
	return out
}

func (s *orgRuntimeState) hasDeniedRetained() bool {
	return len(s.deniedOrder) > 0
}

func (s *orgRuntimeState) hasMemDedup(id string) bool {
	s.dedupMu.Lock()
	defer s.dedupMu.Unlock()
	_, ok := s.dedupSet[id]
	return ok
}

func (s *orgRuntimeState) markMemDedup(ids []string) {
	if len(ids) == 0 {
		return
	}
	s.dedupMu.Lock()
	defer s.dedupMu.Unlock()
	for _, id := range ids {
		if id == "" {
			continue
		}
		if _, exists := s.dedupSet[id]; exists {
			continue
		}
		if len(s.dedupOrder) >= maxInMemoryDedupEntries {
			evict := s.dedupOrder[0]
			s.dedupOrder = s.dedupOrder[1:]
			delete(s.dedupSet, evict)
		}
		s.dedupSet[id] = struct{}{}
		s.dedupOrder = append(s.dedupOrder, id)
	}
}

func mergeChangedRun(older, newer runs.ChangedRun) runs.ChangedRun {
	merged := newer.Clone()
	if merged.Run.PlanID == "" {
		merged.Run.PlanID = older.Run.PlanID
	}
	if merged.Run.ApplyID == "" {
		merged.Run.ApplyID = older.Run.ApplyID
	}
	if merged.Run.ConfigurationVersionID == "" {
		merged.Run.ConfigurationVersionID = older.Run.ConfigurationVersionID
	}
	if merged.Run.ProjectID == "" {
		merged.Run.ProjectID = older.Run.ProjectID
	}
	if merged.Run.WorkspaceID == "" {
		merged.Run.WorkspaceID = older.Run.WorkspaceID
	}
	if merged.Run.OrganizationID == "" {
		merged.Run.OrganizationID = older.Run.OrganizationID
	}
	return merged
}

// Collector enriches changed runs with bounded, metadata-only plan, apply, and
// configuration version metrics and structured log events.
type Collector struct {
	writer                    snapshot.Writer
	checkpoints               *checkpoint.Store
	inventory                 inventory.Provider
	catalogue                 *telemetry.Catalogue
	admitter                  *telemetry.EntityAdmitter
	logSink                   otlp.LogSink
	emitOutboxLogs            bool
	norm                      enumNormalizers
	planDurationBuckets       []float64
	applyDurationBuckets      []float64
	interval                  time.Duration
	maxQueueSize              int
	maxBatchPerTick           int
	capabilityRecheckInterval time.Duration
	onQueueActivity           func(org config.OrganizationConfig, part snapshot.PartitionKey)
	clock                     func() time.Time

	mu       sync.Mutex
	orgState map[string]*orgRuntimeState
}

// NewCollector constructs a validated rundetail Collector.
func NewCollector(cfg Config) (*Collector, error) {
	if cfg.Writer == nil {
		return nil, fmt.Errorf("rundetail: snapshot writer must not be nil")
	}

	cat := cfg.Catalogue
	if cat == nil {
		var err error
		cat, err = ExtendCatalogue(telemetry.DefaultCatalogue())
		if err != nil {
			return nil, err
		}
	}

	norm, planBuckets, applyBuckets, err := loadCatalogueSpecs(cat)
	if err != nil {
		return nil, err
	}

	admitter := cfg.Admitter
	if admitter == nil {
		limit := telemetry.DefaultWorkspaceLimit
		if cfg.WorkspaceLimit != nil {
			limit = *cfg.WorkspaceLimit
		}
		admitter, err = telemetry.NewEntityAdmitter(limit)
		if err != nil {
			return nil, fmt.Errorf("rundetail: workspace admitter: %w", err)
		}
	}

	interval := cfg.Interval
	if interval <= 0 {
		interval = DefaultInterval
	}
	maxQueue := cfg.MaxQueueSize
	if maxQueue <= 0 {
		maxQueue = DefaultMaxQueueSize
	}
	maxBatch := cfg.MaxBatchPerTick
	if maxBatch <= 0 {
		maxBatch = DefaultMaxBatchPerTick
	}
	recheck := cfg.CapabilityRecheckInterval
	if recheck <= 0 {
		recheck = scheduler.DefaultCapabilityRecheckInterval
	}
	clk := cfg.Clock
	if clk == nil {
		clk = time.Now
	}

	return &Collector{
		writer:                    cfg.Writer,
		checkpoints:               cfg.Checkpoints,
		inventory:                 cfg.Inventory,
		catalogue:                 cat,
		admitter:                  admitter,
		logSink:                   cfg.LogSink,
		emitOutboxLogs:            cfg.EmitOutboxLogs,
		norm:                      norm,
		planDurationBuckets:       planBuckets,
		applyDurationBuckets:      applyBuckets,
		interval:                  interval,
		maxQueueSize:              maxQueue,
		maxBatchPerTick:           maxBatch,
		capabilityRecheckInterval: recheck,
		onQueueActivity:           cfg.OnQueueActivity,
		clock:                     clk,
		orgState:                  make(map[string]*orgRuntimeState),
	}, nil
}

func loadCatalogueSpecs(cat *telemetry.Catalogue) (enumNormalizers, []float64, []float64, error) {
	planStatus, err := lookupDimensionSpec(cat, MetricPlanCount, telemetry.AttrStatus)
	if err != nil {
		return enumNormalizers{}, nil, nil, err
	}
	hasChanges, err := lookupDimensionSpec(cat, MetricPlanCount, AttrHasChanges)
	if err != nil {
		return enumNormalizers{}, nil, nil, err
	}
	if _, err := lookupDimensionSpec(cat, MetricPlanResourceChanges, AttrChangeType); err != nil {
		return enumNormalizers{}, nil, nil, err
	}
	durationPhase, err := lookupDimensionSpec(cat, MetricPlanDuration, telemetry.AttrPhase)
	if err != nil {
		return enumNormalizers{}, nil, nil, err
	}
	planDurationStatus, err := lookupDimensionSpec(cat, MetricPlanDuration, telemetry.AttrStatus)
	if err != nil {
		return enumNormalizers{}, nil, nil, err
	}
	planDurInst, ok := cat.Lookup(MetricPlanDuration)
	if !ok {
		return enumNormalizers{}, nil, nil, fmt.Errorf("rundetail: instrument %q missing from catalogue", MetricPlanDuration)
	}

	applyStatus, err := lookupDimensionSpec(cat, MetricApplyCount, telemetry.AttrStatus)
	if err != nil {
		return enumNormalizers{}, nil, nil, err
	}
	if _, err := lookupDimensionSpec(cat, MetricApplyResourceChanges, AttrChangeType); err != nil {
		return enumNormalizers{}, nil, nil, err
	}
	applyDurationStatus, err := lookupDimensionSpec(cat, MetricApplyDuration, telemetry.AttrStatus)
	if err != nil {
		return enumNormalizers{}, nil, nil, err
	}
	applyDurInst, ok := cat.Lookup(MetricApplyDuration)
	if !ok {
		return enumNormalizers{}, nil, nil, fmt.Errorf("rundetail: instrument %q missing from catalogue", MetricApplyDuration)
	}

	cvSource, err := lookupDimensionSpec(cat, MetricConfigVersionCount, AttrSource)
	if err != nil {
		return enumNormalizers{}, nil, nil, err
	}
	cvStatus, err := lookupDimensionSpec(cat, MetricConfigVersionCount, telemetry.AttrStatus)
	if err != nil {
		return enumNormalizers{}, nil, nil, err
	}
	uploadReason, err := lookupDimensionSpec(cat, MetricConfigVersionUploadFailures, AttrFailureReason)
	if err != nil {
		return enumNormalizers{}, nil, nil, err
	}

	return enumNormalizers{
		planStatus:          planStatus,
		planDurationStatus:  planDurationStatus,
		applyStatus:         applyStatus,
		applyDurationStatus: applyDurationStatus,
		durationPhase:       durationPhase,
		hasChanges:          hasChanges,
		cvSource:            cvSource,
		cvStatus:            cvStatus,
		uploadFailureReason: uploadReason,
	}, slices.Clone(planDurInst.Buckets), slices.Clone(applyDurInst.Buckets), nil
}

func lookupDimensionSpec(cat *telemetry.Catalogue, instrument, key string) (telemetry.DimensionSpec, error) {
	inst, ok := cat.Lookup(instrument)
	if !ok {
		return telemetry.DimensionSpec{}, fmt.Errorf("rundetail: instrument %q missing from catalogue", instrument)
	}
	for _, d := range inst.Dimensions {
		if d.Key == key {
			return d, nil
		}
	}
	return telemetry.DimensionSpec{}, fmt.Errorf("rundetail: dimension %q missing from instrument %q", key, instrument)
}

// OnRunsChanged implements runs.ChangeObserver by queueing changed runs for
// bounded enrichment without performing blocking upstream HTTP reads inline.
func (c *Collector) OnRunsChanged(_ context.Context, org config.OrganizationConfig, changes []runs.ChangedRun) {
	if org.Name == "" || len(changes) == 0 {
		return
	}
	effectiveName := org.EffectiveName()
	st := c.getOrgState(effectiveName)
	if !st.enqueue(changes, c.maxQueueSize) {
		return
	}
	if c.onQueueActivity != nil {
		orgID := org.ID
		if orgID == "" {
			if inv, ok := c.lookupInventory(org); ok && inv.OrganizationID != "" {
				orgID = inv.OrganizationID
			}
		}
		if orgID == "" {
			st.metaMu.RLock()
			orgID = st.resolvedOrgID
			st.metaMu.RUnlock()
		}
		if orgID == "" {
			orgID = effectiveName
		}
		st.metaMu.RLock()
		host := st.resolvedHost
		st.metaMu.RUnlock()
		if host == "" {
			host = extractHost("", org.EffectiveAPIURL())
		}
		part := snapshot.PartitionKey{
			Product:        productName,
			Host:           host,
			OrganizationID: orgID,
			Collector:      collectorName,
			Scope:          telemetry.ScopeOrganization,
		}
		c.onQueueActivity(org, part)
	}
}

// PendingCount returns the number of queued changed runs awaiting enrichment
// for org.
func (c *Collector) PendingCount(org config.OrganizationConfig) int {
	effectiveName := org.EffectiveName()
	c.mu.Lock()
	st := c.orgState[effectiveName]
	c.mu.Unlock()
	if st == nil {
		return 0
	}
	return st.queueLen()
}

// EnrichChanges enqueues changes and immediately executes one bounded
// enrichment pass using client.
func (c *Collector) EnrichChanges(
	ctx context.Context,
	org config.OrganizationConfig,
	client *transport.Client,
	changes []runs.ChangedRun,
) (CollectResult, error) {
	if err := validateCollectInputs(org, client); err != nil {
		return CollectResult{}, err
	}
	if len(changes) > 0 {
		st := c.getOrgState(org.EffectiveName())
		st.enqueue(changes, c.maxQueueSize)
	}
	return c.CollectAt(ctx, org, client, c.clock().UTC(), c.interval)
}

// Collect drains up to MaxBatchPerTick queued changed runs for org using the
// collector's configured clock and interval.
func (c *Collector) Collect(ctx context.Context, org config.OrganizationConfig, client *transport.Client) (CollectResult, error) {
	return c.CollectAt(ctx, org, client, c.clock().UTC(), c.interval)
}

// CollectAt drains up to MaxBatchPerTick queued changed runs for org at
// collectedAt using interval for snapshot freshness tracking.
func (c *Collector) CollectAt(
	ctx context.Context,
	org config.OrganizationConfig,
	client *transport.Client,
	collectedAt time.Time,
	interval time.Duration,
) (CollectResult, error) {
	if err := validateCollectInputs(org, client); err != nil {
		return CollectResult{}, err
	}
	if collectedAt.IsZero() {
		collectedAt = c.clock().UTC()
	} else {
		collectedAt = collectedAt.UTC()
	}
	if interval <= 0 {
		interval = c.interval
	}

	effectiveName := org.EffectiveName()
	st := c.getOrgState(effectiveName)
	st.opMu.Lock()
	defer st.opMu.Unlock()

	var replayedLogs []otlp.LogEvent
	if st.pending != nil {
		baseRC, err := c.resolveOrgContext(org, client, st, nil)
		if err != nil {
			return CollectResult{}, scheduler.AsTransient(err)
		}
		basePartKey := snapshot.PartitionKey{
			Product:        productName,
			Host:           baseRC.host,
			OrganizationID: baseRC.orgID,
			Collector:      collectorName,
			Scope:          telemetry.ScopeOrganization,
		}
		replayedLogs, err = c.flushPendingBundle(ctx, st, basePartKey, interval, collectedAt, effectiveName)
		if err != nil {
			return CollectResult{}, err
		}
	}

	batch, deferred := st.dequeueBatch(c.maxBatchPerTick)
	rc, err := c.resolveOrgContext(org, client, st, batch)
	if err != nil {
		// No ID yet, so nothing safe to publish or label a failure with. Put
		// the dequeued runs back, ahead of newer work, and let the job retry.
		st.requeueFront(batch, c.maxQueueSize)
		return CollectResult{}, scheduler.AsTransient(err)
	}
	ranRecheck := false
	if len(batch) < c.maxBatchPerTick && st.hasDeniedRetained() && !collectedAt.Before(st.recheckAfter) {
		seenInBatch := make(map[string]struct{}, len(batch))
		for _, ch := range batch {
			seenInBatch[ch.Run.ID] = struct{}{}
		}
		recheckItems := st.popDeniedRecheck(c.maxBatchPerTick-len(batch), seenInBatch)
		if len(recheckItems) > 0 {
			ranRecheck = true
			batch = append(batch, recheckItems...)
		}
	}

	streamKey := StreamKey(rc.host, rc.orgID)
	partKey := snapshot.PartitionKey{
		Product:        productName,
		Host:           rc.host,
		OrganizationID: rc.orgID,
		Collector:      collectorName,
		Scope:          telemetry.ScopeOrganization,
	}

	if len(batch) == 0 {
		if st.degradedCoverage != "" && st.degradedCoverage != snapshot.CoverageHealthy {
			if err := c.writer.RecordFailure(partKey, st.degradedCoverage, interval, collectedAt, st.degradedErrMsg); err != nil {
				return CollectResult{}, fmt.Errorf("rundetail: record degraded partition for %q: %w", effectiveName, err)
			}
			return CollectResult{
				OrganizationName: org.Name,
				OrganizationID:   rc.orgID,
				CollectedAt:      collectedAt,
				Coverage:         st.degradedCoverage,
				DeferredRuns:     deferred,
				LogEvents:        replayedLogs,
			}, nil
		}
		if err := c.writer.Publish(snapshot.PartitionUpdate{
			Key:         partKey,
			Coverage:    snapshot.CoverageHealthy,
			CollectedAt: collectedAt,
			Interval:    interval,
			Complete:    true,
		}); err != nil {
			return CollectResult{}, fmt.Errorf("rundetail: publish empty partition for %q: %w", effectiveName, err)
		}
		return CollectResult{
			OrganizationName: org.Name,
			OrganizationID:   rc.orgID,
			CollectedAt:      collectedAt,
			Coverage:         snapshot.CoverageHealthy,
			DeferredRuns:     deferred,
			LogEvents:        replayedLogs,
		}, nil
	}

	// Enrich workspace/project IDs on the dequeued batch before building targets.
	for i := range batch {
		if batch[i].Run.OrganizationID == "" {
			batch[i].Run.OrganizationID = rc.orgID
		}
		if batch[i].Run.ProjectID == "" && batch[i].Run.WorkspaceID != "" && rc.projectByWorkspace != nil {
			batch[i].Run.ProjectID = rc.projectByWorkspace[batch[i].Run.WorkspaceID]
		}
	}

	outcome, fetchErr := c.fetchBatchEntities(ctx, st, streamKey, client, batch)
	if fetchErr != nil && ctx.Err() != nil {
		// Requeue the entire uncommitted batch on cancellation/deadline so no
		// already-fetched or unvisited runs are dropped before commit.
		st.requeueFront(batch, c.maxQueueSize)
		return CollectResult{}, fetchErr
	}

	// Commit only newly observed statuses and terminal states.
	metricsBundle, err := c.prepareObservationsAndCommit(
		st,
		streamKey,
		rc,
		outcome.plans,
		outcome.applies,
		outcome.configVersions,
		collectedAt,
	)
	if err != nil {
		st.requeueFront(batch, c.maxQueueSize)
		c.recordFailure(ctx, partKey, interval, collectedAt, err)
		return CollectResult{}, err
	}

	if hasPageCommitWork(metricsBundle.commit) && c.checkpoints != nil {
		if _, err := c.checkpoints.CommitPage(streamKey, metricsBundle.commit); err != nil {
			st.requeueFront(batch, c.maxQueueSize)
			c.recordFailure(ctx, partKey, interval, collectedAt, err)
			return CollectResult{}, fmt.Errorf("rundetail: commit checkpoint for %q: %w", effectiveName, err)
		}
	}
	st.markMemDedup(metricsBundle.dedupIDs)

	// Checkpoint commit succeeded, so retain unapplied deltas/logs and advance
	// queue/denied state BEFORE attempting ApplyDeltas/LogSink. That way an
	// ApplyDeltas or LogSink failure replays the exact committed bundle instead
	// of losing observations behind deduplication.
	if len(metricsBundle.deltas) > 0 || len(metricsBundle.logEvents) > 0 || len(metricsBundle.newFallbackAdmitted) > 0 {
		st.pending = &pendingBundle{
			deltas:              metricsBundle.deltas,
			logEvents:           metricsBundle.logEvents,
			newFallbackAdmitted: metricsBundle.newFallbackAdmitted,
		}
	}
	if len(outcome.failedRuns) > 0 {
		st.requeueFront(outcome.failedRuns, c.maxQueueSize)
		deferred = st.queueLen()
	}
	if len(outcome.deniedRuns) > 0 {
		st.retainDenied(outcome.deniedRuns, c.maxQueueSize)
	}
	c.pruneRecoveredDenied(st, streamKey, batch, outcome)

	coverage, complete, publishErr := c.resolveCoverage(outcome, st, ranRecheck)
	if coverage == snapshot.CoverageHealthy && !st.hasDeniedRetained() && len(outcome.failedRuns) == 0 {
		st.degradedCoverage = ""
		st.degradedErrMsg = ""
		st.recheckAfter = time.Time{}
	} else if coverage != snapshot.CoverageHealthy {
		st.degradedCoverage = coverage
		if outcome.deniedCount > 0 || outcome.absentCount > 0 {
			st.degradedErrMsg = fmt.Sprintf("rundetail: %d absent and %d denied entity reads", outcome.absentCount, outcome.deniedCount)
			st.recheckAfter = collectedAt.Add(c.capabilityRecheckInterval)
		} else if publishErr != nil {
			st.degradedErrMsg = publishErr.Error()
		}
	}

	flushedLogs, flushErr := c.flushPendingBundle(ctx, st, partKey, interval, collectedAt, effectiveName)
	if flushErr != nil {
		return CollectResult{}, flushErr
	}
	allLogs := combineLogEvents(replayedLogs, flushedLogs)

	if publishErr != nil {
		_ = c.writer.RecordFailure(partKey, coverage, interval, collectedAt, publishErr.Error())
		return CollectResult{
			OrganizationName:    org.Name,
			OrganizationID:      rc.orgID,
			CollectedAt:         collectedAt,
			Coverage:            coverage,
			ProcessedRuns:       len(batch) - len(outcome.failedRuns),
			DeferredRuns:        deferred,
			Plans:               outcome.plans,
			Applies:             outcome.applies,
			ConfigVersions:      outcome.configVersions,
			LogEvents:           allLogs,
			DeniedCount:         outcome.deniedCount,
			AbsentCount:         outcome.absentCount,
			TransientErrorCount: outcome.transientCount,
		}, publishErr
	}

	if !complete {
		errMsg := st.degradedErrMsg
		if errMsg == "" {
			errMsg = fmt.Sprintf("rundetail: %d absent and %d denied entity reads", outcome.absentCount, outcome.deniedCount)
		}
		if err := c.writer.RecordFailure(partKey, coverage, interval, collectedAt, errMsg); err != nil {
			return CollectResult{}, fmt.Errorf("rundetail: record failure for %q: %w", effectiveName, err)
		}
	} else {
		if err := c.writer.Publish(snapshot.PartitionUpdate{
			Key:         partKey,
			Coverage:    coverage,
			CollectedAt: collectedAt,
			Interval:    interval,
			Complete:    true,
		}); err != nil {
			return CollectResult{}, fmt.Errorf("rundetail: publish partition for %q: %w", effectiveName, err)
		}
	}

	return CollectResult{
		OrganizationName:    org.Name,
		OrganizationID:      rc.orgID,
		CollectedAt:         collectedAt,
		Coverage:            coverage,
		ProcessedRuns:       len(batch) - len(outcome.failedRuns),
		DeferredRuns:        deferred,
		Plans:               outcome.plans,
		Applies:             outcome.applies,
		ConfigVersions:      outcome.configVersions,
		LogEvents:           allLogs,
		DeniedCount:         outcome.deniedCount,
		AbsentCount:         outcome.absentCount,
		TransientErrorCount: outcome.transientCount,
	}, nil
}

// Job returns a ClassDetail scheduler.Job ready to register on scheduler.Scheduler.
func (c *Collector) Job(org config.OrganizationConfig, client *transport.Client, opts ...JobOption) scheduler.Job {
	jo := jobOptions{
		interval:                  c.interval,
		capabilityRecheckInterval: c.capabilityRecheckInterval,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&jo)
		}
	}

	orgID := org.ID
	if orgID == "" {
		if inv, ok := c.lookupInventory(org); ok && inv.OrganizationID != "" {
			orgID = inv.OrganizationID
		}
	}
	// Until the immutable ID is known the scheduler key falls back to the
	// configured name. That key is scheduler identity only: it is never
	// stored as the resolved ID, so nothing is published under it.
	knownID := orgID != ""
	orgID = scheduler.OrganizationPartitionID(orgID, org)
	origin := org.EffectiveAPIURL()
	if client != nil {
		origin = client.Origin()
	}
	host := extractHost(origin, org.EffectiveAPIURL())
	st := c.getOrgState(org.EffectiveName())
	st.metaMu.Lock()
	if knownID && st.resolvedOrgID == "" {
		st.resolvedOrgID = orgID
	}
	if st.resolvedHost == "" {
		st.resolvedHost = host
	}
	st.metaMu.Unlock()

	return scheduler.Job{
		Partition: snapshot.PartitionKey{
			Product:        productName,
			Host:           host,
			OrganizationID: orgID,
			Collector:      collectorName,
			Scope:          telemetry.ScopeOrganization,
		},
		Organization:              org.EffectiveName(),
		Principal:                 org.EffectivePrincipal(),
		Class:                     scheduler.ClassDetail,
		Interval:                  jo.interval,
		Timeout:                   jo.timeout,
		MaxJitter:                 jo.maxJitter,
		CapabilityRecheckInterval: jo.capabilityRecheckInterval,
		Run: func(ctx context.Context, rc scheduler.RunContext) error {
			now := c.clock().UTC()
			if rc.Clock != nil {
				now = rc.Clock.Now().UTC()
			}
			_, err := c.CollectAt(ctx, org, client, now, jo.interval)
			return err
		},
	}
}

type fetchTarget struct {
	kind entityKind
	id   string
	run  runs.RunRecord
	refs []int // indices into batch
}

type fetchBatchOutcome struct {
	plans             []PlanRecord
	applies           []ApplyRecord
	configVersions    []ConfigVersionRecord
	failedRuns        []runs.ChangedRun
	deniedRuns        []runs.ChangedRun
	attempted         int
	succeeded         int
	skippedTerminal   int
	deniedCount       int
	absentCount       int
	transientCount    int
	firstTransientErr error
}

func (c *Collector) fetchBatchEntities(
	ctx context.Context,
	st *orgRuntimeState,
	streamKey checkpoint.StreamKey,
	client *transport.Client,
	batch []runs.ChangedRun,
) (fetchBatchOutcome, error) {
	targets, targetOrder := collectUniqueTargets(batch)
	var out fetchBatchOutcome
	failedRunIdx := make(map[int]struct{})
	deniedRunIdx := make(map[int]struct{})

	for _, key := range targetOrder {
		if ctx.Err() != nil {
			for i := range batch {
				failedRunIdx[i] = struct{}{}
			}
			out.failedRuns = collectFailedRuns(batch, failedRunIdx)
			return out, ctx.Err()
		}

		tgt := targets[key]
		termID := terminalDedupID(tgt.kind, tgt.id)
		seenTerm, err := c.hasDedup(st, streamKey, termID)
		if err != nil {
			out.transientCount++
			if out.firstTransientErr == nil {
				out.firstTransientErr = err
			}
			for _, idx := range tgt.refs {
				failedRunIdx[idx] = struct{}{}
			}
			continue
		}
		if seenTerm {
			// Entity already reached a terminal state; skip needless re-fetch.
			out.skippedTerminal++
			continue
		}

		path, pathErr := pathForTarget(tgt.kind, tgt.id)
		if pathErr != nil {
			// Invalid ID or excluded route: never issue a request and never fabricate zeros.
			out.absentCount++
			continue
		}

		out.attempted++
		resp, err := client.GetJSONAPIResource(ctx, path)
		if err != nil {
			if ctx.Err() != nil {
				for i := range batch {
					failedRunIdx[i] = struct{}{}
				}
				out.failedRuns = collectFailedRuns(batch, failedRunIdx)
				return out, ctx.Err()
			}
			switch {
			case transport.IsDeniedOrHidden(err):
				out.deniedCount++
				for _, idx := range tgt.refs {
					deniedRunIdx[idx] = struct{}{}
				}
			case transport.IsAbsent(err):
				out.absentCount++
				for _, idx := range tgt.refs {
					deniedRunIdx[idx] = struct{}{}
				}
			default:
				out.transientCount++
				if out.firstTransientErr == nil {
					out.firstTransientErr = err
				}
				for _, idx := range tgt.refs {
					failedRunIdx[idx] = struct{}{}
				}
			}
			continue
		}

		switch tgt.kind {
		case entityPlan:
			rec, decErr := decodePlanResource(resp.Data, tgt.run, c.norm)
			if decErr != nil {
				out.transientCount++
				if out.firstTransientErr == nil {
					out.firstTransientErr = decErr
				}
				for _, idx := range tgt.refs {
					failedRunIdx[idx] = struct{}{}
				}
				continue
			}
			out.plans = append(out.plans, rec)
			out.succeeded++
		case entityApply:
			rec, decErr := decodeApplyResource(resp.Data, tgt.run, c.norm)
			if decErr != nil {
				out.transientCount++
				if out.firstTransientErr == nil {
					out.firstTransientErr = decErr
				}
				for _, idx := range tgt.refs {
					failedRunIdx[idx] = struct{}{}
				}
				continue
			}
			out.applies = append(out.applies, rec)
			out.succeeded++
		case entityConfigVersion:
			rec, decErr := decodeConfigVersionResource(resp.Data, tgt.run, c.norm)
			if decErr != nil {
				out.transientCount++
				if out.firstTransientErr == nil {
					out.firstTransientErr = decErr
				}
				for _, idx := range tgt.refs {
					failedRunIdx[idx] = struct{}{}
				}
				continue
			}
			out.configVersions = append(out.configVersions, rec)
			out.succeeded++
		}
	}

	for idx := range failedRunIdx {
		delete(deniedRunIdx, idx)
	}
	out.failedRuns = collectFailedRuns(batch, failedRunIdx)
	out.deniedRuns = collectFailedRuns(batch, deniedRunIdx)
	return out, nil
}

func collectUniqueTargets(batch []runs.ChangedRun) (map[string]*fetchTarget, []string) {
	targets := make(map[string]*fetchTarget)
	var order []string
	add := func(kind entityKind, id string, run runs.RunRecord, batchIdx int) {
		if id == "" {
			return
		}
		k := string(kind) + ":" + id
		if existing, ok := targets[k]; ok {
			existing.refs = append(existing.refs, batchIdx)
			if existing.run.ProjectID == "" && run.ProjectID != "" {
				existing.run.ProjectID = run.ProjectID
			}
			if existing.run.WorkspaceID == "" && run.WorkspaceID != "" {
				existing.run.WorkspaceID = run.WorkspaceID
			}
			return
		}
		targets[k] = &fetchTarget{
			kind: kind,
			id:   id,
			run:  run.Clone(),
			refs: []int{batchIdx},
		}
		order = append(order, k)
	}

	for i, ch := range batch {
		add(entityConfigVersion, ch.Run.ConfigurationVersionID, ch.Run, i)
		add(entityPlan, ch.Run.PlanID, ch.Run, i)
		add(entityApply, ch.Run.ApplyID, ch.Run, i)
	}
	slices.Sort(order)
	return targets, order
}

func collectFailedRuns(batch []runs.ChangedRun, idxSet map[int]struct{}) []runs.ChangedRun {
	if len(idxSet) == 0 {
		return nil
	}
	idxs := make([]int, 0, len(idxSet))
	for i := range idxSet {
		idxs = append(idxs, i)
	}
	slices.Sort(idxs)
	out := make([]runs.ChangedRun, 0, len(idxs))
	for _, i := range idxs {
		out = append(out, batch[i].Clone())
	}
	return out
}

func pathForTarget(kind entityKind, id string) (string, error) {
	switch kind {
	case entityPlan:
		return PlanPath(id)
	case entityApply:
		return ApplyPath(id)
	case entityConfigVersion:
		return ConfigVersionPath(id)
	default:
		return "", fmt.Errorf("%w: unsupported entity kind %q", ErrExcludedContentPath, kind)
	}
}

type preparedBundle struct {
	commit              checkpoint.PageCommit
	deltas              []telemetry.Observation
	logEvents           []otlp.LogEvent
	dedupIDs            []string
	newFallbackAdmitted []string
}

func (c *Collector) prepareObservationsAndCommit(
	st *orgRuntimeState,
	streamKey checkpoint.StreamKey,
	rc resolvedOrgContext,
	plans []PlanRecord,
	applies []ApplyRecord,
	cvs []ConfigVersionRecord,
	collectedAt time.Time,
) (preparedBundle, error) {
	var out preparedBundle

	admission, newAdmitted, err := c.resolveAdmission(st, rc, plans, applies, cvs)
	if err != nil {
		return preparedBundle{}, err
	}
	out.newFallbackAdmitted = newAdmitted

	wsPoints := make(map[string][]telemetry.EntityPoint)
	var orgOnlyObs []telemetry.Observation
	var histObs []telemetry.Observation

	addScopedCounter := func(instrument string, wsID, projID string, value float64, attrs ...telemetry.Attribute) {
		if wsID != "" {
			wsPoints[instrument] = append(wsPoints[instrument], telemetry.EntityPoint{
				OrganizationID: rc.orgID,
				ProjectID:      projID,
				EntityID:       wsID,
				Attributes:     attrs,
				Value:          value,
			})
			return
		}
		orgOnlyObs = append(orgOnlyObs, telemetry.NewCounter(
			instrument,
			telemetry.ScopeOrganization,
			rc.orgID,
			value,
			attrs...,
		).WithObservedAt(collectedAt))
	}

	for _, p := range plans {
		statusID := statusDedupID(entityPlan, p.ID, p.Status)
		seen, err := c.hasDedup(st, streamKey, statusID)
		if err != nil {
			return preparedBundle{}, err
		}
		if !seen {
			hasChangesVal := c.norm.hasChanges.Normalize(boolPtrString(p.HasChanges))
			attrs := []telemetry.Attribute{
				{Key: telemetry.AttrStatus, Value: p.Status},
				{Key: AttrHasChanges, Value: hasChangesVal},
			}
			addScopedCounter(MetricPlanCount, p.WorkspaceID, p.ProjectID, 1, attrs...)

			deltas := []checkpoint.CounterDelta{
				{Name: counterName(MetricPlanCount, p.Status, hasChangesVal), Delta: 1},
			}

			if p.Terminal {
				for _, cc := range resourceChangeCounts(p.ResourceAdditions, p.ResourceChanges, p.ResourceDestructions, p.ResourceImports) {
					addScopedCounter(
						MetricPlanResourceChanges,
						p.WorkspaceID,
						p.ProjectID,
						float64(cc.count),
						telemetry.Attribute{Key: AttrChangeType, Value: cc.changeType},
					)
					deltas = append(deltas, checkpoint.CounterDelta{
						Name:  counterName(MetricPlanResourceChanges, cc.changeType),
						Delta: cc.count,
					})
				}

				durStatus := c.norm.planDurationStatus.Normalize(p.Status)
				for _, sample := range durationSamples(p.Durations) {
					phase := c.norm.durationPhase.Normalize(sample.phase)
					hv, err := telemetry.NewHistogramValue(c.planDurationBuckets, sample.seconds)
					if err != nil {
						return preparedBundle{}, fmt.Errorf("rundetail: plan %q duration histogram: %w", p.ID, err)
					}
					histObs = append(histObs, telemetry.NewHistogram(
						MetricPlanDuration,
						telemetry.ScopeOrganization,
						rc.orgID,
						hv,
						telemetry.Attribute{Key: telemetry.AttrPhase, Value: phase},
						telemetry.Attribute{Key: telemetry.AttrStatus, Value: durStatus},
					).WithObservedAt(collectedAt))
				}
			}

			logEv := buildPlanLogEvent(statusID, p, collectedAt)
			out.logEvents = append(out.logEvents, logEv)
			var outbox *checkpoint.OutboxPayload
			if c.emitOutboxLogs {
				ob := logEventToOutbox(OutboxKindPlanStatus, logEv)
				outbox = &ob
			}
			out.commit.Events = append(out.commit.Events, checkpoint.EventRecord{
				ID:            statusID,
				SourceTime:    logEv.SourceTime,
				CounterDeltas: deltas,
				Outbox:        outbox,
			})
			out.dedupIDs = append(out.dedupIDs, statusID)
		}

		if p.Terminal {
			termID := terminalDedupID(entityPlan, p.ID)
			seenTerm, err := c.hasDedup(st, streamKey, termID)
			if err != nil {
				return preparedBundle{}, err
			}
			if !seenTerm {
				out.commit.DedupEntries = append(out.commit.DedupEntries, checkpoint.DedupEntry{
					ID:         termID,
					SourceTime: bestSourceTimestamp(p.StatusTimestamps, p.RawStatus, collectedAt),
				})
				out.dedupIDs = append(out.dedupIDs, termID)
			}
		}
	}

	for _, a := range applies {
		statusID := statusDedupID(entityApply, a.ID, a.Status)
		seen, err := c.hasDedup(st, streamKey, statusID)
		if err != nil {
			return preparedBundle{}, err
		}
		if !seen {
			addScopedCounter(
				MetricApplyCount,
				a.WorkspaceID,
				a.ProjectID,
				1,
				telemetry.Attribute{Key: telemetry.AttrStatus, Value: a.Status},
			)
			deltas := []checkpoint.CounterDelta{
				{Name: counterName(MetricApplyCount, a.Status), Delta: 1},
			}

			if a.Terminal {
				for _, cc := range resourceChangeCounts(a.ResourceAdditions, a.ResourceChanges, a.ResourceDestructions, a.ResourceImports) {
					addScopedCounter(
						MetricApplyResourceChanges,
						a.WorkspaceID,
						a.ProjectID,
						float64(cc.count),
						telemetry.Attribute{Key: AttrChangeType, Value: cc.changeType},
					)
					deltas = append(deltas, checkpoint.CounterDelta{
						Name:  counterName(MetricApplyResourceChanges, cc.changeType),
						Delta: cc.count,
					})
				}

				durStatus := c.norm.applyDurationStatus.Normalize(a.Status)
				for _, sample := range durationSamples(a.Durations) {
					phase := c.norm.durationPhase.Normalize(sample.phase)
					hv, err := telemetry.NewHistogramValue(c.applyDurationBuckets, sample.seconds)
					if err != nil {
						return preparedBundle{}, fmt.Errorf("rundetail: apply %q duration histogram: %w", a.ID, err)
					}
					histObs = append(histObs, telemetry.NewHistogram(
						MetricApplyDuration,
						telemetry.ScopeOrganization,
						rc.orgID,
						hv,
						telemetry.Attribute{Key: telemetry.AttrPhase, Value: phase},
						telemetry.Attribute{Key: telemetry.AttrStatus, Value: durStatus},
					).WithObservedAt(collectedAt))
				}
			}

			logEv := buildApplyLogEvent(statusID, a, collectedAt)
			out.logEvents = append(out.logEvents, logEv)
			var outbox *checkpoint.OutboxPayload
			if c.emitOutboxLogs {
				ob := logEventToOutbox(OutboxKindApplyStatus, logEv)
				outbox = &ob
			}
			out.commit.Events = append(out.commit.Events, checkpoint.EventRecord{
				ID:            statusID,
				SourceTime:    logEv.SourceTime,
				CounterDeltas: deltas,
				Outbox:        outbox,
			})
			out.dedupIDs = append(out.dedupIDs, statusID)
		}

		if a.Terminal {
			termID := terminalDedupID(entityApply, a.ID)
			seenTerm, err := c.hasDedup(st, streamKey, termID)
			if err != nil {
				return preparedBundle{}, err
			}
			if !seenTerm {
				out.commit.DedupEntries = append(out.commit.DedupEntries, checkpoint.DedupEntry{
					ID:         termID,
					SourceTime: bestSourceTimestamp(a.StatusTimestamps, a.RawStatus, collectedAt),
				})
				out.dedupIDs = append(out.dedupIDs, termID)
			}
		}
	}

	for _, cv := range cvs {
		statusID := statusDedupID(entityConfigVersion, cv.ID, cv.Status)
		seen, err := c.hasDedup(st, streamKey, statusID)
		if err != nil {
			return preparedBundle{}, err
		}
		if !seen {
			addScopedCounter(
				MetricConfigVersionCount,
				cv.WorkspaceID,
				cv.ProjectID,
				1,
				telemetry.Attribute{Key: AttrSource, Value: cv.Source},
				telemetry.Attribute{Key: telemetry.AttrStatus, Value: cv.Status},
			)
			deltas := []checkpoint.CounterDelta{
				{Name: counterName(MetricConfigVersionCount, cv.Source, cv.Status), Delta: 1},
			}

			if cv.IsUploadFailure {
				addScopedCounter(
					MetricConfigVersionUploadFailures,
					cv.WorkspaceID,
					cv.ProjectID,
					1,
					telemetry.Attribute{Key: AttrSource, Value: cv.Source},
					telemetry.Attribute{Key: AttrFailureReason, Value: cv.FailureReason},
				)
				deltas = append(deltas, checkpoint.CounterDelta{
					Name:  counterName(MetricConfigVersionUploadFailures, cv.Source, cv.FailureReason),
					Delta: 1,
				})
			}

			logEv := buildConfigVersionLogEvent(statusID, cv, collectedAt)
			out.logEvents = append(out.logEvents, logEv)
			var outbox *checkpoint.OutboxPayload
			if c.emitOutboxLogs {
				ob := logEventToOutbox(OutboxKindConfigVersionStatus, logEv)
				outbox = &ob
			}
			out.commit.Events = append(out.commit.Events, checkpoint.EventRecord{
				ID:            statusID,
				SourceTime:    logEv.SourceTime,
				CounterDeltas: deltas,
				Outbox:        outbox,
			})
			out.dedupIDs = append(out.dedupIDs, statusID)
		}

		if cv.Terminal {
			termID := terminalDedupID(entityConfigVersion, cv.ID)
			seenTerm, err := c.hasDedup(st, streamKey, termID)
			if err != nil {
				return preparedBundle{}, err
			}
			if !seenTerm {
				out.commit.DedupEntries = append(out.commit.DedupEntries, checkpoint.DedupEntry{
					ID:         termID,
					SourceTime: bestSourceTimestamp(cv.StatusTimestamps, cv.RawStatus, collectedAt),
				})
				out.dedupIDs = append(out.dedupIDs, termID)
			}
		}
	}

	// Build deterministic workspace rollups for every populated instrument.
	instruments := make([]string, 0, len(wsPoints))
	for inst := range wsPoints {
		instruments = append(instruments, inst)
	}
	slices.Sort(instruments)
	for _, inst := range instruments {
		obs, err := telemetry.BuildWorkspaceRollupsWithAdmission(
			c.catalogue,
			inst,
			admission,
			wsPoints[inst],
			collectedAt,
		)
		if err != nil {
			return preparedBundle{}, fmt.Errorf("rundetail: build rollups for %q: %w", inst, err)
		}
		out.deltas = append(out.deltas, obs...)
	}
	for _, obs := range orgOnlyObs {
		if err := c.catalogue.ValidateObservation(obs); err != nil {
			return preparedBundle{}, fmt.Errorf("rundetail: validate org observation: %w", err)
		}
		out.deltas = append(out.deltas, obs)
	}
	for _, obs := range histObs {
		if err := c.catalogue.ValidateObservation(obs); err != nil {
			return preparedBundle{}, fmt.Errorf("rundetail: validate histogram observation: %w", err)
		}
		out.deltas = append(out.deltas, obs)
	}

	return out, nil
}

type resourceChangeCount struct {
	changeType string
	count      uint64
}

func resourceChangeCounts(additions, changes, destructions, imports *int) []resourceChangeCount {
	var out []resourceChangeCount
	appendIfValid := func(changeType string, p *int) {
		if p != nil && *p >= 0 {
			out = append(out, resourceChangeCount{changeType: changeType, count: uint64(*p)})
		}
	}
	appendIfValid("addition", additions)
	appendIfValid("change", changes)
	appendIfValid("destruction", destructions)
	appendIfValid("import", imports)
	return out
}

func (c *Collector) flushPendingBundle(
	ctx context.Context,
	st *orgRuntimeState,
	partKey snapshot.PartitionKey,
	interval time.Duration,
	collectedAt time.Time,
	effectiveName string,
) ([]otlp.LogEvent, error) {
	if st.pending == nil {
		return nil, nil
	}
	if len(st.pending.deltas) > 0 {
		if err := c.writer.ApplyDeltas(st.pending.deltas...); err != nil {
			c.recordFailure(ctx, partKey, interval, collectedAt, err)
			return nil, fmt.Errorf("rundetail: apply deltas for %q: %w", effectiveName, err)
		}
		st.pending.deltas = nil
		for _, wsID := range st.pending.newFallbackAdmitted {
			if _, exists := st.fallbackAdmittedSet[wsID]; !exists {
				st.fallbackAdmittedSet[wsID] = struct{}{}
				st.fallbackAdmitted = append(st.fallbackAdmitted, wsID)
			}
		}
		st.pending.newFallbackAdmitted = nil
	}

	var delivered []otlp.LogEvent
	if len(st.pending.logEvents) > 0 {
		if c.logSink != nil {
			res, err := c.logSink.ExportLogs(ctx, st.pending.logEvents)
			if err != nil {
				c.recordFailure(ctx, partKey, interval, collectedAt, err)
				return nil, fmt.Errorf("rundetail: export logs for %q: %w", effectiveName, err)
			}
			if !res.Acknowledged() {
				ackErr := fmt.Errorf("rundetail: log sink did not acknowledge %d events (status=%s)", len(st.pending.logEvents), res.Status)
				c.recordFailure(ctx, partKey, interval, collectedAt, ackErr)
				return nil, ackErr
			}
		}
		delivered = st.pending.logEvents
		st.pending.logEvents = nil
	}
	st.pending = nil
	return delivered, nil
}

func combineLogEvents(a, b []otlp.LogEvent) []otlp.LogEvent {
	if len(a) == 0 {
		return b
	}
	if len(b) == 0 {
		return a
	}
	out := make([]otlp.LogEvent, 0, len(a)+len(b))
	out = append(out, a...)
	out = append(out, b...)
	return out
}

func (c *Collector) pruneRecoveredDenied(
	st *orgRuntimeState,
	streamKey checkpoint.StreamKey,
	batch []runs.ChangedRun,
	outcome fetchBatchOutcome,
) {
	if !st.hasDeniedRetained() {
		return
	}

	unresolvedRuns := make(map[string]struct{}, len(outcome.failedRuns)+len(outcome.deniedRuns))
	for _, ch := range outcome.failedRuns {
		unresolvedRuns[ch.Run.ID] = struct{}{}
	}
	for _, ch := range outcome.deniedRuns {
		unresolvedRuns[ch.Run.ID] = struct{}{}
	}
	resolvedBatchRuns := make(map[string]struct{}, len(batch))
	for _, ch := range batch {
		if _, bad := unresolvedRuns[ch.Run.ID]; !bad {
			resolvedBatchRuns[ch.Run.ID] = struct{}{}
		}
	}

	succeededEntities := make(map[string]struct{}, len(outcome.plans)+len(outcome.applies)+len(outcome.configVersions))
	for _, p := range outcome.plans {
		succeededEntities[string(entityPlan)+":"+p.ID] = struct{}{}
	}
	for _, a := range outcome.applies {
		succeededEntities[string(entityApply)+":"+a.ID] = struct{}{}
	}
	for _, cv := range outcome.configVersions {
		succeededEntities[string(entityConfigVersion)+":"+cv.ID] = struct{}{}
	}

	isResolvedEntity := func(kind entityKind, id string) bool {
		if id == "" {
			return true
		}
		if _, ok := succeededEntities[string(kind)+":"+id]; ok {
			return true
		}
		seenTerm, err := c.hasDedup(st, streamKey, terminalDedupID(kind, id))
		return err == nil && seenTerm
	}

	var remaining []string
	for _, id := range st.deniedOrder {
		ch, ok := st.deniedMap[id]
		if !ok {
			continue
		}
		if _, resolvedInBatch := resolvedBatchRuns[id]; resolvedInBatch {
			delete(st.deniedMap, id)
			continue
		}
		if isResolvedEntity(entityPlan, ch.Run.PlanID) &&
			isResolvedEntity(entityApply, ch.Run.ApplyID) &&
			isResolvedEntity(entityConfigVersion, ch.Run.ConfigurationVersionID) {
			delete(st.deniedMap, id)
			continue
		}
		remaining = append(remaining, id)
	}
	st.deniedOrder = remaining
}

func (c *Collector) resolveCoverage(outcome fetchBatchOutcome, st *orgRuntimeState, ranRecheck bool) (snapshot.Coverage, bool, error) {
	if outcome.transientCount > 0 {
		if outcome.succeeded > 0 {
			// Preserve partial progress on metrics while signaling transient retry.
			return snapshot.CoveragePartial, true, outcome.firstTransientErr
		}
		return snapshot.CoverageUnavailable, false, outcome.firstTransientErr
	}
	if outcome.succeeded == 0 {
		if outcome.deniedCount > 0 {
			return snapshot.CoverageDenied, false, nil
		}
		if outcome.absentCount > 0 {
			return snapshot.CoveragePartial, false, nil
		}
		if st.hasDeniedRetained() {
			if st.degradedCoverage != "" {
				return st.degradedCoverage, false, nil
			}
			return snapshot.CoveragePartial, false, nil
		}
		if ranRecheck || outcome.skippedTerminal > 0 {
			return snapshot.CoverageHealthy, true, nil
		}
		if st.degradedCoverage != "" && st.degradedCoverage != snapshot.CoverageHealthy {
			return st.degradedCoverage, false, nil
		}
		return snapshot.CoverageHealthy, true, nil
	}
	if outcome.deniedCount > 0 || outcome.absentCount > 0 || st.hasDeniedRetained() {
		return snapshot.CoveragePartial, true, nil
	}
	return snapshot.CoverageHealthy, true, nil
}

func (c *Collector) resolveAdmission(
	st *orgRuntimeState,
	rc resolvedOrgContext,
	plans []PlanRecord,
	applies []ApplyRecord,
	cvs []ConfigVersionRecord,
) (telemetry.AdmissionResult, []string, error) {
	if rc.hasInventory && rc.inventory.Admission.OrganizationID == rc.orgID {
		if err := rc.inventory.Admission.Validate(); err == nil {
			return rc.inventory.Admission, nil, nil
		}
	}

	limit := c.admitter.Limit()
	if limit == 0 {
		adm, err := c.admitter.Admit(rc.orgID, nil)
		if err != nil {
			return telemetry.AdmissionResult{}, nil, fmt.Errorf("rundetail: admit fallback workspaces: %w", err)
		}
		return adm, nil, nil
	}

	wsSet := make(map[string]struct{})
	for _, p := range plans {
		if p.WorkspaceID != "" {
			wsSet[p.WorkspaceID] = struct{}{}
		}
	}
	for _, a := range applies {
		if a.WorkspaceID != "" {
			wsSet[a.WorkspaceID] = struct{}{}
		}
	}
	for _, cv := range cvs {
		if cv.WorkspaceID != "" {
			wsSet[cv.WorkspaceID] = struct{}{}
		}
	}

	var newlyAdmitted []string
	if len(st.fallbackAdmitted) < limit {
		var unseen []string
		for id := range wsSet {
			if _, ok := st.fallbackAdmittedSet[id]; !ok {
				unseen = append(unseen, id)
			}
		}
		if len(unseen) > 0 {
			slices.Sort(unseen)
			remaining := limit - len(st.fallbackAdmitted)
			subAdmitter, err := telemetry.NewEntityAdmitter(remaining)
			if err != nil {
				return telemetry.AdmissionResult{}, nil, fmt.Errorf("rundetail: create fallback sub-admitter: %w", err)
			}
			subAdm, err := subAdmitter.Admit(rc.orgID, unseen)
			if err != nil {
				return telemetry.AdmissionResult{}, nil, fmt.Errorf("rundetail: admit new fallback workspaces: %w", err)
			}
			newlyAdmitted = subAdm.AdmittedIDs()
		}
	}

	combined := make([]string, 0, len(st.fallbackAdmitted)+len(newlyAdmitted))
	combined = append(combined, st.fallbackAdmitted...)
	combined = append(combined, newlyAdmitted...)
	adm, err := c.admitter.Admit(rc.orgID, combined)
	if err != nil {
		return telemetry.AdmissionResult{}, nil, fmt.Errorf("rundetail: admit fallback workspaces: %w", err)
	}
	return adm, newlyAdmitted, nil
}

type resolvedOrgContext struct {
	host               string
	orgID              string
	hasInventory       bool
	inventory          inventory.OrgInventory
	projectByWorkspace map[string]string
}

func (c *Collector) resolveOrgContext(
	org config.OrganizationConfig,
	client *transport.Client,
	st *orgRuntimeState,
	batch []runs.ChangedRun,
) (resolvedOrgContext, error) {
	host := extractHost(client.Origin(), org.EffectiveAPIURL())
	inv, hasInv := c.lookupInventory(org)

	orgID := org.ID
	if orgID == "" && hasInv && inv.OrganizationID != "" {
		orgID = inv.OrganizationID
	}
	if orgID == "" {
		for _, ch := range batch {
			if ch.Run.OrganizationID != "" {
				orgID = ch.Run.OrganizationID
				break
			}
		}
	}
	st.metaMu.RLock()
	prevOrgID := st.resolvedOrgID
	st.metaMu.RUnlock()
	if orgID == "" && prevOrgID != "" {
		orgID = prevOrgID
	}
	if orgID == "" {
		orgID, _ = orgid.Resolve("", "", c.inventory, org.EffectiveName(), org.Name)
	}
	if orgID == "" {
		return resolvedOrgContext{}, fmt.Errorf("rundetail: %w for %q", orgid.ErrUnknown, org.EffectiveName())
	}
	st.metaMu.Lock()
	st.resolvedOrgID = orgID
	st.resolvedHost = host
	st.metaMu.Unlock()

	var projByWS map[string]string
	if hasInv && len(inv.Workspaces) > 0 {
		projByWS = make(map[string]string, len(inv.Workspaces))
		for wsID, ws := range inv.Workspaces {
			if ws.ProjectID != "" {
				projByWS[wsID] = ws.ProjectID
			}
		}
	}

	return resolvedOrgContext{
		host:               host,
		orgID:              orgID,
		hasInventory:       hasInv,
		inventory:          inv,
		projectByWorkspace: projByWS,
	}, nil
}

func (c *Collector) lookupInventory(org config.OrganizationConfig) (inventory.OrgInventory, bool) {
	if c.inventory == nil {
		return inventory.OrgInventory{}, false
	}
	if snap, ok := c.inventory.Snapshot(org.EffectiveName()); ok {
		return snap, true
	}
	if org.Name != "" && org.Name != org.EffectiveName() {
		if snap, ok := c.inventory.Snapshot(org.Name); ok {
			return snap, true
		}
	}
	return inventory.OrgInventory{}, false
}

func (c *Collector) hasDedup(st *orgRuntimeState, streamKey checkpoint.StreamKey, id string) (bool, error) {
	if st.hasMemDedup(id) {
		return true, nil
	}
	if c.checkpoints == nil {
		return false, nil
	}
	seen, err := c.checkpoints.HasDedup(streamKey, id)
	if err != nil {
		return false, err
	}
	if seen {
		st.markMemDedup([]string{id})
	}
	return seen, nil
}

func (c *Collector) getOrgState(effectiveName string) *orgRuntimeState {
	c.mu.Lock()
	defer c.mu.Unlock()
	st := c.orgState[effectiveName]
	if st == nil {
		st = newOrgRuntimeState()
		c.orgState[effectiveName] = st
	}
	return st
}

func (c *Collector) recordFailure(
	ctx context.Context,
	key snapshot.PartitionKey,
	interval time.Duration,
	collectedAt time.Time,
	err error,
) {
	if errors.Is(err, context.Canceled) && ctx.Err() != nil {
		return
	}
	cov := snapshot.CoverageUnavailable
	if transport.IsDeniedOrHidden(err) {
		cov = snapshot.CoverageDenied
	}
	_ = c.writer.RecordFailure(key, cov, interval, collectedAt, err.Error())
}

// StreamKey returns the canonical checkpoint.StreamKey used by the rundetail
// collector for an API host and immutable organization ID.
func StreamKey(host, orgID string) checkpoint.StreamKey {
	return checkpoint.StreamKey{
		Product:      productName,
		Source:       host,
		Organization: orgID,
		Stream:       streamName,
	}
}

func terminalDedupID(kind entityKind, id string) string {
	return string(kind) + ":" + id + ":terminal"
}

func statusDedupID(kind entityKind, id, status string) string {
	return string(kind) + ":" + id + ":status:" + status
}

func counterName(parts ...string) string {
	if len(parts) == 0 {
		return ""
	}
	out := parts[0]
	for _, p := range parts[1:] {
		out += ":" + p
	}
	return out
}

func boolPtrString(p *bool) string {
	if p == nil {
		return telemetry.ValueUnknown
	}
	return strconv.FormatBool(*p)
}

func hasPageCommitWork(pc checkpoint.PageCommit) bool {
	return pc.Cursor != nil ||
		len(pc.Events) > 0 ||
		len(pc.DedupEntries) > 0 ||
		len(pc.CounterDeltas) > 0 ||
		len(pc.Outbox) > 0 ||
		len(pc.ActiveUpserts) > 0 ||
		len(pc.ActiveDeletes) > 0
}

func buildPlanLogEvent(eventID string, p PlanRecord, observedAt time.Time) otlp.LogEvent {
	attrs := map[string]string{
		"entity_type": "plan",
		"plan_id":     p.ID,
		"status":      p.Status,
	}
	if p.RunID != "" {
		attrs["run_id"] = p.RunID
	}
	if p.HasChanges != nil {
		attrs["has_changes"] = strconv.FormatBool(*p.HasChanges)
	}
	appendCountAttrs(attrs, p.ResourceAdditions, p.ResourceChanges, p.ResourceDestructions, p.ResourceImports)

	sev := otlp.SeverityInfo
	if p.Status == "errored" {
		sev = otlp.SeverityError
	}
	return otlp.LogEvent{
		EventID:        eventID,
		EventName:      "hcp.terraform.plan.status",
		SourceTime:     bestSourceTimestamp(p.StatusTimestamps, p.RawStatus, observedAt),
		ObservedTime:   observedAt.UTC(),
		OrganizationID: p.OrganizationID,
		ProjectID:      p.ProjectID,
		WorkspaceID:    p.WorkspaceID,
		Outcome:        p.Status,
		Action:         "plan_" + p.Status,
		Severity:       sev,
		Body:           "plan " + p.Status,
		Attributes:     attrs,
	}
}

func buildApplyLogEvent(eventID string, a ApplyRecord, observedAt time.Time) otlp.LogEvent {
	attrs := map[string]string{
		"entity_type": "apply",
		"apply_id":    a.ID,
		"status":      a.Status,
	}
	if a.RunID != "" {
		attrs["run_id"] = a.RunID
	}
	appendCountAttrs(attrs, a.ResourceAdditions, a.ResourceChanges, a.ResourceDestructions, a.ResourceImports)

	sev := otlp.SeverityInfo
	if a.Status == "errored" {
		sev = otlp.SeverityError
	}
	return otlp.LogEvent{
		EventID:        eventID,
		EventName:      "hcp.terraform.apply.status",
		SourceTime:     bestSourceTimestamp(a.StatusTimestamps, a.RawStatus, observedAt),
		ObservedTime:   observedAt.UTC(),
		OrganizationID: a.OrganizationID,
		ProjectID:      a.ProjectID,
		WorkspaceID:    a.WorkspaceID,
		Outcome:        a.Status,
		Action:         "apply_" + a.Status,
		Severity:       sev,
		Body:           "apply " + a.Status,
		Attributes:     attrs,
	}
}

func buildConfigVersionLogEvent(eventID string, cv ConfigVersionRecord, observedAt time.Time) otlp.LogEvent {
	attrs := map[string]string{
		"entity_type":              "configuration_version",
		"configuration_version_id": cv.ID,
		"status":                   cv.Status,
		"source":                   cv.Source,
	}
	if cv.RunID != "" {
		attrs["run_id"] = cv.RunID
	}
	if cv.Speculative != nil {
		attrs["speculative"] = strconv.FormatBool(*cv.Speculative)
	}
	if cv.AutoQueueRuns != nil {
		attrs["auto_queue_runs"] = strconv.FormatBool(*cv.AutoQueueRuns)
	}
	body := "configuration version " + cv.Status
	sev := otlp.SeverityInfo
	if cv.IsUploadFailure {
		attrs["failure_reason"] = cv.FailureReason
		body = "configuration version " + cv.Status + " (" + cv.FailureReason + ")"
		sev = otlp.SeverityError
	}

	return otlp.LogEvent{
		EventID:        eventID,
		EventName:      "hcp.terraform.configuration_version.status",
		SourceTime:     bestSourceTimestamp(cv.StatusTimestamps, cv.RawStatus, observedAt),
		ObservedTime:   observedAt.UTC(),
		OrganizationID: cv.OrganizationID,
		ProjectID:      cv.ProjectID,
		WorkspaceID:    cv.WorkspaceID,
		Outcome:        cv.Status,
		Action:         "configuration_version_" + cv.Status,
		Severity:       sev,
		Body:           body,
		Attributes:     attrs,
	}
}

func appendCountAttrs(attrs map[string]string, additions, changes, destructions, imports *int) {
	if additions != nil {
		attrs["resource_additions"] = strconv.Itoa(*additions)
	}
	if changes != nil {
		attrs["resource_changes"] = strconv.Itoa(*changes)
	}
	if destructions != nil {
		attrs["resource_destructions"] = strconv.Itoa(*destructions)
	}
	if imports != nil {
		attrs["resource_imports"] = strconv.Itoa(*imports)
	}
}

func logEventToOutbox(kind string, ev otlp.LogEvent) checkpoint.OutboxPayload {
	attrs := make(map[string]string, len(ev.Attributes)+4)
	maps.Copy(attrs, ev.Attributes)
	attrs[telemetry.AttrOrganizationID] = ev.OrganizationID
	if ev.ProjectID != "" {
		attrs[telemetry.AttrProjectID] = ev.ProjectID
	}
	if ev.WorkspaceID != "" {
		attrs[telemetry.AttrWorkspaceID] = ev.WorkspaceID
	}
	if ev.Outcome != "" {
		attrs[telemetry.AttrOutcome] = ev.Outcome
	}
	return checkpoint.OutboxPayload{
		EventID:      ev.EventID,
		Kind:         kind,
		SourceTime:   ev.SourceTime,
		ObservedTime: ev.ObservedTime,
		Attributes:   attrs,
	}
}

func validateCollectInputs(org config.OrganizationConfig, client *transport.Client) error {
	if client == nil {
		return fmt.Errorf("rundetail: transport client must not be nil")
	}
	if org.Name == "" {
		return fmt.Errorf("rundetail: organization name must not be empty")
	}
	return nil
}

func extractHost(origin, fallbackURL string) string {
	for _, raw := range []string{origin, fallbackURL} {
		if raw == "" {
			continue
		}
		if u, err := url.Parse(raw); err == nil && u.Host != "" {
			return u.Host
		}
	}
	return "unknown"
}

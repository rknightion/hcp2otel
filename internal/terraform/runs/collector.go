package runs

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/rknightion/hcp2otel/internal/checkpoint"
	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

const (
	productName   = "terraform"
	collectorName = "runs"
	streamName    = "runs"
)

var errStopScan = errors.New("runs: stop pagination")

type activeRunMeta struct {
	WorkspaceID            string    `json:"workspace_id,omitempty"`
	ProjectID              string    `json:"project_id,omitempty"`
	Status                 string    `json:"status,omitempty"`
	Phase                  string    `json:"phase,omitempty"`
	Operation              string    `json:"operation,omitempty"`
	Source                 string    `json:"source,omitempty"`
	CreatedAt              time.Time `json:"created_at,omitempty"`
	StatusAt               time.Time `json:"status_at,omitempty"`
	AbsentCount            int       `json:"absent_count,omitempty"`
	FirstAbsentAt          time.Time `json:"first_absent_at,omitempty"`
	LastReconcileAttemptAt time.Time `json:"last_reconcile_attempt_at,omitempty"`
}

type scanContinuation struct {
	WindowCutoff    time.Time `json:"window_cutoff"`
	TargetHighWater time.Time `json:"target_high_water,omitempty"`
	ResumePage      int       `json:"resume_page"`
}

type pendingMetricDelta struct {
	Instrument     string                    `json:"instrument"`
	Scope          telemetry.Scope           `json:"scope"`
	OrganizationID string                    `json:"organization_id"`
	ProjectID      string                    `json:"project_id,omitempty"`
	WorkspaceID    string                    `json:"workspace_id,omitempty"`
	Attributes     []telemetry.Attribute     `json:"attributes,omitempty"`
	Value          float64                   `json:"value,omitempty"`
	Histogram      *telemetry.HistogramValue `json:"histogram,omitempty"`
	ObservedAt     time.Time                 `json:"observed_at,omitempty"`
}

type counterRetainer interface {
	RetainCounters(organizationID, instrument string, keep func(obs telemetry.Observation) bool) int
}

type orgRuntimeState struct {
	opMu              sync.Mutex
	resolvedOrgID     string
	orgRunsDeniedAt   time.Time
	orgRunsRetryAfter time.Time
	fallbackCursor    int
	lastFullCoverage  snapshot.Coverage
	appliedMetricSeqs map[uint64]struct{}

	activeMu     sync.RWMutex
	activeLatest *ActiveSnapshot
}

// Collector incrementally scans HCP Terraform organization runs, reconciles
// persisted unfinished runs directly across ticks and restarts, falls back to
// bounded workspace scans when organization run listing is denied, and
// publishes active gauges alongside exact once-only completed counters and
// strictly source-timestamped phase duration histograms.
type Collector struct {
	writer                       snapshot.Writer
	checkpoints                  *checkpoint.Store
	inventory                    inventory.Provider
	catalogue                    *telemetry.Catalogue
	admitter                     *telemetry.EntityAdmitter
	norm                         enumNormalizers
	durationBuckets              []float64
	interval                     time.Duration
	initialLookback              time.Duration
	overlap                      time.Duration
	capabilityRecheckInterval    time.Duration
	pageSize                     int
	maxOrgRunPages               int
	maxFallbackWorkspacesPerTick int
	maxFallbackPagesPerWorkspace int
	maxActiveReconcilePerTick    int
	absentGraceCount             int
	emitTransitionLogs           bool
	commitMetricDeltas           func(streamKey checkpoint.StreamKey, seqs []uint64, deltas []telemetry.Observation) error
	clock                        func() time.Time

	mu        sync.RWMutex
	orgState  map[string]*orgRuntimeState
	observers []ChangeObserver
}

// NewCollector constructs a validated runs Collector.
func NewCollector(cfg Config) (*Collector, error) {
	if cfg.Writer == nil {
		return nil, fmt.Errorf("runs: snapshot writer must not be nil")
	}
	if cfg.Checkpoints == nil {
		return nil, fmt.Errorf("runs: checkpoint store must not be nil")
	}
	cat := cfg.Catalogue
	if cat == nil {
		cat = telemetry.DefaultCatalogue()
	}

	norm, durationBuckets, err := loadCatalogueSpecs(cat)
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
			return nil, fmt.Errorf("runs: workspace admitter: %w", err)
		}
	}

	interval := cfg.Interval
	if interval <= 0 {
		interval = config.DefaultRunsInterval
	}
	initialLookback := cfg.InitialLookback
	if initialLookback <= 0 {
		initialLookback = config.DefaultRunsInitialLookback
	}
	overlap := config.DefaultRunsOverlap
	if cfg.Overlap != nil {
		if *cfg.Overlap < 0 {
			return nil, fmt.Errorf("runs: overlap must be >= 0, got %v", *cfg.Overlap)
		}
		overlap = *cfg.Overlap
	}
	recheck := cfg.CapabilityRecheckInterval
	if recheck <= 0 {
		recheck = scheduler.DefaultCapabilityRecheckInterval
	}
	if cfg.PageSize < 0 || cfg.PageSize > 100 {
		return nil, fmt.Errorf("runs: page size must be between 0 and 100, got %d", cfg.PageSize)
	}
	maxOrgPages := cfg.MaxOrgRunPages
	if maxOrgPages <= 0 {
		maxOrgPages = DefaultMaxOrgRunPages
	}
	maxFallbackWS := cfg.MaxFallbackWorkspacesPerTick
	if maxFallbackWS <= 0 {
		maxFallbackWS = DefaultMaxFallbackWorkspacesPerTick
	}
	maxFallbackPages := cfg.MaxFallbackPagesPerWorkspace
	if maxFallbackPages <= 0 {
		maxFallbackPages = DefaultMaxFallbackPagesPerWorkspace
	}
	maxActiveReconcile := cfg.MaxActiveReconcilePerTick
	if maxActiveReconcile <= 0 {
		maxActiveReconcile = DefaultMaxActiveReconcilePerTick
	}
	absentGrace := cfg.AbsentGraceCount
	if absentGrace <= 0 {
		absentGrace = DefaultAbsentGraceCount
	}
	emitLogs := true
	if cfg.EmitTransitionLogs != nil {
		emitLogs = *cfg.EmitTransitionLogs
	}
	clk := cfg.Clock
	if clk == nil {
		clk = time.Now
	}

	observers := make([]ChangeObserver, 0, len(cfg.Observers))
	for _, obs := range cfg.Observers {
		if obs != nil {
			observers = append(observers, obs)
		}
	}

	return &Collector{
		writer:                       cfg.Writer,
		checkpoints:                  cfg.Checkpoints,
		inventory:                    cfg.Inventory,
		catalogue:                    cat,
		admitter:                     admitter,
		norm:                         norm,
		durationBuckets:              durationBuckets,
		interval:                     interval,
		initialLookback:              initialLookback,
		overlap:                      overlap,
		capabilityRecheckInterval:    recheck,
		pageSize:                     cfg.PageSize,
		maxOrgRunPages:               maxOrgPages,
		maxFallbackWorkspacesPerTick: maxFallbackWS,
		maxFallbackPagesPerWorkspace: maxFallbackPages,
		maxActiveReconcilePerTick:    maxActiveReconcile,
		absentGraceCount:             absentGrace,
		emitTransitionLogs:           emitLogs,
		commitMetricDeltas:           cfg.CommitMetricDeltas,
		clock:                        clk,
		orgState:                     make(map[string]*orgRuntimeState),
		observers:                    observers,
	}, nil
}

func loadCatalogueSpecs(cat *telemetry.Catalogue) (enumNormalizers, []float64, error) {
	activePhase, err := lookupDimensionSpec(cat, telemetry.MetricRunActive, telemetry.AttrPhase)
	if err != nil {
		return enumNormalizers{}, nil, err
	}
	outcome, err := lookupDimensionSpec(cat, telemetry.MetricRunCompleted, telemetry.AttrOutcome)
	if err != nil {
		return enumNormalizers{}, nil, err
	}
	operation, err := lookupDimensionSpec(cat, telemetry.MetricRunCompleted, telemetry.AttrOperation)
	if err != nil {
		return enumNormalizers{}, nil, err
	}
	durationPhase, err := lookupDimensionSpec(cat, telemetry.MetricRunDuration, telemetry.AttrPhase)
	if err != nil {
		return enumNormalizers{}, nil, err
	}
	durationOutcome, err := lookupDimensionSpec(cat, telemetry.MetricRunDuration, telemetry.AttrOutcome)
	if err != nil {
		return enumNormalizers{}, nil, err
	}
	createdSource, err := lookupDimensionSpec(cat, telemetry.MetricRunCreated, telemetry.AttrSource)
	if err != nil {
		return enumNormalizers{}, nil, err
	}
	createdOperation, err := lookupDimensionSpec(cat, telemetry.MetricRunCreated, telemetry.AttrOperation)
	if err != nil {
		return enumNormalizers{}, nil, err
	}
	durInst, ok := cat.Lookup(telemetry.MetricRunDuration)
	if !ok {
		return enumNormalizers{}, nil, fmt.Errorf("runs: instrument %q missing from catalogue", telemetry.MetricRunDuration)
	}
	return enumNormalizers{
		activePhase:      activePhase,
		outcome:          outcome,
		operation:        operation,
		durationPhase:    durationPhase,
		durationOutcome:  durationOutcome,
		createdSource:    createdSource,
		createdOperation: createdOperation,
	}, slices.Clone(durInst.Buckets), nil
}

func lookupDimensionSpec(cat *telemetry.Catalogue, instrument, key string) (telemetry.DimensionSpec, error) {
	inst, ok := cat.Lookup(instrument)
	if !ok {
		return telemetry.DimensionSpec{}, fmt.Errorf("runs: instrument %q missing from catalogue", instrument)
	}
	for _, d := range inst.Dimensions {
		if d.Key == key {
			return d, nil
		}
	}
	return telemetry.DimensionSpec{}, fmt.Errorf("runs: dimension %q missing from instrument %q", key, instrument)
}

// RegisterObserver registers a Wave 6 ChangeObserver to receive batches of
// newly observed run transitions and completions after durable commit.
func (c *Collector) RegisterObserver(obs ChangeObserver) {
	if obs == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.observers = append(c.observers, obs)
}

// Collect performs an incremental run scan and active-run reconciliation for
// org using the collector's configured clock and interval.
func (c *Collector) Collect(ctx context.Context, org config.OrganizationConfig, client *transport.Client) (CollectResult, error) {
	return c.CollectAt(ctx, org, client, c.clock().UTC(), c.interval)
}

// CollectAt performs an incremental run scan and active-run reconciliation for
// org at collectedAt using interval for snapshot freshness tracking.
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
	collectedAt = c.normalizeTime(collectedAt)
	if interval <= 0 {
		interval = c.interval
	}

	effectiveName := org.EffectiveName()
	st := c.getOrgState(effectiveName)
	st.opMu.Lock()
	defer st.opMu.Unlock()

	rc, err := c.resolveOrgContext(ctx, org, client, st)
	if err != nil {
		// No immutable ID could be resolved, so there is no safe partition to
		// record under: the configured name is not an ID. The returned error
		// keeps the job failing on /status.
		return CollectResult{}, err
	}
	streamKey := c.streamKey(rc.host, rc.orgID)
	partKey := c.partitionKey(rc.host, rc.orgID)

	if err := c.drainPendingMetricDeltas(streamKey, st); err != nil {
		c.recordFailure(ctx, partKey, interval, collectedAt, err)
		return CollectResult{}, fmt.Errorf("runs: replay pending metric deltas for %q: %w", effectiveName, err)
	}

	cursor, hasCursor, err := c.checkpoints.Cursor(streamKey)
	if err != nil {
		c.recordFailure(ctx, partKey, interval, collectedAt, err)
		return CollectResult{}, fmt.Errorf("runs: read cursor for %q: %w", effectiveName, err)
	}
	persistedActive, err := c.checkpoints.ActiveEntities(streamKey)
	if err != nil {
		c.recordFailure(ctx, partKey, interval, collectedAt, err)
		return CollectResult{}, fmt.Errorf("runs: read active runs for %q: %w", effectiveName, err)
	}

	activeCont, hasCont := decodeScanContinuation(cursor.Token)
	cutoff := c.scanCutoff(cursor, hasCursor, collectedAt)
	if hasCont {
		cutoff = activeCont.WindowCutoff.UTC()
	}

	orgScan, err := c.scanOrganizationRuns(ctx, org, rc, st, client, cutoff, collectedAt, activeCont, hasCont)
	if err != nil && !orgScan.denied {
		c.recordFailure(ctx, partKey, interval, collectedAt, err)
		return CollectResult{}, err
	}

	observed := orgScan.runs
	if observed == nil {
		observed = make(map[string]RunRecord)
	}
	maxCreatedAt := orgScan.maxCreatedAt
	scanHorizon := orgScan.scanHorizon
	scanComplete := orgScan.complete
	partial := orgScan.partial
	nextCont := orgScan.nextContinuation
	usedFallback := false

	if orgScan.denied {
		usedFallback = true
		nextCont = nil
		scanHorizon = collectedAt
		fb, fbErr := c.scanWorkspaceFallback(ctx, org, rc, st, client, cutoff)
		if fbErr != nil {
			// If org-runs is denied and we have no visible workspaces (and no
			// persisted active runs to reconcile), report denied coverage.
			if errors.Is(fbErr, errNoFallbackWorkspaces) && len(persistedActive) == 0 {
				deniedErr := orgScan.deniedErr
				if deniedErr == nil {
					deniedErr = &transport.Error{
						Class:   transport.ClassDenied,
						Message: fmt.Sprintf("organization %q runs list denied and no visible workspaces for fallback", org.Name),
					}
				}
				c.recordFailure(ctx, partKey, interval, collectedAt, deniedErr)
				return CollectResult{}, deniedErr
			}
			if !errors.Is(fbErr, errNoFallbackWorkspaces) {
				c.recordFailure(ctx, partKey, interval, collectedAt, fbErr)
				return CollectResult{}, fbErr
			}
		} else {
			for id, rec := range fb.runs {
				observed[id] = preferRunRecord(observed[id], rec)
			}
			if fb.maxCreatedAt.After(maxCreatedAt) {
				maxCreatedAt = fb.maxCreatedAt
			}
			scanComplete = fb.complete
		}
		partial = true
	}

	recOutcome, err := c.reconcilePersistedActiveRuns(ctx, org, rc, client, persistedActive, observed, collectedAt)
	if err != nil {
		c.recordFailure(ctx, partKey, interval, collectedAt, err)
		return CollectResult{}, err
	}
	if recOutcome.partial {
		partial = true
	}

	coverage := snapshot.CoverageHealthy
	if partial {
		coverage = snapshot.CoveragePartial
	}

	res, err := c.commitAndPublish(ctx, commitInput{
		org:              org,
		rc:               rc,
		st:               st,
		streamKey:        streamKey,
		partKey:          partKey,
		cursor:           cursor,
		hasCursor:        hasCursor,
		cutoff:           cutoff,
		collectedAt:      collectedAt,
		interval:         interval,
		coverage:         coverage,
		usedFallback:     usedFallback,
		advanceCursor:    scanComplete,
		nextContinuation: nextCont,
		maxCreatedAt:     maxCreatedAt,
		scanHorizon:      scanHorizon,
		observed:         observed,
		persistedActive:  persistedActive,
		retainedActive:   recOutcome.retained,
		absentDeletes:    recOutcome.absentDeletes,
		forceEligible:    false,
	})
	if err != nil {
		return CollectResult{}, err
	}

	if org.ID == "" && effectiveName != rc.orgID {
		c.writer.RemovePartition(c.partitionKey(rc.host, effectiveName))
	}

	st.lastFullCoverage = coverage
	c.notifyObservers(ctx, org, res.ChangedRuns)
	return res, nil
}

// ReconcileRun performs a bounded direct reconciliation for a single run ID
// (for example triggered by a webhook delivery hint in #19). It shares the same
// checkpoint deduplication, active-run state, and observer pipeline without
// advancing the organization creation high-water mark.
func (c *Collector) ReconcileRun(
	ctx context.Context,
	org config.OrganizationConfig,
	client *transport.Client,
	runID string,
) (CollectResult, error) {
	if err := validateCollectInputs(org, client); err != nil {
		return CollectResult{}, err
	}
	escapedRunID, err := transport.EscapePathSegment(runID)
	if err != nil {
		return CollectResult{}, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("invalid run id %q: %v", runID, err),
			Cause:   err,
		}
	}

	collectedAt := c.clock().UTC()
	effectiveName := org.EffectiveName()
	st := c.getOrgState(effectiveName)
	st.opMu.Lock()
	defer st.opMu.Unlock()

	rc, err := c.resolveOrgContext(ctx, org, client, st)
	if err != nil {
		return CollectResult{}, err
	}
	streamKey := c.streamKey(rc.host, rc.orgID)
	partKey := c.partitionKey(rc.host, rc.orgID)

	if err := c.drainPendingMetricDeltas(streamKey, st); err != nil {
		return CollectResult{}, fmt.Errorf("runs: replay pending metric deltas for %q: %w", effectiveName, err)
	}

	cursor, hasCursor, err := c.checkpoints.Cursor(streamKey)
	if err != nil {
		return CollectResult{}, fmt.Errorf("runs: read cursor for %q: %w", effectiveName, err)
	}
	persistedActive, err := c.checkpoints.ActiveEntities(streamKey)
	if err != nil {
		return CollectResult{}, fmt.Errorf("runs: read active runs for %q: %w", effectiveName, err)
	}

	resp, err := client.GetJSONAPIResource(ctx, "/api/v2/runs/"+escapedRunID)
	if err != nil {
		return CollectResult{}, fmt.Errorf("runs: reconcile run %q: %w", runID, err)
	}
	rec, err := decodeRunResource(resp.Data, rc.orgID, org.Name, rc.projectByWorkspace, c.norm)
	if err != nil {
		return CollectResult{}, err
	}

	observed := map[string]RunRecord{rec.ID: rec}
	retained := retainOtherActive(persistedActive, observed)

	coverage := st.lastFullCoverage
	if !coverage.IsValid() || coverage == "" {
		coverage = snapshot.CoveragePartial
	}

	res, err := c.commitAndPublish(ctx, commitInput{
		org:             org,
		rc:              rc,
		st:              st,
		streamKey:       streamKey,
		partKey:         partKey,
		cursor:          cursor,
		hasCursor:       hasCursor,
		cutoff:          time.Time{},
		collectedAt:     collectedAt,
		interval:        c.interval,
		coverage:        coverage,
		usedFallback:    false,
		advanceCursor:   false,
		observed:        observed,
		persistedActive: persistedActive,
		retainedActive:  retained,
		forceEligible:   true,
	})
	if err != nil {
		return CollectResult{}, err
	}

	c.notifyObservers(ctx, org, res.ChangedRuns)
	return res, nil
}

// ReconcileWorkspace performs a bounded per-workspace run poll (for example
// triggered by a webhook delivery hint in #19). It updates active runs, counts
// eligible terminal runs once, and notifies observers without advancing the
// organization creation high-water mark.
func (c *Collector) ReconcileWorkspace(
	ctx context.Context,
	org config.OrganizationConfig,
	client *transport.Client,
	workspaceID string,
) (CollectResult, error) {
	if err := validateCollectInputs(org, client); err != nil {
		return CollectResult{}, err
	}
	if _, err := transport.EscapePathSegment(workspaceID); err != nil {
		return CollectResult{}, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("invalid workspace id %q: %v", workspaceID, err),
			Cause:   err,
		}
	}

	collectedAt := c.clock().UTC()
	effectiveName := org.EffectiveName()
	st := c.getOrgState(effectiveName)
	st.opMu.Lock()
	defer st.opMu.Unlock()

	rc, err := c.resolveOrgContext(ctx, org, client, st)
	if err != nil {
		return CollectResult{}, err
	}
	streamKey := c.streamKey(rc.host, rc.orgID)
	partKey := c.partitionKey(rc.host, rc.orgID)

	if err := c.drainPendingMetricDeltas(streamKey, st); err != nil {
		return CollectResult{}, fmt.Errorf("runs: replay pending metric deltas for %q: %w", effectiveName, err)
	}

	cursor, hasCursor, err := c.checkpoints.Cursor(streamKey)
	if err != nil {
		return CollectResult{}, fmt.Errorf("runs: read cursor for %q: %w", effectiveName, err)
	}
	persistedActive, err := c.checkpoints.ActiveEntities(streamKey)
	if err != nil {
		return CollectResult{}, fmt.Errorf("runs: read active runs for %q: %w", effectiveName, err)
	}

	cutoff := c.scanCutoff(cursor, hasCursor, collectedAt)
	if activeCont, hasCont := decodeScanContinuation(cursor.Token); hasCont {
		cutoff = activeCont.WindowCutoff.UTC()
	}
	wsRuns, _, _, err := c.scanWorkspaceRuns(
		ctx,
		rc.orgID,
		org.Name,
		workspaceID,
		rc.projectByWorkspace,
		client,
		cutoff,
		c.maxFallbackPagesPerWorkspace,
	)
	if err != nil {
		return CollectResult{}, err
	}

	retained := retainOtherActive(persistedActive, wsRuns)

	coverage := st.lastFullCoverage
	if !coverage.IsValid() || coverage == "" {
		coverage = snapshot.CoveragePartial
	}

	res, err := c.commitAndPublish(ctx, commitInput{
		org:             org,
		rc:              rc,
		st:              st,
		streamKey:       streamKey,
		partKey:         partKey,
		cursor:          cursor,
		hasCursor:       hasCursor,
		cutoff:          cutoff,
		collectedAt:     collectedAt,
		interval:        c.interval,
		coverage:        coverage,
		usedFallback:    false,
		advanceCursor:   false,
		observed:        wsRuns,
		persistedActive: persistedActive,
		retainedActive:  retained,
		forceEligible:   false,
	})
	if err != nil {
		return CollectResult{}, err
	}

	c.notifyObservers(ctx, org, res.ChangedRuns)
	return res, nil
}

// Job returns a ClassEvent scheduler.Job ready to register on scheduler.Scheduler.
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
	orgID = scheduler.OrganizationPartitionID(orgID, org)
	origin := org.EffectiveAPIURL()
	if client != nil {
		origin = client.Origin()
	}

	return scheduler.Job{
		Partition: snapshot.PartitionKey{
			Product:        productName,
			Host:           extractHost(origin, org.EffectiveAPIURL()),
			OrganizationID: orgID,
			Collector:      collectorName,
			Scope:          telemetry.ScopeOrganization,
		},
		Organization:              org.EffectiveName(),
		Principal:                 org.EffectivePrincipal(),
		Class:                     scheduler.ClassEvent,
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

type resolvedOrgContext struct {
	host               string
	orgID              string
	hasInventory       bool
	inventory          inventory.OrgInventory
	projectByWorkspace map[string]string
}

type organizationMetaAttributes struct {
	ExternalID string `json:"external-id"`
}

func (c *Collector) resolveOrgContext(
	ctx context.Context,
	org config.OrganizationConfig,
	client *transport.Client,
	st *orgRuntimeState,
) (resolvedOrgContext, error) {
	host := extractHost(client.Origin(), org.EffectiveAPIURL())
	inv, hasInv := c.lookupInventory(org)

	orgID := org.ID
	if orgID != "" && hasInv && inv.OrganizationID != "" && orgID != inv.OrganizationID {
		return resolvedOrgContext{}, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("configured organization id %q does not match inventory organization id %q", orgID, inv.OrganizationID),
		}
	}
	if orgID == "" && hasInv && inv.OrganizationID != "" {
		orgID = inv.OrganizationID
	}
	if orgID == "" && st.resolvedOrgID != "" {
		orgID = st.resolvedOrgID
	}
	if orgID == "" {
		fetchedID, err := c.fetchOrganizationID(ctx, org, client)
		if err != nil {
			return resolvedOrgContext{}, err
		}
		orgID = fetchedID
	}
	st.resolvedOrgID = orgID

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

func (c *Collector) fetchOrganizationID(
	ctx context.Context,
	org config.OrganizationConfig,
	client *transport.Client,
) (string, error) {
	escapedOrg, err := transport.EscapePathSegment(org.Name)
	if err != nil {
		return "", &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("invalid organization name %q: %v", org.Name, err),
			Cause:   err,
		}
	}
	res, err := client.GetJSONAPIResource(
		ctx,
		"/api/v2/organizations/"+escapedOrg,
		transport.WithNotFoundAsHidden(),
	)
	if err != nil {
		return "", fmt.Errorf("runs: resolve organization id for %q: %w", org.Name, err)
	}
	var attrs organizationMetaAttributes
	if err := res.Data.DecodeAttributes(&attrs); err != nil {
		return "", &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("decode organization %q attributes", org.Name),
			Cause:   err,
		}
	}
	orgID := strings.TrimSpace(attrs.ExternalID)
	if orgID == "" {
		orgID = strings.TrimSpace(res.Data.ID)
	}
	if orgID == "" {
		return "", &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("organization %q metadata response missing identifier", org.Name),
		}
	}
	return orgID, nil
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

func (c *Collector) scanCutoff(cursor checkpoint.Cursor, hasCursor bool, collectedAt time.Time) time.Time {
	if hasCursor && !cursor.HighWaterMark.IsZero() {
		return cursor.HighWaterMark.UTC().Add(-c.overlap)
	}
	return collectedAt.UTC().Add(-c.initialLookback)
}

type orgScanOutcome struct {
	runs             map[string]RunRecord
	maxCreatedAt     time.Time
	scanHorizon      time.Time
	complete         bool
	partial          bool
	denied           bool
	deniedErr        error
	nextContinuation *scanContinuation
}

func (c *Collector) scanOrganizationRuns(
	ctx context.Context,
	org config.OrganizationConfig,
	rc resolvedOrgContext,
	st *orgRuntimeState,
	client *transport.Client,
	cutoff time.Time,
	now time.Time,
	activeCont scanContinuation,
	hasCont bool,
) (orgScanOutcome, error) {
	if !st.orgRunsRetryAfter.IsZero() && now.Before(st.orgRunsRetryAfter) {
		return orgScanOutcome{denied: true}, nil
	}

	escapedOrg, err := transport.EscapePathSegment(org.Name)
	if err != nil {
		return orgScanOutcome{}, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("invalid organization name %q: %v", org.Name, err),
			Cause:   err,
		}
	}

	path := "/api/v2/organizations/" + escapedOrg + "/runs"
	page1Opts := c.listOptions(transport.WithNotFoundAsHidden())

	runs := make(map[string]RunRecord)
	seenPrior := make(map[string]struct{})
	var maxCreatedAt time.Time
	var prevCreatedAt time.Time
	ordered := true
	orderedPairs := 0
	overlapDetected := false
	repeatedFullPage := false
	hitPageCap := false
	nextResumePage := 0
	pageBudget := c.maxOrgRunPages
	startPage := 1

	// When resuming a capped deep scan, reserve 1 page for page 1 (newest runs
	// and active state) before resuming deeper pages from activeCont.ResumePage.
	if hasCont && activeCont.ResumePage > 1 {
		page1, p1Err := client.GetJSONAPIPage(ctx, path, page1Opts...)
		if p1Err != nil {
			if transport.IsDeniedOrHidden(p1Err) {
				st.orgRunsDeniedAt = now
				st.orgRunsRetryAfter = now.Add(c.capabilityRecheckInterval)
				return orgScanOutcome{denied: true, deniedErr: p1Err}, p1Err
			}
			return orgScanOutcome{}, fmt.Errorf("runs: list organization %q runs (reserved page 1): %w", org.Name, p1Err)
		}
		st.orgRunsDeniedAt = time.Time{}
		st.orgRunsRetryAfter = time.Time{}

		var p1Prev time.Time
		var p1Last time.Time
		p1Ordered := true
		p1Pairs := 0
		for _, item := range page1.Data {
			rec, decErr := decodeRunResource(item, rc.orgID, org.Name, rc.projectByWorkspace, c.norm)
			if decErr != nil {
				return orgScanOutcome{}, decErr
			}
			runs[rec.ID] = preferRunRecord(runs[rec.ID], rec)
			if rec.CreatedAt.IsZero() {
				p1Ordered = false
			} else {
				if !p1Prev.IsZero() {
					if rec.CreatedAt.After(p1Prev) {
						p1Ordered = false
					} else {
						p1Pairs++
					}
				}
				p1Prev = rec.CreatedAt
				p1Last = rec.CreatedAt
			}
		}

		// Keep TargetHighWater fixed to the tick that initiated the deep scan so
		// completing the backfill advances HighWaterMark only across the interval
		// actually scanned in full ([WindowCutoff, TargetHighWater]); any runs
		// arriving after TargetHighWater will be swept on the next normal tick.
		targetHWM := activeCont.TargetHighWater.UTC()
		if _, hasMore := nextPageNumber(page1, 1); !hasMore || (p1Ordered && p1Pairs >= 1 && !p1Last.IsZero() && p1Last.Before(cutoff)) {
			return orgScanOutcome{
				runs:             runs,
				maxCreatedAt:     targetHWM,
				scanHorizon:      targetHWM,
				complete:         true,
				partial:          false,
				nextContinuation: nil,
			}, nil
		}

		startPage = activeCont.ResumePage
		pageBudget = max(1, c.maxOrgRunPages-1)
	}

	iterOpts := []transport.RequestOption{transport.WithNotFoundAsHidden()}
	if startPage > 1 || c.pageSize > 0 {
		iterOpts = append(iterOpts, transport.WithPage(startPage, c.pageSize))
	}

	pageCount := 0
	currentPageNum := startPage

	iterErr := client.IterateJSONAPI(ctx, path, func(page *transport.JSONAPIPage) error {
		pageCount++
		if page.Pagination.CurrentPage > 0 {
			currentPageNum = page.Pagination.CurrentPage
		}

		pageIDs := make([]string, 0, len(page.Data))
		newIDsOnPage := 0
		pageHadOverlap := false
		var lastCreatedAt time.Time

		for _, item := range page.Data {
			rec, decErr := decodeRunResource(item, rc.orgID, org.Name, rc.projectByWorkspace, c.norm)
			if decErr != nil {
				return decErr
			}
			pageIDs = append(pageIDs, rec.ID)
			if _, seen := seenPrior[rec.ID]; seen {
				pageHadOverlap = true
				overlapDetected = true
			} else {
				newIDsOnPage++
			}
			runs[rec.ID] = preferRunRecord(runs[rec.ID], rec)

			if rec.CreatedAt.IsZero() {
				ordered = false
			} else {
				if rec.CreatedAt.After(maxCreatedAt) {
					maxCreatedAt = rec.CreatedAt
				}
				if !prevCreatedAt.IsZero() {
					if rec.CreatedAt.After(prevCreatedAt) {
						ordered = false
					} else {
						orderedPairs++
					}
				}
				prevCreatedAt = rec.CreatedAt
				lastCreatedAt = rec.CreatedAt
			}
		}

		for _, id := range pageIDs {
			seenPrior[id] = struct{}{}
		}

		if len(page.Data) > 0 && newIDsOnPage == 0 {
			repeatedFullPage = true
			ordered = false
		}

		// Early-terminate ONLY when descending creation-timestamp ordering has
		// been verified, no page overlap occurred on this page, and the oldest
		// item on the page is strictly before cutoff.
		if ordered && orderedPairs >= 1 && !pageHadOverlap && !lastCreatedAt.IsZero() && lastCreatedAt.Before(cutoff) {
			return errStopScan
		}

		// Enforce the per-tick page budget without issuing an extra fetch for
		// pageBudget+1, recording the exact resume page when more pages remain.
		if pageCount >= pageBudget {
			if nextPage, hasNext := nextPageNumber(page, currentPageNum); hasNext {
				hitPageCap = true
				nextResumePage = nextPage
				return errStopScan
			}
		}
		currentPageNum++
		return nil
	}, iterOpts...)

	if errors.Is(iterErr, errStopScan) {
		iterErr = nil
	}
	if iterErr != nil {
		if transport.IsDeniedOrHidden(iterErr) {
			st.orgRunsDeniedAt = now
			st.orgRunsRetryAfter = now.Add(c.capabilityRecheckInterval)
			return orgScanOutcome{denied: true, deniedErr: iterErr}, iterErr
		}
		return orgScanOutcome{}, fmt.Errorf("runs: list organization %q runs: %w", org.Name, iterErr)
	}

	st.orgRunsDeniedAt = time.Time{}
	st.orgRunsRetryAfter = time.Time{}

	partial := hitPageCap || repeatedFullPage
	complete := !hitPageCap && !repeatedFullPage

	// If page movement shifted items across page boundaries during a normal
	// scan (e.g. a new run was inserted at page 1 while walking page 2+),
	// re-scan page 1 once so top-of-page arrivals are observed immediately.
	if !hasCont && overlapDetected && !repeatedFullPage {
		page1, rescanErr := client.GetJSONAPIPage(ctx, path, page1Opts...)
		if rescanErr != nil {
			partial = true
			complete = false
		} else {
			for _, item := range page1.Data {
				rec, decErr := decodeRunResource(item, rc.orgID, org.Name, rc.projectByWorkspace, c.norm)
				if decErr != nil {
					return orgScanOutcome{}, decErr
				}
				runs[rec.ID] = preferRunRecord(runs[rec.ID], rec)
				if rec.CreatedAt.After(maxCreatedAt) {
					maxCreatedAt = rec.CreatedAt
				}
			}
		}
	}

	var nextCont *scanContinuation
	effectiveMaxCreated := maxCreatedAt
	scanHorizon := now.UTC()
	if hasCont {
		effectiveMaxCreated = activeCont.TargetHighWater.UTC()
		scanHorizon = activeCont.TargetHighWater.UTC()
	}

	if hitPageCap && !repeatedFullPage && nextResumePage > 1 {
		targetHWM := effectiveMaxCreated
		if scanHorizon.After(targetHWM) {
			targetHWM = scanHorizon
		}
		nextCont = &scanContinuation{
			WindowCutoff:    cutoff.UTC(),
			TargetHighWater: targetHWM,
			ResumePage:      nextResumePage,
		}
	} else if repeatedFullPage && hasCont {
		// Preserve prior continuation position on a transient repeated-page fault.
		preserved := activeCont
		nextCont = &preserved
	}

	return orgScanOutcome{
		runs:             runs,
		maxCreatedAt:     effectiveMaxCreated,
		scanHorizon:      scanHorizon,
		complete:         complete,
		partial:          partial,
		nextContinuation: nextCont,
	}, nil
}

func nextPageNumber(page *transport.JSONAPIPage, currentPage int) (int, bool) {
	if page == nil {
		return 0, false
	}
	if page.Pagination.NextPage != nil && *page.Pagination.NextPage > 0 {
		return *page.Pagination.NextPage, true
	}
	if page.Links.Next != nil && strings.TrimSpace(*page.Links.Next) != "" {
		if u, err := url.Parse(strings.TrimSpace(*page.Links.Next)); err == nil {
			if raw := strings.TrimSpace(u.Query().Get("page[number]")); raw != "" {
				if n, convErr := strconv.Atoi(raw); convErr == nil && n > 0 {
					return n, true
				}
			}
		}
		if currentPage > 0 {
			return currentPage + 1, true
		}
		return 2, true
	}
	return 0, false
}

var errNoFallbackWorkspaces = errors.New("runs: no visible workspaces available for fallback")

type fallbackOutcome struct {
	runs         map[string]RunRecord
	maxCreatedAt time.Time
	complete     bool
}

func (c *Collector) scanWorkspaceFallback(
	ctx context.Context,
	org config.OrganizationConfig,
	rc resolvedOrgContext,
	st *orgRuntimeState,
	client *transport.Client,
	cutoff time.Time,
) (fallbackOutcome, error) {
	if !rc.hasInventory || len(rc.inventory.Workspaces) == 0 {
		return fallbackOutcome{}, errNoFallbackWorkspaces
	}

	wsIDs := make([]string, 0, len(rc.inventory.Workspaces))
	for id := range rc.inventory.Workspaces {
		wsIDs = append(wsIDs, id)
	}
	slices.Sort(wsIDs)

	totalWS := len(wsIDs)
	limit := min(c.maxFallbackWorkspacesPerTick, totalWS)
	start := st.fallbackCursor % totalWS
	selected := make([]string, 0, limit)
	for i := range limit {
		selected = append(selected, wsIDs[(start+i)%totalWS])
	}
	st.fallbackCursor = (start + limit) % totalWS

	capped := totalWS > limit
	runs := make(map[string]RunRecord)
	var maxCreatedAt time.Time
	succeeded := 0
	anyFailed := false
	anyCapped := false
	var firstTransientErr error

	for _, wsID := range selected {
		if ctx.Err() != nil {
			return fallbackOutcome{}, ctx.Err()
		}
		wsRuns, wsMaxCreated, wsComplete, err := c.scanWorkspaceRuns(
			ctx,
			rc.orgID,
			org.Name,
			wsID,
			rc.projectByWorkspace,
			client,
			cutoff,
			c.maxFallbackPagesPerWorkspace,
		)
		if err != nil {
			anyFailed = true
			if transport.IsDeniedOrHidden(err) || transport.IsAbsent(err) {
				continue
			}
			if firstTransientErr == nil {
				firstTransientErr = err
			}
			continue
		}
		succeeded++
		if !wsComplete {
			anyCapped = true
		}
		for id, rec := range wsRuns {
			runs[id] = preferRunRecord(runs[id], rec)
		}
		if wsMaxCreated.After(maxCreatedAt) {
			maxCreatedAt = wsMaxCreated
		}
	}

	if succeeded == 0 && firstTransientErr != nil {
		return fallbackOutcome{}, firstTransientErr
	}

	return fallbackOutcome{
		runs:         runs,
		maxCreatedAt: maxCreatedAt,
		complete:     !capped && !anyFailed && !anyCapped,
	}, nil
}

func (c *Collector) scanWorkspaceRuns(
	ctx context.Context,
	orgID, orgName, workspaceID string,
	projectByWorkspace map[string]string,
	client *transport.Client,
	cutoff time.Time,
	maxPages int,
) (map[string]RunRecord, time.Time, bool, error) {
	escapedWS, err := transport.EscapePathSegment(workspaceID)
	if err != nil {
		return nil, time.Time{}, false, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("invalid workspace id %q: %v", workspaceID, err),
			Cause:   err,
		}
	}

	path := "/api/v2/workspaces/" + escapedWS + "/runs"
	opts := c.listOptions()

	runs := make(map[string]RunRecord)
	seenPrior := make(map[string]struct{})
	var maxCreatedAt time.Time
	var prevCreatedAt time.Time
	ordered := true
	orderedPairs := 0
	hitPageCap := false
	repeatedFullPage := false
	pageCount := 0

	iterErr := client.IterateJSONAPI(ctx, path, func(page *transport.JSONAPIPage) error {
		pageCount++
		pageIDs := make([]string, 0, len(page.Data))
		newIDs := 0
		pageHadOverlap := false
		var lastCreatedAt time.Time

		for _, item := range page.Data {
			rec, decErr := decodeRunResource(item, orgID, orgName, projectByWorkspace, c.norm)
			if decErr != nil {
				return decErr
			}
			if rec.WorkspaceID == "" {
				rec.WorkspaceID = workspaceID
				if rec.ProjectID == "" && projectByWorkspace != nil {
					rec.ProjectID = projectByWorkspace[workspaceID]
				}
			}
			pageIDs = append(pageIDs, rec.ID)
			if _, seen := seenPrior[rec.ID]; seen {
				pageHadOverlap = true
			} else {
				newIDs++
			}
			runs[rec.ID] = preferRunRecord(runs[rec.ID], rec)

			if rec.CreatedAt.IsZero() {
				ordered = false
			} else {
				if rec.CreatedAt.After(maxCreatedAt) {
					maxCreatedAt = rec.CreatedAt
				}
				if !prevCreatedAt.IsZero() {
					if rec.CreatedAt.After(prevCreatedAt) {
						ordered = false
					} else {
						orderedPairs++
					}
				}
				prevCreatedAt = rec.CreatedAt
				lastCreatedAt = rec.CreatedAt
			}
		}

		for _, id := range pageIDs {
			seenPrior[id] = struct{}{}
		}
		if len(page.Data) > 0 && newIDs == 0 {
			repeatedFullPage = true
			ordered = false
		}
		if !cutoff.IsZero() && ordered && orderedPairs >= 1 && !pageHadOverlap && !lastCreatedAt.IsZero() && lastCreatedAt.Before(cutoff) {
			return errStopScan
		}
		if maxPages > 0 && pageCount >= maxPages {
			if _, hasNext := nextPageNumber(page, pageCount); hasNext {
				hitPageCap = true
				return errStopScan
			}
		}
		return nil
	}, opts...)

	if errors.Is(iterErr, errStopScan) {
		iterErr = nil
	}
	if iterErr != nil {
		return nil, time.Time{}, false, fmt.Errorf("runs: list workspace %q runs: %w", workspaceID, iterErr)
	}
	return runs, maxCreatedAt, !hitPageCap && !repeatedFullPage, nil
}

type retainedActiveRun struct {
	entity        checkpoint.ActiveEntity
	meta          activeRunMeta
	metadataDirty bool
}

type reconcileOutcome struct {
	retained      []retainedActiveRun
	absentDeletes []string
	partial       bool
}

func (c *Collector) reconcilePersistedActiveRuns(
	ctx context.Context,
	org config.OrganizationConfig,
	rc resolvedOrgContext,
	client *transport.Client,
	persisted []checkpoint.ActiveEntity,
	observed map[string]RunRecord,
	now time.Time,
) (reconcileOutcome, error) {
	if len(persisted) == 0 {
		return reconcileOutcome{}, nil
	}

	type reconcileCandidate struct {
		entity checkpoint.ActiveEntity
		meta   activeRunMeta
	}

	var missing []reconcileCandidate
	for _, ent := range persisted {
		if _, alreadySeen := observed[ent.ID]; alreadySeen {
			continue
		}
		missing = append(missing, reconcileCandidate{
			entity: ent,
			meta:   decodeActiveRunMeta(ent.Metadata),
		})
	}
	if len(missing) == 0 {
		return reconcileOutcome{}, nil
	}

	// Reconcile least-recently-attempted active runs first so consistently
	// failing detail reads rotate to the back instead of starving readable runs.
	slices.SortFunc(missing, func(a, b reconcileCandidate) int {
		if !a.meta.LastReconcileAttemptAt.Equal(b.meta.LastReconcileAttemptAt) {
			if a.meta.LastReconcileAttemptAt.Before(b.meta.LastReconcileAttemptAt) {
				return -1
			}
			return 1
		}
		if !a.entity.LastSeen.Equal(b.entity.LastSeen) {
			if a.entity.LastSeen.Before(b.entity.LastSeen) {
				return -1
			}
			return 1
		}
		return cmp.Compare(a.entity.ID, b.entity.ID)
	})

	var out reconcileOutcome
	toFetch := missing
	if len(missing) > c.maxActiveReconcilePerTick {
		out.partial = true
		toFetch = missing[:c.maxActiveReconcilePerTick]
		for _, deferred := range missing[c.maxActiveReconcilePerTick:] {
			out.retained = append(out.retained, retainedActiveRun{
				entity: deferred.entity,
				meta:   deferred.meta,
			})
		}
	}

	for _, cand := range toFetch {
		if ctx.Err() != nil {
			return reconcileOutcome{}, ctx.Err()
		}
		ent := cand.entity
		meta := cand.meta
		escapedID, err := transport.EscapePathSegment(ent.ID)
		if err != nil {
			out.absentDeletes = append(out.absentDeletes, ent.ID)
			continue
		}
		resp, err := client.GetJSONAPIResource(ctx, "/api/v2/runs/"+escapedID)
		if err == nil {
			rec, decErr := decodeRunResource(resp.Data, rc.orgID, org.Name, rc.projectByWorkspace, c.norm)
			if decErr != nil {
				meta.LastReconcileAttemptAt = now
				out.partial = true
				out.retained = append(out.retained, retainedActiveRun{
					entity:        ent,
					meta:          meta,
					metadataDirty: true,
				})
				continue
			}
			observed[rec.ID] = preferRunRecord(observed[rec.ID], rec)
			continue
		}
		if ctx.Err() != nil {
			return reconcileOutcome{}, ctx.Err()
		}
		meta.LastReconcileAttemptAt = now
		if transport.IsAbsent(err) {
			meta.AbsentCount++
			if meta.FirstAbsentAt.IsZero() {
				meta.FirstAbsentAt = now
			}
			out.partial = true
			if meta.AbsentCount >= c.absentGraceCount {
				out.absentDeletes = append(out.absentDeletes, ent.ID)
			} else {
				out.retained = append(out.retained, retainedActiveRun{
					entity:        ent,
					meta:          meta,
					metadataDirty: true,
				})
			}
			continue
		}
		// 403 denied, 429, or 5xx: persist updated attempt timestamp to rotate
		// behind other active runs while preserving LastSeen intact.
		out.partial = true
		out.retained = append(out.retained, retainedActiveRun{
			entity:        ent,
			meta:          meta,
			metadataDirty: true,
		})
	}

	return out, nil
}

func retainOtherActive(persisted []checkpoint.ActiveEntity, observed map[string]RunRecord) []retainedActiveRun {
	if len(persisted) == 0 {
		return nil
	}
	var out []retainedActiveRun
	for _, ent := range persisted {
		if _, ok := observed[ent.ID]; ok {
			continue
		}
		out = append(out, retainedActiveRun{
			entity: ent,
			meta:   decodeActiveRunMeta(ent.Metadata),
		})
	}
	return out
}

type commitInput struct {
	org              config.OrganizationConfig
	rc               resolvedOrgContext
	st               *orgRuntimeState
	streamKey        checkpoint.StreamKey
	partKey          snapshot.PartitionKey
	cursor           checkpoint.Cursor
	hasCursor        bool
	cutoff           time.Time
	collectedAt      time.Time
	interval         time.Duration
	coverage         snapshot.Coverage
	usedFallback     bool
	advanceCursor    bool
	nextContinuation *scanContinuation
	maxCreatedAt     time.Time
	scanHorizon      time.Time
	observed         map[string]RunRecord
	persistedActive  []checkpoint.ActiveEntity
	retainedActive   []retainedActiveRun
	absentDeletes    []string
	forceEligible    bool
}

func (c *Collector) commitAndPublish(ctx context.Context, in commitInput) (CollectResult, error) {
	persistedMap := make(map[string]activeRunMeta, len(in.persistedActive))
	persistedFirstSeen := make(map[string]time.Time, len(in.persistedActive))
	for _, ent := range in.persistedActive {
		persistedMap[ent.ID] = decodeActiveRunMeta(ent.Metadata)
		persistedFirstSeen[ent.ID] = ent.FirstSeen
	}

	var pageCommit checkpoint.PageCommit
	var completedEvents []CompletedRunEvent
	var changedRuns []ChangedRun
	activeByID := make(map[string]RunRecord)
	activeSince := make(map[string]time.Time)
	var createdRuns []RunRecord

	// Retain unrefreshed active runs in the active-gauge set and persist any
	// updated absent-grace metadata.
	for _, r := range in.retainedActive {
		if r.metadataDirty {
			rawMeta, err := encodeActiveRunMeta(r.meta)
			if err != nil {
				return CollectResult{}, fmt.Errorf("runs: encode active metadata for %q: %w", r.entity.ID, err)
			}
			pageCommit.ActiveUpserts = append(pageCommit.ActiveUpserts, checkpoint.ActiveEntity{
				ID:        r.entity.ID,
				FirstSeen: r.entity.FirstSeen,
				LastSeen:  r.entity.LastSeen,
				Metadata:  rawMeta,
			})
		}
		phase := c.norm.activePhase.Normalize(r.meta.Phase)
		projID := r.meta.ProjectID
		if projID == "" && r.meta.WorkspaceID != "" && in.rc.projectByWorkspace != nil {
			projID = in.rc.projectByWorkspace[r.meta.WorkspaceID]
		}
		activeByID[r.entity.ID] = RunRecord{
			ID:               r.entity.ID,
			OrganizationID:   in.rc.orgID,
			OrganizationName: in.org.Name,
			WorkspaceID:      r.meta.WorkspaceID,
			ProjectID:        projID,
			Status:           r.meta.Status,
			Terminal:         false,
			ActivePhase:      phase,
			Operation:        c.norm.operation.Normalize(r.meta.Operation),
			Source:           r.meta.Source,
			CreatedAt:        r.meta.CreatedAt,
		}
		if !r.meta.StatusAt.IsZero() {
			activeSince[r.entity.ID] = r.meta.StatusAt
		} else {
			activeSince[r.entity.ID] = r.meta.CreatedAt
		}
	}

	if len(in.absentDeletes) > 0 {
		pageCommit.ActiveDeletes = append(pageCommit.ActiveDeletes, in.absentDeletes...)
	}

	for _, id := range sortedRunIDs(in.observed) {
		rec := in.observed[id]
		prevMeta, wasActive := persistedMap[id]
		prevStatus := prevMeta.Status

		if rec.Terminal {
			if wasActive {
				pageCommit.ActiveDeletes = append(pageCommit.ActiveDeletes, id)
			}

			eligible := in.forceEligible || wasActive || isRunEligibleForWindow(rec, in.cutoff)
			if !eligible {
				continue
			}

			termID := terminalEventID(id)
			seenTerm, err := c.checkpoints.HasDedup(in.streamKey, termID)
			if err != nil {
				c.recordFailure(ctx, in.partKey, in.interval, in.collectedAt, err)
				return CollectResult{}, fmt.Errorf("runs: check terminal dedup %q: %w", termID, err)
			}

			transID := transitionEventID(id, rec.Status)
			seenTrans, err := c.checkpoints.HasDedup(in.streamKey, transID)
			if err != nil {
				c.recordFailure(ctx, in.partKey, in.interval, in.collectedAt, err)
				return CollectResult{}, fmt.Errorf("runs: check transition dedup %q: %w", transID, err)
			}

			if !wasActive {
				seenCreated, err := c.checkpoints.HasDedup(in.streamKey, createdEventID(id))
				if err != nil {
					c.recordFailure(ctx, in.partKey, in.interval, in.collectedAt, err)
					return CollectResult{}, fmt.Errorf("runs: check created dedup %q: %w", id, err)
				}
				if !seenCreated {
					createdRuns = append(createdRuns, rec.Clone())
				}
			}

			termSourceAt := terminalSourceTimestamp(rec)
			if !seenTerm {
				completedEvents = append(completedEvents, CompletedRunEvent{
					EventID:         termID,
					Run:             rec.Clone(),
					Outcome:         rec.Outcome,
					DurationOutcome: c.norm.durationOutcome.Normalize(rec.Outcome),
					Operation:       rec.Operation,
					CompletedAt:     termSourceAt,
					ObservedAt:      in.collectedAt,
					Durations:       rec.Durations.Clone(),
				})
			}

			if !seenTrans {
				var outbox *checkpoint.OutboxPayload
				if c.emitTransitionLogs {
					payload := buildTransitionOutboxPayload(transID, rec, in.collectedAt)
					outbox = &payload
				}
				pageCommit.Events = append(pageCommit.Events, checkpoint.EventRecord{
					ID:         transID,
					SourceTime: transitionSourceTimestamp(rec),
					Outbox:     outbox,
				})
			}

			if !seenTerm || !seenTrans {
				changedRuns = append(changedRuns, ChangedRun{
					Kind:           ChangeCompleted,
					PreviousStatus: prevStatus,
					Run:            rec.Clone(),
					ObservedAt:     in.collectedAt,
				})
			}
			continue
		}

		// Non-terminal (active) run: persist independently of creation watermark.
		meta := activeRunMeta{
			WorkspaceID:            rec.WorkspaceID,
			ProjectID:              rec.ProjectID,
			Status:                 rec.Status,
			Phase:                  rec.ActivePhase,
			Operation:              rec.Operation,
			Source:                 rec.Source,
			CreatedAt:              rec.CreatedAt,
			StatusAt:               statusEnteredAt(rec),
			LastReconcileAttemptAt: in.collectedAt,
		}
		rawMeta, err := encodeActiveRunMeta(meta)
		if err != nil {
			return CollectResult{}, fmt.Errorf("runs: encode active metadata for %q: %w", id, err)
		}
		firstSeen := persistedFirstSeen[id]
		if firstSeen.IsZero() {
			firstSeen = in.collectedAt
		}
		pageCommit.ActiveUpserts = append(pageCommit.ActiveUpserts, checkpoint.ActiveEntity{
			ID:        id,
			FirstSeen: firstSeen,
			LastSeen:  in.collectedAt,
			Metadata:  rawMeta,
		})
		activeByID[id] = rec.Clone()
		activeSince[id] = meta.StatusAt
		if !wasActive {
			seenCreated, err := c.checkpoints.HasDedup(in.streamKey, createdEventID(id))
			if err != nil {
				c.recordFailure(ctx, in.partKey, in.interval, in.collectedAt, err)
				return CollectResult{}, fmt.Errorf("runs: check created dedup %q: %w", id, err)
			}
			if !seenCreated {
				createdRuns = append(createdRuns, rec.Clone())
			}
		}

		transID := transitionEventID(id, rec.Status)
		seenTrans, err := c.checkpoints.HasDedup(in.streamKey, transID)
		if err != nil {
			c.recordFailure(ctx, in.partKey, in.interval, in.collectedAt, err)
			return CollectResult{}, fmt.Errorf("runs: check transition dedup %q: %w", transID, err)
		}
		if !seenTrans {
			var outbox *checkpoint.OutboxPayload
			if c.emitTransitionLogs {
				payload := buildTransitionOutboxPayload(transID, rec, in.collectedAt)
				outbox = &payload
			}
			pageCommit.Events = append(pageCommit.Events, checkpoint.EventRecord{
				ID:         transID,
				SourceTime: transitionSourceTimestamp(rec),
				Outbox:     outbox,
			})
			kind := ChangeDiscovered
			if wasActive {
				kind = ChangeTransition
			}
			changedRuns = append(changedRuns, ChangedRun{
				Kind:           kind,
				PreviousStatus: prevStatus,
				Run:            rec.Clone(),
				ObservedAt:     in.collectedAt,
			})
		}
	}

	nextHWM := in.cursor.HighWaterMark
	switch {
	case in.advanceCursor:
		horizon := in.scanHorizon
		if horizon.IsZero() {
			horizon = in.collectedAt
		}
		nextHWM = computeNextHighWaterMark(in.cursor.HighWaterMark, in.maxCreatedAt, in.cutoff, c.overlap, horizon)
		pageCommit.Cursor = &checkpoint.Cursor{
			HighWaterMark: nextHWM,
			Token:         "",
			UpdatedAt:     in.collectedAt,
		}
	case in.nextContinuation != nil:
		tok, encErr := encodeScanContinuation(*in.nextContinuation)
		if encErr != nil {
			c.recordFailure(ctx, in.partKey, in.interval, in.collectedAt, encErr)
			return CollectResult{}, fmt.Errorf("runs: encode scan continuation: %w", encErr)
		}
		pageCommit.Cursor = &checkpoint.Cursor{
			HighWaterMark: nextHWM,
			Token:         tok,
			UpdatedAt:     in.collectedAt,
		}
	}

	admission, err := c.resolveAdmission(in.rc, activeByID, completedEvents, createdRuns)
	if err != nil {
		c.recordFailure(ctx, in.partKey, in.interval, in.collectedAt, err)
		return CollectResult{}, err
	}

	// Build and validate every completed run's scoped counter and duration
	// histogram observations BEFORE committing, and attach them atomically as
	// OutboxKindRunMetricDelta records on each terminal EventRecord so a crash
	// between CommitPage and ApplyDeltas recovers every observation exactly once.
	for _, ev := range completedEvents {
		obs, buildErr := c.buildCompletedDeltas(in.rc.orgID, admission, []CompletedRunEvent{ev}, in.collectedAt)
		if buildErr != nil {
			c.recordFailure(ctx, in.partKey, in.interval, in.collectedAt, buildErr)
			return CollectResult{}, buildErr
		}
		body, encErr := encodePendingMetricDeltas(obs)
		if encErr != nil {
			c.recordFailure(ctx, in.partKey, in.interval, in.collectedAt, encErr)
			return CollectResult{}, fmt.Errorf("runs: encode pending metric deltas for %q: %w", ev.Run.ID, encErr)
		}
		payload := checkpoint.OutboxPayload{
			EventID:      ev.EventID,
			Kind:         OutboxKindRunMetricDelta,
			SourceTime:   ev.CompletedAt,
			ObservedTime: in.collectedAt,
			Body:         body,
		}
		pageCommit.Events = append(pageCommit.Events, checkpoint.EventRecord{
			ID:         ev.EventID,
			SourceTime: ev.CompletedAt,
			CounterDeltas: []checkpoint.CounterDelta{
				{
					Name:  completedCounterKey(ev.Outcome, ev.Operation),
					Delta: 1,
				},
			},
			Outbox: &payload,
		})
	}

	// Each run is counted as created exactly once: the dedup key and the
	// counter delta commit atomically, like the completed counter.
	for _, rec := range createdRuns {
		eventID := createdEventID(rec.ID)
		obs, buildErr := c.buildCreatedDeltas(in.rc.orgID, admission, rec, in.collectedAt)
		if buildErr != nil {
			c.recordFailure(ctx, in.partKey, in.interval, in.collectedAt, buildErr)
			return CollectResult{}, buildErr
		}
		body, encErr := encodePendingMetricDeltas(obs)
		if encErr != nil {
			c.recordFailure(ctx, in.partKey, in.interval, in.collectedAt, encErr)
			return CollectResult{}, fmt.Errorf("runs: encode pending created deltas for %q: %w", rec.ID, encErr)
		}
		sourceAt := rec.CreatedAt
		if sourceAt.IsZero() {
			sourceAt = in.collectedAt
		}
		payload := checkpoint.OutboxPayload{
			EventID:      eventID,
			Kind:         OutboxKindRunMetricDelta,
			SourceTime:   sourceAt,
			ObservedTime: in.collectedAt,
			Body:         body,
		}
		pageCommit.Events = append(pageCommit.Events, checkpoint.EventRecord{
			ID:         eventID,
			SourceTime: sourceAt,
			CounterDeltas: []checkpoint.CounterDelta{
				{
					Name:  createdCounterKey(c.norm.createdSource.Normalize(rec.Source), c.norm.createdOperation.Normalize(rec.Operation)),
					Delta: 1,
				},
			},
			Outbox: &payload,
		})
	}

	activeRuns := make([]RunRecord, 0, len(activeByID))
	for _, id := range sortedRunIDs(activeByID) {
		activeRuns = append(activeRuns, activeByID[id])
	}
	activeObs, err := c.buildActiveObservations(in.rc.orgID, admission, activeRuns, in.collectedAt)
	if err != nil {
		c.recordFailure(ctx, in.partKey, in.interval, in.collectedAt, err)
		return CollectResult{}, err
	}

	if hasPageCommitWork(pageCommit) {
		if _, err := c.checkpoints.CommitPage(in.streamKey, pageCommit); err != nil {
			c.recordFailure(ctx, in.partKey, in.interval, in.collectedAt, err)
			return CollectResult{}, fmt.Errorf("runs: commit checkpoint for %q: %w", in.org.EffectiveName(), err)
		}
	}

	// Apply and acknowledge all pending completed-run metric deltas (including
	// any newly committed ones) ONLY after the checkpoint commit succeeded.
	if err := c.drainPendingMetricDeltas(in.streamKey, in.st); err != nil {
		c.recordFailure(ctx, in.partKey, in.interval, in.collectedAt, err)
		return CollectResult{}, fmt.Errorf("runs: apply completed deltas for %q: %w", in.org.EffectiveName(), err)
	}

	// Prune any pre-inventory fallback or evicted workspace-scoped counter series
	// once the authoritative organization-wide admission set is available.
	if in.rc.hasInventory && in.rc.inventory.Admission.OrganizationID == in.rc.orgID {
		if retainer, ok := c.writer.(counterRetainer); ok {
			for _, instrument := range []string{telemetry.MetricRunCompleted, telemetry.MetricRunCreated} {
				retainer.RetainCounters(in.rc.orgID, instrument, func(obs telemetry.Observation) bool {
					return obs.Scope != telemetry.ScopeWorkspace || admission.IsAdmitted(obs.WorkspaceID)
				})
			}
		}
	}

	ageObs, err := c.buildOldestAgeObservations(in.rc.orgID, activeRuns, activeSince, in.collectedAt)
	if err != nil {
		c.recordFailure(ctx, in.partKey, in.interval, in.collectedAt, err)
		return CollectResult{}, err
	}
	activeObs = append(activeObs, ageObs...)

	// Publish latest active-run gauges atomically.
	if err := c.writer.Publish(snapshot.PartitionUpdate{
		Key:          in.partKey,
		Observations: activeObs,
		Coverage:     in.coverage,
		CollectedAt:  in.collectedAt,
		Interval:     in.interval,
		Complete:     true,
	}); err != nil {
		return CollectResult{}, fmt.Errorf("runs: publish active snapshot for %q: %w", in.org.EffectiveName(), err)
	}

	in.st.setActive(ActiveSnapshot{
		CollectedAt:  in.collectedAt,
		Coverage:     in.coverage,
		UsedFallback: in.usedFallback,
		Runs:         cloneRunRecords(activeRuns),
	})

	return CollectResult{
		OrganizationName: in.org.Name,
		OrganizationID:   in.rc.orgID,
		CollectedAt:      in.collectedAt,
		Coverage:         in.coverage,
		UsedFallback:     in.usedFallback,
		ActiveRuns:       activeRuns,
		CompletedEvents:  completedEvents,
		ChangedRuns:      changedRuns,
		HighWaterMark:    nextHWM,
	}, nil
}

func (c *Collector) resolveAdmission(
	rc resolvedOrgContext,
	active map[string]RunRecord,
	completed []CompletedRunEvent,
	created []RunRecord,
) (telemetry.AdmissionResult, error) {
	if rc.hasInventory && rc.inventory.Admission.OrganizationID == rc.orgID {
		if err := rc.inventory.Admission.Validate(); err == nil {
			return rc.inventory.Admission, nil
		}
	}
	wsSet := make(map[string]struct{})
	for _, r := range active {
		if r.WorkspaceID != "" {
			wsSet[r.WorkspaceID] = struct{}{}
		}
	}
	for _, ev := range completed {
		if ev.Run.WorkspaceID != "" {
			wsSet[ev.Run.WorkspaceID] = struct{}{}
		}
	}
	for _, r := range created {
		if r.WorkspaceID != "" {
			wsSet[r.WorkspaceID] = struct{}{}
		}
	}
	wsIDs := make([]string, 0, len(wsSet))
	for id := range wsSet {
		wsIDs = append(wsIDs, id)
	}
	slices.Sort(wsIDs)
	adm, err := c.admitter.Admit(rc.orgID, wsIDs)
	if err != nil {
		return telemetry.AdmissionResult{}, fmt.Errorf("runs: admit fallback workspaces: %w", err)
	}
	return adm, nil
}

func (c *Collector) buildActiveObservations(
	orgID string,
	admission telemetry.AdmissionResult,
	activeRuns []RunRecord,
	collectedAt time.Time,
) ([]telemetry.Observation, error) {
	wsPoints := make([]telemetry.EntityPoint, 0, len(activeRuns))
	orgOnlyByPhase := make(map[string]float64)

	for _, r := range activeRuns {
		phase := c.norm.activePhase.Normalize(r.ActivePhase)
		if r.WorkspaceID == "" {
			orgOnlyByPhase[phase]++
			continue
		}
		wsPoints = append(wsPoints, telemetry.EntityPoint{
			OrganizationID: orgID,
			ProjectID:      r.ProjectID,
			EntityID:       r.WorkspaceID,
			Attributes: []telemetry.Attribute{
				{Key: telemetry.AttrPhase, Value: phase},
			},
			Value: 1,
		})
	}

	if len(wsPoints) == 0 && len(orgOnlyByPhase) == 0 {
		emptyAttrs := [][]telemetry.Attribute{
			{{Key: telemetry.AttrPhase, Value: telemetry.ValueUnknown}},
		}
		return telemetry.BuildWorkspaceRollupsWithAdmission(
			c.catalogue,
			telemetry.MetricRunActive,
			admission,
			nil,
			collectedAt,
			emptyAttrs...,
		)
	}

	var out []telemetry.Observation
	if len(wsPoints) > 0 {
		obs, err := telemetry.BuildWorkspaceRollupsWithAdmission(
			c.catalogue,
			telemetry.MetricRunActive,
			admission,
			wsPoints,
			collectedAt,
		)
		if err != nil {
			return nil, fmt.Errorf("runs: build active rollups: %w", err)
		}
		out = obs
	}

	if len(orgOnlyByPhase) > 0 {
		out = mergeOrgPhaseCounts(out, orgID, orgOnlyByPhase, collectedAt)
	}
	return out, nil
}

func mergeOrgPhaseCounts(
	existing []telemetry.Observation,
	orgID string,
	extra map[string]float64,
	collectedAt time.Time,
) []telemetry.Observation {
	idxByPhase := make(map[string]int)
	for i, obs := range existing {
		if obs.Scope == telemetry.ScopeOrganization && obs.Instrument == telemetry.MetricRunActive {
			for _, a := range obs.Attributes {
				if a.Key == telemetry.AttrPhase {
					idxByPhase[a.Value] = i
				}
			}
		}
	}
	phases := make([]string, 0, len(extra))
	for p := range extra {
		phases = append(phases, p)
	}
	slices.Sort(phases)
	for _, p := range phases {
		if idx, ok := idxByPhase[p]; ok {
			existing[idx].Value += extra[p]
		} else {
			existing = append(existing, telemetry.NewGauge(
				telemetry.MetricRunActive,
				telemetry.ScopeOrganization,
				orgID,
				extra[p],
				telemetry.Attribute{Key: telemetry.AttrPhase, Value: p},
			).WithObservedAt(collectedAt))
		}
	}
	return existing
}

func (c *Collector) buildCompletedDeltas(
	orgID string,
	admission telemetry.AdmissionResult,
	events []CompletedRunEvent,
	collectedAt time.Time,
) ([]telemetry.Observation, error) {
	wsPoints := make([]telemetry.EntityPoint, 0, len(events))
	var orgOnlyCompleted []telemetry.Observation
	var histDeltas []telemetry.Observation

	for _, ev := range events {
		attrs := []telemetry.Attribute{
			{Key: telemetry.AttrOutcome, Value: ev.Outcome},
			{Key: telemetry.AttrOperation, Value: ev.Operation},
		}
		if ev.Run.WorkspaceID != "" {
			wsPoints = append(wsPoints, telemetry.EntityPoint{
				OrganizationID: orgID,
				ProjectID:      ev.Run.ProjectID,
				EntityID:       ev.Run.WorkspaceID,
				Attributes:     attrs,
				Value:          1,
			})
		} else {
			orgOnlyCompleted = append(orgOnlyCompleted, telemetry.NewCounter(
				telemetry.MetricRunCompleted,
				telemetry.ScopeOrganization,
				orgID,
				1,
				attrs...,
			).WithObservedAt(collectedAt))
		}

		for _, sample := range durationSamples(ev.Durations) {
			phase := c.norm.durationPhase.Normalize(sample.phase)
			hv, err := telemetry.NewHistogramValue(c.durationBuckets, sample.seconds)
			if err != nil {
				return nil, fmt.Errorf("runs: build duration histogram for %q phase %q: %w", ev.Run.ID, phase, err)
			}
			histDeltas = append(histDeltas, telemetry.NewHistogram(
				telemetry.MetricRunDuration,
				telemetry.ScopeOrganization,
				orgID,
				hv,
				telemetry.Attribute{Key: telemetry.AttrPhase, Value: phase},
				telemetry.Attribute{Key: telemetry.AttrOutcome, Value: ev.DurationOutcome},
			).WithObservedAt(collectedAt))
		}
	}

	deltas := make([]telemetry.Observation, 0, len(wsPoints)*3+len(orgOnlyCompleted)+len(histDeltas))
	if len(wsPoints) > 0 {
		counterObs, err := telemetry.BuildWorkspaceRollupsWithAdmission(
			c.catalogue,
			telemetry.MetricRunCompleted,
			admission,
			wsPoints,
			collectedAt,
		)
		if err != nil {
			return nil, fmt.Errorf("runs: build completed rollups: %w", err)
		}
		deltas = append(deltas, counterObs...)
	}
	deltas = append(deltas, orgOnlyCompleted...)
	deltas = append(deltas, histDeltas...)
	return deltas, nil
}

func (c *Collector) buildCreatedDeltas(
	orgID string,
	admission telemetry.AdmissionResult,
	rec RunRecord,
	collectedAt time.Time,
) ([]telemetry.Observation, error) {
	attrs := []telemetry.Attribute{
		{Key: telemetry.AttrSource, Value: c.norm.createdSource.Normalize(rec.Source)},
		{Key: telemetry.AttrOperation, Value: c.norm.createdOperation.Normalize(rec.Operation)},
	}
	if rec.WorkspaceID == "" {
		return []telemetry.Observation{
			telemetry.NewCounter(telemetry.MetricRunCreated, telemetry.ScopeOrganization, orgID, 1, attrs...).WithObservedAt(collectedAt),
		}, nil
	}
	obs, err := telemetry.BuildWorkspaceRollupsWithAdmission(
		c.catalogue,
		telemetry.MetricRunCreated,
		admission,
		[]telemetry.EntityPoint{{
			OrganizationID: orgID,
			ProjectID:      rec.ProjectID,
			EntityID:       rec.WorkspaceID,
			Attributes:     attrs,
			Value:          1,
		}},
		collectedAt,
	)
	if err != nil {
		return nil, fmt.Errorf("runs: build created rollups: %w", err)
	}
	return obs, nil
}

// statusEnteredAt returns when the run entered its current status: the source
// status-timestamp for that status, else the run's creation time.
func statusEnteredAt(rec RunRecord) time.Time {
	if rec.StatusTimestamps.Raw != nil {
		key := strings.ReplaceAll(rec.Status, "_", "-") + "-at"
		if ts, ok := rec.StatusTimestamps.Raw[key]; ok && !ts.IsZero() {
			return ts
		}
	}
	return rec.CreatedAt
}

// buildOldestAgeObservations emits, at organization and project scope, the age
// at collectedAt of the oldest active run in each phase. A phase with no active
// run (or no known entry time) emits no point.
func (c *Collector) buildOldestAgeObservations(
	orgID string,
	activeRuns []RunRecord,
	since map[string]time.Time,
	collectedAt time.Time,
) ([]telemetry.Observation, error) {
	type key struct{ project, phase string }
	oldest := make(map[key]float64)
	bump := func(k key, age float64) {
		if cur, ok := oldest[k]; !ok || age > cur {
			oldest[k] = age
		}
	}
	for _, r := range activeRuns {
		at := since[r.ID]
		if at.IsZero() {
			continue
		}
		age := collectedAt.Sub(at).Seconds()
		if age < 0 {
			age = 0
		}
		phase := c.norm.activePhase.Normalize(r.ActivePhase)
		bump(key{phase: phase}, age)
		if r.ProjectID != "" {
			bump(key{project: r.ProjectID, phase: phase}, age)
		}
	}
	keys := make([]key, 0, len(oldest))
	for k := range oldest {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, func(a, b key) int {
		return cmp.Or(cmp.Compare(a.project, b.project), cmp.Compare(a.phase, b.phase))
	})
	out := make([]telemetry.Observation, 0, len(keys))
	for _, k := range keys {
		obs := telemetry.Observation{
			Instrument:     telemetry.MetricRunOldestAge,
			Scope:          telemetry.ScopeOrganization,
			OrganizationID: orgID,
			Attributes:     []telemetry.Attribute{{Key: telemetry.AttrPhase, Value: k.phase}},
			Value:          oldest[k],
		}
		if k.project != "" {
			obs.Scope = telemetry.ScopeProject
			obs.ProjectID = k.project
		}
		obs = obs.WithObservedAt(collectedAt)
		if err := c.catalogue.ValidateObservation(obs); err != nil {
			return nil, fmt.Errorf("runs: build oldest age: %w", err)
		}
		out = append(out, obs)
	}
	return out, nil
}

func isRunEligibleForWindow(rec RunRecord, cutoff time.Time) bool {
	if cutoff.IsZero() {
		return true
	}
	if !rec.CreatedAt.IsZero() && !rec.CreatedAt.Before(cutoff) {
		return true
	}
	if termAt := terminalSourceTimestamp(rec); !termAt.IsZero() && !termAt.Before(cutoff) {
		return true
	}
	// If both created-at and terminal status-timestamp are absent, count it
	// rather than silently dropping a malformed-timestamp run on the newest page.
	return rec.CreatedAt.IsZero() && terminalSourceTimestamp(rec).IsZero()
}

func computeNextHighWaterMark(
	existingHWM time.Time,
	maxCreatedAt time.Time,
	cutoff time.Time,
	overlap time.Duration,
	scanHorizon time.Time,
) time.Time {
	next := existingHWM.UTC()
	if !maxCreatedAt.IsZero() && maxCreatedAt.UTC().After(next) {
		next = maxCreatedAt.UTC()
	}
	// Advance smoothly through the completed scan horizon (collectedAt on a
	// normal scan, or TargetHighWater on deep-scan completion) so quiet orgs
	// advance their scan window well before 24h dedup retention expires.
	if !scanHorizon.IsZero() && scanHorizon.UTC().After(next) {
		next = scanHorizon.UTC()
	}
	// Never let the next tick's cutoff (next - overlap) drift backwards before
	// this scan's cutoff.
	if !cutoff.IsZero() {
		floor := cutoff.UTC().Add(overlap)
		if !scanHorizon.IsZero() && floor.After(scanHorizon.UTC()) {
			floor = scanHorizon.UTC()
		}
		if next.IsZero() || floor.After(next) {
			next = floor
		}
	}
	return next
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

func createdEventID(runID string) string {
	return "run:" + runID + ":created"
}

// CreatedCounterKey returns the durable checkpoint counter name for a created
// run (source, operation) pair.
func CreatedCounterKey(source, operation string) string {
	return telemetry.MetricRunCreated + ":" + source + ":" + operation
}

func createdCounterKey(source, operation string) string {
	return CreatedCounterKey(source, operation)
}

func terminalEventID(runID string) string {
	return "run:" + runID + ":terminal"
}

func transitionEventID(runID, status string) string {
	return "run:" + runID + ":status:" + status
}

// StreamKey returns the canonical checkpoint.StreamKey used by the runs
// collector for an API host and immutable organization ID.
func StreamKey(host, orgID string) checkpoint.StreamKey {
	return checkpoint.StreamKey{
		Product:      productName,
		Source:       host,
		Organization: orgID,
		Stream:       streamName,
	}
}

// CompletedCounterKey returns the durable checkpoint counter name for a
// completed run (outcome, operation) pair.
func CompletedCounterKey(outcome, operation string) string {
	return telemetry.MetricRunCompleted + ":" + outcome + ":" + operation
}

func completedCounterKey(outcome, operation string) string {
	return CompletedCounterKey(outcome, operation)
}

func buildTransitionOutboxPayload(eventID string, rec RunRecord, observedAt time.Time) checkpoint.OutboxPayload {
	attrs := map[string]string{
		telemetry.AttrOrganizationID: rec.OrganizationID,
		"run_id":                     rec.ID,
		"status":                     rec.Status,
		telemetry.AttrOperation:      rec.Operation,
		"speculative":                strconv.FormatBool(rec.PlanOnly),
		"is_destroy":                 strconv.FormatBool(rec.IsDestroy),
	}
	if rec.ProjectID != "" {
		attrs[telemetry.AttrProjectID] = rec.ProjectID
	}
	if rec.WorkspaceID != "" {
		attrs[telemetry.AttrWorkspaceID] = rec.WorkspaceID
	}
	if rec.Terminal && rec.Outcome != "" {
		attrs[telemetry.AttrOutcome] = rec.Outcome
	}
	if !rec.Terminal && rec.ActivePhase != "" {
		attrs[telemetry.AttrPhase] = rec.ActivePhase
	}
	if rec.Source != "" {
		attrs["source"] = rec.Source
	}
	if rec.TriggerReason != "" {
		attrs["trigger_reason"] = rec.TriggerReason
	}
	return checkpoint.OutboxPayload{
		EventID:      eventID,
		Kind:         OutboxKindRunTransition,
		SourceTime:   transitionSourceTimestamp(rec),
		ObservedTime: observedAt.UTC(),
		Attributes:   attrs,
	}
}

func (c *Collector) notifyObservers(ctx context.Context, org config.OrganizationConfig, changes []ChangedRun) {
	if len(changes) == 0 {
		return
	}
	c.mu.RLock()
	obsList := slices.Clone(c.observers)
	c.mu.RUnlock()
	if len(obsList) == 0 {
		return
	}
	for _, obs := range obsList {
		cloned := make([]ChangedRun, len(changes))
		for i, ch := range changes {
			cloned[i] = ch.Clone()
		}
		obs.OnRunsChanged(ctx, org, cloned)
	}
}

func (st *orgRuntimeState) setActive(s ActiveSnapshot) {
	st.activeMu.Lock()
	defer st.activeMu.Unlock()
	st.activeLatest = &s
}

// ActiveSnapshot returns the active (non-terminal) runs published by the most
// recent successful collection for the organization, with the coverage it was
// published at. It never calls HCP. ok is false until a collection has
// succeeded.
func (c *Collector) ActiveSnapshot(orgName string) (ActiveSnapshot, bool) {
	c.mu.RLock()
	st := c.orgState[orgName]
	c.mu.RUnlock()
	if st == nil {
		return ActiveSnapshot{}, false
	}
	st.activeMu.RLock()
	defer st.activeMu.RUnlock()
	if st.activeLatest == nil {
		return ActiveSnapshot{}, false
	}
	return st.activeLatest.Clone(), true
}

func (c *Collector) getOrgState(effectiveName string) *orgRuntimeState {
	c.mu.Lock()
	defer c.mu.Unlock()
	st := c.orgState[effectiveName]
	if st == nil {
		st = &orgRuntimeState{}
		c.orgState[effectiveName] = st
	}
	return st
}

func (c *Collector) listOptions(base ...transport.RequestOption) []transport.RequestOption {
	if c.pageSize > 0 {
		return append(base, transport.WithPage(1, c.pageSize))
	}
	return base
}

func (c *Collector) streamKey(host, orgID string) checkpoint.StreamKey {
	return StreamKey(host, orgID)
}

func (c *Collector) partitionKey(host, orgID string) snapshot.PartitionKey {
	return snapshot.PartitionKey{
		Product:        productName,
		Host:           host,
		OrganizationID: orgID,
		Collector:      collectorName,
		Scope:          telemetry.ScopeOrganization,
	}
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

func (c *Collector) normalizeTime(t time.Time) time.Time {
	if t.IsZero() {
		return c.clock().UTC()
	}
	return t.UTC()
}

func validateCollectInputs(org config.OrganizationConfig, client *transport.Client) error {
	if client == nil {
		return fmt.Errorf("runs: transport client must not be nil")
	}
	if org.Name == "" {
		return fmt.Errorf("runs: organization name must not be empty")
	}
	return nil
}

func (c *Collector) drainPendingMetricDeltas(streamKey checkpoint.StreamKey, st *orgRuntimeState) error {
	records, err := c.checkpoints.PeekOutbox(streamKey, 0)
	if err != nil {
		return fmt.Errorf("peek outbox: %w", err)
	}
	var ackSeqs []uint64
	var newlyAppliedSeqs []uint64
	var toApplyObs []telemetry.Observation
	for _, rec := range records {
		if rec.Payload.Kind != OutboxKindRunMetricDelta {
			continue
		}
		ackSeqs = append(ackSeqs, rec.Seq)
		if st != nil && st.appliedMetricSeqs != nil {
			if _, alreadyApplied := st.appliedMetricSeqs[rec.Seq]; alreadyApplied {
				continue
			}
		}
		obs, decErr := decodePendingMetricDeltas(rec.Payload.Body)
		if decErr != nil {
			return fmt.Errorf("decode metric delta seq %d: %w", rec.Seq, decErr)
		}
		newlyAppliedSeqs = append(newlyAppliedSeqs, rec.Seq)
		toApplyObs = append(toApplyObs, obs...)
	}
	if len(ackSeqs) == 0 {
		return nil
	}
	if c.commitMetricDeltas != nil {
		if err := c.commitMetricDeltas(streamKey, ackSeqs, toApplyObs); err != nil {
			return fmt.Errorf("commit metric deltas: %w", err)
		}
		if st != nil && st.appliedMetricSeqs != nil {
			for _, seq := range ackSeqs {
				delete(st.appliedMetricSeqs, seq)
			}
		}
		return nil
	}
	if len(toApplyObs) > 0 {
		if err := c.writer.ApplyDeltas(toApplyObs...); err != nil {
			return err
		}
	}
	if st != nil && len(newlyAppliedSeqs) > 0 {
		if st.appliedMetricSeqs == nil {
			st.appliedMetricSeqs = make(map[uint64]struct{}, len(newlyAppliedSeqs))
		}
		for _, seq := range newlyAppliedSeqs {
			st.appliedMetricSeqs[seq] = struct{}{}
		}
	}
	if _, err := c.checkpoints.AckOutbox(streamKey, ackSeqs); err != nil {
		return fmt.Errorf("ack metric deltas: %w", err)
	}
	if st != nil && st.appliedMetricSeqs != nil {
		for _, seq := range ackSeqs {
			delete(st.appliedMetricSeqs, seq)
		}
	}
	return nil
}

func encodePendingMetricDeltas(obs []telemetry.Observation) ([]byte, error) {
	items := make([]pendingMetricDelta, len(obs))
	for i, o := range obs {
		items[i] = pendingMetricDelta{
			Instrument:     o.Instrument,
			Scope:          o.Scope,
			OrganizationID: o.OrganizationID,
			ProjectID:      o.ProjectID,
			WorkspaceID:    o.WorkspaceID,
			Attributes:     slices.Clone(o.Attributes),
			Value:          o.Value,
			Histogram:      o.Histogram.Clone(),
			ObservedAt:     o.ObservedAt.UTC(),
		}
	}
	return json.Marshal(items)
}

func decodePendingMetricDeltas(raw []byte) ([]telemetry.Observation, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var items []pendingMetricDelta
	if err := json.Unmarshal(raw, &items); err != nil {
		return nil, err
	}
	out := make([]telemetry.Observation, len(items))
	for i, it := range items {
		out[i] = telemetry.Observation{
			Instrument:     it.Instrument,
			Scope:          it.Scope,
			OrganizationID: it.OrganizationID,
			ProjectID:      it.ProjectID,
			WorkspaceID:    it.WorkspaceID,
			Attributes:     slices.Clone(it.Attributes),
			Value:          it.Value,
			Histogram:      it.Histogram.Clone(),
			ObservedAt:     it.ObservedAt.UTC(),
		}
	}
	return out, nil
}

func encodeScanContinuation(cont scanContinuation) (string, error) {
	cont.WindowCutoff = cont.WindowCutoff.UTC()
	if !cont.TargetHighWater.IsZero() {
		cont.TargetHighWater = cont.TargetHighWater.UTC()
	}
	raw, err := json.Marshal(cont)
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

func decodeScanContinuation(raw string) (scanContinuation, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || !strings.HasPrefix(trimmed, "{") {
		return scanContinuation{}, false
	}
	var cont scanContinuation
	if err := json.Unmarshal([]byte(trimmed), &cont); err != nil {
		return scanContinuation{}, false
	}
	if cont.ResumePage <= 1 || cont.WindowCutoff.IsZero() {
		return scanContinuation{}, false
	}
	cont.WindowCutoff = cont.WindowCutoff.UTC()
	if !cont.TargetHighWater.IsZero() {
		cont.TargetHighWater = cont.TargetHighWater.UTC()
	}
	return cont, true
}

func encodeActiveRunMeta(meta activeRunMeta) ([]byte, error) {
	return json.Marshal(meta)
}

func decodeActiveRunMeta(raw []byte) activeRunMeta {
	if len(raw) == 0 {
		return activeRunMeta{}
	}
	var meta activeRunMeta
	_ = json.Unmarshal(raw, &meta)
	return meta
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

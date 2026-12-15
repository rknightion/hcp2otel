package cost

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"net/url"
	"slices"
	"sync"
	"time"

	"github.com/rknightion/hcp2otel/internal/checkpoint"
	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
	"github.com/rknightion/hcp2otel/internal/terraform/orgid"
	"github.com/rknightion/hcp2otel/internal/terraform/runs"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

const (
	productName   = "terraform"
	collectorName = "cost"

	persistedStateVersion = 1
)

// StreamKey returns the canonical checkpoint.StreamKey used by the cost
// collector for an API host and immutable organization ID.
func StreamKey(host, orgID string) checkpoint.StreamKey {
	return checkpoint.StreamKey{
		Product:      productName,
		Source:       host,
		Organization: orgID,
		Stream:       collectorName,
	}
}

var _ runs.ChangeObserver = (*Collector)(nil)

type dedupKey struct {
	CostEstimateID string
	RunStatus      string
}

type pendingFetch struct {
	RunID          string
	CostEstimateID string
	RunStatus      string
	WorkspaceID    string
	ProjectID      string
	QueuedAt       time.Time
}

type trackedRunState struct {
	RunID          string
	CostEstimateID string
	OrganizationID string
	WorkspaceID    string
	ProjectID      string
	RunStatus      string
	CreatedAt      time.Time
	UpdatedAt      time.Time
	Seq            uint64
	Estimate       parsedCostEstimate
	HasEstimate    bool
	Status         EstimateStatus
	ObservedAt     time.Time
}

type orgRuntimeState struct {
	opMu    sync.Mutex
	stateMu sync.Mutex

	resolvedOrgID string
	resolvedHost  string
	restoredKey   checkpoint.StreamKey
	hasRestored   bool
	nextSeq       uint64

	pendingQueue []pendingFetch
	queuedKeys   map[dedupKey]bool

	fetchedKeys       map[dedupKey]bool
	fetchedOrder      []dedupKey
	terminalEstimates map[string]bool
	estimatesByID     map[string]parsedCostEstimate
	estimateOrder     []string

	trackedRuns map[string]*trackedRunState
}

func newOrgRuntimeState() *orgRuntimeState {
	return &orgRuntimeState{
		queuedKeys:        make(map[dedupKey]bool),
		fetchedKeys:       make(map[dedupKey]bool),
		terminalEstimates: make(map[string]bool),
		estimatesByID:     make(map[string]parsedCostEstimate),
		trackedRuns:       make(map[string]*trackedRunState),
	}
}

type catalogueSpecs struct {
	currency          telemetry.DimensionSpec
	status            telemetry.DimensionSpec
	hasCountMetric    bool
	hasPriorMetric    bool
	hasProposedMetric bool
}

// Collector observes changed runs from runs.Collector, performs bounded
// per-tick fetches of /api/v2/cost-estimates/{id} with (cost_estimate_id,
// status) deduplication, classifies coverage states, and publishes cost
// telemetry under strict financial-detail opt-in and privacy controls.
type Collector struct {
	writer                    snapshot.Writer
	checkpoints               *checkpoint.Store
	inventory                 inventory.Provider
	catalogue                 *telemetry.Catalogue
	admitter                  *telemetry.EntityAdmitter
	specs                     catalogueSpecs
	interval                  time.Duration
	inventoryMaxAge           time.Duration
	capabilityRecheckInterval time.Duration
	maxFetchesPerTick         int
	maxTrackedRunsPerOrg      int
	maxDedupEntries           int
	financialDetailEnabled    bool
	clock                     func() time.Time

	mu       sync.RWMutex
	orgState map[string]*orgRuntimeState
}

// NewCollector constructs a validated cost Collector.
func NewCollector(cfg Config) (*Collector, error) {
	if cfg.Writer == nil {
		return nil, fmt.Errorf("cost: snapshot writer must not be nil")
	}
	cat := cfg.Catalogue
	if cat == nil {
		if r, ok := cfg.Writer.(interface{ Catalogue() *telemetry.Catalogue }); ok && r.Catalogue() != nil {
			cat = r.Catalogue()
		} else {
			cat = telemetry.DefaultCatalogue()
		}
	}

	specs, err := loadCatalogueSpecs(cat)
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
			return nil, fmt.Errorf("cost: workspace admitter: %w", err)
		}
	}

	interval := cfg.Interval
	if interval <= 0 {
		interval = DefaultInterval
	}
	inventoryMaxAge := cfg.InventoryMaxAge
	if inventoryMaxAge <= 0 {
		inventoryMaxAge = DefaultInventoryMaxAge
	}
	recheck := cfg.CapabilityRecheckInterval
	if recheck <= 0 {
		recheck = scheduler.DefaultCapabilityRecheckInterval
	}
	maxFetches := cfg.MaxFetchesPerTick
	if maxFetches < 0 {
		return nil, fmt.Errorf("cost: max fetches per tick must be >= 0, got %d", maxFetches)
	}
	if maxFetches == 0 {
		maxFetches = DefaultMaxFetchesPerTick
	}
	maxTracked := cfg.MaxTrackedRunsPerOrg
	if maxTracked < 0 {
		return nil, fmt.Errorf("cost: max tracked runs per org must be >= 0, got %d", maxTracked)
	}
	if maxTracked == 0 {
		maxTracked = DefaultMaxTrackedRunsPerOrg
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
		specs:                     specs,
		interval:                  interval,
		inventoryMaxAge:           inventoryMaxAge,
		capabilityRecheckInterval: recheck,
		maxFetchesPerTick:         maxFetches,
		maxTrackedRunsPerOrg:      maxTracked,
		maxDedupEntries:           max(maxTracked*4, 40_000),
		financialDetailEnabled:    cfg.FinancialDetailEnabled,
		clock:                     clk,
		orgState:                  make(map[string]*orgRuntimeState),
	}, nil
}

func loadCatalogueSpecs(cat *telemetry.Catalogue) (catalogueSpecs, error) {
	currencySpec, err := lookupDimensionSpec(cat, telemetry.MetricCostDelta, telemetry.AttrCurrency)
	if err != nil {
		return catalogueSpecs{}, err
	}
	specs := catalogueSpecs{
		currency: currencySpec,
	}
	if _, ok := cat.Lookup(MetricCostEstimateCount); ok {
		statusSpec, err := lookupDimensionSpec(cat, MetricCostEstimateCount, telemetry.AttrStatus)
		if err != nil {
			return catalogueSpecs{}, err
		}
		specs.status = statusSpec
		specs.hasCountMetric = true
	}
	if _, ok := cat.Lookup(MetricCostPrior); ok {
		if _, err := lookupDimensionSpec(cat, MetricCostPrior, telemetry.AttrCurrency); err != nil {
			return catalogueSpecs{}, err
		}
		specs.hasPriorMetric = true
	}
	if _, ok := cat.Lookup(MetricCostProposed); ok {
		if _, err := lookupDimensionSpec(cat, MetricCostProposed, telemetry.AttrCurrency); err != nil {
			return catalogueSpecs{}, err
		}
		specs.hasProposedMetric = true
	}
	return specs, nil
}

func lookupDimensionSpec(cat *telemetry.Catalogue, instrument, key string) (telemetry.DimensionSpec, error) {
	inst, ok := cat.Lookup(instrument)
	if !ok {
		return telemetry.DimensionSpec{}, fmt.Errorf("cost: instrument %q missing from catalogue", instrument)
	}
	for _, d := range inst.Dimensions {
		if d.Key == key {
			return d, nil
		}
	}
	return telemetry.DimensionSpec{}, fmt.Errorf("cost: dimension %q missing from instrument %q", key, instrument)
}

// FinancialDetailEnabled reports whether monetary amounts are emitted.
func (c *Collector) FinancialDetailEnabled() bool {
	return c.financialDetailEnabled
}

// QueueDepth returns the number of queued cost-estimate fetches pending for orgName.
func (c *Collector) QueueDepth(orgName string) int {
	c.mu.RLock()
	st := c.orgState[orgName]
	c.mu.RUnlock()
	if st == nil {
		return 0
	}
	st.stateMu.Lock()
	defer st.stateMu.Unlock()
	return len(st.pendingQueue)
}

// OnRunsChanged implements runs.ChangeObserver. It tracks changed runs without
// cost estimates as unavailable and queues changed runs with CostEstimateID != ""
// for bounded per-tick fetching with (cost_estimate_id, status) deduplication.
func (c *Collector) OnRunsChanged(_ context.Context, org config.OrganizationConfig, changes []runs.ChangedRun) {
	if len(changes) == 0 || org.Name == "" {
		return
	}
	effectiveName := org.EffectiveName()
	st := c.getOrgState(effectiveName)
	inv, hasInv := c.lookupInventory(org)

	st.stateMu.Lock()
	defer st.stateMu.Unlock()

	orgID := org.ID
	if orgID == "" && hasInv && inv.OrganizationID != "" {
		orgID = inv.OrganizationID
	}
	if orgID == "" && st.resolvedOrgID != "" {
		orgID = st.resolvedOrgID
	}
	if orgID == "" {
		for _, ch := range changes {
			if ch.Run.OrganizationID != "" {
				orgID = ch.Run.OrganizationID
				break
			}
		}
	}
	if orgID == "" {
		orgID, _ = orgid.Resolve("", "", c.inventory, effectiveName, org.Name)
	}
	if orgID == "" {
		// Runs are only reported once the ID is known, so this is not
		// expected; never key the queue by the configured name.
		return
	}
	host := st.resolvedHost
	if host == "" && hasInv && inv.Host != "" {
		host = inv.Host
	}
	if host == "" {
		host = extractHost("", org.EffectiveAPIURL())
	}
	streamKey := StreamKey(host, orgID)
	_ = c.ensureRestoredLocked(st, streamKey)

	var latestObservedAt time.Time

	for _, ch := range changes {
		run := ch.Run
		if run.ID == "" {
			continue
		}
		if run.OrganizationID != "" && st.resolvedOrgID == "" {
			st.resolvedOrgID = run.OrganizationID
		}
		observedAt := ch.ObservedAt.UTC()
		if observedAt.IsZero() {
			observedAt = c.clock().UTC()
		}

		st.nextSeq++
		tr := st.trackedRuns[run.ID]
		if tr == nil {
			tr = &trackedRunState{RunID: run.ID}
			st.trackedRuns[run.ID] = tr
		}
		tr.OrganizationID = cmp.Or(run.OrganizationID, tr.OrganizationID)
		tr.WorkspaceID = cmp.Or(run.WorkspaceID, tr.WorkspaceID)
		tr.ProjectID = cmp.Or(run.ProjectID, tr.ProjectID)
		tr.RunStatus = run.Status
		if !run.CreatedAt.IsZero() {
			tr.CreatedAt = run.CreatedAt
		}
		if !run.UpdatedAt.IsZero() {
			tr.UpdatedAt = run.UpdatedAt
		}
		if observedAt.After(latestObservedAt) {
			latestObservedAt = observedAt
		}
		tr.Seq = st.nextSeq
		tr.ObservedAt = observedAt

		if run.CostEstimateID == "" {
			tr.CostEstimateID = ""
			tr.HasEstimate = false
			tr.Estimate = parsedCostEstimate{}
			tr.Status = StatusUnavailable
			continue
		}

		tr.CostEstimateID = run.CostEstimateID

		// If this cost estimate has already reached a terminal status, reuse it
		// without scheduling another HTTP read.
		if st.terminalEstimates[run.CostEstimateID] {
			if cached, ok := st.estimatesByID[run.CostEstimateID]; ok {
				tr.Estimate = cached.clone()
				tr.HasEstimate = true
				tr.Status = cached.Status
			} else {
				tr.Status = StatusUnavailable
			}
			continue
		}

		// Reuse any non-terminal cached status while waiting for the next fetch.
		if cached, ok := st.estimatesByID[run.CostEstimateID]; ok {
			tr.Estimate = cached.clone()
			tr.HasEstimate = true
			tr.Status = cached.Status
		} else {
			tr.Status = StatusPending
		}

		key := dedupKey{CostEstimateID: run.CostEstimateID, RunStatus: run.Status}
		if st.fetchedKeys[key] || st.queuedKeys[key] {
			continue
		}

		// If this run already has a pending queue item for the same cost estimate
		// at an older run status, upgrade it in place to avoid redundant work.
		upgraded := false
		for i := range st.pendingQueue {
			if st.pendingQueue[i].RunID == run.ID && st.pendingQueue[i].CostEstimateID == run.CostEstimateID {
				oldKey := dedupKey{CostEstimateID: st.pendingQueue[i].CostEstimateID, RunStatus: st.pendingQueue[i].RunStatus}
				delete(st.queuedKeys, oldKey)
				st.pendingQueue[i].RunStatus = run.Status
				st.pendingQueue[i].WorkspaceID = tr.WorkspaceID
				st.pendingQueue[i].ProjectID = tr.ProjectID
				st.pendingQueue[i].QueuedAt = observedAt
				st.queuedKeys[key] = true
				upgraded = true
				break
			}
		}
		if !upgraded {
			st.pendingQueue = append(st.pendingQueue, pendingFetch{
				RunID:          run.ID,
				CostEstimateID: run.CostEstimateID,
				RunStatus:      run.Status,
				WorkspaceID:    tr.WorkspaceID,
				ProjectID:      tr.ProjectID,
				QueuedAt:       observedAt,
			})
			st.queuedKeys[key] = true
		}
	}

	c.pruneTrackedRunsLocked(st)
	if latestObservedAt.IsZero() {
		latestObservedAt = c.clock().UTC()
	}
	_ = c.persistOrgStateLocked(st, streamKey, latestObservedAt)
}

// Collect processes up to MaxFetchesPerTick queued cost-estimate reads for org
// and publishes updated coverage and opt-in financial metrics.
func (c *Collector) Collect(ctx context.Context, org config.OrganizationConfig, client *transport.Client) (CollectResult, error) {
	return c.CollectAt(ctx, org, client, c.clock().UTC(), c.interval)
}

// CollectAt processes up to MaxFetchesPerTick queued cost-estimate reads for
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

	rc, err := c.resolveOrgContext(org, client, st, collectedAt)
	if err != nil {
		// Nothing safe to label a failure with until the ID is known; the
		// scheduler retries the job and /status shows it failing.
		return CollectResult{}, scheduler.AsTransient(err)
	}
	partKey := c.partitionKey(rc.host, rc.orgID)
	streamKey := StreamKey(rc.host, rc.orgID)

	if err := c.ensureRestored(st, streamKey); err != nil {
		safeErr := sanitizeError(err)
		c.recordFailure(ctx, partKey, interval, collectedAt, safeErr)
		return CollectResult{}, safeErr
	}

	toFetch := c.popPendingBatch(st)

	var (
		attempted        int
		succeeded        int
		failed           int
		dedupHits        int
		sawNotFound      bool
		sawDenied        bool
		sawTransient     bool
		sawMalformed     bool
		lastDeniedErr    error
		lastTransientErr error
		retryItems       []pendingFetch
		deniedItems      []pendingFetch
	)

	for idx, item := range toFetch {
		if ctx.Err() != nil {
			c.requeueFront(st, append([]pendingFetch{item}, toFetch[idx+1:]...))
			return CollectResult{}, ctx.Err()
		}

		// Skip duplicate fetch if an earlier item in the batch already resolved
		// this cost estimate to a terminal status.
		if c.tryApplyTerminalCache(st, item) {
			dedupHits++
			continue
		}

		escapedID, err := transport.EscapePathSegment(item.CostEstimateID)
		if err != nil {
			failed++
			sawMalformed = true
			c.applyNonFetchStatus(st, item, StatusUnavailable, true, collectedAt)
			continue
		}

		attempted++
		resp, err := client.GetJSONAPIResource(ctx, "/api/v2/cost-estimates/"+escapedID)
		if err == nil {
			parsed, decErr := decodeCostEstimateResource(resp.Data, c.specs.currency, c.financialDetailEnabled, collectedAt)
			if decErr != nil {
				failed++
				sawMalformed = true
				c.applyNonFetchStatus(st, item, StatusUnknown, false, collectedAt)
				continue
			}
			succeeded++
			c.recordFetchedEstimate(st, item, parsed)
			continue
		}

		if ctx.Err() != nil {
			c.requeueFront(st, append([]pendingFetch{item}, toFetch[idx+1:]...))
			return CollectResult{}, ctx.Err()
		}

		var te *transport.Error
		if transport.IsAbsent(err) || (errors.As(err, &te) && te.StatusCode == http.StatusNotFound) {
			failed++
			sawNotFound = true
			c.recordUnavailable404(st, item, collectedAt)
			continue
		}
		if transport.IsDenied(err) {
			failed++
			sawDenied = true
			lastDeniedErr = sanitizeTransportError(err)
			deniedItems = append(deniedItems, item)
			continue
		}
		if transport.IsRetryable(err) {
			failed++
			sawTransient = true
			lastTransientErr = sanitizeTransportError(err)
			retryItems = append(retryItems, item)
			continue
		}

		failed++
		sawMalformed = true
		c.applyNonFetchStatus(st, item, StatusUnknown, false, collectedAt)
	}

	if len(retryItems) > 0 {
		c.requeueFront(st, retryItems)
	}

	if attempted > 0 && succeeded == 0 {
		if sawDenied {
			c.requeueFront(st, deniedItems)
			_ = c.persistOrgState(st, streamKey, collectedAt)
			c.recordFailure(ctx, partKey, interval, collectedAt, lastDeniedErr)
			return CollectResult{
				OrganizationName: org.Name,
				OrganizationID:   rc.orgID,
				CollectedAt:      collectedAt,
				Coverage:         snapshot.CoverageDenied,
				FetchesAttempted: attempted,
				FetchesFailed:    failed,
				DeduplicatedHits: dedupHits,
				PendingQueueLen:  c.queueDepth(st),
			}, lastDeniedErr
		}
		if sawTransient {
			_ = c.persistOrgState(st, streamKey, collectedAt)
			c.recordFailure(ctx, partKey, interval, collectedAt, lastTransientErr)
			return CollectResult{
				OrganizationName: org.Name,
				OrganizationID:   rc.orgID,
				CollectedAt:      collectedAt,
				Coverage:         snapshot.CoverageUnavailable,
				FetchesAttempted: attempted,
				FetchesFailed:    failed,
				DeduplicatedHits: dedupHits,
				PendingQueueLen:  c.queueDepth(st),
			}, lastTransientErr
		}
	}

	// If some fetches succeeded and others got 403, classify those isolated 403
	// estimates as unavailable rather than dropping the healthy workspace data.
	for _, item := range deniedItems {
		c.applyNonFetchStatus(st, item, StatusUnavailable, false, collectedAt)
	}

	if c.shouldReconcileInventory(rc, collectedAt) {
		c.reconcileTrackedRunsWithInventory(st, rc.inventory.Workspaces)
	}

	if err := c.persistOrgState(st, streamKey, collectedAt); err != nil {
		safeErr := sanitizeError(err)
		c.recordFailure(ctx, partKey, interval, collectedAt, safeErr)
		return CollectResult{}, safeErr
	}

	remainingQueue := c.queueDepth(st)
	coverage := snapshot.CoverageHealthy
	switch {
	case attempted > 0 && succeeded == 0 && sawNotFound && !sawMalformed:
		coverage = snapshot.CoverageUnavailable
	case remainingQueue > 0 || failed > 0 || sawNotFound || sawDenied || sawTransient || sawMalformed:
		coverage = snapshot.CoveragePartial
	}

	records, statusCounts, pendingQueueLen, latestAmounts := c.snapshotRecords(st, rc)
	admission, err := c.resolveAdmission(rc, records)
	if err != nil {
		safeErr := sanitizeError(err)
		c.recordFailure(ctx, partKey, interval, collectedAt, safeErr)
		return CollectResult{}, safeErr
	}

	observations, err := c.buildObservations(rc.orgID, admission, records, latestAmounts, collectedAt)
	if err != nil {
		safeErr := sanitizeError(err)
		c.recordFailure(ctx, partKey, interval, collectedAt, safeErr)
		return CollectResult{}, safeErr
	}

	if err := c.writer.Publish(snapshot.PartitionUpdate{
		Key:          partKey,
		Observations: observations,
		Coverage:     coverage,
		CollectedAt:  collectedAt,
		Interval:     interval,
		Complete:     true,
	}); err != nil {
		return CollectResult{}, fmt.Errorf("cost: publish snapshot for %q: %w", effectiveName, sanitizeError(err))
	}

	res := CollectResult{
		OrganizationName: org.Name,
		OrganizationID:   rc.orgID,
		CollectedAt:      collectedAt,
		Coverage:         coverage,
		StatusCounts:     statusCounts,
		Records:          records,
		FetchesAttempted: attempted,
		FetchesSucceeded: succeeded,
		FetchesFailed:    failed,
		DeduplicatedHits: dedupHits,
		PendingQueueLen:  pendingQueueLen,
		Observations:     observations,
	}
	return res.Clone(), nil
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

func (c *Collector) popPendingBatch(st *orgRuntimeState) []pendingFetch {
	st.stateMu.Lock()
	defer st.stateMu.Unlock()
	if len(st.pendingQueue) == 0 {
		return nil
	}
	n := min(c.maxFetchesPerTick, len(st.pendingQueue))
	batch := make([]pendingFetch, n)
	copy(batch, st.pendingQueue[:n])
	remaining := make([]pendingFetch, len(st.pendingQueue)-n)
	copy(remaining, st.pendingQueue[n:])
	st.pendingQueue = remaining
	for _, item := range batch {
		delete(st.queuedKeys, dedupKey{CostEstimateID: item.CostEstimateID, RunStatus: item.RunStatus})
	}
	return batch
}

func (c *Collector) requeueFront(st *orgRuntimeState, items []pendingFetch) {
	if len(items) == 0 {
		return
	}
	st.stateMu.Lock()
	defer st.stateMu.Unlock()
	prepended := make([]pendingFetch, 0, len(items)+len(st.pendingQueue))
	for _, item := range items {
		k := dedupKey{CostEstimateID: item.CostEstimateID, RunStatus: item.RunStatus}
		if st.queuedKeys[k] {
			continue
		}
		st.queuedKeys[k] = true
		prepended = append(prepended, item)
	}
	st.pendingQueue = append(prepended, st.pendingQueue...)
}

func (c *Collector) queueDepth(st *orgRuntimeState) int {
	st.stateMu.Lock()
	defer st.stateMu.Unlock()
	return len(st.pendingQueue)
}

func (c *Collector) tryApplyTerminalCache(st *orgRuntimeState, item pendingFetch) bool {
	st.stateMu.Lock()
	defer st.stateMu.Unlock()
	if !st.terminalEstimates[item.CostEstimateID] {
		return false
	}
	if cached, ok := st.estimatesByID[item.CostEstimateID]; ok {
		if tr := st.trackedRuns[item.RunID]; tr != nil && tr.CostEstimateID == item.CostEstimateID {
			tr.Estimate = cached.clone()
			tr.HasEstimate = true
			tr.Status = cached.Status
			tr.ObservedAt = cached.FetchedAt
		}
	}
	return true
}

func (c *Collector) recordFetchedEstimate(st *orgRuntimeState, item pendingFetch, parsed parsedCostEstimate) {
	st.stateMu.Lock()
	defer st.stateMu.Unlock()

	k := dedupKey{CostEstimateID: item.CostEstimateID, RunStatus: item.RunStatus}
	c.recordFetchedKeyLocked(st, k)
	c.storeEstimateLocked(st, parsed)
	if parsed.Terminal {
		st.terminalEstimates[item.CostEstimateID] = true
	}

	if tr := st.trackedRuns[item.RunID]; tr != nil && tr.CostEstimateID == item.CostEstimateID {
		tr.Estimate = parsed.clone()
		tr.HasEstimate = true
		tr.Status = parsed.Status
		tr.ObservedAt = parsed.FetchedAt
	}
}

func (c *Collector) recordUnavailable404(st *orgRuntimeState, item pendingFetch, collectedAt time.Time) {
	st.stateMu.Lock()
	defer st.stateMu.Unlock()

	k := dedupKey{CostEstimateID: item.CostEstimateID, RunStatus: item.RunStatus}
	c.recordFetchedKeyLocked(st, k)
	parsed := parsedCostEstimate{
		ID:        item.CostEstimateID,
		Terminal:  true,
		Status:    StatusUnavailable,
		FetchedAt: collectedAt,
	}
	c.storeEstimateLocked(st, parsed)
	st.terminalEstimates[item.CostEstimateID] = true

	if tr := st.trackedRuns[item.RunID]; tr != nil && tr.CostEstimateID == item.CostEstimateID {
		tr.Estimate = parsed.clone()
		tr.HasEstimate = true
		tr.Status = StatusUnavailable
		tr.ObservedAt = collectedAt
	}
}

func (c *Collector) applyNonFetchStatus(st *orgRuntimeState, item pendingFetch, status EstimateStatus, terminal bool, collectedAt time.Time) {
	st.stateMu.Lock()
	defer st.stateMu.Unlock()

	k := dedupKey{CostEstimateID: item.CostEstimateID, RunStatus: item.RunStatus}
	c.recordFetchedKeyLocked(st, k)
	if terminal {
		st.terminalEstimates[item.CostEstimateID] = true
	}
	if tr := st.trackedRuns[item.RunID]; tr != nil && tr.CostEstimateID == item.CostEstimateID {
		tr.Estimate = parsedCostEstimate{
			ID:        item.CostEstimateID,
			Terminal:  terminal,
			Status:    status,
			FetchedAt: collectedAt,
		}
		tr.HasEstimate = true
		tr.Status = status
		tr.ObservedAt = collectedAt
	}
}

func (c *Collector) recordFetchedKeyLocked(st *orgRuntimeState, k dedupKey) {
	if st.fetchedKeys[k] {
		return
	}
	st.fetchedKeys[k] = true
	st.fetchedOrder = append(st.fetchedOrder, k)
	for len(st.fetchedOrder) > c.maxDedupEntries {
		oldest := st.fetchedOrder[0]
		st.fetchedOrder = st.fetchedOrder[1:]
		delete(st.fetchedKeys, oldest)
	}
}

func (c *Collector) storeEstimateLocked(st *orgRuntimeState, parsed parsedCostEstimate) {
	if _, exists := st.estimatesByID[parsed.ID]; !exists {
		st.estimateOrder = append(st.estimateOrder, parsed.ID)
	}
	st.estimatesByID[parsed.ID] = parsed.clone()
	for len(st.estimateOrder) > c.maxDedupEntries {
		oldest := st.estimateOrder[0]
		st.estimateOrder = st.estimateOrder[1:]
		delete(st.estimatesByID, oldest)
		delete(st.terminalEstimates, oldest)
	}
}

func (c *Collector) pruneTrackedRunsLocked(st *orgRuntimeState) {
	if len(st.trackedRuns) <= c.maxTrackedRunsPerOrg {
		return
	}
	latestByWS := latestRunIDByWorkspace(st.trackedRuns)
	evictable := make([]*trackedRunState, 0, len(st.trackedRuns))
	protected := make([]*trackedRunState, 0, len(latestByWS))
	for id, tr := range st.trackedRuns {
		if tr.WorkspaceID != "" && latestByWS[tr.WorkspaceID] == id {
			protected = append(protected, tr)
			continue
		}
		evictable = append(evictable, tr)
	}
	slices.SortFunc(evictable, compareTrackedRunOrder)
	for _, tr := range evictable {
		if len(st.trackedRuns) <= c.maxTrackedRunsPerOrg {
			return
		}
		delete(st.trackedRuns, tr.RunID)
	}
	if len(st.trackedRuns) <= c.maxTrackedRunsPerOrg {
		return
	}
	// Fallback when distinct observed workspaces exceed MaxTrackedRunsPerOrg:
	// evict the oldest workspace's latest run deterministically by ObservedAt,
	// Seq, then RunID so the configured bound is strictly enforced.
	slices.SortFunc(protected, compareLatestFallbackOrder)
	for _, tr := range protected {
		if len(st.trackedRuns) <= c.maxTrackedRunsPerOrg {
			return
		}
		delete(st.trackedRuns, tr.RunID)
	}
}

func compareLatestFallbackOrder(a, b *trackedRunState) int {
	if !a.ObservedAt.Equal(b.ObservedAt) {
		if a.ObservedAt.Before(b.ObservedAt) {
			return -1
		}
		return 1
	}
	if c := cmp.Compare(a.Seq, b.Seq); c != 0 {
		return c
	}
	return cmp.Compare(a.RunID, b.RunID)
}

func latestRunIDByWorkspace(runsMap map[string]*trackedRunState) map[string]string {
	latest := make(map[string]*trackedRunState)
	for _, tr := range runsMap {
		if tr.WorkspaceID == "" {
			continue
		}
		cur := latest[tr.WorkspaceID]
		if cur == nil || compareTrackedRunOrder(cur, tr) < 0 {
			latest[tr.WorkspaceID] = tr
		}
	}
	out := make(map[string]string, len(latest))
	for wsID, tr := range latest {
		out[wsID] = tr.RunID
	}
	return out
}

func compareTrackedRunOrder(a, b *trackedRunState) int {
	if !a.CreatedAt.Equal(b.CreatedAt) {
		if a.CreatedAt.Before(b.CreatedAt) {
			return -1
		}
		return 1
	}
	if !a.UpdatedAt.Equal(b.UpdatedAt) {
		if a.UpdatedAt.Before(b.UpdatedAt) {
			return -1
		}
		return 1
	}
	if c := cmp.Compare(a.Seq, b.Seq); c != 0 {
		return c
	}
	return cmp.Compare(a.RunID, b.RunID)
}

type resolvedOrgContext struct {
	host               string
	orgID              string
	hasInventory       bool
	hasFreshInventory  bool
	inventory          inventory.OrgInventory
	projectByWorkspace map[string]string
}

func (c *Collector) resolveOrgContext(
	org config.OrganizationConfig,
	client *transport.Client,
	st *orgRuntimeState,
	collectedAt time.Time,
) (resolvedOrgContext, error) {
	host := extractHost(client.Origin(), org.EffectiveAPIURL())
	inv, hasInv := c.lookupInventory(org)

	st.stateMu.Lock()
	orgID := org.ID
	if orgID == "" && hasInv && inv.OrganizationID != "" {
		orgID = inv.OrganizationID
	}
	if orgID == "" && st.resolvedOrgID != "" {
		orgID = st.resolvedOrgID
	}
	if orgID == "" {
		orgID, _ = orgid.Resolve("", "", c.inventory, org.EffectiveName(), org.Name)
	}
	if orgID == "" {
		st.stateMu.Unlock()
		return resolvedOrgContext{}, fmt.Errorf("cost: %w for %q", orgid.ErrUnknown, org.EffectiveName())
	}
	st.resolvedOrgID = orgID
	st.resolvedHost = host
	st.stateMu.Unlock()

	var projByWS map[string]string
	if hasInv && len(inv.Workspaces) > 0 {
		projByWS = make(map[string]string, len(inv.Workspaces))
		for wsID, ws := range inv.Workspaces {
			if ws.ProjectID != "" {
				projByWS[wsID] = ws.ProjectID
			}
		}
	}

	hasFreshInv := hasInv &&
		inv.OrganizationID == orgID &&
		!inv.CollectedAt.IsZero() &&
		collectedAt.Sub(inv.CollectedAt) <= c.inventoryMaxAge

	return resolvedOrgContext{
		host:               host,
		orgID:              orgID,
		hasInventory:       hasInv,
		hasFreshInventory:  hasFreshInv,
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

func (c *Collector) snapshotRecords(
	st *orgRuntimeState,
	rc resolvedOrgContext,
) ([]RunEstimateRecord, map[EstimateStatus]int, int, []trackedRunAmount) {
	st.stateMu.Lock()
	defer st.stateMu.Unlock()

	counts := make(map[EstimateStatus]int)
	records := make([]RunEstimateRecord, 0, len(st.trackedRuns))

	ids := make([]string, 0, len(st.trackedRuns))
	for id := range st.trackedRuns {
		ids = append(ids, id)
	}
	slices.Sort(ids)

	latestByWS := latestRunIDByWorkspace(st.trackedRuns)
	var latestAmounts []trackedRunAmount

	for _, id := range ids {
		tr := st.trackedRuns[id]
		projID := tr.ProjectID
		if tr.WorkspaceID != "" && rc.projectByWorkspace != nil {
			if invProj := rc.projectByWorkspace[tr.WorkspaceID]; invProj != "" && (rc.hasFreshInventory || projID == "") {
				projID = invProj
				tr.ProjectID = invProj
			}
		}
		status := tr.Status
		if !status.IsValid() {
			status = StatusUnknown
		}
		counts[status]++

		rec := RunEstimateRecord{
			RunID:          tr.RunID,
			CostEstimateID: tr.CostEstimateID,
			OrganizationID: rc.orgID,
			WorkspaceID:    tr.WorkspaceID,
			ProjectID:      projID,
			RunStatus:      tr.RunStatus,
			Status:         status,
			ObservedAt:     tr.ObservedAt,
		}
		if tr.HasEstimate {
			rec.ResourcesCount = cloneIntPtr(tr.Estimate.ResourcesCount)
			rec.MatchedResourcesCount = cloneIntPtr(tr.Estimate.MatchedResourcesCount)
			rec.UnmatchedResourcesCount = cloneIntPtr(tr.Estimate.UnmatchedResourcesCount)
			if c.financialDetailEnabled {
				rec.Currency = tr.Estimate.Currency
				if tr.Estimate.DeltaRat != nil {
					v := ratToFloat64(tr.Estimate.DeltaRat)
					rec.DeltaMonthlyCost = &v
				}
				if tr.Estimate.PriorRat != nil {
					v := ratToFloat64(tr.Estimate.PriorRat)
					rec.PriorMonthlyCost = &v
				}
				if tr.Estimate.ProposedRat != nil {
					v := ratToFloat64(tr.Estimate.ProposedRat)
					rec.ProposedMonthlyCost = &v
				}

				isLatestForWS := tr.WorkspaceID == "" || latestByWS[tr.WorkspaceID] == id
				if isLatestForWS && (tr.Estimate.DeltaRat != nil || tr.Estimate.PriorRat != nil || tr.Estimate.ProposedRat != nil) {
					latestAmounts = append(latestAmounts, trackedRunAmount{
						workspaceID: tr.WorkspaceID,
						projectID:   projID,
						currency:    c.specs.currency.Normalize(tr.Estimate.Currency),
						delta:       cloneRat(tr.Estimate.DeltaRat),
						prior:       cloneRat(tr.Estimate.PriorRat),
						proposed:    cloneRat(tr.Estimate.ProposedRat),
					})
				}
			}
		}
		records = append(records, rec)
	}

	return records, counts, len(st.pendingQueue), latestAmounts
}

func (c *Collector) resolveAdmission(rc resolvedOrgContext, records []RunEstimateRecord) (telemetry.AdmissionResult, error) {
	if rc.hasInventory && rc.inventory.Admission.OrganizationID == rc.orgID {
		if err := rc.inventory.Admission.Validate(); err == nil {
			return rc.inventory.Admission, nil
		}
	}
	wsSet := make(map[string]struct{})
	for _, r := range records {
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
		return telemetry.AdmissionResult{}, fmt.Errorf("cost: admit fallback workspaces: %w", err)
	}
	return adm, nil
}

func (c *Collector) buildObservations(
	orgID string,
	admission telemetry.AdmissionResult,
	records []RunEstimateRecord,
	latestAmounts []trackedRunAmount,
	collectedAt time.Time,
) ([]telemetry.Observation, error) {
	var out []telemetry.Observation

	if c.specs.hasCountMetric {
		countObs, err := c.buildEstimateCountObservations(orgID, admission, records, collectedAt)
		if err != nil {
			return nil, err
		}
		out = append(out, countObs...)
	}

	if !c.financialDetailEnabled || len(latestAmounts) == 0 {
		return out, nil
	}

	deltaObs, err := c.buildCurrencyAmountObservations(
		telemetry.MetricCostDelta,
		orgID,
		admission,
		latestAmounts,
		collectedAt,
		func(r trackedRunAmount) *big.Rat { return r.delta },
	)
	if err != nil {
		return nil, err
	}
	out = append(out, deltaObs...)

	if c.specs.hasPriorMetric {
		priorObs, err := c.buildCurrencyAmountObservations(
			MetricCostPrior,
			orgID,
			admission,
			latestAmounts,
			collectedAt,
			func(r trackedRunAmount) *big.Rat { return r.prior },
		)
		if err != nil {
			return nil, err
		}
		out = append(out, priorObs...)
	}

	if c.specs.hasProposedMetric {
		proposedObs, err := c.buildCurrencyAmountObservations(
			MetricCostProposed,
			orgID,
			admission,
			latestAmounts,
			collectedAt,
			func(r trackedRunAmount) *big.Rat { return r.proposed },
		)
		if err != nil {
			return nil, err
		}
		out = append(out, proposedObs...)
	}

	return out, nil
}

func (c *Collector) buildEstimateCountObservations(
	orgID string,
	admission telemetry.AdmissionResult,
	records []RunEstimateRecord,
	collectedAt time.Time,
) ([]telemetry.Observation, error) {
	wsPoints := make([]telemetry.EntityPoint, 0, len(records))
	orgOnlyByStatus := make(map[string]float64)

	for _, r := range records {
		status := c.specs.status.Normalize(string(r.Status))
		if r.WorkspaceID == "" {
			orgOnlyByStatus[status]++
			continue
		}
		wsPoints = append(wsPoints, telemetry.EntityPoint{
			OrganizationID: orgID,
			ProjectID:      r.ProjectID,
			EntityID:       r.WorkspaceID,
			Attributes: []telemetry.Attribute{
				{Key: telemetry.AttrStatus, Value: status},
			},
			Value: 1,
		})
	}

	if len(wsPoints) == 0 && len(orgOnlyByStatus) == 0 {
		emptyAttrs := [][]telemetry.Attribute{
			{{Key: telemetry.AttrStatus, Value: telemetry.ValueUnknown}},
		}
		return telemetry.BuildWorkspaceRollupsWithAdmission(
			c.catalogue,
			MetricCostEstimateCount,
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
			MetricCostEstimateCount,
			admission,
			wsPoints,
			collectedAt,
		)
		if err != nil {
			return nil, fmt.Errorf("cost: build estimate count rollups: %w", err)
		}
		out = obs
	}

	if len(orgOnlyByStatus) > 0 {
		out = mergeOrgDimensionCounts(out, MetricCostEstimateCount, telemetry.AttrStatus, orgID, orgOnlyByStatus, collectedAt)
	}
	return out, nil
}

type trackedRunAmount struct {
	workspaceID string
	projectID   string
	currency    string
	delta       *big.Rat
	prior       *big.Rat
	proposed    *big.Rat
}

func (c *Collector) buildCurrencyAmountObservations(
	instrument string,
	orgID string,
	admission telemetry.AdmissionResult,
	amounts []trackedRunAmount,
	collectedAt time.Time,
	pick func(trackedRunAmount) *big.Rat,
) ([]telemetry.Observation, error) {
	wsPoints := make([]telemetry.EntityPoint, 0, len(amounts))
	orgRats := make(map[string]*big.Rat)
	projRats := make(map[string]map[string]*big.Rat)
	orgOnlyRats := make(map[string]*big.Rat)

	addRat := func(m map[string]*big.Rat, cur string, val *big.Rat) {
		if existing, ok := m[cur]; ok {
			existing.Add(existing, val)
			return
		}
		m[cur] = new(big.Rat).Set(val)
	}

	for _, amt := range amounts {
		val := pick(amt)
		if val == nil {
			continue
		}
		cur := c.specs.currency.Normalize(amt.currency)
		if cur == "" || cur == telemetry.ValueUnknown {
			continue
		}
		addRat(orgRats, cur, val)

		if amt.workspaceID == "" {
			addRat(orgOnlyRats, cur, val)
			continue
		}
		if amt.projectID != "" {
			if projRats[amt.projectID] == nil {
				projRats[amt.projectID] = make(map[string]*big.Rat)
			}
			addRat(projRats[amt.projectID], cur, val)
		}
		wsPoints = append(wsPoints, telemetry.EntityPoint{
			OrganizationID: orgID,
			ProjectID:      amt.projectID,
			EntityID:       amt.workspaceID,
			Attributes: []telemetry.Attribute{
				{Key: telemetry.AttrCurrency, Value: cur},
			},
			Value: ratToFloat64(val),
		})
	}

	if len(wsPoints) == 0 && len(orgOnlyRats) == 0 {
		return nil, nil
	}

	var out []telemetry.Observation
	if len(wsPoints) > 0 {
		obs, err := telemetry.BuildWorkspaceRollupsWithAdmission(
			c.catalogue,
			instrument,
			admission,
			wsPoints,
			collectedAt,
		)
		if err != nil {
			return nil, fmt.Errorf("cost: build %s rollups: %w", instrument, err)
		}
		out = obs
	}

	// Replace float-summed organization and project totals with exact big.Rat sums
	// so multi-workspace sums like 10.10 + 20.20 - 30.30 stay exact without float drift.
	for i := range out {
		cur := attrValue(out[i].Attributes, telemetry.AttrCurrency)
		switch out[i].Scope {
		case telemetry.ScopeOrganization:
			if sum, ok := orgRats[cur]; ok {
				out[i].Value = ratToFloat64(sum)
			}
		case telemetry.ScopeProject:
			if pm := projRats[out[i].ProjectID]; pm != nil {
				if sum, ok := pm[cur]; ok {
					out[i].Value = ratToFloat64(sum)
				}
			}
		}
	}

	if len(orgOnlyRats) > 0 {
		existingOrgCurrencies := make(map[string]bool)
		for _, o := range out {
			if o.Scope == telemetry.ScopeOrganization {
				existingOrgCurrencies[attrValue(o.Attributes, telemetry.AttrCurrency)] = true
			}
		}
		currencies := make([]string, 0, len(orgOnlyRats))
		for cur := range orgOnlyRats {
			if !existingOrgCurrencies[cur] {
				currencies = append(currencies, cur)
			}
		}
		slices.Sort(currencies)
		for _, cur := range currencies {
			obs := telemetry.NewGauge(
				instrument,
				telemetry.ScopeOrganization,
				orgID,
				ratToFloat64(orgOnlyRats[cur]),
				telemetry.Attribute{Key: telemetry.AttrCurrency, Value: cur},
			).WithObservedAt(collectedAt)
			if err := c.catalogue.ValidateObservation(obs); err != nil {
				return nil, fmt.Errorf("cost: validate %s org-only observation: %w", instrument, err)
			}
			out = append(out, obs)
		}
	}

	return out, nil
}

func mergeOrgDimensionCounts(
	existing []telemetry.Observation,
	instrument, attrKey, orgID string,
	extra map[string]float64,
	collectedAt time.Time,
) []telemetry.Observation {
	idxByVal := make(map[string]int)
	for i, obs := range existing {
		if obs.Scope == telemetry.ScopeOrganization && obs.Instrument == instrument {
			if val := attrValue(obs.Attributes, attrKey); val != "" {
				idxByVal[val] = i
			}
		}
	}
	vals := make([]string, 0, len(extra))
	for v := range extra {
		vals = append(vals, v)
	}
	slices.Sort(vals)
	for _, v := range vals {
		if idx, ok := idxByVal[v]; ok {
			existing[idx].Value += extra[v]
		} else {
			existing = append(existing, telemetry.NewGauge(
				instrument,
				telemetry.ScopeOrganization,
				orgID,
				extra[v],
				telemetry.Attribute{Key: attrKey, Value: v},
			).WithObservedAt(collectedAt))
		}
	}
	return existing
}

func attrValue(attrs []telemetry.Attribute, key string) string {
	for _, a := range attrs {
		if a.Key == key {
			return a.Value
		}
	}
	return ""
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
	_ = c.writer.RecordFailure(key, cov, interval, collectedAt, sanitizeError(err).Error())
}

func sanitizeError(err error) error {
	if err == nil {
		return nil
	}
	var te *transport.Error
	if errors.As(err, &te) {
		return sanitizeTransportError(err)
	}
	if transport.IsCanceled(err) {
		return err
	}
	return fmt.Errorf("cost: collection failed")
}

func (c *Collector) normalizeTime(t time.Time) time.Time {
	if t.IsZero() {
		return c.clock().UTC()
	}
	return t.UTC()
}

func validateCollectInputs(org config.OrganizationConfig, client *transport.Client) error {
	if client == nil {
		return fmt.Errorf("cost: transport client must not be nil")
	}
	if org.Name == "" {
		return fmt.Errorf("cost: organization name must not be empty")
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

func (c *Collector) shouldReconcileInventory(rc resolvedOrgContext, collectedAt time.Time) bool {
	if !rc.hasInventory || rc.inventory.OrganizationID != rc.orgID {
		return false
	}
	if rc.inventory.CollectedAt.IsZero() || rc.inventory.Workspaces == nil {
		return false
	}
	if err := rc.inventory.Admission.Validate(); err != nil {
		return false
	}
	if collectedAt.Sub(rc.inventory.CollectedAt) > c.inventoryMaxAge {
		return false
	}
	if reader, ok := c.writer.(snapshot.Reader); ok {
		invPart := snapshot.PartitionKey{
			Product:        productName,
			Host:           rc.host,
			OrganizationID: rc.orgID,
			Collector:      "inventory",
			Scope:          telemetry.ScopeOrganization,
		}
		view := reader.ReadAt(collectedAt)
		for _, p := range view.Partitions {
			if p.Key == invPart {
				return !p.Expired && p.ReportedCoverage == snapshot.CoverageHealthy
			}
		}
	}
	return true
}

func (c *Collector) reconcileTrackedRunsWithInventory(st *orgRuntimeState, visibleWorkspaces map[string]inventory.WorkspaceRecord) {
	st.stateMu.Lock()
	defer st.stateMu.Unlock()

	for runID, tr := range st.trackedRuns {
		if tr.WorkspaceID == "" {
			continue
		}
		if _, exists := visibleWorkspaces[tr.WorkspaceID]; !exists {
			delete(st.trackedRuns, runID)
		}
	}

	if len(st.pendingQueue) > 0 {
		kept := st.pendingQueue[:0]
		for _, item := range st.pendingQueue {
			if item.WorkspaceID != "" {
				if _, exists := visibleWorkspaces[item.WorkspaceID]; !exists {
					delete(st.queuedKeys, dedupKey{CostEstimateID: item.CostEstimateID, RunStatus: item.RunStatus})
					continue
				}
			}
			kept = append(kept, item)
		}
		st.pendingQueue = kept
	}
}

type persistedCostEstimate struct {
	ID                      string         `json:"id"`
	RawStatus               string         `json:"raw_status,omitempty"`
	Terminal                bool           `json:"terminal,omitempty"`
	Status                  EstimateStatus `json:"status"`
	ResourcesCount          *int           `json:"resources_count,omitempty"`
	MatchedResourcesCount   *int           `json:"matched_resources_count,omitempty"`
	UnmatchedResourcesCount *int           `json:"unmatched_resources_count,omitempty"`
	Currency                string         `json:"currency,omitempty"`
	DeltaMonthlyCost        string         `json:"delta_monthly_cost,omitempty"`
	PriorMonthlyCost        string         `json:"prior_monthly_cost,omitempty"`
	ProposedMonthlyCost     string         `json:"proposed_monthly_cost,omitempty"`
	FetchedAt               time.Time      `json:"fetched_at,omitempty"`
}

type persistedTrackedRun struct {
	RunID          string         `json:"run_id"`
	CostEstimateID string         `json:"cost_estimate_id,omitempty"`
	OrganizationID string         `json:"organization_id,omitempty"`
	WorkspaceID    string         `json:"workspace_id,omitempty"`
	ProjectID      string         `json:"project_id,omitempty"`
	RunStatus      string         `json:"run_status,omitempty"`
	CreatedAt      time.Time      `json:"created_at,omitempty"`
	UpdatedAt      time.Time      `json:"updated_at,omitempty"`
	Seq            uint64         `json:"seq,omitempty"`
	HasEstimate    bool           `json:"has_estimate,omitempty"`
	Status         EstimateStatus `json:"status"`
	ObservedAt     time.Time      `json:"observed_at,omitempty"`
}

type persistedOrgState struct {
	Version           int                     `json:"version"`
	ResolvedOrgID     string                  `json:"resolved_org_id,omitempty"`
	NextSeq           uint64                  `json:"next_seq,omitempty"`
	PendingQueue      []pendingFetch          `json:"pending_queue,omitempty"`
	FetchedKeys       []dedupKey              `json:"fetched_keys,omitempty"`
	TerminalEstimates []string                `json:"terminal_estimates,omitempty"`
	Estimates         []persistedCostEstimate `json:"estimates,omitempty"`
	TrackedRuns       []persistedTrackedRun   `json:"tracked_runs,omitempty"`
}

func (c *Collector) ensureRestored(st *orgRuntimeState, key checkpoint.StreamKey) error {
	if c.checkpoints == nil {
		return nil
	}
	st.stateMu.Lock()
	defer st.stateMu.Unlock()
	return c.ensureRestoredLocked(st, key)
}

func (c *Collector) ensureRestoredLocked(st *orgRuntimeState, key checkpoint.StreamKey) error {
	if c.checkpoints == nil {
		return nil
	}
	if st.hasRestored && st.restoredKey == key {
		return nil
	}
	cur, ok, err := c.checkpoints.Cursor(key)
	if err != nil {
		return err
	}
	st.hasRestored = true
	st.restoredKey = key
	if !ok || cur.Token == "" {
		return nil
	}
	var snap persistedOrgState
	if err := json.Unmarshal([]byte(cur.Token), &snap); err != nil {
		return fmt.Errorf("decode persisted cost state: %w", err)
	}
	if snap.ResolvedOrgID != "" && st.resolvedOrgID == "" {
		st.resolvedOrgID = snap.ResolvedOrgID
	}
	if snap.NextSeq > st.nextSeq {
		st.nextSeq = snap.NextSeq
	}
	for _, k := range snap.FetchedKeys {
		c.recordFetchedKeyLocked(st, k)
	}
	for _, ceID := range snap.TerminalEstimates {
		if ceID != "" {
			st.terminalEstimates[ceID] = true
		}
	}
	restoredEstimates := make(map[string]parsedCostEstimate, len(snap.Estimates))
	for _, pe := range snap.Estimates {
		if pe.ID == "" {
			continue
		}
		est := parsedCostEstimate{
			ID:                      pe.ID,
			RawStatus:               pe.RawStatus,
			Terminal:                pe.Terminal,
			Status:                  pe.Status,
			ResourcesCount:          cloneIntPtr(pe.ResourcesCount),
			MatchedResourcesCount:   cloneIntPtr(pe.MatchedResourcesCount),
			UnmatchedResourcesCount: cloneIntPtr(pe.UnmatchedResourcesCount),
			FetchedAt:               pe.FetchedAt,
		}
		if c.financialDetailEnabled {
			normCur := c.specs.currency.Normalize(pe.Currency)
			if normCur != "" && normCur != telemetry.ValueUnknown {
				est.Currency = normCur
				if state, rat, raw := parseDecimalString(pe.DeltaMonthlyCost); state == decimalValid {
					est.DeltaRat = rat
					est.DeltaRaw = raw
				}
				if state, rat, raw := parseDecimalString(pe.PriorMonthlyCost); state == decimalValid {
					est.PriorRat = rat
					est.PriorRaw = raw
				}
				if state, rat, raw := parseDecimalString(pe.ProposedMonthlyCost); state == decimalValid {
					est.ProposedRat = rat
					est.ProposedRaw = raw
				}
			}
		}
		restoredEstimates[est.ID] = est
		if _, exists := st.estimatesByID[pe.ID]; !exists {
			c.storeEstimateLocked(st, est)
		}
		if est.Terminal {
			st.terminalEstimates[est.ID] = true
		}
	}
	for _, item := range snap.PendingQueue {
		k := dedupKey{CostEstimateID: item.CostEstimateID, RunStatus: item.RunStatus}
		if st.queuedKeys[k] || st.fetchedKeys[k] || st.terminalEstimates[item.CostEstimateID] {
			continue
		}
		st.pendingQueue = append(st.pendingQueue, item)
		st.queuedKeys[k] = true
	}
	for _, ptr := range snap.TrackedRuns {
		if ptr.RunID == "" {
			continue
		}
		if _, exists := st.trackedRuns[ptr.RunID]; exists {
			continue
		}
		tr := &trackedRunState{
			RunID:          ptr.RunID,
			CostEstimateID: ptr.CostEstimateID,
			OrganizationID: ptr.OrganizationID,
			WorkspaceID:    ptr.WorkspaceID,
			ProjectID:      ptr.ProjectID,
			RunStatus:      ptr.RunStatus,
			CreatedAt:      ptr.CreatedAt,
			UpdatedAt:      ptr.UpdatedAt,
			Seq:            ptr.Seq,
			Status:         ptr.Status,
			ObservedAt:     ptr.ObservedAt,
		}
		if ptr.HasEstimate && ptr.CostEstimateID != "" {
			if est, found := restoredEstimates[ptr.CostEstimateID]; found {
				tr.Estimate = est.clone()
				tr.HasEstimate = true
			} else if est, found := st.estimatesByID[ptr.CostEstimateID]; found {
				tr.Estimate = est.clone()
				tr.HasEstimate = true
			}
		}
		// If a retained run references a CostEstimateID whose estimate payload is
		// missing (or was persisted without currency/amounts while financial detail
		// was off and financial detail is now enabled), enqueue it for re-fetch.
		needsReconstruct := tr.CostEstimateID != "" &&
			(!tr.HasEstimate || (c.financialDetailEnabled && tr.Estimate.Status == StatusComplete && tr.Estimate.Currency == "" && tr.Estimate.DeltaRat == nil))
		if needsReconstruct {
			delete(st.terminalEstimates, tr.CostEstimateID)
			k := dedupKey{CostEstimateID: tr.CostEstimateID, RunStatus: tr.RunStatus}
			delete(st.fetchedKeys, k)
			if !st.queuedKeys[k] {
				st.pendingQueue = append(st.pendingQueue, pendingFetch{
					RunID:          tr.RunID,
					CostEstimateID: tr.CostEstimateID,
					RunStatus:      tr.RunStatus,
					WorkspaceID:    tr.WorkspaceID,
					ProjectID:      tr.ProjectID,
					QueuedAt:       tr.ObservedAt,
				})
				st.queuedKeys[k] = true
			}
		}
		st.trackedRuns[ptr.RunID] = tr
	}
	c.pruneTrackedRunsLocked(st)
	return nil
}

func (c *Collector) persistOrgState(st *orgRuntimeState, key checkpoint.StreamKey, now time.Time) error {
	if c.checkpoints == nil {
		return nil
	}
	st.stateMu.Lock()
	defer st.stateMu.Unlock()
	return c.persistOrgStateLocked(st, key, now)
}

func (c *Collector) toPersistedEstimate(est parsedCostEstimate) persistedCostEstimate {
	pe := persistedCostEstimate{
		ID:                      est.ID,
		RawStatus:               est.RawStatus,
		Terminal:                est.Terminal,
		Status:                  est.Status,
		ResourcesCount:          cloneIntPtr(est.ResourcesCount),
		MatchedResourcesCount:   cloneIntPtr(est.MatchedResourcesCount),
		UnmatchedResourcesCount: cloneIntPtr(est.UnmatchedResourcesCount),
		FetchedAt:               est.FetchedAt,
	}
	// Never persist monetary amounts or currency into checkpoint.Store
	// when FinancialDetailEnabled is false.
	if c.financialDetailEnabled && est.Currency != "" && est.Currency != telemetry.ValueUnknown && est.DeltaRaw != "" {
		pe.Currency = est.Currency
		pe.DeltaMonthlyCost = est.DeltaRaw
		pe.PriorMonthlyCost = est.PriorRaw
		pe.ProposedMonthlyCost = est.ProposedRaw
	}
	return pe
}

func (c *Collector) persistOrgStateLocked(st *orgRuntimeState, key checkpoint.StreamKey, now time.Time) error {
	if c.checkpoints == nil {
		return nil
	}
	snap := persistedOrgState{
		Version:       persistedStateVersion,
		ResolvedOrgID: st.resolvedOrgID,
		NextSeq:       st.nextSeq,
		PendingQueue:  slices.Clone(st.pendingQueue),
		FetchedKeys:   slices.Clone(st.fetchedOrder),
	}
	terminalSet := make(map[string]bool, len(st.terminalEstimates))
	for id := range st.terminalEstimates {
		terminalSet[id] = true
	}
	persistedEstIDs := make(map[string]bool, len(st.estimateOrder))
	if len(st.estimateOrder) > 0 {
		snap.Estimates = make([]persistedCostEstimate, 0, len(st.estimateOrder))
		for _, id := range st.estimateOrder {
			est, ok := st.estimatesByID[id]
			if !ok {
				continue
			}
			snap.Estimates = append(snap.Estimates, c.toPersistedEstimate(est))
			persistedEstIDs[est.ID] = true
		}
	}
	if len(st.trackedRuns) > 0 {
		ids := make([]string, 0, len(st.trackedRuns))
		for id := range st.trackedRuns {
			ids = append(ids, id)
		}
		slices.Sort(ids)
		snap.TrackedRuns = make([]persistedTrackedRun, 0, len(ids))
		for _, id := range ids {
			tr := st.trackedRuns[id]
			// Always persist estimates referenced by retained runs even if they
			// were evicted from the bounded general estimatesByID cache.
			if tr.HasEstimate && tr.Estimate.ID != "" {
				if !persistedEstIDs[tr.Estimate.ID] {
					snap.Estimates = append(snap.Estimates, c.toPersistedEstimate(tr.Estimate))
					persistedEstIDs[tr.Estimate.ID] = true
				}
				if tr.Estimate.Terminal {
					terminalSet[tr.Estimate.ID] = true
				}
			}
			snap.TrackedRuns = append(snap.TrackedRuns, persistedTrackedRun{
				RunID:          tr.RunID,
				CostEstimateID: tr.CostEstimateID,
				OrganizationID: tr.OrganizationID,
				WorkspaceID:    tr.WorkspaceID,
				ProjectID:      tr.ProjectID,
				RunStatus:      tr.RunStatus,
				CreatedAt:      tr.CreatedAt,
				UpdatedAt:      tr.UpdatedAt,
				Seq:            tr.Seq,
				HasEstimate:    tr.HasEstimate,
				Status:         tr.Status,
				ObservedAt:     tr.ObservedAt,
			})
		}
	}
	if len(terminalSet) > 0 {
		snap.TerminalEstimates = make([]string, 0, len(terminalSet))
		for id := range terminalSet {
			snap.TerminalEstimates = append(snap.TerminalEstimates, id)
		}
		slices.Sort(snap.TerminalEstimates)
	}
	raw, err := json.Marshal(snap)
	if err != nil {
		return fmt.Errorf("encode cost checkpoint state: %w", err)
	}
	if now.IsZero() {
		now = c.clock().UTC()
	}
	_, err = c.checkpoints.CommitPage(key, checkpoint.PageCommit{
		Cursor: &checkpoint.Cursor{
			Token:     string(raw),
			UpdatedAt: now.UTC(),
		},
	})
	return err
}

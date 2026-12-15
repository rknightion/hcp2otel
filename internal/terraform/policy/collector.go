package policy

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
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
	"github.com/rknightion/hcp2otel/internal/terraform/orgid"
	"github.com/rknightion/hcp2otel/internal/terraform/runs"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

const (
	productName   = "terraform"
	collectorName = "policy"
	streamName    = "policy"

	activePrefixCheck       = "check:"
	activePrefixPending     = "pending:"
	activePrefixStage       = "stage:"
	activePrefixEvalOutcome = "evalout:"
	activePrefixTaskResult  = "tresult:"
	activePrefixListCursor  = "listpage:"
)

var (
	_ runs.ChangeObserver = (*Collector)(nil)

	errStopPolicySetScan = errors.New("policy: stop policy-sets pagination")
	errStopDetailCap     = errors.New("policy: stop detail pagination on fetch cap")
)

type pendingRunItem struct {
	run runs.RunRecord
}

type memoryDedup struct {
	set   map[string]struct{}
	order []string
	limit int
}

func newMemoryDedup(limit int) *memoryDedup {
	if limit <= 0 {
		limit = DefaultMaxMemoryDedup
	}
	return &memoryDedup{
		set:   make(map[string]struct{}),
		limit: limit,
	}
}

func (m *memoryDedup) has(id string) bool {
	_, ok := m.set[id]
	return ok
}

func (m *memoryDedup) add(id string) {
	if _, ok := m.set[id]; ok {
		return
	}
	if len(m.order) >= m.limit {
		evict := m.order[0]
		m.order = m.order[1:]
		delete(m.set, evict)
	}
	m.set[id] = struct{}{}
	m.order = append(m.order, id)
}

type orgRuntimeState struct {
	opMu sync.Mutex

	resolvedOrgID         string
	policySetsDeniedUntil time.Time
	hasPolicySetsCache    bool
	cachedPolicySets      []PolicySetRecord

	pendingMu    sync.Mutex
	pendingRuns  map[string]pendingRunItem
	pendingOrder []string

	memDedup               *memoryDedup
	memTrackedChecks       map[string]PolicyCheckRecord
	memPendingRuns         map[string]runs.RunRecord
	memPendingStages       map[string]TaskStageRecord
	memPendingEvalOutcomes map[string]PolicyCheckRecord
	memPendingTaskResults  map[string]TaskResultRecord
	memListCursors         map[string]int
}

// Collector collects HCP Terraform legacy Sentinel policy checks, current OPA
// and Sentinel policy evaluations, organization policy-set metadata, and run
// task stages/results. It implements runs.ChangeObserver for change-driven
// ingestion and exposes Collect/CollectAt/Job for bounded scheduled execution.
type Collector struct {
	writer                         snapshot.Writer
	checkpoints                    *checkpoint.Store
	inventory                      inventory.Provider
	catalogue                      *telemetry.Catalogue
	admitter                       *telemetry.EntityAdmitter
	interval                       time.Duration
	capabilityRecheckInterval      time.Duration
	pageSize                       int
	maxFetchesPerTick              int
	maxPolicySetPages              int
	maxPendingRuns                 int
	gaugeRetention                 time.Duration
	maxTrackedChecks               int
	jobClass                       scheduler.JobClass
	emitDecisionLogs               bool
	discoverStagePolicyEvaluations bool
	collectPolicySetOutcomes       bool
	collectTaskResultOutcomes      bool
	clientProvider                 func(org config.OrganizationConfig) *transport.Client
	fetchOnChange                  bool
	onHint                         func(org config.OrganizationConfig)
	clock                          func() time.Time

	hasPolicySetMetric         bool
	hasPolicySetPostureMetric  bool
	hasPolicyEvalMetric        bool
	hasPolicySetOutcomeMetric  bool
	hasOverrideMetric          bool
	hasTaskStageMetric         bool
	hasTaskResultMetric        bool
	hasTaskResultOutcomeMetric bool
	enforcementSpec            telemetry.DimensionSpec
	policyResultSpec           telemetry.DimensionSpec
	policyKindSpec             telemetry.DimensionSpec
	policySetScopeSpec         telemetry.DimensionSpec
	boolSpec                   telemetry.DimensionSpec
	taskStageSpec              telemetry.DimensionSpec
	taskStatusSpec             telemetry.DimensionSpec
	taskEnforcementSpec        telemetry.DimensionSpec
	mu                         sync.RWMutex
	orgState                   map[string]*orgRuntimeState
	registeredClients          map[string]*transport.Client
}

// NewCollector constructs a validated policy Collector.
func NewCollector(cfg Config) (*Collector, error) {
	if cfg.Writer == nil {
		return nil, fmt.Errorf("policy: snapshot writer must not be nil")
	}

	cat := cfg.Catalogue
	if cat == nil {
		if cp, ok := cfg.Writer.(interface{ Catalogue() *telemetry.Catalogue }); ok && cp.Catalogue() != nil {
			cat = cp.Catalogue()
		} else {
			cat = telemetry.DefaultCatalogue()
		}
	}

	enfSpec, err := lookupDimensionSpec(cat, telemetry.MetricPolicyCount, telemetry.AttrEnforcement)
	if err != nil {
		return nil, err
	}
	resSpec, err := lookupDimensionSpec(cat, telemetry.MetricPolicyCount, telemetry.AttrResult)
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
			return nil, fmt.Errorf("policy: workspace admitter: %w", err)
		}
	}

	interval := cfg.Interval
	if interval <= 0 {
		interval = DefaultInterval
	}
	recheck := cfg.CapabilityRecheckInterval
	if recheck <= 0 {
		recheck = scheduler.DefaultCapabilityRecheckInterval
	}
	if cfg.PageSize < 0 || cfg.PageSize > 100 {
		return nil, fmt.Errorf("policy: page size must be between 0 and 100, got %d", cfg.PageSize)
	}
	maxFetches := cfg.MaxFetchesPerTick
	if maxFetches <= 0 {
		maxFetches = DefaultMaxFetchesPerTick
	}
	maxPolicySetPages := cfg.MaxPolicySetPages
	if maxPolicySetPages <= 0 {
		maxPolicySetPages = DefaultMaxPolicySetPages
	}
	maxPendingRuns := cfg.MaxPendingRuns
	if maxPendingRuns <= 0 {
		maxPendingRuns = DefaultMaxPendingRuns
	}
	gaugeRetention := cfg.GaugeRetention
	if gaugeRetention <= 0 {
		gaugeRetention = DefaultGaugeRetention
	}
	maxTrackedChecks := cfg.MaxTrackedChecks
	if maxTrackedChecks <= 0 {
		maxTrackedChecks = DefaultMaxTrackedChecks
	}
	jobClass := cfg.JobClass
	if jobClass == "" {
		jobClass = scheduler.ClassDetail
	}
	if jobClass != scheduler.ClassDetail && jobClass != scheduler.ClassStandard {
		return nil, fmt.Errorf("policy: job class must be %q or %q, got %q", scheduler.ClassDetail, scheduler.ClassStandard, jobClass)
	}

	emitLogs := cfg.Checkpoints != nil
	if cfg.EmitDecisionLogs != nil {
		emitLogs = *cfg.EmitDecisionLogs
	}
	clk := cfg.Clock
	if clk == nil {
		clk = time.Now
	}

	_, hasPolicySet := cat.Lookup(MetricPolicySetCount)
	_, hasPolicySetPosture := cat.Lookup(MetricPolicySetPostureCount)
	_, hasPolicyEval := cat.Lookup(MetricPolicyEvaluationCount)
	_, hasPolicySetOutcome := cat.Lookup(MetricPolicySetOutcomeCount)
	_, hasOverride := cat.Lookup(MetricPolicyOverrideCount)
	_, hasTaskStage := cat.Lookup(MetricTaskStageCount)
	_, hasTaskResult := cat.Lookup(MetricTaskResultCount)
	_, hasTaskResultOutcome := cat.Lookup(MetricTaskResultOutcomeCount)

	return &Collector{
		writer:                         cfg.Writer,
		checkpoints:                    cfg.Checkpoints,
		inventory:                      cfg.Inventory,
		catalogue:                      cat,
		admitter:                       admitter,
		interval:                       interval,
		capabilityRecheckInterval:      recheck,
		pageSize:                       cfg.PageSize,
		maxFetchesPerTick:              maxFetches,
		maxPolicySetPages:              maxPolicySetPages,
		maxPendingRuns:                 maxPendingRuns,
		gaugeRetention:                 gaugeRetention,
		maxTrackedChecks:               maxTrackedChecks,
		jobClass:                       jobClass,
		emitDecisionLogs:               emitLogs,
		discoverStagePolicyEvaluations: cfg.DiscoverStagePolicyEvaluations,
		collectPolicySetOutcomes:       cfg.CollectPolicySetOutcomes,
		collectTaskResultOutcomes:      cfg.CollectTaskResultOutcomes,
		clientProvider:                 cfg.ClientProvider,
		fetchOnChange:                  cfg.FetchOnChange,
		onHint:                         cfg.OnHint,
		clock:                          clk,
		hasPolicySetMetric:             hasPolicySet,
		hasPolicySetPostureMetric:      hasPolicySetPosture,
		hasPolicyEvalMetric:            hasPolicyEval,
		hasPolicySetOutcomeMetric:      hasPolicySetOutcome,
		hasOverrideMetric:              hasOverride,
		hasTaskStageMetric:             hasTaskStage,
		hasTaskResultMetric:            hasTaskResult,
		hasTaskResultOutcomeMetric:     hasTaskResultOutcome,
		enforcementSpec:                enfSpec,
		policyResultSpec:               resSpec,
		policyKindSpec:                 enumSpec(PolicyKinds),
		policySetScopeSpec:             enumSpec(PolicySetScopes),
		boolSpec:                       enumSpec(BoolStrings),
		taskStageSpec:                  enumSpec(TaskStageNames),
		taskStatusSpec:                 enumSpec(TaskStatuses),
		taskEnforcementSpec:            enumSpec(TaskEnforcements),
		orgState:                       make(map[string]*orgRuntimeState),
		registeredClients:              make(map[string]*transport.Client),
	}, nil
}

func enumSpec(vals []string) telemetry.DimensionSpec {
	return telemetry.DimensionSpec{
		Kind:          telemetry.DimensionEnum,
		AllowedValues: vals,
	}
}

func lookupDimensionSpec(cat *telemetry.Catalogue, instrument, key string) (telemetry.DimensionSpec, error) {
	inst, ok := cat.Lookup(instrument)
	if !ok {
		return telemetry.DimensionSpec{}, fmt.Errorf("policy: instrument %q missing from catalogue", instrument)
	}
	for _, d := range inst.Dimensions {
		if d.Key == key {
			return d, nil
		}
	}
	return telemetry.DimensionSpec{}, fmt.Errorf("policy: dimension %q missing from instrument %q", key, instrument)
}

// RegisterClient associates a read-only API transport client with orgName for
// immediate change-driven collection when Config.FetchOnChange is enabled.
func (c *Collector) RegisterClient(orgName string, client *transport.Client) {
	if orgName == "" || client == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.registeredClients[orgName] = client
}

// PendingRunCount returns the number of queued changed runs awaiting collection for orgName.
func (c *Collector) PendingRunCount(orgName string) int {
	c.mu.RLock()
	st := c.orgState[orgName]
	c.mu.RUnlock()
	if st == nil {
		return 0
	}
	st.pendingMu.Lock()
	defer st.pendingMu.Unlock()
	return len(st.pendingRuns)
}

// OnRunsChanged implements runs.ChangeObserver. It deduplicates and queues
// changed runs for bounded processing, triggers an optional scheduler hint,
// and optionally fetches immediately when FetchOnChange is enabled with a client.
func (c *Collector) OnRunsChanged(ctx context.Context, org config.OrganizationConfig, changes []runs.ChangedRun) {
	if len(changes) == 0 || org.Name == "" {
		return
	}
	st := c.getOrgState(org.EffectiveName())

	enqueued := 0
	st.pendingMu.Lock()
	for _, ch := range changes {
		if ch.Run.ID == "" {
			continue
		}
		if existing, ok := st.pendingRuns[ch.Run.ID]; ok {
			st.pendingRuns[ch.Run.ID] = pendingRunItem{
				run: mergeRunRecord(existing.run, ch.Run),
			}
			enqueued++
			continue
		}
		for len(st.pendingRuns) >= c.maxPendingRuns && len(st.pendingOrder) > 0 {
			dropID := st.pendingOrder[0]
			st.pendingOrder = st.pendingOrder[1:]
			delete(st.pendingRuns, dropID)
		}
		st.pendingRuns[ch.Run.ID] = pendingRunItem{run: ch.Run.Clone()}
		st.pendingOrder = append(st.pendingOrder, ch.Run.ID)
		enqueued++
	}
	st.pendingMu.Unlock()

	if enqueued == 0 {
		return
	}
	if c.onHint != nil {
		c.onHint(org)
	}
	if c.fetchOnChange {
		if client := c.clientForOrg(org); client != nil {
			_, _ = c.collectWithOptions(ctx, org, client, c.clock().UTC(), c.interval, false)
		}
	}
}

// Collect performs a bounded policy and run-task collection pass for org using
// the collector's configured clock and interval.
func (c *Collector) Collect(ctx context.Context, org config.OrganizationConfig, client *transport.Client) (CollectResult, error) {
	return c.CollectAt(ctx, org, client, c.clock().UTC(), c.interval)
}

// CollectAt performs a bounded policy and run-task collection pass for org at
// collectedAt using interval for snapshot freshness tracking.
func (c *Collector) CollectAt(
	ctx context.Context,
	org config.OrganizationConfig,
	client *transport.Client,
	collectedAt time.Time,
	interval time.Duration,
) (CollectResult, error) {
	return c.collectWithOptions(ctx, org, client, collectedAt, interval, true)
}

// CollectPolicySets performs a bounded organization policy-sets scan for org
// using the collector's configured clock and interval.
func (c *Collector) CollectPolicySets(ctx context.Context, org config.OrganizationConfig, client *transport.Client) (CollectResult, error) {
	return c.CollectPolicySetsAt(ctx, org, client, c.clock().UTC(), c.interval)
}

// CollectPolicySetsAt performs an organization-scoped policy-sets scan at
// collectedAt without draining or fetching run-scoped policy/task details.
func (c *Collector) CollectPolicySetsAt(
	ctx context.Context,
	org config.OrganizationConfig,
	client *transport.Client,
	collectedAt time.Time,
	interval time.Duration,
) (CollectResult, error) {
	if client == nil {
		return CollectResult{}, fmt.Errorf("policy: transport client must not be nil")
	}
	if org.Name == "" {
		return CollectResult{}, fmt.Errorf("policy: organization name must not be empty")
	}
	collectedAt = c.normalizeTime(collectedAt)
	if interval <= 0 {
		interval = c.interval
	}

	effectiveName := org.EffectiveName()
	st := c.getOrgState(effectiveName)
	st.opMu.Lock()
	defer st.opMu.Unlock()

	rc, err := c.resolveOrgContext(org, client, st)
	if err != nil {
		// Nothing safe to label a failure with until the ID is known; the
		// scheduler retries the job and /status shows it failing.
		return CollectResult{}, scheduler.AsTransient(err)
	}
	streamKey := StreamKey(rc.host, rc.orgID)
	partKey := c.partitionKey(rc.host, rc.orgID)

	trackedChecks, _, _, _, _, _, err := c.loadPersistedState(st, streamKey)
	if err != nil {
		c.recordFailure(ctx, partKey, interval, collectedAt, err)
		return CollectResult{}, fmt.Errorf("policy: load state for %q: %w", effectiveName, err)
	}

	psOutcome := c.fetchPolicySets(ctx, org.Name, rc.orgID, st, client, collectedAt)
	if psOutcome.available {
		st.hasPolicySetsCache = true
		st.cachedPolicySets = slices.Clone(psOutcome.sets)
	} else if psOutcome.denied {
		st.hasPolicySetsCache = false
		st.cachedPolicySets = nil
	}

	if !psOutcome.available && len(trackedChecks) == 0 {
		failErr := psOutcome.err
		if failErr == nil {
			failErr = &transport.Error{
				Class:   transport.ClassDenied,
				Message: "policy sets surface denied or unavailable",
			}
		}
		c.recordFailure(ctx, partKey, interval, collectedAt, failErr)
		return CollectResult{}, failErr
	}

	admission, err := c.resolveAdmission(rc, trackedChecks, workQueueOutcome{})
	if err != nil {
		c.recordFailure(ctx, partKey, interval, collectedAt, err)
		return CollectResult{}, err
	}

	coverage := snapshot.CoverageHealthy
	if psOutcome.denied || psOutcome.unavailable {
		coverage = snapshot.CoveragePartial
	}

	gaugeObs, err := c.buildGaugeObservations(rc.orgID, admission, trackedChecks, psOutcome, false, collectedAt)
	if err != nil {
		c.recordFailure(ctx, partKey, interval, collectedAt, err)
		return CollectResult{}, err
	}

	if err := c.writer.Publish(snapshot.PartitionUpdate{
		Key:          partKey,
		Observations: gaugeObs,
		Coverage:     coverage,
		CollectedAt:  collectedAt,
		Interval:     interval,
		Complete:     true,
	}); err != nil {
		return CollectResult{}, fmt.Errorf("policy: publish policy_sets snapshot for %q: %w", effectiveName, err)
	}

	return CollectResult{
		OrganizationName:     org.Name,
		OrganizationID:       rc.orgID,
		CollectedAt:          collectedAt,
		Coverage:             coverage,
		PolicySets:           psOutcome.sets,
		PendingRunsRemaining: c.PendingRunCount(effectiveName),
	}, nil
}

// PolicySetsJob returns an opt-in organization-scoped scheduler.Job (defaulting
// to scheduler.ClassStandard) that polls /organizations/{org}/policy-sets.
func (c *Collector) PolicySetsJob(org config.OrganizationConfig, client *transport.Client, opts ...JobOption) scheduler.Job {
	jo := jobOptions{
		interval:                  c.interval,
		capabilityRecheckInterval: c.capabilityRecheckInterval,
		class:                     scheduler.ClassStandard,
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
		Class:                     jo.class,
		Interval:                  jo.interval,
		Timeout:                   jo.timeout,
		MaxJitter:                 jo.maxJitter,
		CapabilityRecheckInterval: jo.capabilityRecheckInterval,
		Run: func(ctx context.Context, rc scheduler.RunContext) error {
			now := c.clock().UTC()
			if rc.Clock != nil {
				now = rc.Clock.Now().UTC()
			}
			_, err := c.CollectPolicySetsAt(ctx, org, client, now, jo.interval)
			return err
		},
	}
}

// Job returns a ClassDetail (or ClassStandard when configured) scheduler.Job
// ready to register on scheduler.Scheduler.
func (c *Collector) Job(org config.OrganizationConfig, client *transport.Client, opts ...JobOption) scheduler.Job {
	jo := jobOptions{
		interval:                  c.interval,
		capabilityRecheckInterval: c.capabilityRecheckInterval,
		class:                     c.jobClass,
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
		Class:                     jo.class,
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

// StreamKey returns the canonical checkpoint.StreamKey used by the policy
// collector for an API host and immutable organization ID.
func StreamKey(host, orgID string) checkpoint.StreamKey {
	return checkpoint.StreamKey{
		Product:      productName,
		Source:       host,
		Organization: orgID,
		Stream:       streamName,
	}
}

type resolvedOrgContext struct {
	host               string
	orgID              string
	hasInventory       bool
	inventory          inventory.OrgInventory
	projectByWorkspace map[string]string
}

type policySetFetchOutcome struct {
	sets        []PolicySetRecord
	available   bool
	denied      bool
	unavailable bool
	err         error
}

type tickDedupView struct {
	store      *checkpoint.Store
	streamKey  checkpoint.StreamKey
	mem        *memoryDedup
	pendingAdd map[string]struct{}
}

func (d *tickDedupView) has(id string) (bool, error) {
	if _, ok := d.pendingAdd[id]; ok {
		return true, nil
	}
	if d.mem != nil && d.mem.has(id) {
		return true, nil
	}
	if d.store != nil {
		return d.store.HasDedup(d.streamKey, id)
	}
	return false, nil
}

func (d *tickDedupView) stage(id string) {
	d.pendingAdd[id] = struct{}{}
}

func (c *Collector) collectWithOptions(
	ctx context.Context,
	org config.OrganizationConfig,
	client *transport.Client,
	collectedAt time.Time,
	interval time.Duration,
	pollPolicySets bool,
) (CollectResult, error) {
	if client == nil {
		return CollectResult{}, fmt.Errorf("policy: transport client must not be nil")
	}
	if org.Name == "" {
		return CollectResult{}, fmt.Errorf("policy: organization name must not be empty")
	}

	collectedAt = c.normalizeTime(collectedAt)
	if interval <= 0 {
		interval = c.interval
	}

	effectiveName := org.EffectiveName()
	st := c.getOrgState(effectiveName)
	st.opMu.Lock()
	defer st.opMu.Unlock()

	rc, err := c.resolveOrgContext(org, client, st)
	if err != nil {
		// Nothing safe to label a failure with until the ID is known; the
		// scheduler retries the job and /status shows it failing.
		return CollectResult{}, scheduler.AsTransient(err)
	}
	streamKey := StreamKey(rc.host, rc.orgID)
	partKey := c.partitionKey(rc.host, rc.orgID)

	trackedChecks, persistedPendingRuns, cachedStages, cachedEvalOutcomes, cachedTaskResults, listCursors, err := c.loadPersistedState(st, streamKey)
	if err != nil {
		c.recordFailure(ctx, partKey, interval, collectedAt, err)
		return CollectResult{}, fmt.Errorf("policy: load state for %q: %w", effectiveName, err)
	}
	initialStageIDs := make(map[string]struct{}, len(cachedStages))
	for id := range cachedStages {
		initialStageIDs[id] = struct{}{}
	}
	initialEvalOutcomeKeys := make(map[string]struct{}, len(cachedEvalOutcomes))
	for k := range cachedEvalOutcomes {
		initialEvalOutcomeKeys[k] = struct{}{}
	}
	initialTaskResultIDs := make(map[string]struct{}, len(cachedTaskResults))
	for id := range cachedTaskResults {
		initialTaskResultIDs[id] = struct{}{}
	}
	initialCursorPaths := make(map[string]struct{}, len(listCursors))
	for p := range listCursors {
		initialCursorPaths[p] = struct{}{}
	}

	queuedRuns := c.drainPendingRuns(st)
	workQueue := mergeWorkQueue(queuedRuns, persistedPendingRuns, rc.projectByWorkspace)

	dedup := &tickDedupView{
		store:      c.checkpoints,
		streamKey:  streamKey,
		mem:        st.memDedup,
		pendingAdd: make(map[string]struct{}),
	}

	var psOutcome policySetFetchOutcome
	if pollPolicySets || !st.hasPolicySetsCache {
		psOutcome = c.fetchPolicySets(ctx, org.Name, rc.orgID, st, client, collectedAt)
		if psOutcome.available {
			st.hasPolicySetsCache = true
			st.cachedPolicySets = slices.Clone(psOutcome.sets)
		} else if psOutcome.denied {
			st.hasPolicySetsCache = false
			st.cachedPolicySets = nil
		}
	} else if st.hasPolicySetsCache {
		psOutcome = policySetFetchOutcome{
			sets:      slices.Clone(st.cachedPolicySets),
			available: true,
		}
	}

	if ctx.Err() != nil {
		c.requeueRuns(st, queuedRuns)
		return CollectResult{}, ctx.Err()
	}

	detailOut, err := c.processWorkQueue(ctx, rc, client, dedup, workQueue, cachedStages, cachedEvalOutcomes, cachedTaskResults, listCursors, collectedAt)
	if err != nil {
		c.requeueRuns(st, queuedRuns)
		c.recordFailure(ctx, partKey, interval, collectedAt, err)
		return CollectResult{}, err
	}

	// Determine whether any policy surface succeeded or if everything was
	// denied/unavailable without usable prior data.
	totalAttempted := len(workQueue)
	if pollPolicySets {
		totalAttempted++
	}
	allFailed := !psOutcome.available &&
		detailOut.succeededFetches == 0 &&
		(psOutcome.denied || psOutcome.unavailable || detailOut.deniedCount > 0 || detailOut.transientErr != nil) &&
		len(trackedChecks) == 0

	if allFailed && totalAttempted > 0 {
		c.requeueRuns(st, queuedRuns)
		failErr := psOutcome.err
		if detailOut.transientErr != nil {
			failErr = detailOut.transientErr
		} else if detailOut.firstDeniedErr != nil && failErr == nil {
			failErr = detailOut.firstDeniedErr
		}
		if failErr == nil {
			failErr = &transport.Error{
				Class:   transport.ClassDenied,
				Message: "policy surfaces denied or unavailable",
			}
		}
		c.recordFailure(ctx, partKey, interval, collectedAt, failErr)
		return CollectResult{}, failErr
	}

	// Merge newly observed policy checks/evaluations into trackedChecks and prune
	// aged/overflow entries cleanly.
	var pageCommit checkpoint.PageCommit
	for _, chk := range detailOut.checks {
		key := checkKey(chk.Source, chk.ID)
		trackedChecks[key] = chk
		if c.checkpoints != nil {
			rawMeta, encErr := json.Marshal(chk)
			if encErr != nil {
				c.requeueRuns(st, queuedRuns)
				return CollectResult{}, fmt.Errorf("policy: encode tracked check %q: %w", chk.ID, encErr)
			}
			ts := chk.ObservedAt
			if !chk.SourceTime.IsZero() {
				ts = chk.SourceTime
			}
			pageCommit.ActiveUpserts = append(pageCommit.ActiveUpserts, checkpoint.ActiveEntity{
				ID:        activePrefixCheck + key,
				FirstSeen: ts,
				LastSeen:  collectedAt,
				Metadata:  rawMeta,
			})
		}
	}

	prunedCheckEntityIDs := pruneTrackedChecks(trackedChecks, collectedAt, c.gaugeRetention, c.maxTrackedChecks)
	pageCommit.ActiveDeletes = append(pageCommit.ActiveDeletes, prunedCheckEntityIDs...)

	// Persist both still-pending runs and fetch-cap-deferred runs in durable
	// checkpoint state so a restart after a capped tick does not lose queued
	// work, and delete completed runs from active pending storage.
	durablePending := mergeWorkQueue(detailOut.stillPending, detailOut.requeue, rc.projectByWorkspace)
	for _, r := range durablePending {
		if c.checkpoints != nil {
			rawRun, encErr := json.Marshal(r)
			if encErr != nil {
				c.requeueRuns(st, queuedRuns)
				return CollectResult{}, fmt.Errorf("policy: encode pending run %q: %w", r.ID, encErr)
			}
			pageCommit.ActiveUpserts = append(pageCommit.ActiveUpserts, checkpoint.ActiveEntity{
				ID:        activePrefixPending + r.ID,
				FirstSeen: collectedAt,
				LastSeen:  collectedAt,
				Metadata:  rawRun,
			})
		}
	}
	for _, id := range detailOut.completedPendingIDs {
		if c.checkpoints != nil {
			pageCommit.ActiveDeletes = append(pageCommit.ActiveDeletes, activePrefixPending+id)
		}
	}

	// Persist cached terminal stages whose children are still pending, and delete
	// any stages whose children completed on this tick.
	if c.checkpoints != nil {
		for stageID, stg := range detailOut.pendingStages {
			rawStage, encErr := json.Marshal(stg)
			if encErr != nil {
				c.requeueRuns(st, queuedRuns)
				return CollectResult{}, fmt.Errorf("policy: encode pending stage %q: %w", stageID, encErr)
			}
			pageCommit.ActiveUpserts = append(pageCommit.ActiveUpserts, checkpoint.ActiveEntity{
				ID:        activePrefixStage + stageID,
				FirstSeen: collectedAt,
				LastSeen:  collectedAt,
				Metadata:  rawStage,
			})
		}
		for stageID := range initialStageIDs {
			if _, still := detailOut.pendingStages[stageID]; !still {
				pageCommit.ActiveDeletes = append(pageCommit.ActiveDeletes, activePrefixStage+stageID)
			}
		}

		for evalKey, chk := range detailOut.pendingEvalOutcomes {
			rawEval, encErr := json.Marshal(chk)
			if encErr != nil {
				c.requeueRuns(st, queuedRuns)
				return CollectResult{}, fmt.Errorf("policy: encode pending eval outcomes %q: %w", evalKey, encErr)
			}
			pageCommit.ActiveUpserts = append(pageCommit.ActiveUpserts, checkpoint.ActiveEntity{
				ID:        activePrefixEvalOutcome + evalKey,
				FirstSeen: collectedAt,
				LastSeen:  collectedAt,
				Metadata:  rawEval,
			})
		}
		for evalKey := range initialEvalOutcomeKeys {
			if _, still := detailOut.pendingEvalOutcomes[evalKey]; !still {
				pageCommit.ActiveDeletes = append(pageCommit.ActiveDeletes, activePrefixEvalOutcome+evalKey)
			}
		}

		for trID, tr := range detailOut.pendingTaskResults {
			rawTR, encErr := json.Marshal(tr)
			if encErr != nil {
				c.requeueRuns(st, queuedRuns)
				return CollectResult{}, fmt.Errorf("policy: encode pending task result %q: %w", trID, encErr)
			}
			pageCommit.ActiveUpserts = append(pageCommit.ActiveUpserts, checkpoint.ActiveEntity{
				ID:        activePrefixTaskResult + trID,
				FirstSeen: collectedAt,
				LastSeen:  collectedAt,
				Metadata:  rawTR,
			})
		}
		for trID := range initialTaskResultIDs {
			if _, still := detailOut.pendingTaskResults[trID]; !still {
				pageCommit.ActiveDeletes = append(pageCommit.ActiveDeletes, activePrefixTaskResult+trID)
			}
		}

		for path, pageNum := range detailOut.listCursors {
			rawCursor, encErr := json.Marshal(pageNum)
			if encErr != nil {
				c.requeueRuns(st, queuedRuns)
				return CollectResult{}, fmt.Errorf("policy: encode list cursor %q: %w", path, encErr)
			}
			pageCommit.ActiveUpserts = append(pageCommit.ActiveUpserts, checkpoint.ActiveEntity{
				ID:        activePrefixListCursor + path,
				FirstSeen: collectedAt,
				LastSeen:  collectedAt,
				Metadata:  rawCursor,
			})
		}
		for path := range initialCursorPaths {
			if _, still := detailOut.listCursors[path]; !still {
				pageCommit.ActiveDeletes = append(pageCommit.ActiveDeletes, activePrefixListCursor+path)
			}
		}
	}

	for _, id := range detailOut.terminalDedupIDs {
		pageCommit.DedupEntries = append(pageCommit.DedupEntries, checkpoint.DedupEntry{
			ID:         id,
			SourceTime: collectedAt,
		})
	}
	pageCommit.Events = append(pageCommit.Events, detailOut.events...)

	// Build and validate all metric observations BEFORE committing checkpoint
	// transactions so validation failures never burn deduplication keys.
	admission, err := c.resolveAdmission(rc, trackedChecks, detailOut)
	if err != nil {
		c.requeueRuns(st, queuedRuns)
		c.recordFailure(ctx, partKey, interval, collectedAt, err)
		return CollectResult{}, err
	}

	partial := psOutcome.denied || psOutcome.unavailable || detailOut.partial || detailOut.capped
	coverage := snapshot.CoverageHealthy
	if partial {
		coverage = snapshot.CoveragePartial
	}

	omitEmptyPolicyZeros := detailOut.deniedCount > 0 || detailOut.transientErr != nil
	gaugeObs, err := c.buildGaugeObservations(rc.orgID, admission, trackedChecks, psOutcome, omitEmptyPolicyZeros, collectedAt)
	if err != nil {
		c.requeueRuns(st, queuedRuns)
		c.recordFailure(ctx, partKey, interval, collectedAt, err)
		return CollectResult{}, err
	}

	counterDeltas, err := c.buildCounterDeltas(rc.orgID, admission, detailOut, collectedAt)
	if err != nil {
		c.requeueRuns(st, queuedRuns)
		c.recordFailure(ctx, partKey, interval, collectedAt, err)
		return CollectResult{}, err
	}

	if c.checkpoints != nil {
		if hasPageCommitWork(pageCommit) {
			if _, err := c.checkpoints.CommitPage(streamKey, pageCommit); err != nil {
				c.requeueRuns(st, queuedRuns)
				c.recordFailure(ctx, partKey, interval, collectedAt, err)
				return CollectResult{}, fmt.Errorf("policy: commit checkpoint for %q: %w", effectiveName, err)
			}
		}
	} else {
		for _, d := range pageCommit.DedupEntries {
			st.memDedup.add(d.ID)
		}
		for _, ev := range pageCommit.Events {
			st.memDedup.add(ev.ID)
		}
		st.memTrackedChecks = trackedChecks
		nextPending := make(map[string]runs.RunRecord, len(detailOut.stillPending))
		for _, r := range detailOut.stillPending {
			nextPending[r.ID] = r.Clone()
		}
		st.memPendingRuns = nextPending
		nextStages := make(map[string]TaskStageRecord, len(detailOut.pendingStages))
		for id, stg := range detailOut.pendingStages {
			nextStages[id] = stg.Clone()
		}
		st.memPendingStages = nextStages
		nextEvalOutcomes := make(map[string]PolicyCheckRecord, len(detailOut.pendingEvalOutcomes))
		for k, v := range detailOut.pendingEvalOutcomes {
			nextEvalOutcomes[k] = v
		}
		st.memPendingEvalOutcomes = nextEvalOutcomes
		nextTaskResults := make(map[string]TaskResultRecord, len(detailOut.pendingTaskResults))
		for id, v := range detailOut.pendingTaskResults {
			nextTaskResults[id] = v
		}
		st.memPendingTaskResults = nextTaskResults
		st.memListCursors = maps.Clone(detailOut.listCursors)
	}

	if len(detailOut.requeue) > 0 {
		c.requeueRuns(st, detailOut.requeue)
	}

	if len(counterDeltas) > 0 {
		if err := c.writer.ApplyDeltas(counterDeltas...); err != nil {
			c.recordFailure(ctx, partKey, interval, collectedAt, err)
			return CollectResult{}, fmt.Errorf("policy: apply deltas for %q: %w", effectiveName, err)
		}
	}

	if err := c.writer.Publish(snapshot.PartitionUpdate{
		Key:          partKey,
		Observations: gaugeObs,
		Coverage:     coverage,
		CollectedAt:  collectedAt,
		Interval:     interval,
		Complete:     true,
	}); err != nil {
		return CollectResult{}, fmt.Errorf("policy: publish snapshot for %q: %w", effectiveName, err)
	}

	return CollectResult{
		OrganizationName:     org.Name,
		OrganizationID:       rc.orgID,
		CollectedAt:          collectedAt,
		Coverage:             coverage,
		PolicySets:           psOutcome.sets,
		PolicyChecks:         detailOut.checks,
		PolicySetOutcomes:    detailOut.policySetOutcomes,
		TaskStages:           detailOut.stages,
		TaskResults:          detailOut.results,
		TaskResultOutcomes:   detailOut.taskResultOutcomes,
		PendingRunsRemaining: c.PendingRunCount(effectiveName),
		FetchesUsed:          detailOut.fetchesUsed,
		Capped:               detailOut.capped,
	}, nil
}

func (c *Collector) fetchPolicySets(
	ctx context.Context,
	orgName, orgID string,
	st *orgRuntimeState,
	client *transport.Client,
	now time.Time,
) policySetFetchOutcome {
	if !st.policySetsDeniedUntil.IsZero() && now.Before(st.policySetsDeniedUntil) {
		return policySetFetchOutcome{denied: true}
	}

	escapedOrg, err := transport.EscapePathSegment(orgName)
	if err != nil {
		return policySetFetchOutcome{
			unavailable: true,
			err: &transport.Error{
				Class:   transport.ClassMalformed,
				Message: fmt.Sprintf("invalid organization name %q", orgName),
			},
		}
	}

	path := "/api/v2/organizations/" + escapedOrg + "/policy-sets"
	opts := c.listOptions(transport.WithNotFoundAsHidden())

	byID := make(map[string]PolicySetRecord)
	var orderedIDs []string
	pageCount := 0
	capped := false

	iterErr := client.IterateJSONAPI(ctx, path, func(page *transport.JSONAPIPage) error {
		pageCount++
		if pageCount > c.maxPolicySetPages {
			capped = true
			return errStopPolicySetScan
		}
		for _, item := range page.Data {
			rec, decErr := decodePolicySetResource(item, orgID)
			if decErr != nil {
				return decErr
			}
			if _, exists := byID[rec.ID]; !exists {
				orderedIDs = append(orderedIDs, rec.ID)
			}
			byID[rec.ID] = rec
		}
		return nil
	}, opts...)

	if errors.Is(iterErr, errStopPolicySetScan) {
		iterErr = nil
	}
	if iterErr != nil {
		cleanErr := sanitizeTransportError(iterErr)
		if transport.IsDeniedOrHidden(cleanErr) {
			st.policySetsDeniedUntil = now.Add(c.capabilityRecheckInterval)
			return policySetFetchOutcome{denied: true, err: cleanErr}
		}
		return policySetFetchOutcome{unavailable: true, err: cleanErr}
	}

	st.policySetsDeniedUntil = time.Time{}
	sets := make([]PolicySetRecord, 0, len(orderedIDs))
	for _, id := range orderedIDs {
		sets = append(sets, byID[id])
	}
	return policySetFetchOutcome{
		sets:        sets,
		available:   true,
		unavailable: capped,
	}
}

type seenTick struct {
	policyChecks       map[string]struct{}
	tfEvals            map[string]struct{}
	policyEvals        map[string]struct{}
	taskStages         map[string]struct{}
	taskResults        map[string]struct{}
	evalOutcomes       map[string]struct{}
	taskResultOutcomes map[string]struct{}
}

func newSeenTick() *seenTick {
	return &seenTick{
		policyChecks:       make(map[string]struct{}),
		tfEvals:            make(map[string]struct{}),
		policyEvals:        make(map[string]struct{}),
		taskStages:         make(map[string]struct{}),
		taskResults:        make(map[string]struct{}),
		evalOutcomes:       make(map[string]struct{}),
		taskResultOutcomes: make(map[string]struct{}),
	}
}

type workQueueOutcome struct {
	checks                []PolicyCheckRecord
	policySetOutcomes     []PolicySetOutcomeRecord
	stages                []TaskStageRecord
	results               []TaskResultRecord
	taskResultOutcomes    []TaskResultOutcomeRecord
	newPolicyEvals        []PolicyCheckRecord
	newPolicySetOutcomes  []PolicySetOutcomeRecord
	newOverrides          []PolicyCheckRecord
	newTerminalStages     []TaskStageRecord
	newTerminalResults    []TaskResultRecord
	newTaskResultOutcomes []TaskResultOutcomeRecord
	events                []checkpoint.EventRecord
	terminalDedupIDs      []string
	stillPending          []runs.RunRecord
	completedPendingIDs   []string
	requeue               []runs.RunRecord
	pendingStages         map[string]TaskStageRecord
	pendingEvalOutcomes   map[string]PolicyCheckRecord
	pendingTaskResults    map[string]TaskResultRecord
	listCursors           map[string]int
	fetchesUsed           int
	succeededFetches      int
	deniedCount           int
	firstDeniedErr        error
	transientErr          error
	partial               bool
	capped                bool
}

func (c *Collector) processWorkQueue(
	ctx context.Context,
	rc resolvedOrgContext,
	client *transport.Client,
	dedup *tickDedupView,
	queue []runs.RunRecord,
	cachedStages map[string]TaskStageRecord,
	cachedEvalOutcomes map[string]PolicyCheckRecord,
	cachedTaskResults map[string]TaskResultRecord,
	listCursors map[string]int,
	now time.Time,
) (workQueueOutcome, error) {
	pendingStagesCopy := make(map[string]TaskStageRecord, len(cachedStages))
	for id, stg := range cachedStages {
		pendingStagesCopy[id] = stg.Clone()
	}
	pendingEvalCopy := make(map[string]PolicyCheckRecord, len(cachedEvalOutcomes))
	maps.Copy(pendingEvalCopy, cachedEvalOutcomes)
	pendingTRCopy := make(map[string]TaskResultRecord, len(cachedTaskResults))
	maps.Copy(pendingTRCopy, cachedTaskResults)
	listCursorsCopy := make(map[string]int, len(listCursors))
	maps.Copy(listCursorsCopy, listCursors)

	out := workQueueOutcome{
		pendingStages:       pendingStagesCopy,
		pendingEvalOutcomes: pendingEvalCopy,
		pendingTaskResults:  pendingTRCopy,
		listCursors:         listCursorsCopy,
	}
	seen := newSeenTick()
	pendingNextMap := make(map[string]runs.RunRecord)
	completedIDs := make(map[string]struct{})

	for idx, run := range queue {
		if ctx.Err() != nil {
			return out, ctx.Err()
		}
		if out.fetchesUsed >= c.maxFetchesPerTick {
			out.capped = true
			out.partial = true
			out.requeue = append(out.requeue, queue[idx:]...)
			break
		}

		runCopy := run.Clone()
		res, err := c.processRun(ctx, rc, client, dedup, seen, &runCopy, &out, now)
		if err != nil {
			return out, err
		}
		if res.hitCap {
			out.capped = true
			out.partial = true
			out.requeue = append(out.requeue, runCopy)
			if idx+1 < len(queue) {
				out.requeue = append(out.requeue, queue[idx+1:]...)
			}
			break
		}
		if res.keepPending {
			pendingNextMap[runCopy.ID] = runCopy
		} else {
			completedIDs[runCopy.ID] = struct{}{}
		}
	}

	for id := range pendingNextMap {
		out.stillPending = append(out.stillPending, pendingNextMap[id])
	}
	slices.SortFunc(out.stillPending, func(a, b runs.RunRecord) int {
		return cmp.Compare(a.ID, b.ID)
	})

	for id := range completedIDs {
		if _, still := pendingNextMap[id]; !still {
			out.completedPendingIDs = append(out.completedPendingIDs, id)
		}
	}
	slices.Sort(out.completedPendingIDs)
	return out, nil
}

type runProcessOutcome struct {
	keepPending bool
	hitCap      bool
}

func (c *Collector) processRun(
	ctx context.Context,
	rc resolvedOrgContext,
	client *transport.Client,
	dedup *tickDedupView,
	seen *seenTick,
	run *runs.RunRecord,
	out *workQueueOutcome,
	now time.Time,
) (runProcessOutcome, error) {
	keepPending := false

	// 1. Legacy Sentinel policy checks.
	if len(run.PolicyCheckIDs) > 0 {
		var toFetch []string
		for _, id := range run.PolicyCheckIDs {
			if _, ok := seen.policyChecks[id]; ok {
				continue
			}
			termKey := terminalPolicyCheckKey(id)
			term, err := dedup.has(termKey)
			if err != nil {
				return runProcessOutcome{}, err
			}
			if term {
				continue
			}
			toFetch = append(toFetch, id)
		}

		if len(toFetch) > 1 {
			if out.fetchesUsed >= c.maxFetchesPerTick {
				return runProcessOutcome{hitCap: true}, nil
			}
			items, listHitCap, fetchErr := c.fetchRunChildList(ctx, client, "/api/v2/runs/", run.ID, "/policy-checks", out)
			if fetchErr != nil {
				if handleDetailError(fetchErr, out) {
					keepPending = true
				}
			} else {
				out.succeededFetches++
			}
			for _, item := range items {
				if _, ok := seen.policyChecks[item.ID]; ok {
					continue
				}
				if term, err := dedup.has(terminalPolicyCheckKey(item.ID)); err != nil {
					return runProcessOutcome{}, err
				} else if term {
					continue
				}
				seen.policyChecks[item.ID] = struct{}{}
				chk, decErr := decodePolicyCheckResource(item, rc.orgID, run.ID, run.WorkspaceID, run.ProjectID, run.Terminal, now)
				if decErr != nil {
					out.partial = true
					continue
				}
				if err := c.recordPolicyCheck(chk, dedup, out, now); err != nil {
					return runProcessOutcome{}, err
				}
				if !chk.Terminal {
					keepPending = true
				}
			}
			if listHitCap {
				return runProcessOutcome{hitCap: true}, nil
			}
		} else {
			listPath := runChildListPath("/api/v2/runs/", run.ID, "/policy-checks")
			for _, id := range toFetch {
				if out.fetchesUsed >= c.maxFetchesPerTick {
					return runProcessOutcome{hitCap: true}, nil
				}
				seen.policyChecks[id] = struct{}{}
				out.fetchesUsed++
				doc, fetchErr := c.fetchSingleResource(ctx, client, "/api/v2/policy-checks/", id)
				if fetchErr != nil {
					if handleDetailError(fetchErr, out) {
						keepPending = true
					}
					continue
				}
				out.succeededFetches++
				chk, decErr := decodePolicyCheckResource(doc.Data, rc.orgID, run.ID, run.WorkspaceID, run.ProjectID, run.Terminal, now)
				if decErr != nil {
					out.partial = true
					continue
				}
				if err := c.recordPolicyCheck(chk, dedup, out, now); err != nil {
					return runProcessOutcome{}, err
				}
				if !chk.Terminal {
					keepPending = true
				}
			}
			delete(out.listCursors, listPath)
		}
	} else if len(run.TFPolicyEvaluationIDs) == 0 && len(run.TaskStageIDs) == 0 && runIndicatesPolicyActivity(*run) {
		probeKey := "probe:pchk:" + run.ID
		probed, err := dedup.has(probeKey)
		if err != nil {
			return runProcessOutcome{}, err
		}
		if !probed {
			if out.fetchesUsed >= c.maxFetchesPerTick {
				return runProcessOutcome{hitCap: true}, nil
			}
			items, listHitCap, fetchErr := c.fetchRunChildList(ctx, client, "/api/v2/runs/", run.ID, "/policy-checks", out)
			if fetchErr != nil {
				if handleDetailError(fetchErr, out) {
					keepPending = true
				}
			} else {
				out.succeededFetches++
			}
			discoveredIDs := make([]string, 0, len(items))
			allTerminal := true
			for _, item := range items {
				if item.ID != "" {
					discoveredIDs = append(discoveredIDs, item.ID)
				}
				if _, ok := seen.policyChecks[item.ID]; ok {
					continue
				}
				if term, err := dedup.has(terminalPolicyCheckKey(item.ID)); err != nil {
					return runProcessOutcome{}, err
				} else if term {
					continue
				}
				seen.policyChecks[item.ID] = struct{}{}
				chk, decErr := decodePolicyCheckResource(item, rc.orgID, run.ID, run.WorkspaceID, run.ProjectID, run.Terminal, now)
				if decErr != nil {
					out.partial = true
					allTerminal = false
					continue
				}
				if err := c.recordPolicyCheck(chk, dedup, out, now); err != nil {
					return runProcessOutcome{}, err
				}
				if !chk.Terminal {
					allTerminal = false
					keepPending = true
				}
			}
			if len(discoveredIDs) > 0 {
				run.PolicyCheckIDs = unionIDs(run.PolicyCheckIDs, discoveredIDs)
			}
			if listHitCap {
				return runProcessOutcome{hitCap: true}, nil
			}
			// Only retire the fallback probe once every discovered check is
			// terminal (or when a terminal run confirmed empty checks).
			if fetchErr == nil && ((len(items) > 0 && allTerminal) || (len(items) == 0 && run.Terminal)) {
				dedup.stage(probeKey)
				out.terminalDedupIDs = append(out.terminalDedupIDs, probeKey)
			}
		}
	}

	// 2. Run-level tf-policy-evaluations.
	if len(run.TFPolicyEvaluationIDs) > 0 {
		var toFetch []string
		var readyOutcomes []PolicyCheckRecord
		for _, id := range run.TFPolicyEvaluationIDs {
			if _, ok := seen.tfEvals[id]; ok {
				continue
			}
			termKey := terminalTFEvalKey(id)
			term, err := dedup.has(termKey)
			if err != nil {
				return runProcessOutcome{}, err
			}
			if term {
				continue
			}
			if cachedEval, ok := out.pendingEvalOutcomes[checkKey("tf_policy_evaluation", id)]; ok {
				seen.tfEvals[id] = struct{}{}
				readyOutcomes = append(readyOutcomes, cachedEval)
				continue
			}
			toFetch = append(toFetch, id)
		}

		listHitCap := false
		if len(toFetch) > 1 {
			if out.fetchesUsed >= c.maxFetchesPerTick {
				return runProcessOutcome{hitCap: true}, nil
			}
			items, hitCap, fetchErr := c.fetchRunChildList(ctx, client, "/api/v2/runs/", run.ID, "/tf-policy-evaluations", out)
			if fetchErr != nil {
				if handleDetailError(fetchErr, out) {
					keepPending = true
				}
			} else {
				out.succeededFetches++
			}
			listHitCap = hitCap
			for _, item := range items {
				if _, ok := seen.tfEvals[item.ID]; ok {
					continue
				}
				if term, err := dedup.has(terminalTFEvalKey(item.ID)); err != nil {
					return runProcessOutcome{}, err
				} else if term {
					continue
				}
				seen.tfEvals[item.ID] = struct{}{}
				chk, decErr := decodePolicyEvaluationResource(item, "tf_policy_evaluation", rc.orgID, run.ID, run.WorkspaceID, run.ProjectID, "", run.Terminal, now)
				if decErr != nil {
					out.partial = true
					continue
				}
				chk.ShouldFetchOutcomes = chk.HasOutcome && (hasRelatedCollection(item, "tf-policy-set-outcomes") || c.collectPolicySetOutcomes)
				if err := c.recordPolicyEvaluation(chk, dedup, out, now); err != nil {
					return runProcessOutcome{}, err
				}
				if chk.ShouldFetchOutcomes {
					if chk.Terminal {
						out.pendingEvalOutcomes[checkKey(chk.Source, chk.ID)] = chk
					}
					readyOutcomes = append(readyOutcomes, chk)
				} else if !chk.Terminal {
					keepPending = true
				}
			}
		} else {
			listPath := runChildListPath("/api/v2/runs/", run.ID, "/tf-policy-evaluations")
			for _, id := range toFetch {
				if out.fetchesUsed >= c.maxFetchesPerTick {
					return runProcessOutcome{hitCap: true}, nil
				}
				seen.tfEvals[id] = struct{}{}
				out.fetchesUsed++
				doc, fetchErr := c.fetchSingleResource(ctx, client, "/api/v2/tf-policy-evaluations/", id)
				if fetchErr != nil {
					if handleDetailError(fetchErr, out) {
						keepPending = true
					}
					continue
				}
				out.succeededFetches++
				chk, decErr := decodePolicyEvaluationResource(doc.Data, "tf_policy_evaluation", rc.orgID, run.ID, run.WorkspaceID, run.ProjectID, "", run.Terminal, now)
				if decErr != nil {
					out.partial = true
					continue
				}
				chk.ShouldFetchOutcomes = chk.HasOutcome && (hasRelatedCollection(doc.Data, "tf-policy-set-outcomes") || c.collectPolicySetOutcomes)
				if err := c.recordPolicyEvaluation(chk, dedup, out, now); err != nil {
					return runProcessOutcome{}, err
				}
				if chk.ShouldFetchOutcomes {
					if chk.Terminal {
						out.pendingEvalOutcomes[checkKey(chk.Source, chk.ID)] = chk
					}
					readyOutcomes = append(readyOutcomes, chk)
				} else if !chk.Terminal {
					keepPending = true
				}
			}
			delete(out.listCursors, listPath)
		}

		if listHitCap {
			return runProcessOutcome{hitCap: true}, nil
		}
		for _, chk := range readyOutcomes {
			res, err := c.processPolicyEvaluationOutcomes(ctx, client, dedup, seen, chk, out, now)
			if err != nil {
				return runProcessOutcome{}, err
			}
			if res.hitCap {
				return runProcessOutcome{hitCap: true}, nil
			}
			if res.keepPending {
				keepPending = true
			}
		}
	}

	// 3. Task stages -> task results & stage policy evaluations.
	if len(run.TaskStageIDs) > 0 {
		stageRes, err := c.processRunTaskStages(ctx, rc, client, dedup, seen, *run, out, now)
		if err != nil {
			return runProcessOutcome{}, err
		}
		if stageRes.hitCap {
			return runProcessOutcome{hitCap: true}, nil
		}
		if stageRes.keepPending {
			keepPending = true
		}
	}

	return runProcessOutcome{keepPending: keepPending}, nil
}

func (c *Collector) processRunTaskStages(
	ctx context.Context,
	rc resolvedOrgContext,
	client *transport.Client,
	dedup *tickDedupView,
	seen *seenTick,
	run runs.RunRecord,
	out *workQueueOutcome,
	now time.Time,
) (runProcessOutcome, error) {
	keepPending := false

	type stageWork struct {
		stage               TaskStageRecord
		includedTaskResults map[string]transport.Resource
		includedPolicyEvals map[string]transport.Resource
	}
	readyStages := make(map[string]stageWork)
	var readyOrder []string

	var toFetch []string
	for _, id := range run.TaskStageIDs {
		if _, ok := seen.taskStages[id]; ok {
			continue
		}
		term, err := dedup.has(terminalTaskStageKey(id))
		if err != nil {
			return runProcessOutcome{}, err
		}
		if term {
			continue
		}
		if cached, ok := out.pendingStages[id]; ok && cached.Terminal {
			seen.taskStages[id] = struct{}{}
			readyStages[id] = stageWork{stage: cached.Clone()}
			readyOrder = append(readyOrder, id)
			continue
		}
		toFetch = append(toFetch, id)
	}

	type fetchedStage struct {
		resource transport.Resource
		included []transport.Resource
	}
	var stageDocs []fetchedStage
	listHitCap := false

	if len(toFetch) > 1 {
		if out.fetchesUsed >= c.maxFetchesPerTick {
			return runProcessOutcome{hitCap: true}, nil
		}
		items, hitCap, fetchErr := c.fetchRunChildList(ctx, client, "/api/v2/runs/", run.ID, "/task-stages", out)
		if fetchErr != nil {
			if handleDetailError(fetchErr, out) {
				keepPending = true
			}
		} else {
			out.succeededFetches++
		}
		listHitCap = hitCap
		for _, item := range items {
			stageDocs = append(stageDocs, fetchedStage{resource: item})
		}
	} else if len(toFetch) == 1 {
		listPath := runChildListPath("/api/v2/runs/", run.ID, "/task-stages")
		for _, id := range toFetch {
			if out.fetchesUsed >= c.maxFetchesPerTick {
				return runProcessOutcome{hitCap: true}, nil
			}
			out.fetchesUsed++
			doc, fetchErr := c.fetchSingleResource(ctx, client, "/api/v2/task-stages/", id)
			if fetchErr != nil {
				if handleDetailError(fetchErr, out) {
					keepPending = true
				}
				continue
			}
			out.succeededFetches++
			stageDocs = append(stageDocs, fetchedStage{resource: doc.Data, included: doc.Included})
		}
		delete(out.listCursors, listPath)
	}

	// Decode and persist all fetched stages before traversing children so that
	// hitting the fetch cap on a child or on list pagination never discards or
	// repeats an already-fetched terminal stage.
	for _, sd := range stageDocs {
		if _, ok := seen.taskStages[sd.resource.ID]; ok {
			continue
		}
		if term, err := dedup.has(terminalTaskStageKey(sd.resource.ID)); err != nil {
			return runProcessOutcome{}, err
		} else if term {
			continue
		}
		seen.taskStages[sd.resource.ID] = struct{}{}

		stage, decErr := decodeTaskStageResource(sd.resource, rc.orgID, run.ID, run.WorkspaceID, run.ProjectID, now)
		if decErr != nil {
			out.partial = true
			continue
		}
		_, hasPolicyEvalRel := sd.resource.Relationships["policy-evaluations"]
		stage.DiscoverPolicyEvals = !hasPolicyEvalRel && c.discoverStagePolicyEvaluations && (stage.Stage == "post_plan" || stage.Stage == "pre_apply")

		if err := c.recordTaskStage(stage, dedup, out, now); err != nil {
			return runProcessOutcome{}, err
		}
		if stage.Terminal {
			out.pendingStages[stage.ID] = stage.Clone()
		} else {
			keepPending = true
		}

		incTR := make(map[string]transport.Resource)
		incPE := make(map[string]transport.Resource)
		for _, inc := range sd.included {
			switch inc.Type {
			case "task-results":
				incTR[inc.ID] = inc
			case "policy-evaluations":
				incPE[inc.ID] = inc
			}
		}

		if _, exists := readyStages[stage.ID]; !exists {
			readyOrder = append(readyOrder, stage.ID)
		}
		readyStages[stage.ID] = stageWork{
			stage:               stage,
			includedTaskResults: incTR,
			includedPolicyEvals: incPE,
		}
	}

	if listHitCap {
		return runProcessOutcome{hitCap: true}, nil
	}

	for _, stageID := range readyOrder {
		sw := readyStages[stageID]
		stage := sw.stage
		stageChildrenIncomplete := false
		if !stage.Terminal {
			keepPending = true
			stageChildrenIncomplete = true
		}

		// Fetch task results referenced by this task stage.
		for _, trID := range stage.TaskResultIDs {
			if _, ok := seen.taskResults[trID]; ok {
				continue
			}
			term, err := dedup.has(terminalTaskResultKey(trID))
			if err != nil {
				return runProcessOutcome{}, err
			}
			if term {
				continue
			}

			var trRec TaskResultRecord
			if cachedTR, ok := out.pendingTaskResults[trID]; ok {
				seen.taskResults[trID] = struct{}{}
				trRec = cachedTR
			} else {
				var trRes transport.Resource
				if inc, ok := sw.includedTaskResults[trID]; ok {
					trRes = inc
				} else {
					if out.fetchesUsed >= c.maxFetchesPerTick {
						return runProcessOutcome{hitCap: true}, nil
					}
					out.fetchesUsed++
					doc, fetchErr := c.fetchSingleResource(ctx, client, "/api/v2/task-results/", trID)
					if fetchErr != nil {
						if handleDetailError(fetchErr, out) {
							keepPending = true
							stageChildrenIncomplete = true
						}
						continue
					}
					out.succeededFetches++
					trRes = doc.Data
				}
				seen.taskResults[trID] = struct{}{}

				var decErr error
				trRec, decErr = decodeTaskResultResource(trRes, rc.orgID, run.ID, stage.ID, run.WorkspaceID, run.ProjectID, stage.Stage, now)
				if decErr != nil {
					out.partial = true
					continue
				}
				trRec.ShouldFetchOutcomes = trRec.Terminal && (hasRelatedCollection(trRes, "task-result-outcomes") || trRec.OutcomesCount > 0 || c.collectTaskResultOutcomes)
				if err := c.recordTaskResult(trRec, dedup, out, now); err != nil {
					return runProcessOutcome{}, err
				}
				if trRec.ShouldFetchOutcomes {
					out.pendingTaskResults[trRec.ID] = trRec
				}
			}

			if !trRec.Terminal {
				keepPending = true
				stageChildrenIncomplete = true
				continue
			}

			if trRec.ShouldFetchOutcomes {
				troRes, err := c.processTaskResultOutcomes(ctx, client, dedup, seen, trRec, out, now)
				if err != nil {
					return runProcessOutcome{}, err
				}
				if troRes.hitCap {
					return runProcessOutcome{hitCap: true}, nil
				}
				if troRes.keepPending {
					keepPending = true
					stageChildrenIncomplete = true
				}
			}
		}

		// Fetch current OPA/Sentinel policy evaluations referenced by this task stage.
		shouldDiscover := stage.DiscoverPolicyEvals
		if len(stage.PolicyEvaluationIDs) > 0 || shouldDiscover || hasPendingStageEvalOutcomes(out.pendingEvalOutcomes, stage.ID) {
			peRes, err := c.processStagePolicyEvaluations(ctx, rc, client, dedup, seen, run, &stage, sw.includedPolicyEvals, shouldDiscover, out, now)
			if err != nil {
				return runProcessOutcome{}, err
			}
			if peRes.hitCap {
				return runProcessOutcome{hitCap: true}, nil
			}
			if peRes.keepPending {
				keepPending = true
				stageChildrenIncomplete = true
			}
		}

		// Only retire the stage from future traversal once the stage itself is
		// terminal AND all of its child task results and policy evaluations
		// completed without hitting fetch caps or retryable errors.
		if stage.Terminal && !stageChildrenIncomplete {
			delete(out.pendingStages, stage.ID)
			termKey := terminalTaskStageKey(stage.ID)
			dedup.stage(termKey)
			out.terminalDedupIDs = append(out.terminalDedupIDs, termKey)
		}
	}

	return runProcessOutcome{keepPending: keepPending}, nil
}

func hasPendingStageEvalOutcomes(pending map[string]PolicyCheckRecord, stageID string) bool {
	for _, chk := range pending {
		if chk.Source == "policy_evaluation" && chk.TaskStageID == stageID {
			return true
		}
	}
	return false
}

func (c *Collector) processStagePolicyEvaluations(
	ctx context.Context,
	rc resolvedOrgContext,
	client *transport.Client,
	dedup *tickDedupView,
	seen *seenTick,
	run runs.RunRecord,
	stage *TaskStageRecord,
	included map[string]transport.Resource,
	discover bool,
	out *workQueueOutcome,
	now time.Time,
) (runProcessOutcome, error) {
	keepPending := false

	var toFetch []string
	var readyOutcomes []PolicyCheckRecord
	readyIDs := make(map[string]struct{})

	// First collect any cached terminal evaluations from earlier pages/ticks
	// belonging to this stage (including discovered evaluations whose IDs may not
	// have been in stage.PolicyEvaluationIDs initially).
	var cachedKeys []string
	for k, cachedEval := range out.pendingEvalOutcomes {
		if cachedEval.Source == "policy_evaluation" && cachedEval.TaskStageID == stage.ID {
			cachedKeys = append(cachedKeys, k)
		}
	}
	slices.Sort(cachedKeys)
	for _, k := range cachedKeys {
		cachedEval := out.pendingEvalOutcomes[k]
		if _, ok := seen.policyEvals[cachedEval.ID]; ok {
			continue
		}
		term, err := dedup.has(terminalPolicyEvalKey(cachedEval.ID))
		if err != nil {
			return runProcessOutcome{}, err
		}
		if term {
			delete(out.pendingEvalOutcomes, k)
			continue
		}
		seen.policyEvals[cachedEval.ID] = struct{}{}
		readyIDs[cachedEval.ID] = struct{}{}
		readyOutcomes = append(readyOutcomes, cachedEval)
	}

	for _, id := range stage.PolicyEvaluationIDs {
		if _, ok := readyIDs[id]; ok {
			continue
		}
		if _, ok := seen.policyEvals[id]; ok {
			continue
		}
		term, err := dedup.has(terminalPolicyEvalKey(id))
		if err != nil {
			return runProcessOutcome{}, err
		}
		if term {
			continue
		}
		if cachedEval, ok := out.pendingEvalOutcomes[checkKey("policy_evaluation", id)]; ok {
			if cachedEval.TaskStageID == "" {
				cachedEval.TaskStageID = stage.ID
				out.pendingEvalOutcomes[checkKey("policy_evaluation", id)] = cachedEval
			}
			seen.policyEvals[id] = struct{}{}
			readyIDs[id] = struct{}{}
			readyOutcomes = append(readyOutcomes, cachedEval)
			continue
		}
		toFetch = append(toFetch, id)
	}

	stageEvalPath := stagePolicyEvaluationsPath(stage.ID)
	hasPendingCursor := stageEvalPath != "" && out.listCursors[stageEvalPath] > 1

	if len(toFetch) == 0 && len(readyOutcomes) == 0 && !discover && !hasPendingCursor {
		return runProcessOutcome{}, nil
	}

	listHitCap := false
	if len(toFetch) > 1 || (discover && (hasPendingCursor || (len(toFetch) == 0 && len(readyOutcomes) == 0))) {
		if out.fetchesUsed >= c.maxFetchesPerTick {
			return runProcessOutcome{hitCap: true}, nil
		}
		items, hitCap, fetchErr := c.fetchStagePolicyEvaluations(ctx, client, stage.ID, out)
		if fetchErr != nil {
			if handleDetailError(fetchErr, out) {
				keepPending = true
			}
		} else {
			out.succeededFetches++
		}
		listHitCap = hitCap
		discoveredIDs := make([]string, 0, len(items))
		for _, item := range items {
			if item.ID != "" {
				discoveredIDs = append(discoveredIDs, item.ID)
			}
			if _, ok := seen.policyEvals[item.ID]; ok {
				continue
			}
			if term, err := dedup.has(terminalPolicyEvalKey(item.ID)); err != nil {
				return runProcessOutcome{}, err
			} else if term {
				continue
			}
			seen.policyEvals[item.ID] = struct{}{}
			chk, decErr := decodePolicyEvaluationResource(item, "policy_evaluation", rc.orgID, run.ID, run.WorkspaceID, run.ProjectID, stage.Stage, run.Terminal, now)
			if decErr != nil {
				out.partial = true
				continue
			}
			chk.TaskStageID = stage.ID
			chk.ShouldFetchOutcomes = chk.HasOutcome && (hasRelatedCollection(item, "policy-set-outcomes") || c.collectPolicySetOutcomes)
			if err := c.recordPolicyEvaluation(chk, dedup, out, now); err != nil {
				return runProcessOutcome{}, err
			}
			if chk.ShouldFetchOutcomes {
				if chk.Terminal {
					out.pendingEvalOutcomes[checkKey(chk.Source, chk.ID)] = chk
				}
				readyOutcomes = append(readyOutcomes, chk)
			} else if !chk.Terminal {
				keepPending = true
			}
		}
		if len(discoveredIDs) > 0 {
			stage.PolicyEvaluationIDs = unionIDs(stage.PolicyEvaluationIDs, discoveredIDs)
			if stage.Terminal {
				out.pendingStages[stage.ID] = stage.Clone()
			}
		}
	} else if len(toFetch) > 0 {
		for _, id := range toFetch {
			var peRes transport.Resource
			if inc, ok := included[id]; ok {
				peRes = inc
			} else {
				if out.fetchesUsed >= c.maxFetchesPerTick {
					return runProcessOutcome{hitCap: true}, nil
				}
				out.fetchesUsed++
				doc, fetchErr := c.fetchSingleResource(ctx, client, "/api/v2/policy-evaluations/", id)
				if fetchErr != nil {
					if handleDetailError(fetchErr, out) {
						keepPending = true
					}
					continue
				}
				out.succeededFetches++
				peRes = doc.Data
			}
			seen.policyEvals[id] = struct{}{}
			chk, decErr := decodePolicyEvaluationResource(peRes, "policy_evaluation", rc.orgID, run.ID, run.WorkspaceID, run.ProjectID, stage.Stage, run.Terminal, now)
			if decErr != nil {
				out.partial = true
				continue
			}
			chk.TaskStageID = stage.ID
			chk.ShouldFetchOutcomes = chk.HasOutcome && (hasRelatedCollection(peRes, "policy-set-outcomes") || c.collectPolicySetOutcomes)
			if err := c.recordPolicyEvaluation(chk, dedup, out, now); err != nil {
				return runProcessOutcome{}, err
			}
			if chk.ShouldFetchOutcomes {
				if chk.Terminal {
					out.pendingEvalOutcomes[checkKey(chk.Source, chk.ID)] = chk
				}
				readyOutcomes = append(readyOutcomes, chk)
			} else if !chk.Terminal {
				keepPending = true
			}
		}
		delete(out.listCursors, stageEvalPath)
	}

	if listHitCap {
		return runProcessOutcome{hitCap: true}, nil
	}

	for _, chk := range readyOutcomes {
		res, err := c.processPolicyEvaluationOutcomes(ctx, client, dedup, seen, chk, out, now)
		if err != nil {
			return runProcessOutcome{}, err
		}
		if res.hitCap {
			return runProcessOutcome{hitCap: true}, nil
		}
		if res.keepPending {
			keepPending = true
		}
	}

	return runProcessOutcome{keepPending: keepPending}, nil
}

func (c *Collector) processPolicyEvaluationOutcomes(
	ctx context.Context,
	client *transport.Client,
	dedup *tickDedupView,
	seen *seenTick,
	chk PolicyCheckRecord,
	out *workQueueOutcome,
	now time.Time,
) (runProcessOutcome, error) {
	if out.fetchesUsed >= c.maxFetchesPerTick {
		return runProcessOutcome{hitCap: true}, nil
	}

	escapedID, err := transport.EscapePathSegment(chk.ID)
	if err != nil {
		out.partial = true
		delete(out.pendingEvalOutcomes, checkKey(chk.Source, chk.ID))
		return runProcessOutcome{}, nil
	}

	var path, outcomeSource string
	if chk.Source == "tf_policy_evaluation" {
		path = "/api/v2/tf-policy-evaluations/" + escapedID + "/tf-policy-set-outcomes"
		outcomeSource = "tf_policy_set_outcome"
	} else {
		path = "/api/v2/policy-evaluations/" + escapedID + "/policy-set-outcomes"
		outcomeSource = "policy_set_outcome"
	}

	cursorKey := fmt.Sprintf("%s#result=%s:overridden=%t", path, chk.Result, chk.Overridden)
	for k := range out.listCursors {
		if k != cursorKey && (k == path || strings.HasPrefix(k, path+"#")) {
			delete(out.listCursors, k)
		}
	}

	items, listHitCap, fetchErr := c.collectBoundedPagesWithCursor(ctx, client, path, cursorKey, out)
	if fetchErr == nil {
		out.succeededFetches++
	}
	for _, item := range items {
		seenKey := outcomeSource + ":" + chk.ID + ":" + item.ID
		if _, ok := seen.evalOutcomes[seenKey]; ok {
			continue
		}
		seen.evalOutcomes[seenKey] = struct{}{}
		rec, decErr := decodePolicySetOutcomeResource(item, outcomeSource, chk, now)
		if decErr != nil {
			out.partial = true
			continue
		}
		if err := c.recordPolicySetOutcome(rec, dedup, out); err != nil {
			return runProcessOutcome{}, err
		}
	}

	if listHitCap {
		return runProcessOutcome{hitCap: true}, nil
	}

	if fetchErr != nil {
		retryLater := handleDetailError(fetchErr, out)
		if retryLater {
			return runProcessOutcome{keepPending: true}, nil
		}
		// 403/404 or non-retryable failure: degrade cleanly without fabricating zeros
		// and retire terminal evaluation so we do not re-probe forever.
		delete(out.listCursors, cursorKey)
		delete(out.pendingEvalOutcomes, checkKey(chk.Source, chk.ID))
		if chk.Terminal {
			c.retireTerminalEval(chk, dedup, out)
		}
		return runProcessOutcome{keepPending: !chk.Terminal}, nil
	}

	delete(out.pendingEvalOutcomes, checkKey(chk.Source, chk.ID))
	if chk.Terminal {
		c.retireTerminalEval(chk, dedup, out)
		return runProcessOutcome{}, nil
	}
	return runProcessOutcome{keepPending: true}, nil
}

func (c *Collector) processTaskResultOutcomes(
	ctx context.Context,
	client *transport.Client,
	dedup *tickDedupView,
	seen *seenTick,
	tr TaskResultRecord,
	out *workQueueOutcome,
	now time.Time,
) (runProcessOutcome, error) {
	if out.fetchesUsed >= c.maxFetchesPerTick {
		return runProcessOutcome{hitCap: true}, nil
	}

	escapedID, err := transport.EscapePathSegment(tr.ID)
	if err != nil {
		out.partial = true
		delete(out.pendingTaskResults, tr.ID)
		c.retireTerminalTaskResult(tr.ID, dedup, out)
		return runProcessOutcome{}, nil
	}

	path := "/api/v2/task-results/" + escapedID + "/outcomes"
	items, listHitCap, fetchErr := c.collectBoundedPages(ctx, client, path, out)
	if fetchErr == nil {
		out.succeededFetches++
	}
	for _, item := range items {
		seenKey := tr.ID + ":" + item.ID
		if _, ok := seen.taskResultOutcomes[seenKey]; ok {
			continue
		}
		seen.taskResultOutcomes[seenKey] = struct{}{}
		rec, decErr := decodeTaskResultOutcomeResource(item, tr, now)
		if decErr != nil {
			out.partial = true
			continue
		}
		if err := c.recordTaskResultOutcome(rec, dedup, out); err != nil {
			return runProcessOutcome{}, err
		}
	}

	if listHitCap {
		return runProcessOutcome{hitCap: true}, nil
	}

	if fetchErr != nil {
		if handleDetailError(fetchErr, out) {
			return runProcessOutcome{keepPending: true}, nil
		}
		delete(out.pendingTaskResults, tr.ID)
		c.retireTerminalTaskResult(tr.ID, dedup, out)
		return runProcessOutcome{}, nil
	}

	delete(out.pendingTaskResults, tr.ID)
	c.retireTerminalTaskResult(tr.ID, dedup, out)
	return runProcessOutcome{}, nil
}

func (c *Collector) recordPolicyCheck(
	chk PolicyCheckRecord,
	dedup *tickDedupView,
	out *workQueueOutcome,
	now time.Time,
) error {
	if chk.HasOutcome {
		out.checks = append(out.checks, chk)

		statusKey := fmt.Sprintf("status:pchk:%s:%s", chk.ID, chk.Result)
		seenStatus, err := dedup.has(statusKey)
		if err != nil {
			return err
		}
		if !seenStatus {
			dedup.stage(statusKey)
			out.events = append(out.events, c.buildPolicyDecisionEvent(statusKey, chk, now))
		}

		if chk.Overridden {
			ovKey := "override:pchk:" + chk.ID
			seenOv, err := dedup.has(ovKey)
			if err != nil {
				return err
			}
			if !seenOv {
				dedup.stage(ovKey)
				out.newOverrides = append(out.newOverrides, chk)
				out.events = append(out.events, checkpoint.EventRecord{
					ID:         ovKey,
					SourceTime: chk.SourceTime,
					CounterDeltas: []checkpoint.CounterDelta{
						{Name: MetricPolicyOverrideCount + ":" + chk.PolicyKind, Delta: 1},
					},
				})
			}
		}
	}

	if chk.Terminal {
		termKey := terminalPolicyCheckKey(chk.ID)
		dedup.stage(termKey)
		out.terminalDedupIDs = append(out.terminalDedupIDs, termKey)
	}
	return nil
}

func (c *Collector) recordPolicyEvaluation(
	chk PolicyCheckRecord,
	dedup *tickDedupView,
	out *workQueueOutcome,
	now time.Time,
) error {
	prefix := "peval"
	if chk.Source == "tf_policy_evaluation" {
		prefix = "tfeval"
	}

	if chk.HasOutcome {
		out.checks = append(out.checks, chk)

		evalKey := fmt.Sprintf("evalcount:%s:%s:%s", prefix, chk.ID, chk.Result)
		seenEval, err := dedup.has(evalKey)
		if err != nil {
			return err
		}
		if !seenEval {
			dedup.stage(evalKey)
			out.newPolicyEvals = append(out.newPolicyEvals, chk)
			out.events = append(out.events, c.buildPolicyEvaluationEvent(evalKey, chk, now))
		}

		if chk.Overridden {
			ovKey := fmt.Sprintf("override:%s:%s", prefix, chk.ID)
			seenOv, err := dedup.has(ovKey)
			if err != nil {
				return err
			}
			if !seenOv {
				dedup.stage(ovKey)
				out.newOverrides = append(out.newOverrides, chk)
				out.events = append(out.events, checkpoint.EventRecord{
					ID:         ovKey,
					SourceTime: chk.SourceTime,
					CounterDeltas: []checkpoint.CounterDelta{
						{Name: MetricPolicyOverrideCount + ":" + chk.PolicyKind, Delta: 1},
					},
				})
			}
		}
	}

	if chk.Terminal && !chk.ShouldFetchOutcomes {
		c.retireTerminalEval(chk, dedup, out)
	}
	return nil
}

func (c *Collector) retireTerminalEval(chk PolicyCheckRecord, dedup *tickDedupView, out *workQueueOutcome) {
	var termKey string
	if chk.Source == "tf_policy_evaluation" {
		termKey = terminalTFEvalKey(chk.ID)
	} else {
		termKey = terminalPolicyEvalKey(chk.ID)
	}
	dedup.stage(termKey)
	out.terminalDedupIDs = append(out.terminalDedupIDs, termKey)
}

func (c *Collector) recordPolicySetOutcome(
	rec PolicySetOutcomeRecord,
	dedup *tickDedupView,
	out *workQueueOutcome,
) error {
	out.policySetOutcomes = append(out.policySetOutcomes, rec)
	prefix := "pso"
	if rec.Source == "tf_policy_set_outcome" {
		prefix = "tfpso"
	}
	outcomeKey := fmt.Sprintf("setoutcome:%s:%s:%s:%s", prefix, rec.EvaluationID, rec.ID, rec.Result)
	seen, err := dedup.has(outcomeKey)
	if err != nil {
		return err
	}
	if !seen {
		dedup.stage(outcomeKey)
		out.newPolicySetOutcomes = append(out.newPolicySetOutcomes, rec)
		out.events = append(out.events, checkpoint.EventRecord{
			ID:         outcomeKey,
			SourceTime: rec.SourceTime,
			CounterDeltas: []checkpoint.CounterDelta{
				{
					Name:  fmt.Sprintf("%s:%s:%s:%s", MetricPolicySetOutcomeCount, rec.Enforcement, rec.Result, rec.OverridableState),
					Delta: 1,
				},
			},
		})
	}
	return nil
}

func (c *Collector) recordTaskStage(
	stage TaskStageRecord,
	dedup *tickDedupView,
	out *workQueueOutcome,
	now time.Time,
) error {
	out.stages = append(out.stages, stage.Clone())
	if !stage.Terminal {
		return nil
	}

	stageKey := fmt.Sprintf("stagecount:tstage:%s:%s", stage.ID, stage.Status)
	seen, err := dedup.has(stageKey)
	if err != nil {
		return err
	}
	if !seen {
		dedup.stage(stageKey)
		out.newTerminalStages = append(out.newTerminalStages, stage.Clone())
		out.events = append(out.events, c.buildTaskStageEvent(stageKey, stage, now))
	}
	return nil
}

func (c *Collector) recordTaskResult(
	res TaskResultRecord,
	dedup *tickDedupView,
	out *workQueueOutcome,
	now time.Time,
) error {
	out.results = append(out.results, res)
	if !res.Terminal {
		return nil
	}

	resKey := fmt.Sprintf("resultcount:tresult:%s:%s", res.ID, res.Status)
	seen, err := dedup.has(resKey)
	if err != nil {
		return err
	}
	if !seen {
		dedup.stage(resKey)
		out.newTerminalResults = append(out.newTerminalResults, res)
		out.events = append(out.events, c.buildTaskResultEvent(resKey, res, now))
	}

	if !res.ShouldFetchOutcomes {
		c.retireTerminalTaskResult(res.ID, dedup, out)
	}
	return nil
}

func (c *Collector) retireTerminalTaskResult(id string, dedup *tickDedupView, out *workQueueOutcome) {
	termKey := terminalTaskResultKey(id)
	dedup.stage(termKey)
	out.terminalDedupIDs = append(out.terminalDedupIDs, termKey)
}

func (c *Collector) recordTaskResultOutcome(
	rec TaskResultOutcomeRecord,
	dedup *tickDedupView,
	out *workQueueOutcome,
) error {
	out.taskResultOutcomes = append(out.taskResultOutcomes, rec)
	outcomeKey := fmt.Sprintf("tresultoutcome:%s:%s", rec.TaskResultID, rec.ID)
	seen, err := dedup.has(outcomeKey)
	if err != nil {
		return err
	}
	if !seen {
		dedup.stage(outcomeKey)
		out.newTaskResultOutcomes = append(out.newTaskResultOutcomes, rec)
		out.events = append(out.events, checkpoint.EventRecord{
			ID:         outcomeKey,
			SourceTime: rec.SourceTime,
			CounterDeltas: []checkpoint.CounterDelta{
				{
					Name:  fmt.Sprintf("%s:%s:%s:%s", MetricTaskResultOutcomeCount, rec.Stage, rec.Enforcement, rec.Status),
					Delta: 1,
				},
			},
		})
	}
	return nil
}

func (c *Collector) buildPolicyDecisionEvent(eventID string, chk PolicyCheckRecord, observedAt time.Time) checkpoint.EventRecord {
	var outbox *checkpoint.OutboxPayload
	if c.emitDecisionLogs {
		attrs := map[string]string{
			telemetry.AttrOrganizationID: chk.OrganizationID,
			telemetry.AttrEnforcement:    chk.Enforcement,
			telemetry.AttrResult:         chk.Result,
			AttrPolicyKind:               chk.PolicyKind,
			AttrStage:                    chk.Stage,
		}
		if chk.RunID != "" {
			attrs["run_id"] = chk.RunID
		}
		if chk.ProjectID != "" {
			attrs[telemetry.AttrProjectID] = chk.ProjectID
		}
		if chk.WorkspaceID != "" {
			attrs[telemetry.AttrWorkspaceID] = chk.WorkspaceID
		}
		payload := checkpoint.OutboxPayload{
			EventID:      eventID,
			Kind:         OutboxKindPolicyDecision,
			SourceTime:   chk.SourceTime,
			ObservedTime: observedAt.UTC(),
			Attributes:   attrs,
		}
		outbox = &payload
	}
	return checkpoint.EventRecord{
		ID:         eventID,
		SourceTime: chk.SourceTime,
		Outbox:     outbox,
	}
}

func (c *Collector) buildPolicyEvaluationEvent(eventID string, chk PolicyCheckRecord, observedAt time.Time) checkpoint.EventRecord {
	ev := c.buildPolicyDecisionEvent(eventID, chk, observedAt)
	ev.CounterDeltas = []checkpoint.CounterDelta{
		{
			Name:  fmt.Sprintf("%s:%s:%s:%s", MetricPolicyEvaluationCount, chk.PolicyKind, chk.Stage, chk.Result),
			Delta: 1,
		},
	}
	return ev
}

func (c *Collector) buildTaskStageEvent(eventID string, stage TaskStageRecord, observedAt time.Time) checkpoint.EventRecord {
	var outbox *checkpoint.OutboxPayload
	if c.emitDecisionLogs {
		attrs := map[string]string{
			telemetry.AttrOrganizationID: stage.OrganizationID,
			AttrStage:                    stage.Stage,
			telemetry.AttrStatus:         stage.Status,
			"resource_type":              "task_stage",
		}
		if stage.RunID != "" {
			attrs["run_id"] = stage.RunID
		}
		if stage.ProjectID != "" {
			attrs[telemetry.AttrProjectID] = stage.ProjectID
		}
		if stage.WorkspaceID != "" {
			attrs[telemetry.AttrWorkspaceID] = stage.WorkspaceID
		}
		payload := checkpoint.OutboxPayload{
			EventID:      eventID,
			Kind:         OutboxKindTaskOutcome,
			SourceTime:   stage.SourceTime,
			ObservedTime: observedAt.UTC(),
			Attributes:   attrs,
		}
		outbox = &payload
	}
	return checkpoint.EventRecord{
		ID:         eventID,
		SourceTime: stage.SourceTime,
		CounterDeltas: []checkpoint.CounterDelta{
			{
				Name:  fmt.Sprintf("%s:%s:%s", MetricTaskStageCount, stage.Stage, stage.Status),
				Delta: 1,
			},
		},
		Outbox: outbox,
	}
}

func (c *Collector) buildTaskResultEvent(eventID string, res TaskResultRecord, observedAt time.Time) checkpoint.EventRecord {
	var outbox *checkpoint.OutboxPayload
	if c.emitDecisionLogs {
		attrs := map[string]string{
			telemetry.AttrOrganizationID: res.OrganizationID,
			AttrStage:                    res.Stage,
			telemetry.AttrEnforcement:    res.Enforcement,
			telemetry.AttrStatus:         res.Status,
			"resource_type":              "task_result",
		}
		if res.RunID != "" {
			attrs["run_id"] = res.RunID
		}
		if res.ProjectID != "" {
			attrs[telemetry.AttrProjectID] = res.ProjectID
		}
		if res.WorkspaceID != "" {
			attrs[telemetry.AttrWorkspaceID] = res.WorkspaceID
		}
		payload := checkpoint.OutboxPayload{
			EventID:      eventID,
			Kind:         OutboxKindTaskOutcome,
			SourceTime:   res.SourceTime,
			ObservedTime: observedAt.UTC(),
			Attributes:   attrs,
		}
		outbox = &payload
	}
	return checkpoint.EventRecord{
		ID:         eventID,
		SourceTime: res.SourceTime,
		CounterDeltas: []checkpoint.CounterDelta{
			{
				Name:  fmt.Sprintf("%s:%s:%s:%s", MetricTaskResultCount, res.Stage, res.Enforcement, res.Status),
				Delta: 1,
			},
		},
		Outbox: outbox,
	}
}

func (c *Collector) buildGaugeObservations(
	orgID string,
	admission telemetry.AdmissionResult,
	trackedChecks map[string]PolicyCheckRecord,
	psOutcome policySetFetchOutcome,
	omitEmptyPolicyZeros bool,
	collectedAt time.Time,
) ([]telemetry.Observation, error) {
	var out []telemetry.Observation

	wsPoints := make([]telemetry.EntityPoint, 0, len(trackedChecks))
	orgOnlyCounts := make(map[string]float64)

	keys := make([]string, 0, len(trackedChecks))
	for k := range trackedChecks {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	for _, k := range keys {
		chk := trackedChecks[k]
		if !chk.HasOutcome {
			continue
		}
		enf := c.enforcementSpec.Normalize(chk.Enforcement)
		res := c.policyResultSpec.Normalize(chk.Result)
		attrs := []telemetry.Attribute{
			{Key: telemetry.AttrEnforcement, Value: enf},
			{Key: telemetry.AttrResult, Value: res},
		}
		if chk.WorkspaceID != "" {
			wsPoints = append(wsPoints, telemetry.EntityPoint{
				OrganizationID: orgID,
				ProjectID:      chk.ProjectID,
				EntityID:       chk.WorkspaceID,
				Attributes:     attrs,
				Value:          1,
			})
		} else {
			orgOnlyCounts[enf+"\x00"+res]++
		}
	}

	if len(wsPoints) == 0 && len(orgOnlyCounts) == 0 {
		if !omitEmptyPolicyZeros {
			emptyAttrs := [][]telemetry.Attribute{
				{
					{Key: telemetry.AttrEnforcement, Value: telemetry.ValueUnknown},
					{Key: telemetry.AttrResult, Value: telemetry.ValueUnknown},
				},
			}
			obs, err := telemetry.BuildWorkspaceRollupsWithAdmission(
				c.catalogue,
				telemetry.MetricPolicyCount,
				admission,
				nil,
				collectedAt,
				emptyAttrs...,
			)
			if err != nil {
				return nil, fmt.Errorf("policy: build empty policy rollups: %w", err)
			}
			out = append(out, obs...)
		}
	} else {
		if len(wsPoints) > 0 {
			obs, err := telemetry.BuildWorkspaceRollupsWithAdmission(
				c.catalogue,
				telemetry.MetricPolicyCount,
				admission,
				wsPoints,
				collectedAt,
			)
			if err != nil {
				return nil, fmt.Errorf("policy: build policy rollups: %w", err)
			}
			out = append(out, obs...)
		}
		if len(orgOnlyCounts) > 0 {
			out = mergeOrgPolicyCounts(out, orgID, orgOnlyCounts, collectedAt)
		}
	}

	if c.hasPolicySetMetric && psOutcome.available {
		if len(psOutcome.sets) == 0 {
			obs := telemetry.NewGauge(
				MetricPolicySetCount,
				telemetry.ScopeOrganization,
				orgID,
				0,
				telemetry.Attribute{Key: AttrKind, Value: telemetry.ValueUnknown},
				telemetry.Attribute{Key: AttrPolicyScope, Value: telemetry.ValueUnknown},
			).WithObservedAt(collectedAt)
			if err := c.catalogue.ValidateObservation(obs); err != nil {
				return nil, fmt.Errorf("policy: validate empty policy_set observation: %w", err)
			}
			out = append(out, obs)
		} else {
			counts := make(map[string]float64)
			for _, ps := range psOutcome.sets {
				kind := c.policyKindSpec.Normalize(ps.Kind)
				scope := c.policySetScopeSpec.Normalize(ps.PolicyScope)
				counts[kind+"\x00"+scope]++
			}
			pairKeys := make([]string, 0, len(counts))
			for k := range counts {
				pairKeys = append(pairKeys, k)
			}
			slices.Sort(pairKeys)
			for _, k := range pairKeys {
				parts := strings.SplitN(k, "\x00", 2)
				obs := telemetry.NewGauge(
					MetricPolicySetCount,
					telemetry.ScopeOrganization,
					orgID,
					counts[k],
					telemetry.Attribute{Key: AttrKind, Value: parts[0]},
					telemetry.Attribute{Key: AttrPolicyScope, Value: parts[1]},
				).WithObservedAt(collectedAt)
				if err := c.catalogue.ValidateObservation(obs); err != nil {
					return nil, fmt.Errorf("policy: validate policy_set observation: %w", err)
				}
				out = append(out, obs)
			}
		}
	}

	if c.hasPolicySetPostureMetric && psOutcome.available {
		if len(psOutcome.sets) == 0 {
			obs := telemetry.NewGauge(
				MetricPolicySetPostureCount,
				telemetry.ScopeOrganization,
				orgID,
				0,
				telemetry.Attribute{Key: AttrKind, Value: telemetry.ValueUnknown},
				telemetry.Attribute{Key: AttrOverridable, Value: telemetry.ValueUnknown},
				telemetry.Attribute{Key: AttrGlobal, Value: telemetry.ValueUnknown},
			).WithObservedAt(collectedAt)
			if err := c.catalogue.ValidateObservation(obs); err != nil {
				return nil, fmt.Errorf("policy: validate empty policy_set posture observation: %w", err)
			}
			out = append(out, obs)
		} else {
			counts := make(map[string]float64)
			for _, ps := range psOutcome.sets {
				kind := c.policyKindSpec.Normalize(ps.Kind)
				overridable := c.boolSpec.Normalize(ps.OverridableState)
				global := c.boolSpec.Normalize(ps.GlobalState)
				counts[kind+"\x00"+overridable+"\x00"+global]++
			}
			tupleKeys := make([]string, 0, len(counts))
			for k := range counts {
				tupleKeys = append(tupleKeys, k)
			}
			slices.Sort(tupleKeys)
			for _, k := range tupleKeys {
				parts := strings.SplitN(k, "\x00", 3)
				obs := telemetry.NewGauge(
					MetricPolicySetPostureCount,
					telemetry.ScopeOrganization,
					orgID,
					counts[k],
					telemetry.Attribute{Key: AttrKind, Value: parts[0]},
					telemetry.Attribute{Key: AttrOverridable, Value: parts[1]},
					telemetry.Attribute{Key: AttrGlobal, Value: parts[2]},
				).WithObservedAt(collectedAt)
				if err := c.catalogue.ValidateObservation(obs); err != nil {
					return nil, fmt.Errorf("policy: validate policy_set posture observation: %w", err)
				}
				out = append(out, obs)
			}
		}
	}

	return out, nil
}

func mergeOrgPolicyCounts(
	existing []telemetry.Observation,
	orgID string,
	extra map[string]float64,
	collectedAt time.Time,
) []telemetry.Observation {
	idxByPair := make(map[string]int)
	for i, obs := range existing {
		if obs.Scope == telemetry.ScopeOrganization && obs.Instrument == telemetry.MetricPolicyCount {
			var enf, res string
			for _, a := range obs.Attributes {
				switch a.Key {
				case telemetry.AttrEnforcement:
					enf = a.Value
				case telemetry.AttrResult:
					res = a.Value
				}
			}
			idxByPair[enf+"\x00"+res] = i
		}
	}

	keys := make([]string, 0, len(extra))
	for k := range extra {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		parts := strings.SplitN(k, "\x00", 2)
		if idx, ok := idxByPair[k]; ok {
			existing[idx].Value += extra[k]
		} else {
			existing = append(existing, telemetry.NewGauge(
				telemetry.MetricPolicyCount,
				telemetry.ScopeOrganization,
				orgID,
				extra[k],
				telemetry.Attribute{Key: telemetry.AttrEnforcement, Value: parts[0]},
				telemetry.Attribute{Key: telemetry.AttrResult, Value: parts[1]},
			).WithObservedAt(collectedAt))
		}
	}
	return existing
}

func (c *Collector) buildCounterDeltas(
	orgID string,
	admission telemetry.AdmissionResult,
	detailOut workQueueOutcome,
	collectedAt time.Time,
) ([]telemetry.Observation, error) {
	var deltas []telemetry.Observation

	appendScopedCounter := func(instrument, wsID, projID string, attrs ...telemetry.Attribute) error {
		if wsID != "" {
			obs, err := telemetry.BuildWorkspaceRollupsWithAdmission(
				c.catalogue,
				instrument,
				admission,
				[]telemetry.EntityPoint{{
					OrganizationID: orgID,
					ProjectID:      projID,
					EntityID:       wsID,
					Attributes:     attrs,
					Value:          1,
				}},
				collectedAt,
			)
			if err != nil {
				return err
			}
			deltas = append(deltas, obs...)
			return nil
		}
		obs := telemetry.NewCounter(instrument, telemetry.ScopeOrganization, orgID, 1, attrs...).WithObservedAt(collectedAt)
		if err := c.catalogue.ValidateObservation(obs); err != nil {
			return err
		}
		deltas = append(deltas, obs)
		return nil
	}

	if c.hasPolicyEvalMetric {
		for _, chk := range detailOut.newPolicyEvals {
			if err := appendScopedCounter(
				MetricPolicyEvaluationCount,
				chk.WorkspaceID,
				chk.ProjectID,
				telemetry.Attribute{Key: AttrPolicyKind, Value: c.policyKindSpec.Normalize(chk.PolicyKind)},
				telemetry.Attribute{Key: AttrStage, Value: c.taskStageSpec.Normalize(chk.Stage)},
				telemetry.Attribute{Key: telemetry.AttrResult, Value: c.policyResultSpec.Normalize(chk.Result)},
			); err != nil {
				return nil, fmt.Errorf("policy: build evaluation counter delta: %w", err)
			}
		}
	}

	if c.hasPolicySetOutcomeMetric {
		for _, rec := range detailOut.newPolicySetOutcomes {
			if err := appendScopedCounter(
				MetricPolicySetOutcomeCount,
				rec.WorkspaceID,
				rec.ProjectID,
				telemetry.Attribute{Key: telemetry.AttrEnforcement, Value: c.enforcementSpec.Normalize(rec.Enforcement)},
				telemetry.Attribute{Key: telemetry.AttrResult, Value: c.policyResultSpec.Normalize(rec.Result)},
				telemetry.Attribute{Key: AttrOverridable, Value: c.boolSpec.Normalize(rec.OverridableState)},
			); err != nil {
				return nil, fmt.Errorf("policy: build policy_set_outcome counter delta: %w", err)
			}
		}
	}

	if c.hasOverrideMetric {
		for _, chk := range detailOut.newOverrides {
			if err := appendScopedCounter(
				MetricPolicyOverrideCount,
				chk.WorkspaceID,
				chk.ProjectID,
				telemetry.Attribute{Key: AttrPolicyKind, Value: c.policyKindSpec.Normalize(chk.PolicyKind)},
			); err != nil {
				return nil, fmt.Errorf("policy: build override counter delta: %w", err)
			}
		}
	}

	if c.hasTaskStageMetric {
		for _, stg := range detailOut.newTerminalStages {
			if err := appendScopedCounter(
				MetricTaskStageCount,
				stg.WorkspaceID,
				stg.ProjectID,
				telemetry.Attribute{Key: AttrStage, Value: c.taskStageSpec.Normalize(stg.Stage)},
				telemetry.Attribute{Key: telemetry.AttrStatus, Value: c.taskStatusSpec.Normalize(stg.Status)},
			); err != nil {
				return nil, fmt.Errorf("policy: build task_stage counter delta: %w", err)
			}
		}
	}

	if c.hasTaskResultMetric {
		for _, res := range detailOut.newTerminalResults {
			if err := appendScopedCounter(
				MetricTaskResultCount,
				res.WorkspaceID,
				res.ProjectID,
				telemetry.Attribute{Key: AttrStage, Value: c.taskStageSpec.Normalize(res.Stage)},
				telemetry.Attribute{Key: telemetry.AttrEnforcement, Value: c.taskEnforcementSpec.Normalize(res.Enforcement)},
				telemetry.Attribute{Key: telemetry.AttrStatus, Value: c.taskStatusSpec.Normalize(res.Status)},
			); err != nil {
				return nil, fmt.Errorf("policy: build task_result counter delta: %w", err)
			}
		}
	}

	if c.hasTaskResultOutcomeMetric {
		for _, rec := range detailOut.newTaskResultOutcomes {
			if err := appendScopedCounter(
				MetricTaskResultOutcomeCount,
				rec.WorkspaceID,
				rec.ProjectID,
				telemetry.Attribute{Key: AttrStage, Value: c.taskStageSpec.Normalize(rec.Stage)},
				telemetry.Attribute{Key: telemetry.AttrEnforcement, Value: c.taskEnforcementSpec.Normalize(rec.Enforcement)},
				telemetry.Attribute{Key: telemetry.AttrStatus, Value: c.taskStatusSpec.Normalize(rec.Status)},
			); err != nil {
				return nil, fmt.Errorf("policy: build task_result_outcome counter delta: %w", err)
			}
		}
	}

	return deltas, nil
}

func (c *Collector) resolveAdmission(
	rc resolvedOrgContext,
	tracked map[string]PolicyCheckRecord,
	detailOut workQueueOutcome,
) (telemetry.AdmissionResult, error) {
	if rc.hasInventory && rc.inventory.Admission.OrganizationID == rc.orgID {
		if err := rc.inventory.Admission.Validate(); err == nil {
			return rc.inventory.Admission, nil
		}
	}
	wsSet := make(map[string]struct{})
	for _, chk := range tracked {
		if chk.WorkspaceID != "" {
			wsSet[chk.WorkspaceID] = struct{}{}
		}
	}
	for _, stg := range detailOut.newTerminalStages {
		if stg.WorkspaceID != "" {
			wsSet[stg.WorkspaceID] = struct{}{}
		}
	}
	for _, res := range detailOut.newTerminalResults {
		if res.WorkspaceID != "" {
			wsSet[res.WorkspaceID] = struct{}{}
		}
	}
	for _, rec := range detailOut.newPolicySetOutcomes {
		if rec.WorkspaceID != "" {
			wsSet[rec.WorkspaceID] = struct{}{}
		}
	}
	for _, rec := range detailOut.newTaskResultOutcomes {
		if rec.WorkspaceID != "" {
			wsSet[rec.WorkspaceID] = struct{}{}
		}
	}
	wsIDs := make([]string, 0, len(wsSet))
	for id := range wsSet {
		wsIDs = append(wsIDs, id)
	}
	slices.Sort(wsIDs)
	adm, err := c.admitter.Admit(rc.orgID, wsIDs)
	if err != nil {
		return telemetry.AdmissionResult{}, fmt.Errorf("policy: admit workspaces: %w", err)
	}
	return adm, nil
}

func (c *Collector) fetchSingleResource(
	ctx context.Context,
	client *transport.Client,
	prefix, id string,
) (*transport.JSONAPIResource, error) {
	escapedID, err := transport.EscapePathSegment(id)
	if err != nil {
		return nil, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: "invalid resource identifier",
		}
	}
	doc, err := client.GetJSONAPIResource(ctx, prefix+escapedID)
	if err != nil {
		return nil, sanitizeTransportError(err)
	}
	return doc, nil
}

func runChildListPath(prefix, runID, suffix string) string {
	escapedRunID, err := transport.EscapePathSegment(runID)
	if err != nil {
		return ""
	}
	return prefix + escapedRunID + suffix
}

func stagePolicyEvaluationsPath(stageID string) string {
	escapedID, err := transport.EscapePathSegment(stageID)
	if err != nil {
		return ""
	}
	return "/api/v2/task-stages/" + escapedID + "/policy-evaluations"
}

func (c *Collector) fetchRunChildList(
	ctx context.Context,
	client *transport.Client,
	prefix, runID, suffix string,
	out *workQueueOutcome,
) ([]transport.Resource, bool, error) {
	escapedRunID, err := transport.EscapePathSegment(runID)
	if err != nil {
		return nil, false, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: "invalid run identifier",
		}
	}
	path := prefix + escapedRunID + suffix
	return c.collectBoundedPages(ctx, client, path, out)
}

func (c *Collector) fetchStagePolicyEvaluations(
	ctx context.Context,
	client *transport.Client,
	stageID string,
	out *workQueueOutcome,
) ([]transport.Resource, bool, error) {
	escapedID, err := transport.EscapePathSegment(stageID)
	if err != nil {
		return nil, false, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: "invalid task stage identifier",
		}
	}
	path := "/api/v2/task-stages/" + escapedID + "/policy-evaluations"
	return c.collectBoundedPages(ctx, client, path, out)
}

func (c *Collector) collectBoundedPages(
	ctx context.Context,
	client *transport.Client,
	path string,
	out *workQueueOutcome,
) ([]transport.Resource, bool, error) {
	return c.collectBoundedPagesWithCursor(ctx, client, path, path, out)
}

func (c *Collector) collectBoundedPagesWithCursor(
	ctx context.Context,
	client *transport.Client,
	path string,
	cursorKey string,
	out *workQueueOutcome,
) ([]transport.Resource, bool, error) {
	if out.fetchesUsed >= c.maxFetchesPerTick {
		return nil, true, nil
	}

	startPage := 1
	if out.listCursors != nil {
		if saved := out.listCursors[cursorKey]; saved > 1 {
			startPage = saved
		}
	}

	var opts []transport.RequestOption
	if startPage > 1 || c.pageSize > 0 {
		opts = append(opts, transport.WithPage(startPage, c.pageSize))
	}

	var items []transport.Resource
	currentPage := startPage
	hitCap := false
	err := client.IterateJSONAPI(ctx, path, func(page *transport.JSONAPIPage) error {
		out.fetchesUsed++
		items = append(items, page.Data...)
		if page.Pagination.CurrentPage > 0 {
			currentPage = page.Pagination.CurrentPage
		}
		hasNext, nextPage := nextListPage(page, currentPage)
		if hasNext && out.fetchesUsed >= c.maxFetchesPerTick {
			if out.listCursors == nil {
				out.listCursors = make(map[string]int)
			}
			out.listCursors[cursorKey] = nextPage
			hitCap = true
			return errStopDetailCap
		}
		currentPage = nextPage
		return nil
	}, opts...)

	if errors.Is(err, errStopDetailCap) {
		return items, hitCap, nil
	}
	if err != nil {
		// Account for the HTTP request attempt that failed before callback.
		out.fetchesUsed++
		return items, false, sanitizeTransportError(err)
	}
	if out.listCursors != nil {
		delete(out.listCursors, cursorKey)
	}
	return items, false, nil
}

func nextListPage(page *transport.JSONAPIPage, currentPage int) (bool, int) {
	if page == nil {
		return false, currentPage
	}
	if page.Pagination.NextPage != nil && *page.Pagination.NextPage > 0 {
		return true, *page.Pagination.NextPage
	}
	if page.Links.Next != nil && strings.TrimSpace(*page.Links.Next) != "" {
		if u, err := url.Parse(strings.TrimSpace(*page.Links.Next)); err == nil {
			if raw := u.Query().Get("page[number]"); raw != "" {
				if n, err := strconv.Atoi(raw); err == nil && n > 0 {
					return true, n
				}
			}
		}
		return true, currentPage + 1
	}
	return false, currentPage
}

func handleDetailError(err error, out *workQueueOutcome) (retryLater bool) {
	out.partial = true
	if transport.IsDeniedOrHidden(err) {
		out.deniedCount++
		if out.firstDeniedErr == nil {
			out.firstDeniedErr = err
		}
		return false
	}
	if transport.IsAbsent(err) {
		out.deniedCount++
		if out.firstDeniedErr == nil {
			out.firstDeniedErr = err
		}
		return false
	}
	if transport.IsRetryable(err) {
		if out.transientErr == nil {
			out.transientErr = err
		}
		return true
	}
	if out.transientErr == nil {
		out.transientErr = err
	}
	return false
}

func (c *Collector) loadPersistedState(
	st *orgRuntimeState,
	streamKey checkpoint.StreamKey,
) (map[string]PolicyCheckRecord, []runs.RunRecord, map[string]TaskStageRecord, map[string]PolicyCheckRecord, map[string]TaskResultRecord, map[string]int, error) {
	if c.checkpoints == nil {
		tracked := maps.Clone(st.memTrackedChecks)
		if tracked == nil {
			tracked = make(map[string]PolicyCheckRecord)
		}
		pending := make([]runs.RunRecord, 0, len(st.memPendingRuns))
		for _, r := range st.memPendingRuns {
			pending = append(pending, r.Clone())
		}
		slices.SortFunc(pending, func(a, b runs.RunRecord) int {
			return cmp.Compare(a.ID, b.ID)
		})
		stages := make(map[string]TaskStageRecord, len(st.memPendingStages))
		for id, stg := range st.memPendingStages {
			stages[id] = stg.Clone()
		}
		evalOutcomes := maps.Clone(st.memPendingEvalOutcomes)
		if evalOutcomes == nil {
			evalOutcomes = make(map[string]PolicyCheckRecord)
		}
		taskResults := maps.Clone(st.memPendingTaskResults)
		if taskResults == nil {
			taskResults = make(map[string]TaskResultRecord)
		}
		cursors := maps.Clone(st.memListCursors)
		if cursors == nil {
			cursors = make(map[string]int)
		}
		return tracked, pending, stages, evalOutcomes, taskResults, cursors, nil
	}

	entities, err := c.checkpoints.ActiveEntities(streamKey)
	if err != nil {
		return nil, nil, nil, nil, nil, nil, err
	}
	tracked := make(map[string]PolicyCheckRecord)
	var pending []runs.RunRecord
	stages := make(map[string]TaskStageRecord)
	evalOutcomes := make(map[string]PolicyCheckRecord)
	taskResults := make(map[string]TaskResultRecord)
	cursors := make(map[string]int)
	for _, ent := range entities {
		switch {
		case strings.HasPrefix(ent.ID, activePrefixCheck):
			key := strings.TrimPrefix(ent.ID, activePrefixCheck)
			var chk PolicyCheckRecord
			if len(ent.Metadata) > 0 && json.Unmarshal(ent.Metadata, &chk) == nil && chk.ID != "" {
				tracked[key] = chk
			}
		case strings.HasPrefix(ent.ID, activePrefixPending):
			var rec runs.RunRecord
			if len(ent.Metadata) > 0 && json.Unmarshal(ent.Metadata, &rec) == nil && rec.ID != "" {
				pending = append(pending, rec)
			}
		case strings.HasPrefix(ent.ID, activePrefixStage):
			id := strings.TrimPrefix(ent.ID, activePrefixStage)
			var stg TaskStageRecord
			if len(ent.Metadata) > 0 && json.Unmarshal(ent.Metadata, &stg) == nil && stg.ID != "" {
				stages[id] = stg
			}
		case strings.HasPrefix(ent.ID, activePrefixEvalOutcome):
			key := strings.TrimPrefix(ent.ID, activePrefixEvalOutcome)
			var chk PolicyCheckRecord
			if len(ent.Metadata) > 0 && json.Unmarshal(ent.Metadata, &chk) == nil && chk.ID != "" {
				evalOutcomes[key] = chk
			}
		case strings.HasPrefix(ent.ID, activePrefixTaskResult):
			id := strings.TrimPrefix(ent.ID, activePrefixTaskResult)
			var tr TaskResultRecord
			if len(ent.Metadata) > 0 && json.Unmarshal(ent.Metadata, &tr) == nil && tr.ID != "" {
				taskResults[id] = tr
			}
		case strings.HasPrefix(ent.ID, activePrefixListCursor):
			path := strings.TrimPrefix(ent.ID, activePrefixListCursor)
			var pageNum int
			if len(ent.Metadata) > 0 && json.Unmarshal(ent.Metadata, &pageNum) == nil && pageNum > 1 {
				cursors[path] = pageNum
			}
		}
	}
	slices.SortFunc(pending, func(a, b runs.RunRecord) int {
		return cmp.Compare(a.ID, b.ID)
	})
	return tracked, pending, stages, evalOutcomes, taskResults, cursors, nil
}

func pruneTrackedChecks(
	tracked map[string]PolicyCheckRecord,
	now time.Time,
	retention time.Duration,
	maxCount int,
) []string {
	var deletedEntityIDs []string
	cutoff := now.Add(-retention)

	for key, chk := range tracked {
		ref := chk.ObservedAt
		if !chk.SourceTime.IsZero() {
			ref = chk.SourceTime
		}
		if chk.Terminal && !ref.IsZero() && ref.Before(cutoff) {
			delete(tracked, key)
			deletedEntityIDs = append(deletedEntityIDs, activePrefixCheck+key)
		}
	}

	if len(tracked) <= maxCount {
		return deletedEntityIDs
	}

	type keyedCheck struct {
		key string
		ts  time.Time
	}
	items := make([]keyedCheck, 0, len(tracked))
	for k, chk := range tracked {
		ts := chk.ObservedAt
		if !chk.SourceTime.IsZero() {
			ts = chk.SourceTime
		}
		items = append(items, keyedCheck{key: k, ts: ts})
	}
	slices.SortFunc(items, func(a, b keyedCheck) int {
		if !a.ts.Equal(b.ts) {
			if a.ts.Before(b.ts) {
				return -1
			}
			return 1
		}
		return cmp.Compare(a.key, b.key)
	})

	excess := len(items) - maxCount
	for i := range excess {
		delete(tracked, items[i].key)
		deletedEntityIDs = append(deletedEntityIDs, activePrefixCheck+items[i].key)
	}
	return deletedEntityIDs
}

func (c *Collector) drainPendingRuns(st *orgRuntimeState) []runs.RunRecord {
	st.pendingMu.Lock()
	defer st.pendingMu.Unlock()

	if len(st.pendingOrder) == 0 {
		return nil
	}
	out := make([]runs.RunRecord, 0, len(st.pendingOrder))
	for _, id := range st.pendingOrder {
		if item, ok := st.pendingRuns[id]; ok {
			out = append(out, item.run.Clone())
		}
	}
	clear(st.pendingRuns)
	st.pendingOrder = nil
	return out
}

func (c *Collector) requeueRuns(st *orgRuntimeState, runsToQueue []runs.RunRecord) {
	if len(runsToQueue) == 0 {
		return
	}
	st.pendingMu.Lock()
	defer st.pendingMu.Unlock()

	// Preserve deferred runs ahead of newly arrived changes while merging updates.
	existing := make(map[string]pendingRunItem, len(st.pendingRuns))
	maps.Copy(existing, st.pendingRuns)
	existingOrder := slices.Clone(st.pendingOrder)

	clear(st.pendingRuns)
	st.pendingOrder = nil

	addRun := func(rec runs.RunRecord) {
		if rec.ID == "" {
			return
		}
		if cur, ok := st.pendingRuns[rec.ID]; ok {
			st.pendingRuns[rec.ID] = pendingRunItem{run: mergeRunRecord(cur.run, rec)}
			return
		}
		if len(st.pendingRuns) >= c.maxPendingRuns {
			return
		}
		st.pendingRuns[rec.ID] = pendingRunItem{run: rec.Clone()}
		st.pendingOrder = append(st.pendingOrder, rec.ID)
	}

	for _, r := range runsToQueue {
		addRun(r)
	}
	for _, id := range existingOrder {
		if item, ok := existing[id]; ok {
			addRun(item.run)
		}
	}
}

func mergeWorkQueue(queued, persisted []runs.RunRecord, projectByWorkspace map[string]string) []runs.RunRecord {
	byID := make(map[string]runs.RunRecord, len(queued)+len(persisted))
	var order []string
	add := func(r runs.RunRecord) {
		if r.ProjectID == "" && r.WorkspaceID != "" && projectByWorkspace != nil {
			r.ProjectID = projectByWorkspace[r.WorkspaceID]
		}
		if cur, ok := byID[r.ID]; ok {
			byID[r.ID] = mergeRunRecord(cur, r)
			return
		}
		byID[r.ID] = r
		order = append(order, r.ID)
	}
	for _, r := range queued {
		add(r)
	}
	for _, r := range persisted {
		add(r)
	}
	out := make([]runs.RunRecord, 0, len(order))
	for _, id := range order {
		out = append(out, byID[id])
	}
	return out
}

func mergeRunRecord(existing, candidate runs.RunRecord) runs.RunRecord {
	merged := candidate.Clone()
	merged.PolicyCheckIDs = unionIDs(existing.PolicyCheckIDs, candidate.PolicyCheckIDs)
	merged.TFPolicyEvaluationIDs = unionIDs(existing.TFPolicyEvaluationIDs, candidate.TFPolicyEvaluationIDs)
	merged.TaskStageIDs = unionIDs(existing.TaskStageIDs, candidate.TaskStageIDs)
	if merged.WorkspaceID == "" {
		merged.WorkspaceID = existing.WorkspaceID
	}
	if merged.ProjectID == "" {
		merged.ProjectID = existing.ProjectID
	}
	if existing.Terminal && !candidate.Terminal {
		merged.Terminal = true
	}
	return merged
}

func unionIDs(a, b []string) []string {
	if len(a) == 0 {
		return slices.Clone(b)
	}
	if len(b) == 0 {
		return slices.Clone(a)
	}
	seen := make(map[string]struct{}, len(a)+len(b))
	out := make([]string, 0, len(a)+len(b))
	for _, id := range a {
		if id == "" {
			continue
		}
		if _, ok := seen[id]; !ok {
			seen[id] = struct{}{}
			out = append(out, id)
		}
	}
	for _, id := range b {
		if id == "" {
			continue
		}
		if _, ok := seen[id]; !ok {
			seen[id] = struct{}{}
			out = append(out, id)
		}
	}
	return out
}

func runIndicatesPolicyActivity(r runs.RunRecord) bool {
	switch r.Status {
	case "policy_checking", "policy_checked", "policy_override", "policy_soft_failed":
		return true
	}
	return !r.StatusTimestamps.PolicyCheckingAt.IsZero() ||
		!r.StatusTimestamps.PolicyCheckedAt.IsZero() ||
		!r.StatusTimestamps.PolicySoftFailedAt.IsZero()
}

func (c *Collector) resolveOrgContext(
	org config.OrganizationConfig,
	client *transport.Client,
	st *orgRuntimeState,
) (resolvedOrgContext, error) {
	host := extractHost(client.Origin(), org.EffectiveAPIURL())
	inv, hasInv := c.lookupInventory(org)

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
		return resolvedOrgContext{}, fmt.Errorf("policy: %w for %q", orgid.ErrUnknown, org.EffectiveName())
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

func (c *Collector) clientForOrg(org config.OrganizationConfig) *transport.Client {
	c.mu.RLock()
	cl := c.registeredClients[org.EffectiveName()]
	if cl == nil && org.Name != "" {
		cl = c.registeredClients[org.Name]
	}
	c.mu.RUnlock()
	if cl != nil {
		return cl
	}
	if c.clientProvider != nil {
		return c.clientProvider(org)
	}
	return nil
}

func (c *Collector) getOrgState(effectiveName string) *orgRuntimeState {
	c.mu.Lock()
	defer c.mu.Unlock()
	st := c.orgState[effectiveName]
	if st == nil {
		st = &orgRuntimeState{
			pendingRuns:            make(map[string]pendingRunItem),
			memDedup:               newMemoryDedup(DefaultMaxMemoryDedup),
			memTrackedChecks:       make(map[string]PolicyCheckRecord),
			memPendingRuns:         make(map[string]runs.RunRecord),
			memPendingStages:       make(map[string]TaskStageRecord),
			memPendingEvalOutcomes: make(map[string]PolicyCheckRecord),
			memPendingTaskResults:  make(map[string]TaskResultRecord),
			memListCursors:         make(map[string]int),
		}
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
	clean := sanitizeTransportError(err)
	_ = c.writer.RecordFailure(key, cov, interval, collectedAt, clean.Error())
}

func (c *Collector) normalizeTime(t time.Time) time.Time {
	if t.IsZero() {
		return c.clock().UTC()
	}
	return t.UTC()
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

func checkKey(source, id string) string {
	return source + ":" + id
}

func terminalPolicyCheckKey(id string) string { return "terminal:pchk:" + id }
func terminalTFEvalKey(id string) string      { return "terminal:tfeval:" + id }
func terminalPolicyEvalKey(id string) string  { return "terminal:peval:" + id }
func terminalTaskStageKey(id string) string   { return "terminal:tstage:" + id }
func terminalTaskResultKey(id string) string  { return "terminal:tresult:" + id }

func extractHost(origin, fallbackURL string) string {
	for _, raw := range []string{origin, fallbackURL} {
		if raw == "" {
			continue
		}
		if u, err := url.Parse(raw); err == nil && u.Host != "" {
			return u.Host
		}
	}
	return telemetry.ValueUnknown
}

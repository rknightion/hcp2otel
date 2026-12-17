package assessments

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/otlp"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
	"github.com/rknightion/hcp2otel/internal/terraform/orgid"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

const (
	productName   = "terraform"
	collectorName = "assessments"
)

var _ Provider = (*Collector)(nil)

type workspaceCache struct {
	hasFetched      bool
	lastAttemptTick uint64
	lastAttemptAt   time.Time
	fetchedAt       time.Time
	denied          bool
	neverAssessed   bool
	detail          *AssessmentDetail
	lastSuccessAt   time.Time

	hasState    bool
	lastState   Result
	lastDrifted bool
	lastHealth  Result
}

type orgRuntimeState struct {
	collectMu           sync.Mutex
	resolvedOrgID       string
	tickSeq             uint64
	workspaces          map[string]*workspaceCache
	hints               map[string]string
	pendingDriftEvents  []DriftEvent
	pendingHealthEvents []otlp.LogEvent
}

// Collector reads current health and drift assessment results for eligible
// workspaces within a configurable per-tick backfill budget, classifies every
// workspace without collapsing disabled, denied, failed, overdue, or
// never-assessed states into clean, publishes MetricAssessmentCount rollups to
// a snapshot.Writer, and optionally emits drift and health transitions.
type Collector struct {
	writer                    snapshot.Writer
	inventory                 inventory.Provider
	catalogue                 *telemetry.Catalogue
	admitter                  *telemetry.EntityAdmitter
	driftSink                 DriftEventSink
	logSink                   otlp.LogSink
	hasSuccessAgeMetric       bool
	interval                  time.Duration
	overdueThreshold          time.Duration
	backfillBudget            int
	capabilityRecheckInterval time.Duration
	clock                     func() time.Time

	mu        sync.RWMutex
	snapshots map[string]OrgAssessments
	aliases   map[string]string
	orgState  map[string]*orgRuntimeState
}

// NewCollector constructs a validated assessments Collector.
func NewCollector(cfg Config) (*Collector, error) {
	if cfg.Writer == nil {
		return nil, fmt.Errorf("assessments: snapshot writer must not be nil")
	}
	if cfg.Inventory == nil {
		return nil, fmt.Errorf("assessments: inventory provider must not be nil")
	}
	cat := cfg.Catalogue
	if cat == nil {
		cat = telemetry.DefaultCatalogue()
	}
	if _, ok := cat.Lookup(telemetry.MetricAssessmentCount); !ok {
		return nil, fmt.Errorf("assessments: instrument %q missing from catalogue", telemetry.MetricAssessmentCount)
	}
	_, hasAgeMetric := cat.Lookup(MetricAssessmentLastSuccessAge)

	admitter := cfg.Admitter
	if admitter == nil {
		limit := telemetry.DefaultWorkspaceLimit
		if cfg.WorkspaceLimit != nil {
			limit = *cfg.WorkspaceLimit
		}
		var err error
		admitter, err = telemetry.NewEntityAdmitter(limit)
		if err != nil {
			return nil, fmt.Errorf("assessments: workspace admitter: %w", err)
		}
	}

	interval := cfg.Interval
	if interval <= 0 {
		interval = config.DefaultAssessmentsInterval
	}
	overdue := cfg.OverdueThreshold
	if overdue < 0 {
		return nil, fmt.Errorf("assessments: overdue threshold must be >= 0, got %v", overdue)
	}
	if overdue == 0 {
		overdue = DefaultOverdueThreshold
	}
	budget := cfg.BackfillBudget
	if budget < 0 {
		return nil, fmt.Errorf("assessments: backfill budget must be >= 0, got %d", budget)
	}
	if budget == 0 {
		budget = DefaultBackfillBudget
	}
	recheck := cfg.CapabilityRecheckInterval
	if recheck <= 0 {
		recheck = scheduler.DefaultCapabilityRecheckInterval
	}
	clk := cfg.Clock
	if clk == nil {
		clk = time.Now
	}

	driftSink := cfg.DriftSink
	if driftSink == nil && cfg.LogSink != nil {
		driftSink = NewLogDriftSink(cfg.LogSink)
	}

	return &Collector{
		writer:                    cfg.Writer,
		inventory:                 cfg.Inventory,
		catalogue:                 cat,
		admitter:                  admitter,
		driftSink:                 driftSink,
		logSink:                   cfg.LogSink,
		hasSuccessAgeMetric:       hasAgeMetric,
		interval:                  interval,
		overdueThreshold:          overdue,
		backfillBudget:            budget,
		capabilityRecheckInterval: recheck,
		clock:                     clk,
		snapshots:                 make(map[string]OrgAssessments),
		aliases:                   make(map[string]string),
		orgState:                  make(map[string]*orgRuntimeState),
	}, nil
}

// Snapshot returns a deep copy of the latest immutable OrgAssessments for orgName.
func (c *Collector) Snapshot(orgName string) (OrgAssessments, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	if snap, ok := c.snapshots[orgName]; ok {
		return snap.Clone(), true
	}
	if effective, ok := c.aliases[orgName]; ok {
		if snap, ok := c.snapshots[effective]; ok {
			return snap.Clone(), true
		}
	}
	return OrgAssessments{}, false
}

// HintAssessment records an assessment result ID hint for a workspace so the
// next Collect tick prioritizes fetching /api/v2/assessment-results/{id}.
func (c *Collector) HintAssessment(orgName, workspaceID, assessmentResultID string) {
	if orgName == "" || workspaceID == "" || assessmentResultID == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if effective, ok := c.aliases[orgName]; ok {
		orgName = effective
	}
	st := c.ensureOrgStateLocked(orgName)
	if st.hints == nil {
		st.hints = make(map[string]string)
	}
	st.hints[workspaceID] = assessmentResultID
}

// Collect performs one bounded assessment collection pass for org using the
// collector's configured clock and interval.
func (c *Collector) Collect(ctx context.Context, org config.OrganizationConfig, client *transport.Client) (OrgAssessments, error) {
	return c.CollectAt(ctx, org, client, c.clock().UTC(), c.interval)
}

// CollectAt performs one bounded assessment collection pass for org at
// collectedAt using the supplied polling interval for snapshot freshness tracking.
func (c *Collector) CollectAt(
	ctx context.Context,
	org config.OrganizationConfig,
	client *transport.Client,
	collectedAt time.Time,
	interval time.Duration,
) (OrgAssessments, error) {
	if client == nil {
		return OrgAssessments{}, fmt.Errorf("assessments: transport client must not be nil")
	}
	if org.Name == "" {
		return OrgAssessments{}, fmt.Errorf("assessments: organization name must not be empty")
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
	host := extractHost(client.Origin(), org.EffectiveAPIURL())

	st := c.getOrCreateOrgState(effectiveName)
	st.collectMu.Lock()
	defer st.collectMu.Unlock()

	inv, ok := c.lookupInventory(org)
	if !ok {
		err := fmt.Errorf("assessments: inventory snapshot unavailable for %q", effectiveName)
		// Until the immutable organisation ID is known there is nothing safe
		// to label the failure with; the scheduler still retries the job.
		if fallbackKey, known := c.failurePartitionKey(effectiveName, host, org); known {
			c.recordFailure(ctx, fallbackKey, interval, collectedAt, err)
		}
		return OrgAssessments{}, scheduler.AsTransient(err)
	}
	inv = applyOrganizationEnforcement(inv)

	orgID := inv.OrganizationID
	if orgID == "" {
		orgID = org.ID
	}
	if orgID == "" {
		return OrgAssessments{}, scheduler.AsTransient(fmt.Errorf("assessments: %w for %q", orgid.ErrUnknown, effectiveName))
	}
	if inv.Host != "" {
		host = inv.Host
	}

	partKey := snapshot.PartitionKey{
		Product:        productName,
		Host:           host,
		OrganizationID: orgID,
		Collector:      collectorName,
		Scope:          telemetry.ScopeOrganization,
	}

	admission := inv.Admission
	if admission.OrganizationID == "" {
		wsIDs := sortedWorkspaceIDs(inv.Workspaces)
		var err error
		admission, err = c.admitter.Admit(orgID, wsIDs)
		if err != nil {
			c.recordFailure(ctx, partKey, interval, collectedAt, err)
			return OrgAssessments{}, fmt.Errorf("assessments: admit workspaces for %q: %w", effectiveName, err)
		}
	}

	wsIDs := sortedWorkspaceIDs(inv.Workspaces)

	c.mu.Lock()
	st.resolvedOrgID = orgID
	st.tickSeq++
	tickSeq := st.tickSeq
	c.pruneWorkspacesLocked(st, inv.Workspaces)
	targets := c.selectBackfillTargetsLocked(st, wsIDs, inv.Workspaces)
	c.mu.Unlock()

	results, interruptedErr := c.fetchTargets(ctx, client, targets, collectedAt)

	c.mu.Lock()
	for _, res := range results {
		c.applyFetchResultLocked(st, res, tickSeq)
		delete(st.hints, res.workspaceID)
	}
	if interruptedErr != nil {
		c.mu.Unlock()
		c.recordFailure(ctx, partKey, interval, collectedAt, interruptedErr)
		return OrgAssessments{}, interruptedErr
	}

	snap, events, commits, eligibleCount, deniedCount, firstDeniedErr := c.buildSnapshotLocked(
		st,
		org,
		orgID,
		host,
		inv,
		wsIDs,
		collectedAt,
		len(results),
	)
	c.mu.Unlock()

	if eligibleCount > 0 && deniedCount == eligibleCount && firstDeniedErr != nil {
		c.recordFailure(ctx, partKey, interval, collectedAt, firstDeniedErr)
		return OrgAssessments{}, firstDeniedErr
	}

	obs, err := c.buildObservations(orgID, wsIDs, snap, admission, collectedAt, org.Signals.AssessmentDetail.MetricsEnabled())
	if err != nil {
		c.recordFailure(ctx, partKey, interval, collectedAt, err)
		return OrgAssessments{}, err
	}

	errMsg := buildCoverageNote(snap.Coverage, eligibleCount, deniedCount, snap.PendingBackfill)
	if err := c.writer.Publish(snapshot.PartitionUpdate{
		Key:          partKey,
		Observations: obs,
		Coverage:     snap.Coverage,
		CollectedAt:  collectedAt,
		Interval:     interval,
		Complete:     true,
		Err:          errMsg,
	}); err != nil {
		return OrgAssessments{}, fmt.Errorf("assessments: publish snapshot for %q: %w", effectiveName, err)
	}

	if org.ID == "" && effectiveName != orgID {
		c.writer.RemovePartition(snapshot.PartitionKey{
			Product:        productName,
			Host:           host,
			OrganizationID: effectiveName,
			Collector:      collectorName,
			Scope:          telemetry.ScopeOrganization,
		})
	}

	// Apply the same freshness window to workspace logs and published gauges.
	snap.ExpiresAt = collectedAt.Add(snapshot.DefaultStaleMultiplier * interval)
	var toEmit []DriftEvent
	c.mu.Lock()
	c.snapshots[effectiveName] = snap.Clone()
	if org.Name != effectiveName {
		c.aliases[org.Name] = effectiveName
	}
	c.commitDriftStatesLocked(st, commits)
	if c.driftSink != nil {
		if len(events) > 0 {
			st.pendingDriftEvents = append(st.pendingDriftEvents, events...)
		}
		if len(st.pendingDriftEvents) > 0 {
			toEmit = slices.Clone(st.pendingDriftEvents)
		}
	}
	c.mu.Unlock()

	var driftErr error
	if c.driftSink != nil && len(toEmit) > 0 {
		if err := c.driftSink.EmitDriftEvents(ctx, toEmit); err != nil {
			driftErr = fmt.Errorf("assessments: emit drift events for %q: %w", effectiveName, err)
		} else {
			st.pendingDriftEvents = nil
		}
	}

	if c.logSink == nil || !org.Signals.AssessmentDetail.LogsEnabled() {
		return snap, driftErr
	}

	// The per-organisation collectMu serialises transitions. Retain at most
	// one scan of unacknowledged health changes. Keep publishing gauges
	// during outages and compare the last retained results on recovery.
	if err := c.flushHealth(ctx, st); err != nil {
		return snap, errors.Join(driftErr, err)
	}
	for _, id := range wsIDs {
		wc := st.workspaces[id]
		wa := snap.Workspaces[id]
		current := wa.healthResult()
		if wc.lastHealth != "" && current != "" && wc.lastHealth != current {
			st.pendingHealthEvents = append(st.pendingHealthEvents, wa.healthEvent(orgID, wc.lastHealth, collectedAt))
		}
		wc.lastHealth = current
	}
	return snap, errors.Join(driftErr, c.flushHealth(ctx, st))
}

func (c *Collector) flushHealth(ctx context.Context, st *orgRuntimeState) error {
	for len(st.pendingHealthEvents) > 0 {
		n := min(len(st.pendingHealthEvents), 128)
		result, err := c.logSink.ExportLogs(ctx, st.pendingHealthEvents[:n])
		if err != nil {
			return fmt.Errorf("assessments: emit health transitions: %w", err)
		}
		if !result.Acknowledged() {
			return fmt.Errorf("assessments: health log delivery %s (%d rejected)", result.Status, result.RejectedCount)
		}
		st.pendingHealthEvents = st.pendingHealthEvents[n:]
	}
	st.pendingHealthEvents = nil
	return nil
}

// Job returns a ClassStandard scheduler.Job ready to register on scheduler.Scheduler.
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

	orgID := scheduler.OrganizationPartitionID(org.ID, org)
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
		Class:                     scheduler.ClassStandard,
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

type assessmentResultAttributes struct {
	Succeeded          *bool      `json:"succeeded"`
	AllChecksSucceeded *bool      `json:"all-checks-succeeded"`
	ChecksPassed       *int       `json:"checks-passed"`
	ChecksFailed       *int       `json:"checks-failed"`
	ChecksErrored      *int       `json:"checks-errored"`
	ChecksUnknown      *int       `json:"checks-unknown"`
	CreatedAt          *time.Time `json:"created-at"`
	Drifted            *bool      `json:"drifted"`
	ResourcesDrifted   *int       `json:"resources-drifted"`
	ResourcesUndrifted *int       `json:"resources-undrifted"`
}

// FetchAssessmentResult fetches and decodes a single assessment result resource
// from /api/v2/assessment-results/{assessment_result_id}.
func (c *Collector) FetchAssessmentResult(ctx context.Context, client *transport.Client, assessmentResultID string) (AssessmentDetail, error) {
	if client == nil {
		return AssessmentDetail{}, fmt.Errorf("assessments: transport client must not be nil")
	}
	escapedID, err := transport.EscapePathSegment(assessmentResultID)
	if err != nil {
		return AssessmentDetail{}, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("invalid assessment result id %q: %v", assessmentResultID, err),
			Cause:   err,
		}
	}
	res, err := client.GetJSONAPIResource(ctx, "/api/v2/assessment-results/"+escapedID)
	if err != nil {
		return AssessmentDetail{}, fmt.Errorf("fetch assessment result %q: %w", assessmentResultID, err)
	}
	return decodeAssessmentDetail(res)
}

func fetchCurrentAssessmentResult(ctx context.Context, client *transport.Client, workspaceID string) (AssessmentDetail, error) {
	escapedWS, err := transport.EscapePathSegment(workspaceID)
	if err != nil {
		return AssessmentDetail{}, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("invalid workspace id %q: %v", workspaceID, err),
			Cause:   err,
		}
	}
	// Do not pass WithNotFoundAsHidden here: a plain 404 on current-assessment-result
	// indicates the workspace has never been assessed (ClassAbsent), whereas a 403 or
	// permission-flavored 404 is classified as denied/hidden by transport.
	res, err := client.GetJSONAPIResource(ctx, "/api/v2/workspaces/"+escapedWS+"/current-assessment-result")
	if err != nil {
		return AssessmentDetail{}, fmt.Errorf("fetch current assessment result for workspace %q: %w", workspaceID, err)
	}
	detail, err := decodeAssessmentDetail(res)
	if err != nil {
		return AssessmentDetail{}, err
	}
	if detail.WorkspaceID == "" {
		detail.WorkspaceID = workspaceID
	}
	return detail, nil
}

func decodeAssessmentDetail(res *transport.JSONAPIResource) (AssessmentDetail, error) {
	var attrs assessmentResultAttributes
	if err := res.Data.DecodeAttributes(&attrs); err != nil {
		return AssessmentDetail{}, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("decode assessment result %q attributes", res.Data.ID),
			Cause:   err,
		}
	}
	wsID, _ := res.Data.RelationshipID("workspace")
	var createdAt time.Time
	if attrs.CreatedAt != nil && !attrs.CreatedAt.IsZero() {
		createdAt = attrs.CreatedAt.UTC()
	}
	return AssessmentDetail{
		ID:                 res.Data.ID,
		WorkspaceID:        wsID,
		Succeeded:          cloneBoolPtr(attrs.Succeeded),
		AllChecksSucceeded: cloneBoolPtr(attrs.AllChecksSucceeded),
		ChecksPassed:       attrs.ChecksPassed,
		ChecksFailed:       attrs.ChecksFailed,
		ChecksErrored:      attrs.ChecksErrored,
		ChecksUnknown:      attrs.ChecksUnknown,
		Drifted:            cloneBoolPtr(attrs.Drifted),
		ResourcesDrifted:   cloneIntPtr(attrs.ResourcesDrifted),
		ResourcesUndrifted: cloneIntPtr(attrs.ResourcesUndrifted),
		CreatedAt:          createdAt,
	}, nil
}

type backfillTarget struct {
	workspaceID  string
	assessmentID string
}

type fetchOutcome struct {
	workspaceID   string
	fetchedAt     time.Time
	denied        bool
	deniedErr     error
	neverAssessed bool
	detail        *AssessmentDetail
}

func (c *Collector) fetchTargets(
	ctx context.Context,
	client *transport.Client,
	targets []backfillTarget,
	collectedAt time.Time,
) ([]fetchOutcome, error) {
	outcomes := make([]fetchOutcome, 0, len(targets))
	for _, tgt := range targets {
		if err := ctx.Err(); err != nil {
			return outcomes, err
		}
		var (
			detail AssessmentDetail
			err    error
		)
		if tgt.assessmentID != "" {
			detail, err = c.FetchAssessmentResult(ctx, client, tgt.assessmentID)
			if err == nil && detail.WorkspaceID == "" {
				detail.WorkspaceID = tgt.workspaceID
			}
			if transport.IsAbsent(err) {
				detail, err = fetchCurrentAssessmentResult(ctx, client, tgt.workspaceID)
			}
		} else {
			detail, err = fetchCurrentAssessmentResult(ctx, client, tgt.workspaceID)
		}

		if err != nil {
			switch {
			case transport.IsDeniedOrHidden(err):
				outcomes = append(outcomes, fetchOutcome{
					workspaceID: tgt.workspaceID,
					fetchedAt:   collectedAt,
					denied:      true,
					deniedErr:   err,
				})
				continue
			case transport.IsAbsent(err):
				outcomes = append(outcomes, fetchOutcome{
					workspaceID:   tgt.workspaceID,
					fetchedAt:     collectedAt,
					neverAssessed: true,
				})
				continue
			default:
				return outcomes, err
			}
		}

		cp := detail
		outcomes = append(outcomes, fetchOutcome{
			workspaceID: tgt.workspaceID,
			fetchedAt:   collectedAt,
			detail:      &cp,
		})
	}
	return outcomes, nil
}

func (c *Collector) selectBackfillTargetsLocked(
	st *orgRuntimeState,
	wsIDs []string,
	workspaces map[string]inventory.WorkspaceRecord,
) []backfillTarget {
	if c.backfillBudget <= 0 {
		return nil
	}

	type scoredCandidate struct {
		id              string
		effectiveAge    uint64
		lastAttemptTick uint64
		lastAttemptAt   time.Time
	}

	var (
		hinted     []backfillTarget
		unseen     []backfillTarget
		candidates []scoredCandidate
	)

	seenTarget := make(map[string]struct{})
	for _, id := range wsIDs {
		ws := workspaces[id]
		if !ws.AssessmentsEnabled {
			continue
		}
		if hintID := st.hints[id]; hintID != "" {
			hinted = append(hinted, backfillTarget{workspaceID: id, assessmentID: hintID})
			seenTarget[id] = struct{}{}
			continue
		}
		wc := st.workspaces[id]
		if wc == nil || !wc.hasFetched {
			unseen = append(unseen, backfillTarget{workspaceID: id})
			seenTarget[id] = struct{}{}
			continue
		}
		age := uint64(0)
		if st.tickSeq > wc.lastAttemptTick {
			age = st.tickSeq - wc.lastAttemptTick
		}
		if explorerDiverged(ws, wc) {
			// Give Explorer-diverged workspaces a bounded 1-tick priority bonus so
			// newly diverged workspaces refresh first while persistent disagreement
			// cannot starve older non-divergent cached workspaces across ticks.
			age++
		}
		candidates = append(candidates, scoredCandidate{
			id:              id,
			effectiveAge:    age,
			lastAttemptTick: wc.lastAttemptTick,
			lastAttemptAt:   wc.lastAttemptAt,
		})
	}

	slices.SortFunc(candidates, func(a, b scoredCandidate) int {
		if c := cmp.Compare(b.effectiveAge, a.effectiveAge); c != 0 {
			return c
		}
		if c := cmp.Compare(a.lastAttemptTick, b.lastAttemptTick); c != 0 {
			return c
		}
		if !a.lastAttemptAt.Equal(b.lastAttemptAt) {
			if a.lastAttemptAt.Before(b.lastAttemptAt) {
				return -1
			}
			return 1
		}
		return cmp.Compare(a.id, b.id)
	})

	targets := make([]backfillTarget, 0, min(c.backfillBudget, len(wsIDs)))
	appendUpToBudget := func(items []backfillTarget) {
		for _, item := range items {
			if len(targets) >= c.backfillBudget {
				return
			}
			targets = append(targets, item)
		}
	}

	appendUpToBudget(hinted)
	appendUpToBudget(unseen)
	for _, cand := range candidates {
		if len(targets) >= c.backfillBudget {
			break
		}
		if _, ok := seenTarget[cand.id]; ok {
			continue
		}
		seenTarget[cand.id] = struct{}{}
		targets = append(targets, backfillTarget{workspaceID: cand.id})
	}
	return targets
}

func explorerDiverged(ws inventory.WorkspaceRecord, wc *workspaceCache) bool {
	if wc == nil || wc.detail == nil {
		if wc != nil && wc.neverAssessed {
			return (ws.Drifted != nil && *ws.Drifted) || (ws.AllChecksSucceeded != nil && !*ws.AllChecksSucceeded)
		}
		return false
	}
	if ws.Drifted != nil && wc.detail.Drifted != nil && *ws.Drifted != *wc.detail.Drifted {
		return true
	}
	if ws.AllChecksSucceeded != nil && wc.detail.AllChecksSucceeded != nil && *ws.AllChecksSucceeded != *wc.detail.AllChecksSucceeded {
		return true
	}
	return false
}

func (c *Collector) applyFetchResultLocked(st *orgRuntimeState, res fetchOutcome, tickSeq uint64) {
	if st.workspaces == nil {
		st.workspaces = make(map[string]*workspaceCache)
	}
	wc := st.workspaces[res.workspaceID]
	if wc == nil {
		wc = &workspaceCache{}
		st.workspaces[res.workspaceID] = wc
	}
	wc.hasFetched = true
	wc.lastAttemptTick = tickSeq
	wc.lastAttemptAt = res.fetchedAt
	wc.fetchedAt = res.fetchedAt
	wc.denied = res.denied
	if res.denied {
		// An entirely denied scan cannot publish. A later successful
		// read must still establish a new health baseline.
		wc.lastHealth = ""
	}
	wc.neverAssessed = res.neverAssessed
	wc.detail = res.detail
	if res.detail != nil && res.detail.Succeeded != nil && *res.detail.Succeeded && !res.detail.CreatedAt.IsZero() {
		if wc.lastSuccessAt.IsZero() || res.detail.CreatedAt.After(wc.lastSuccessAt) {
			wc.lastSuccessAt = res.detail.CreatedAt.UTC()
		}
	}
}

func (c *Collector) pruneWorkspacesLocked(st *orgRuntimeState, active map[string]inventory.WorkspaceRecord) {
	for id := range st.workspaces {
		if _, ok := active[id]; !ok {
			delete(st.workspaces, id)
		}
	}
	for id := range st.hints {
		if _, ok := active[id]; !ok {
			delete(st.hints, id)
		}
	}
}

type driftStateCommit struct {
	workspaceID string
	state       Result
	drifted     bool
}

func (c *Collector) buildSnapshotLocked(
	st *orgRuntimeState,
	org config.OrganizationConfig,
	orgID string,
	host string,
	inv inventory.OrgInventory,
	wsIDs []string,
	collectedAt time.Time,
	fetchedThisTick int,
) (OrgAssessments, []DriftEvent, []driftStateCommit, int, int, error) {
	wsResults := make(map[string]WorkspaceAssessment, len(wsIDs))
	counts := make(map[Result]int)

	var (
		events          []DriftEvent
		commits         []driftStateCommit
		firstDeniedErr  error
		eligibleCount   int
		deniedCount     int
		pendingBackfill int
		latestSuccessAt time.Time
		maxSuccessAge   *time.Duration
	)

	for _, id := range wsIDs {
		ws := inv.Workspaces[id]
		wc := st.workspaces[id]

		wa := classifyWorkspace(ws, wc, collectedAt, c.overdueThreshold)
		wsResults[id] = wa
		counts[wa.Result]++

		if ws.AssessmentsEnabled {
			eligibleCount++
			if wc == nil || !wc.hasFetched {
				pendingBackfill++
			}
			if wa.Denied {
				deniedCount++
				if firstDeniedErr == nil {
					firstDeniedErr = &transport.Error{
						Class:         transport.ClassDenied,
						AuthScope:     transport.AuthScopeAPI,
						RouteTemplate: "assessment_result",
						Message:       fmt.Sprintf("assessment access denied for workspace %q", id),
					}
				}
			}
		}

		if !wa.LastSuccessAt.IsZero() {
			if latestSuccessAt.IsZero() || wa.LastSuccessAt.After(latestSuccessAt) {
				latestSuccessAt = wa.LastSuccessAt
			}
			if wa.LastSuccessAge != nil {
				age := *wa.LastSuccessAge
				if maxSuccessAge == nil || age > *maxSuccessAge {
					cp := age
					maxSuccessAge = &cp
				}
			}
		}

		if ev, ok, commit := evaluateDriftTransition(wc, orgID, ws, wa, collectedAt); ok {
			events = append(events, ev)
			commits = append(commits, commit)
		} else {
			commits = append(commits, commit)
		}
	}

	cov := snapshot.CoverageHealthy
	switch {
	case eligibleCount > 0 && deniedCount == eligibleCount:
		cov = snapshot.CoverageDenied
	case deniedCount > 0 || pendingBackfill > 0:
		cov = snapshot.CoveragePartial
	}

	snap := OrgAssessments{
		OrganizationName: org.Name,
		OrganizationID:   orgID,
		Host:             host,
		CollectedAt:      collectedAt,
		Coverage:         cov,
		OverdueThreshold: c.overdueThreshold,
		BackfillBudget:   c.backfillBudget,
		FetchedThisTick:  fetchedThisTick,
		PendingBackfill:  pendingBackfill,
		LastSuccessAt:    latestSuccessAt,
		MaxSuccessAge:    maxSuccessAge,
		Workspaces:       wsResults,
		Counts:           counts,
	}

	return snap, events, commits, eligibleCount, deniedCount, firstDeniedErr
}

func classifyWorkspace(
	ws inventory.WorkspaceRecord,
	wc *workspaceCache,
	now time.Time,
	overdueThreshold time.Duration,
) WorkspaceAssessment {
	wa := WorkspaceAssessment{
		WorkspaceID:        ws.ID,
		ProjectID:          ws.ProjectID,
		AssessmentsEnabled: ws.AssessmentsEnabled,
	}

	if !ws.AssessmentsEnabled {
		wa.Result = ResultDisabled
		wa.TelemetryResult = wa.Result.TelemetryValue()
		return wa
	}

	if wc != nil && !wc.lastSuccessAt.IsZero() {
		wa.LastSuccessAt = wc.lastSuccessAt
		age := max(now.Sub(wc.lastSuccessAt), 0)
		wa.LastSuccessAge = &age
	}

	if wc == nil || !wc.hasFetched {
		switch {
		case ws.AllChecksSucceeded != nil && !*ws.AllChecksSucceeded:
			wa.Result = ResultFailedChecks
			wa.AllChecksSucceeded = cloneBoolPtr(ws.AllChecksSucceeded)
			wa.Drifted = cloneBoolPtr(ws.Drifted)
		case ws.Drifted != nil && *ws.Drifted:
			wa.Result = ResultDrifted
			wa.Drifted = cloneBoolPtr(ws.Drifted)
			wa.AllChecksSucceeded = cloneBoolPtr(ws.AllChecksSucceeded)
		default:
			wa.Result = ResultUnknown
			wa.Drifted = cloneBoolPtr(ws.Drifted)
			wa.AllChecksSucceeded = cloneBoolPtr(ws.AllChecksSucceeded)
		}
		wa.TelemetryResult = wa.Result.TelemetryValue()
		return wa
	}

	wa.Fetched = true
	wa.FetchedAt = wc.fetchedAt

	if wc.denied {
		wa.Denied = true
		wa.Result = ResultDenied
		wa.TelemetryResult = wa.Result.TelemetryValue()
		return wa
	}

	if wc.neverAssessed {
		wa.NeverAssessed = true
		wa.Result = ResultNeverAssessed
		wa.TelemetryResult = wa.Result.TelemetryValue()
		return wa
	}

	if wc.detail == nil {
		wa.Result = ResultUnknown
		wa.TelemetryResult = wa.Result.TelemetryValue()
		return wa
	}

	d := wc.detail
	wa.AssessmentID = d.ID
	wa.Succeeded = cloneBoolPtr(d.Succeeded)
	wa.Drifted = cloneBoolPtr(d.Drifted)
	wa.AllChecksSucceeded = cloneBoolPtr(d.AllChecksSucceeded)
	// Explorer can lag the current result. Use its positive evidence of
	// trouble only for absent fields, never to overrule a direct reading
	// or to infer a clean result.
	if wa.AllChecksSucceeded == nil && ws.AllChecksSucceeded != nil && !*ws.AllChecksSucceeded {
		wa.AllChecksSucceeded = cloneBoolPtr(ws.AllChecksSucceeded)
	}
	if wa.Drifted == nil && ws.Drifted != nil && *ws.Drifted {
		wa.Drifted = cloneBoolPtr(ws.Drifted)
	}
	wa.ChecksPassed = cloneIntPtr(d.ChecksPassed)
	wa.ChecksFailed = cloneIntPtr(d.ChecksFailed)
	wa.ChecksErrored = cloneIntPtr(d.ChecksErrored)
	wa.ChecksUnknown = cloneIntPtr(d.ChecksUnknown)
	wa.ResourcesDrifted = cloneIntPtr(d.ResourcesDrifted)
	wa.ResourcesUndrifted = cloneIntPtr(d.ResourcesUndrifted)
	wa.AssessmentCreatedAt = d.CreatedAt

	overdue := d.CreatedAt.IsZero() || now.Sub(d.CreatedAt) > overdueThreshold
	wa.Overdue = overdue

	assessmentFailed := d.Succeeded != nil && !*d.Succeeded
	checksFailed := (wa.AllChecksSucceeded != nil && !*wa.AllChecksSucceeded) ||
		(d.ChecksFailed != nil && *d.ChecksFailed > 0) ||
		(d.ChecksErrored != nil && *d.ChecksErrored > 0)

	switch {
	case assessmentFailed:
		wa.Result = ResultAssessmentFailed
	case checksFailed:
		wa.Result = ResultFailedChecks
	case overdue:
		wa.Result = ResultStale
	case d.Succeeded == nil || wa.Drifted == nil:
		wa.Result = ResultUnknown
	case *wa.Drifted:
		wa.Result = ResultDrifted
	default:
		wa.Result = ResultClean
	}
	wa.TelemetryResult = wa.Result.TelemetryValue()
	return wa
}

func (c *Collector) commitDriftStatesLocked(st *orgRuntimeState, commits []driftStateCommit) {
	if len(commits) == 0 {
		return
	}
	if st.workspaces == nil {
		st.workspaces = make(map[string]*workspaceCache, len(commits))
	}
	for _, cm := range commits {
		wc := st.workspaces[cm.workspaceID]
		if wc == nil {
			wc = &workspaceCache{}
			st.workspaces[cm.workspaceID] = wc
		}
		wc.hasState = true
		wc.lastState = cm.state
		wc.lastDrifted = cm.drifted
	}
}

func confirmedDriftStatus(wa WorkspaceAssessment) (drifted bool, known bool) {
	if !wa.AssessmentsEnabled || wa.Denied || wa.NeverAssessed {
		return false, false
	}
	if !wa.Fetched {
		if wa.Drifted != nil && *wa.Drifted {
			return true, true
		}
		return false, false
	}
	if wa.Overdue || wa.Succeeded == nil || !*wa.Succeeded || wa.Drifted == nil {
		return false, false
	}
	return *wa.Drifted, true
}

func evaluateDriftTransition(
	wc *workspaceCache,
	orgID string,
	ws inventory.WorkspaceRecord,
	wa WorkspaceAssessment,
	observedAt time.Time,
) (DriftEvent, bool, driftStateCommit) {
	currDrifted, driftKnown := confirmedDriftStatus(wa)
	commit := driftStateCommit{
		workspaceID: ws.ID,
		state:       wa.Result,
		drifted:     currDrifted,
	}
	if wc == nil || !wc.hasState {
		if !currDrifted {
			return DriftEvent{}, false, commit
		}
		ev := DriftEvent{
			OrganizationID:   orgID,
			ProjectID:        ws.ProjectID,
			WorkspaceID:      ws.ID,
			AssessmentID:     wa.AssessmentID,
			PreviousState:    ResultUnknown,
			CurrentState:     wa.Result,
			Action:           "drift_detected",
			Drifted:          true,
			DriftKnown:       driftKnown,
			ResourcesDrifted: cloneIntPtr(wa.ResourcesDrifted),
			SourceTime:       wa.AssessmentCreatedAt,
			ObservedTime:     observedAt,
		}
		ev.EventID = transitionID("drift", orgID, ws.ID, wa.AssessmentID, string(ResultUnknown), string(wa.Result), wa.AssessmentCreatedAt, observedAt)
		return ev, true, commit
	}

	if wc.lastDrifted == currDrifted {
		return DriftEvent{}, false, commit
	}

	action := "drift_detected"
	if !currDrifted {
		if driftKnown {
			action = "drift_resolved"
		} else {
			action = "drift_unknown"
		}
	}

	ev := DriftEvent{
		OrganizationID:   orgID,
		ProjectID:        ws.ProjectID,
		WorkspaceID:      ws.ID,
		AssessmentID:     wa.AssessmentID,
		PreviousState:    wc.lastState,
		CurrentState:     wa.Result,
		Action:           action,
		Drifted:          currDrifted,
		DriftKnown:       driftKnown,
		ResourcesDrifted: cloneIntPtr(wa.ResourcesDrifted),
		SourceTime:       wa.AssessmentCreatedAt,
		ObservedTime:     observedAt,
	}
	ev.EventID = transitionID("drift", orgID, ws.ID, wa.AssessmentID, string(wc.lastState), string(wa.Result), wa.AssessmentCreatedAt, observedAt)
	return ev, true, commit
}

func (c *Collector) buildObservations(
	orgID string,
	wsIDs []string,
	snap OrgAssessments,
	admission telemetry.AdmissionResult,
	collectedAt time.Time,
	includeResources bool,
) ([]telemetry.Observation, error) {
	points := make([]telemetry.EntityPoint, 0, len(wsIDs))
	for _, id := range wsIDs {
		wa := snap.Workspaces[id]
		points = append(points, telemetry.EntityPoint{
			OrganizationID: orgID,
			ProjectID:      wa.ProjectID,
			EntityID:       wa.WorkspaceID,
			Attributes: []telemetry.Attribute{
				{Key: telemetry.AttrResult, Value: wa.TelemetryResult},
			},
			Value: 1,
		})
	}

	emptyAttrs := [][]telemetry.Attribute{
		{
			{Key: telemetry.AttrResult, Value: telemetry.ValueUnknown},
		},
	}
	obs, err := telemetry.BuildWorkspaceRollupsWithAdmission(
		c.catalogue,
		telemetry.MetricAssessmentCount,
		admission,
		points,
		collectedAt,
		emptyAttrs...,
	)
	if err != nil {
		return nil, fmt.Errorf("assessments: build assessment rollups: %w", err)
	}

	if includeResources {
		resources := make([]telemetry.EntityPoint, 0, len(wsIDs))
		for _, id := range wsIDs {
			wa := snap.Workspaces[id]
			for _, item := range []struct {
				state string
				count *int
			}{{"drifted", wa.ResourcesDrifted}, {"undrifted", wa.ResourcesUndrifted}} {
				if item.count == nil || *item.count < 0 {
					continue
				}
				resources = append(resources, telemetry.EntityPoint{
					OrganizationID: orgID, ProjectID: wa.ProjectID, EntityID: id,
					Attributes: []telemetry.Attribute{{Key: telemetry.AttrDriftState, Value: item.state}},
					Value:      float64(*item.count),
				})
			}
		}
		resourceObs, err := telemetry.BuildWorkspaceRollupsWithAdmission(c.catalogue, telemetry.MetricAssessmentResourceCount, admission, resources, collectedAt)
		if err != nil {
			return nil, fmt.Errorf("assessments: build resource rollups: %w", err)
		}
		obs = append(obs, resourceObs...)
	}

	if c.hasSuccessAgeMetric {
		ageObs, err := c.buildSuccessAgeObservations(orgID, wsIDs, snap, admission, collectedAt)
		if err != nil {
			return nil, err
		}
		obs = append(obs, ageObs...)
	}

	return obs, nil
}

func (c *Collector) buildSuccessAgeObservations(
	orgID string,
	wsIDs []string,
	snap OrgAssessments,
	admission telemetry.AdmissionResult,
	collectedAt time.Time,
) ([]telemetry.Observation, error) {
	var (
		hasOrgMax  bool
		orgMaxAge  float64
		projMaxAge = make(map[string]float64)
		projIDs    []string
		out        []telemetry.Observation
	)

	for _, id := range wsIDs {
		wa := snap.Workspaces[id]
		if wa.LastSuccessAge == nil {
			continue
		}
		ageSec := wa.LastSuccessAge.Seconds()
		if !hasOrgMax || ageSec > orgMaxAge {
			orgMaxAge = ageSec
			hasOrgMax = true
		}
		if wa.ProjectID != "" {
			if prev, exists := projMaxAge[wa.ProjectID]; !exists {
				projMaxAge[wa.ProjectID] = ageSec
				projIDs = append(projIDs, wa.ProjectID)
			} else if ageSec > prev {
				projMaxAge[wa.ProjectID] = ageSec
			}
		}
		if admission.IsAdmitted(id) {
			wsObs := telemetry.NewGauge(
				MetricAssessmentLastSuccessAge,
				telemetry.ScopeWorkspace,
				orgID,
				ageSec,
			).WithProject(wa.ProjectID).WithWorkspace(id).WithObservedAt(collectedAt)
			if err := c.catalogue.ValidateObservation(wsObs); err != nil {
				return nil, fmt.Errorf("assessments: validate workspace last_success_age: %w", err)
			}
			out = append(out, wsObs)
		}
	}

	if hasOrgMax {
		orgObs := telemetry.NewGauge(
			MetricAssessmentLastSuccessAge,
			telemetry.ScopeOrganization,
			orgID,
			orgMaxAge,
		).WithObservedAt(collectedAt)
		if err := c.catalogue.ValidateObservation(orgObs); err != nil {
			return nil, fmt.Errorf("assessments: validate org last_success_age: %w", err)
		}
		out = append(out, orgObs)
	}

	slices.Sort(projIDs)
	for _, pid := range projIDs {
		pObs := telemetry.NewGauge(
			MetricAssessmentLastSuccessAge,
			telemetry.ScopeProject,
			orgID,
			projMaxAge[pid],
		).WithProject(pid).WithObservedAt(collectedAt)
		if err := c.catalogue.ValidateObservation(pObs); err != nil {
			return nil, fmt.Errorf("assessments: validate project last_success_age: %w", err)
		}
		out = append(out, pObs)
	}

	return out, nil
}

func buildCoverageNote(cov snapshot.Coverage, eligibleCount, deniedCount, pendingBackfill int) string {
	switch cov {
	case snapshot.CoverageDenied:
		return fmt.Sprintf("assessment reads denied for all %d eligible workspaces", eligibleCount)
	case snapshot.CoveragePartial:
		var parts []string
		if deniedCount > 0 {
			parts = append(parts, fmt.Sprintf("%d denied", deniedCount))
		}
		if pendingBackfill > 0 {
			parts = append(parts, fmt.Sprintf("%d pending backfill", pendingBackfill))
		}
		return strings.Join(parts, "; ")
	default:
		return ""
	}
}

func (c *Collector) lookupInventory(org config.OrganizationConfig) (inventory.OrgInventory, bool) {
	if inv, ok := c.inventory.Snapshot(org.EffectiveName()); ok {
		return inv, true
	}
	if org.Name != "" && org.Name != org.EffectiveName() {
		return c.inventory.Snapshot(org.Name)
	}
	return inventory.OrgInventory{}, false
}

func (c *Collector) getOrCreateOrgState(effectiveName string) *orgRuntimeState {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ensureOrgStateLocked(effectiveName)
}

func (c *Collector) ensureOrgStateLocked(effectiveName string) *orgRuntimeState {
	st := c.orgState[effectiveName]
	if st == nil {
		st = &orgRuntimeState{
			workspaces: make(map[string]*workspaceCache),
			hints:      make(map[string]string),
		}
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

// failurePartitionKey returns the partition to record a failure under. The
// configured organisation name is never an ID: known is false until the
// immutable ID is configured or has been resolved.
func (c *Collector) failurePartitionKey(effectiveName, host string, org config.OrganizationConfig) (key snapshot.PartitionKey, known bool) {
	c.mu.RLock()
	own := ""
	if st := c.orgState[effectiveName]; st != nil {
		own = st.resolvedOrgID
	}
	c.mu.RUnlock()
	orgID, known := orgid.Resolve(org.ID, own, c.inventory, effectiveName, org.Name)
	if !known {
		return snapshot.PartitionKey{}, false
	}
	return snapshot.PartitionKey{
		Product:        productName,
		Host:           host,
		OrganizationID: orgID,
		Collector:      collectorName,
		Scope:          telemetry.ScopeOrganization,
	}, true
}

// applyOrganizationEnforcement makes the workspace records carry the
// effective assessment eligibility. When the organisation enforces health
// assessments, HCP Terraform assesses every compatible workspace "regardless
// of the value of the workspace setting assessments-enabled"
// (https://developer.hashicorp.com/terraform/cloud-docs/api-docs/organizations),
// so the per-workspace flag is not authoritative. Local-execution workspaces
// are not compatible (assessments need remote or agent execution) and keep
// their own flag. inv is returned unchanged when the organisation does not
// enforce.
func applyOrganizationEnforcement(inv inventory.OrgInventory) inventory.OrgInventory {
	if !inv.Capabilities["assessments-enforced"] {
		return inv
	}
	workspaces := make(map[string]inventory.WorkspaceRecord, len(inv.Workspaces))
	for id, ws := range inv.Workspaces {
		if ws.ExecutionMode != "local" {
			ws.AssessmentsEnabled = true
		}
		workspaces[id] = ws
	}
	inv.Workspaces = workspaces
	return inv
}

func sortedWorkspaceIDs(m map[string]inventory.WorkspaceRecord) []string {
	ids := make([]string, 0, len(m))
	for id := range m {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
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

func cloneBoolPtr(p *bool) *bool {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func cloneIntPtr(p *int) *int {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

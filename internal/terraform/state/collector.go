package state

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
	"github.com/rknightion/hcp2otel/internal/terraform/orgid"
	"github.com/rknightion/hcp2otel/internal/terraform/schedule"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

const (
	productName     = "terraform"
	collectorName   = "state"
	maxReadsPerScan = 50
)

var defaultStateCatalogue = mustBuildDefaultStateCatalogue()

func mustBuildDefaultStateCatalogue() *telemetry.Catalogue {
	cat, err := telemetry.DefaultCatalogue().WithExtra(ExtraInstruments()...)
	if err != nil {
		panic(fmt.Sprintf("state: built-in extra instruments invalid: %v", err))
	}
	return cat
}

type workspaceBaseline struct {
	hasState         bool
	hasSerial        bool
	serial           int64
	hasResourceCount bool
	resourceCount    int
}

type scanProgress struct {
	resumeAt     string
	inaccessible map[string]stateAccessOutcome
}

// Collector polls safe current-state-version metadata for visible workspaces,
// joins available resource counts from inventory.Provider, tracks per-workspace
// resource trends and serial resets across ticks, and publishes gauges and
// cumulative trend counters to snapshot.Writer.
type Collector struct {
	writer          snapshot.Writer
	inventory       inventory.Provider
	catalogue       *telemetry.Catalogue
	interval        time.Duration
	inventoryMaxAge time.Duration
	clock           func() time.Time

	mu        sync.RWMutex
	baselines map[string]map[string]workspaceBaseline
	progress  map[string]scanProgress
	snapshots map[string]OrgStateSnapshot
	aliases   map[string]string
}

// NewCollector constructs a validated state metadata and trends Collector.
func NewCollector(cfg Config) (*Collector, error) {
	if cfg.Writer == nil {
		return nil, fmt.Errorf("state: snapshot writer must not be nil")
	}
	if cfg.Inventory == nil {
		return nil, fmt.Errorf("state: inventory provider must not be nil")
	}
	cat := cfg.Catalogue
	if cat == nil {
		cat = defaultStateCatalogue
	}
	for _, inst := range ExtraInstruments() {
		if _, ok := cat.Lookup(inst.Name); !ok {
			return nil, fmt.Errorf("state: instrument %q missing from catalogue", inst.Name)
		}
	}

	interval := cfg.Interval
	if interval <= 0 {
		interval = DefaultInterval
	}
	invMaxAge := cfg.InventoryMaxAge
	if invMaxAge <= 0 {
		invMaxAge = DefaultInventoryMaxAge
	}
	clk := cfg.Clock
	if clk == nil {
		clk = time.Now
	}

	return &Collector{
		writer:          cfg.Writer,
		inventory:       cfg.Inventory,
		catalogue:       cat,
		interval:        interval,
		inventoryMaxAge: invMaxAge,
		clock:           clk,
		baselines:       make(map[string]map[string]workspaceBaseline),
		progress:        make(map[string]scanProgress),
		snapshots:       make(map[string]OrgStateSnapshot),
		aliases:         make(map[string]string),
	}, nil
}

// Snapshot returns a deep copy of the latest immutable OrgStateSnapshot for
// orgName (matching either OrganizationConfig.EffectiveName() or Name).
func (c *Collector) Snapshot(orgName string) (OrgStateSnapshot, bool) {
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
	return OrgStateSnapshot{}, false
}

// Collect performs a state metadata and trends scan for org using the
// collector's configured clock and interval.
func (c *Collector) Collect(ctx context.Context, org config.OrganizationConfig, client *transport.Client) (OrgStateSnapshot, error) {
	return c.CollectAt(ctx, org, client, c.clock().UTC(), c.interval)
}

// CollectAt performs a state metadata and trends scan for org at collectedAt
// using the supplied polling interval for snapshot freshness tracking.
func (c *Collector) CollectAt(
	ctx context.Context,
	org config.OrganizationConfig,
	client *transport.Client,
	collectedAt time.Time,
	interval time.Duration,
) (OrgStateSnapshot, error) {
	if client == nil {
		return OrgStateSnapshot{}, fmt.Errorf("state: transport client must not be nil")
	}
	if org.Name == "" {
		return OrgStateSnapshot{}, fmt.Errorf("state: organization name must not be empty")
	}
	if collectedAt.IsZero() {
		collectedAt = c.clock().UTC()
	} else {
		collectedAt = collectedAt.UTC()
	}
	if interval <= 0 {
		interval = c.interval
	}

	host := schedule.Host(client.Origin(), org.EffectiveAPIURL())
	effectiveName := org.EffectiveName()

	inv, ok := c.lookupInventory(org)
	if !ok {
		err := fmt.Errorf("state: inventory snapshot unavailable for %q", effectiveName)
		// No ID yet: the configured name is not an ID, so record nothing. The
		// returned error keeps the job failing on /status.
		if fallbackKey, known := c.fallbackPartitionKey(effectiveName, host, org); known {
			c.recordFailure(ctx, fallbackKey, interval, collectedAt, err)
		}
		return OrgStateSnapshot{}, err
	}

	orgID := inv.OrganizationID
	if orgID == "" {
		orgID = org.ID
	}
	if orgID == "" {
		return OrgStateSnapshot{}, fmt.Errorf("state: %w for %q", orgid.ErrUnknown, effectiveName)
	}
	invHost := inv.Host
	if invHost != "" {
		host = invHost
	}

	partKey := snapshot.PartitionKey{
		Product:        productName,
		Host:           host,
		OrganizationID: orgID,
		Collector:      collectorName,
		Scope:          telemetry.ScopeOrganization,
	}

	if err := c.validateInventoryFreshness(effectiveName, inv, collectedAt); err != nil {
		c.recordFailure(ctx, partKey, interval, collectedAt, err)
		return OrgStateSnapshot{}, err
	}

	wsIDs := make([]string, 0, len(inv.Workspaces))
	for id := range inv.Workspaces {
		wsIDs = append(wsIDs, id)
	}
	slices.Sort(wsIDs)

	// Published maps are immutable. Use one generation for cache hits and
	// trends, and never reuse metadata across organisation or host changes.
	c.mu.RLock()
	previous := c.snapshots[effectiveName]
	prevBaselines := c.baselines[effectiveName]
	prior := c.progress[effectiveName]
	c.mu.RUnlock()
	if previous.OrganizationID != orgID || previous.Host != host {
		previous = OrgStateSnapshot{}
		prevBaselines = nil
		prior = scanProgress{}
	}
	start, _ := slices.BinarySearch(wsIDs, prior.resumeAt)
	var progress scanProgress
	reads := 0
	nextBaselines := make(map[string]workspaceBaseline, len(wsIDs))
	wsStates := make(map[string]WorkspaceState, len(wsIDs))

	var (
		serialPoints  []telemetry.EntityPoint
		agePoints     []telemetry.EntityPoint
		sizePoints    []telemetry.EntityPoint
		deltaPoints   []telemetry.EntityPoint
		addedPoints   []telemetry.EntityPoint
		removedPoints []telemetry.EntityPoint
		resetPoints   []telemetry.EntityPoint

		deniedCount    int
		ambiguousCount int
		readableCount  int
	)

	for i := range wsIDs {
		wsID := wsIDs[(start+i)%len(wsIDs)]
		wsRec := inv.Workspaces[wsID]
		prev, hasPrev := prevBaselines[wsID]

		// Rebuild gauges and trends even on a hit. Only the version's own
		// count confirms completion, since Explorer can lag behind state.
		meta := previous.Workspaces[wsID].Metadata
		res := stateFetchResult{meta: meta, outcome: stateAccessOK}
		if meta.ID == "" || meta.ID != wsRec.CurrentStateVersionID ||
			meta.ResourcesProcessed == nil || !*meta.ResourcesProcessed || meta.BillableRUMCount == nil {
			if reads >= maxReadsPerScan {
				if progress.resumeAt == "" {
					progress.resumeAt = wsID
				}
				// Keep history for the next read, but omit unverified gauges.
				if hasPrev {
					nextBaselines[wsID] = prev
				}
				continue
			}
			reads++
			var err error
			res, err = fetchCurrentStateMetadata(ctx, client, wsID, prev, hasPrev, wsRec, inv.ExplorerAvailable)
			if err != nil {
				c.recordFailure(ctx, partKey, interval, collectedAt, err)
				return OrgStateSnapshot{}, err
			}
		}

		wsState := WorkspaceState{
			WorkspaceID:   wsID,
			ProjectID:     wsRec.ProjectID,
			HasState:      res.outcome == stateAccessOK,
			Denied:        res.outcome == stateAccessDenied,
			AccessUnknown: res.outcome == stateAccessAmbiguousNotFound,
			Metadata:      res.meta,
		}

		switch res.outcome {
		case stateAccessDenied:
			deniedCount++
			// Retain prior baseline when access is denied so recovery does not lose history.
			if hasPrev {
				nextBaselines[wsID] = prev
			}
			wsStates[wsID] = wsState
			continue
		case stateAccessAmbiguousNotFound:
			ambiguousCount++
			// An ambiguous 404 (MayBeHidden without confirmed absence) may indicate
			// missing state-read permission. Retain any prior baseline intact and do
			// not fabricate zero counts or overwrite prior state as confirmed empty.
			if hasPrev {
				nextBaselines[wsID] = prev
			}
			wsStates[wsID] = wsState
			continue
		case stateAccessConfirmedAbsent:
			readableCount++
			count := wsRec.ResourceCount
			if count == nil && wsRec.ResourceAllCount != nil && *wsRec.ResourceAllCount == 0 {
				count = wsRec.ResourceAllCount
			}
			if count != nil {
				v := *count
				wsState.ResourceCount = &v
				nextBaselines[wsID] = workspaceBaseline{
					hasState:         false,
					hasResourceCount: true,
					resourceCount:    v,
				}
			}
			wsStates[wsID] = wsState
			continue
		}

		readableCount++
		meta = res.meta

		if meta.Serial != nil {
			serialPoints = append(serialPoints, telemetry.EntityPoint{
				OrganizationID: orgID,
				ProjectID:      wsRec.ProjectID,
				EntityID:       wsID,
				Value:          float64(*meta.Serial),
			})
		}
		if !meta.CreatedAt.IsZero() {
			age := max(collectedAt.Sub(meta.CreatedAt).Seconds(), 0)
			agePoints = append(agePoints, telemetry.EntityPoint{
				OrganizationID: orgID,
				ProjectID:      wsRec.ProjectID,
				EntityID:       wsID,
				Value:          age,
			})
		}
		if meta.SizeBytes != nil && *meta.SizeBytes >= 0 {
			sizePoints = append(sizePoints, telemetry.EntityPoint{
				OrganizationID: orgID,
				ProjectID:      wsRec.ProjectID,
				EntityID:       wsID,
				Value:          float64(*meta.SizeBytes),
			})
		}

		resolvedCount := resolveResourceCount(meta, res.countExplicitlyNull, wsRec)
		if resolvedCount != nil {
			v := *resolvedCount
			wsState.ResourceCount = &v
		}

		next := evaluateWorkspaceTrend(prev, hasPrev, meta, resolvedCount)
		wsState.SerialReset = next.serialReset
		wsState.HasResourceDelta = next.hasDelta
		wsState.ResourceDelta = next.delta
		wsState.ResourcesAdded = next.added
		wsState.ResourcesRemoved = next.removed

		if next.serialReset {
			resetPoints = append(resetPoints, telemetry.EntityPoint{
				OrganizationID: orgID,
				ProjectID:      wsRec.ProjectID,
				EntityID:       wsID,
				Value:          1,
			})
		}
		if next.hasDelta {
			deltaPoints = append(deltaPoints, telemetry.EntityPoint{
				OrganizationID: orgID,
				ProjectID:      wsRec.ProjectID,
				EntityID:       wsID,
				Value:          float64(next.delta),
			})
		}
		if next.added > 0 {
			addedPoints = append(addedPoints, telemetry.EntityPoint{
				OrganizationID: orgID,
				ProjectID:      wsRec.ProjectID,
				EntityID:       wsID,
				Attributes: []telemetry.Attribute{
					{Key: AttrDirection, Value: "added"},
				},
				Value: float64(next.added),
			})
		}
		if next.removed > 0 {
			removedPoints = append(removedPoints, telemetry.EntityPoint{
				OrganizationID: orgID,
				ProjectID:      wsRec.ProjectID,
				EntityID:       wsID,
				Attributes: []telemetry.Attribute{
					{Key: AttrDirection, Value: "removed"},
				},
				Value: float64(next.removed),
			})
		}

		nextBaselines[wsID] = next.baseline
		wsStates[wsID] = wsState
	}

	// With a full budget there can always be deferred reads. Accumulate
	// failures by ID across consecutive unreadable batches, dropping removed
	// workspaces and restarting the evidence on any readable result.
	if readableCount == 0 && progress.resumeAt != "" {
		progress.inaccessible = make(map[string]stateAccessOutcome)
		for _, id := range wsIDs {
			if ws, read := wsStates[id]; read {
				if ws.Denied {
					progress.inaccessible[id] = stateAccessDenied
				} else {
					progress.inaccessible[id] = stateAccessAmbiguousNotFound
				}
			} else if outcome, seen := prior.inaccessible[id]; seen {
				progress.inaccessible[id] = outcome
				if outcome == stateAccessDenied {
					deniedCount++
				} else {
					ambiguousCount++
				}
			}
		}
	}

	if len(wsIDs) > 0 && deniedCount+ambiguousCount == len(wsIDs) {
		// Advance the recheck without publishing failed data or replacing
		// trend baselines. A new pass must establish denial afresh.
		c.mu.Lock()
		c.progress[effectiveName] = scanProgress{resumeAt: progress.resumeAt}
		c.mu.Unlock()
		var err *transport.Error
		if deniedCount > 0 {
			err = &transport.Error{
				Class:   transport.ClassDenied,
				Message: fmt.Sprintf("all %d visible workspaces inaccessible for current-state-version (%d denied, %d ambiguous 404)", len(wsIDs), deniedCount, ambiguousCount),
			}
		} else {
			err = &transport.Error{
				Class:       transport.ClassHidden,
				StatusCode:  http.StatusNotFound,
				MayBeHidden: true,
				Message:     fmt.Sprintf("all %d visible workspaces returned ambiguous 404 for current-state-version", ambiguousCount),
			}
		}
		c.recordFailure(ctx, partKey, interval, collectedAt, err)
		return OrgStateSnapshot{}, err
	}

	gauges, err := c.buildGaugeObservations(
		inv.Admission,
		collectedAt,
		serialPoints,
		agePoints,
		sizePoints,
		deltaPoints,
	)
	if err != nil {
		c.recordFailure(ctx, partKey, interval, collectedAt, err)
		return OrgStateSnapshot{}, err
	}

	deltas, err := c.buildCounterDeltas(
		inv.Admission,
		collectedAt,
		addedPoints,
		removedPoints,
		resetPoints,
	)
	if err != nil {
		c.recordFailure(ctx, partKey, interval, collectedAt, err)
		return OrgStateSnapshot{}, err
	}

	coverage := snapshot.CoverageHealthy
	if progress.resumeAt != "" || deniedCount > 0 || ambiguousCount > 0 {
		coverage = snapshot.CoveragePartial
	}

	if err := c.writer.Publish(snapshot.PartitionUpdate{
		Key:          partKey,
		Observations: gauges,
		Coverage:     coverage,
		CollectedAt:  collectedAt,
		Interval:     interval,
		Complete:     true,
	}); err != nil {
		return OrgStateSnapshot{}, fmt.Errorf("state: publish snapshot for %q: %w", effectiveName, err)
	}

	if len(deltas) > 0 {
		if err := c.writer.ApplyDeltas(deltas...); err != nil {
			return OrgStateSnapshot{}, fmt.Errorf("state: apply counter deltas for %q: %w", effectiveName, err)
		}
	}

	snap := OrgStateSnapshot{
		OrganizationName:          org.Name,
		OrganizationID:            orgID,
		Host:                      host,
		CollectedAt:               collectedAt,
		ManagedBreakdownAvailable: ManagedResourceBreakdownAvailable,
		Workspaces:                wsStates,
		Admission:                 inv.Admission,
	}

	c.mu.Lock()
	c.baselines[effectiveName] = nextBaselines
	c.progress[effectiveName] = progress
	c.snapshots[effectiveName] = snap
	if org.Name != effectiveName {
		c.aliases[org.Name] = effectiveName
	}
	c.mu.Unlock()

	return snap.Clone(), nil
}

// Job returns a ClassDetail scheduler.Job ready to register on scheduler.Scheduler.
// State metadata collection is opt-in per organization and defaults to a 30m interval.
func (c *Collector) Job(org config.OrganizationConfig, client *transport.Client, opts ...JobOption) scheduler.Job {
	jo := schedule.JobOptions{
		Class:    scheduler.ClassDetail,
		Interval: c.interval,
	}.With(opts...)

	job := schedule.OrganizationJob(collectorName, org, client, org.ID, jo)
	job.Run = schedule.RunAt(c.clock, func(ctx context.Context, now time.Time) error {
		_, err := c.CollectAt(ctx, org, client, now, jo.Interval)
		return err
	})
	return job
}

type optionalNullableInt struct {
	Present bool
	Value   *int
}

func (o *optionalNullableInt) UnmarshalJSON(data []byte) error {
	o.Present = true
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		o.Value = nil
		return nil
	}
	var v int
	if err := json.Unmarshal(trimmed, &v); err != nil {
		return err
	}
	o.Value = &v
	return nil
}

// stateVersionAttributes intentionally includes ONLY allowlisted safe metadata
// fields. Download URLs, state payloads, outputs, modules, providers, and
// resources are excluded so encoding/json never decodes or retains them.
type stateVersionAttributes struct {
	Serial             *int64              `json:"serial"`
	CreatedAt          *time.Time          `json:"created-at"`
	Status             string              `json:"status"`
	Size               *int64              `json:"size"`
	ResourcesProcessed *bool               `json:"resources-processed"`
	BillableRUMCount   optionalNullableInt `json:"billable-rum-count"`
	ResourceCount      optionalNullableInt `json:"resource-count"`
	TerraformVersion   string              `json:"terraform-version"`
}

type stateAccessOutcome uint8

const (
	stateAccessOK stateAccessOutcome = iota
	stateAccessConfirmedAbsent
	stateAccessDenied
	stateAccessAmbiguousNotFound
)

type stateFetchResult struct {
	meta                StateVersionMetadata
	outcome             stateAccessOutcome
	countExplicitlyNull bool
}

func isConfirmedNoState404(err error, prev workspaceBaseline, hasPrev bool, wsRec inventory.WorkspaceRecord, explorerAvailable bool) bool {
	if !transport.MayBeHidden(err) {
		return true
	}
	if hasPrev && prev.hasState {
		return false
	}
	// A positive count from either source contradicts an empty workspace.
	if wsRec.ResourceAllCount != nil && *wsRec.ResourceAllCount != 0 {
		return false
	}
	if wsRec.ResourceCount != nil {
		return *wsRec.ResourceCount == 0
	}
	// Without Explorer the list can confirm zero. If Explorer returned a
	// null RUM count it may still be calculating, so preserve uncertainty.
	return !explorerAvailable && wsRec.ResourceAllCount != nil
}

func fetchCurrentStateMetadata(
	ctx context.Context,
	client *transport.Client,
	wsID string,
	prev workspaceBaseline,
	hasPrev bool,
	wsRec inventory.WorkspaceRecord,
	explorerAvailable bool,
) (stateFetchResult, error) {
	escapedWS, err := transport.EscapePathSegment(wsID)
	if err != nil {
		return stateFetchResult{}, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("invalid workspace id %q: %v", wsID, err),
			Cause:   err,
		}
	}

	// Never pass include=outputs or any include option on current-state-version.
	res, err := client.GetJSONAPIResource(ctx, "/api/v2/workspaces/"+escapedWS+"/current-state-version")
	if err != nil {
		if transport.IsDeniedOrHidden(err) {
			return stateFetchResult{outcome: stateAccessDenied}, nil
		}
		if transport.IsAbsent(err) {
			if isConfirmedNoState404(err, prev, hasPrev, wsRec, explorerAvailable) {
				return stateFetchResult{outcome: stateAccessConfirmedAbsent}, nil
			}
			return stateFetchResult{outcome: stateAccessAmbiguousNotFound}, nil
		}
		return stateFetchResult{}, fmt.Errorf("fetch current state version for %q: %w", wsID, err)
	}

	var attrs stateVersionAttributes
	if err := res.Data.DecodeAttributes(&attrs); err != nil {
		return stateFetchResult{}, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("decode state version %q attributes", res.Data.ID),
			Cause:   err,
		}
	}

	var rumCount *int
	countExplicitlyNull := false
	switch {
	case attrs.BillableRUMCount.Present && attrs.BillableRUMCount.Value != nil:
		v := *attrs.BillableRUMCount.Value
		rumCount = &v
	case attrs.ResourceCount.Present && attrs.ResourceCount.Value != nil:
		v := *attrs.ResourceCount.Value
		rumCount = &v
	case attrs.BillableRUMCount.Present || attrs.ResourceCount.Present:
		countExplicitlyNull = true
	}

	meta := StateVersionMetadata{
		ID:                 res.Data.ID,
		Serial:             copyInt64Ptr(attrs.Serial),
		Status:             attrs.Status,
		SizeBytes:          copyInt64Ptr(attrs.Size),
		ResourcesProcessed: copyBoolPtr(attrs.ResourcesProcessed),
		BillableRUMCount:   rumCount,
		TerraformVersion:   attrs.TerraformVersion,
	}
	if attrs.CreatedAt != nil && !attrs.CreatedAt.IsZero() {
		meta.CreatedAt = attrs.CreatedAt.UTC()
	}
	return stateFetchResult{
		meta:                meta,
		outcome:             stateAccessOK,
		countExplicitlyNull: countExplicitlyNull,
	}, nil
}

// resolveResourceCount resolves the effective resource count from safe state
// metadata when present, or falls back to inventory.WorkspaceRecord.ResourceCount
// when state-version metadata omits count fields. An explicit null on the state
// version keeps the count unknown rather than falling back to stale inventory.
func resolveResourceCount(meta StateVersionMetadata, countExplicitlyNull bool, wsRec inventory.WorkspaceRecord) *int {
	if meta.BillableRUMCount != nil {
		v := *meta.BillableRUMCount
		return &v
	}
	if countExplicitlyNull {
		return nil
	}
	if wsRec.ResourceCount != nil {
		v := *wsRec.ResourceCount
		return &v
	}
	return nil
}

type trendResult struct {
	baseline    workspaceBaseline
	serialReset bool
	hasDelta    bool
	delta       int
	added       int
	removed     int
}

func evaluateWorkspaceTrend(
	prev workspaceBaseline,
	hasPrev bool,
	meta StateVersionMetadata,
	resolvedCount *int,
) trendResult {
	next := workspaceBaseline{
		hasState: true,
	}

	if meta.Serial != nil {
		next.hasSerial = true
		next.serial = *meta.Serial
	} else if hasPrev && prev.hasSerial {
		next.hasSerial = true
		next.serial = prev.serial
	}

	// Detect serial resets (e.g. state replacement or re-init where serial drops).
	if meta.Serial != nil && hasPrev && prev.hasSerial && *meta.Serial < prev.serial {
		if resolvedCount != nil {
			next.hasResourceCount = true
			next.resourceCount = *resolvedCount
		}
		return trendResult{
			baseline:    next,
			serialReset: true,
		}
	}

	// Missing/null resource count: omit rather than fabricating 0 so a missing
	// count never produces a false deletion trend. Retain any prior known count
	// in the baseline so the next non-null reading computes the true delta.
	if resolvedCount == nil {
		if hasPrev && prev.hasResourceCount {
			next.hasResourceCount = true
			next.resourceCount = prev.resourceCount
		}
		return trendResult{
			baseline: next,
		}
	}

	next.hasResourceCount = true
	next.resourceCount = *resolvedCount

	if !hasPrev || !prev.hasResourceCount {
		return trendResult{
			baseline: next,
		}
	}

	delta := *resolvedCount - prev.resourceCount
	res := trendResult{
		baseline: next,
		hasDelta: true,
		delta:    delta,
	}
	if delta > 0 {
		res.added = delta
	} else if delta < 0 {
		res.removed = -delta
	}
	return res
}

func (c *Collector) buildGaugeObservations(
	admission telemetry.AdmissionResult,
	collectedAt time.Time,
	serialPoints []telemetry.EntityPoint,
	agePoints []telemetry.EntityPoint,
	sizePoints []telemetry.EntityPoint,
	deltaPoints []telemetry.EntityPoint,
) ([]telemetry.Observation, error) {
	var out []telemetry.Observation

	if len(serialPoints) > 0 {
		obs, err := telemetry.BuildWorkspaceRollupsWithAdmission(c.catalogue, MetricStateSerial, admission, serialPoints, collectedAt)
		if err != nil {
			return nil, fmt.Errorf("state: build serial rollups: %w", err)
		}
		out = append(out, obs...)
	}

	if len(agePoints) > 0 {
		obs, err := telemetry.BuildWorkspaceRollupsWithAdmission(c.catalogue, MetricStateAge, admission, agePoints, collectedAt)
		if err != nil {
			return nil, fmt.Errorf("state: build age rollups: %w", err)
		}
		out = append(out, obs...)
	}

	if len(sizePoints) > 0 {
		obs, err := telemetry.BuildWorkspaceRollupsWithAdmission(c.catalogue, MetricStateSize, admission, sizePoints, collectedAt)
		if err != nil {
			return nil, fmt.Errorf("state: build size rollups: %w", err)
		}
		out = append(out, obs...)
	}

	if len(deltaPoints) > 0 {
		obs, err := telemetry.BuildWorkspaceRollupsWithAdmission(c.catalogue, MetricStateResourceDelta, admission, deltaPoints, collectedAt)
		if err != nil {
			return nil, fmt.Errorf("state: build resource delta rollups: %w", err)
		}
		out = append(out, obs...)
	}

	return out, nil
}

func (c *Collector) buildCounterDeltas(
	admission telemetry.AdmissionResult,
	collectedAt time.Time,
	addedPoints []telemetry.EntityPoint,
	removedPoints []telemetry.EntityPoint,
	resetPoints []telemetry.EntityPoint,
) ([]telemetry.Observation, error) {
	var deltas []telemetry.Observation

	if len(addedPoints) > 0 {
		obs, err := telemetry.BuildWorkspaceRollupsWithAdmission(c.catalogue, MetricStateResourceChanges, admission, addedPoints, collectedAt)
		if err != nil {
			return nil, fmt.Errorf("state: build added resource changes: %w", err)
		}
		deltas = append(deltas, obs...)
	}

	if len(removedPoints) > 0 {
		obs, err := telemetry.BuildWorkspaceRollupsWithAdmission(c.catalogue, MetricStateResourceChanges, admission, removedPoints, collectedAt)
		if err != nil {
			return nil, fmt.Errorf("state: build removed resource changes: %w", err)
		}
		deltas = append(deltas, obs...)
	}

	if len(resetPoints) > 0 {
		obs, err := telemetry.BuildWorkspaceRollupsWithAdmission(c.catalogue, MetricStateSerialResets, admission, resetPoints, collectedAt)
		if err != nil {
			return nil, fmt.Errorf("state: build serial reset counters: %w", err)
		}
		deltas = append(deltas, obs...)
	}

	return deltas, nil
}

func (c *Collector) validateInventoryFreshness(effectiveName string, inv inventory.OrgInventory, collectedAt time.Time) error {
	if inv.CollectedAt.IsZero() {
		return fmt.Errorf("state: inventory snapshot for %q has zero CollectedAt", effectiveName)
	}
	age := collectedAt.Sub(inv.CollectedAt.UTC())
	if age > c.inventoryMaxAge {
		return fmt.Errorf("state: inventory snapshot for %q is stale (age %s > max %s)", effectiveName, age, c.inventoryMaxAge)
	}
	return nil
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

func (c *Collector) recordFailure(
	ctx context.Context,
	key snapshot.PartitionKey,
	interval time.Duration,
	collectedAt time.Time,
	err error,
) {
	schedule.RecordFailure(ctx, c.writer, key, interval, collectedAt, err, error.Error)
}

func (c *Collector) fallbackPartitionKey(effectiveName, host string, org config.OrganizationConfig) (snapshot.PartitionKey, bool) {
	c.mu.RLock()
	own := c.snapshots[effectiveName].OrganizationID
	c.mu.RUnlock()
	return schedule.FailurePartitionKey(collectorName, host, org, own, c.inventory)
}

func copyInt64Ptr(p *int64) *int64 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func copyBoolPtr(p *bool) *bool {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

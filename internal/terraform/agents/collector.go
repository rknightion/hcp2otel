package agents

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
	"github.com/rknightion/hcp2otel/internal/terraform/orgid"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

const (
	productName   = "terraform"
	collectorName = "agents"
)

type orgRuntimeState struct {
	resolvedOrgID string
}

// Collector polls HCP Terraform agent pools and per-pool agents, deduplicates
// agents once per organization, normalizes status and last-contact freshness,
// joins shared pools with inventory workspace queued work without duplicating
// agent counts, and publishes gauge partitions to a snapshot.Writer.
type Collector struct {
	writer                    snapshot.Writer
	catalogue                 *telemetry.Catalogue
	invProvider               inventory.Provider
	queuedWork                QueuedWorkProvider
	statusSpec                telemetry.DimensionSpec
	hasQueuedRunsMetric       bool
	hasWorkspacesMetric       bool
	hasIdleCapacityMetric     bool
	hasOfflineMetric          bool
	hasLastContactAgeMetric   bool
	hasSaturationMetric       bool
	interval                  time.Duration
	offlineThreshold          time.Duration
	inventoryMaxAge           time.Duration
	capabilityRecheckInterval time.Duration
	pageSize                  int
	clock                     func() time.Time

	mu        sync.RWMutex
	snapshots map[string]OrgAgentSnapshot
	aliases   map[string]string
	orgState  map[string]*orgRuntimeState
}

// NewCollector constructs a validated agents Collector.
func NewCollector(cfg Config) (*Collector, error) {
	if cfg.Writer == nil {
		return nil, fmt.Errorf("agents: snapshot writer must not be nil")
	}

	cat := cfg.Catalogue
	if cat == nil {
		if provider, ok := cfg.Writer.(interface{ Catalogue() *telemetry.Catalogue }); ok && provider.Catalogue() != nil {
			cat = provider.Catalogue()
		} else {
			cat = telemetry.DefaultCatalogue()
		}
	}

	statusSpec, err := lookupDimensionSpec(cat, telemetry.MetricAgentCount, telemetry.AttrStatus)
	if err != nil {
		return nil, err
	}

	interval := cfg.Interval
	if interval <= 0 {
		interval = config.DefaultAgentsInterval
	}
	offlineThreshold := cfg.OfflineThreshold
	if offlineThreshold <= 0 {
		offlineThreshold = DefaultOfflineThreshold
	}
	inventoryMaxAge := cfg.InventoryMaxAge
	if inventoryMaxAge <= 0 {
		inventoryMaxAge = DefaultInventoryMaxAge
	}
	recheck := cfg.CapabilityRecheckInterval
	if recheck <= 0 {
		recheck = scheduler.DefaultCapabilityRecheckInterval
	}
	if cfg.PageSize < 0 || cfg.PageSize > 100 {
		return nil, fmt.Errorf("agents: page size must be between 0 and 100, got %d", cfg.PageSize)
	}
	clk := cfg.Clock
	if clk == nil {
		clk = time.Now
	}

	_, hasQueued := cat.Lookup(MetricPoolQueuedRuns)
	_, hasWS := cat.Lookup(MetricPoolWorkspaces)
	_, hasIdle := cat.Lookup(MetricPoolIdleCapacity)
	_, hasOffline := cat.Lookup(MetricPoolOffline)
	_, hasContact := cat.Lookup(MetricPoolLastContactAge)
	_, hasSat := cat.Lookup(MetricPoolSaturation)

	return &Collector{
		writer:                    cfg.Writer,
		catalogue:                 cat,
		invProvider:               cfg.Inventory,
		queuedWork:                cfg.QueuedWork,
		statusSpec:                statusSpec,
		hasQueuedRunsMetric:       hasQueued,
		hasWorkspacesMetric:       hasWS,
		hasIdleCapacityMetric:     hasIdle,
		hasOfflineMetric:          hasOffline,
		hasLastContactAgeMetric:   hasContact,
		hasSaturationMetric:       hasSat,
		interval:                  interval,
		offlineThreshold:          offlineThreshold,
		inventoryMaxAge:           inventoryMaxAge,
		capabilityRecheckInterval: recheck,
		pageSize:                  cfg.PageSize,
		clock:                     clk,
		snapshots:                 make(map[string]OrgAgentSnapshot),
		aliases:                   make(map[string]string),
		orgState:                  make(map[string]*orgRuntimeState),
	}, nil
}

func lookupDimensionSpec(cat *telemetry.Catalogue, instrument, key string) (telemetry.DimensionSpec, error) {
	inst, ok := cat.Lookup(instrument)
	if !ok {
		return telemetry.DimensionSpec{}, fmt.Errorf("agents: instrument %q missing from catalogue", instrument)
	}
	for _, d := range inst.Dimensions {
		if d.Key == key {
			return d, nil
		}
	}
	return telemetry.DimensionSpec{}, fmt.Errorf("agents: dimension %q missing from instrument %q", key, instrument)
}

// Snapshot returns a deep copy of the latest immutable OrgAgentSnapshot for
// orgName, matching either OrganizationConfig.EffectiveName() or Name.
func (c *Collector) Snapshot(orgName string) (OrgAgentSnapshot, bool) {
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
	return OrgAgentSnapshot{}, false
}

// Collect performs a complete agent pool and agent scan for org using the
// collector's configured clock and interval.
func (c *Collector) Collect(ctx context.Context, org config.OrganizationConfig, client *transport.Client) (OrgAgentSnapshot, error) {
	return c.CollectAt(ctx, org, client, c.clock().UTC(), c.interval)
}

// CollectAt performs a complete agent pool and agent scan for org at
// collectedAt using the supplied polling interval for snapshot freshness.
func (c *Collector) CollectAt(
	ctx context.Context,
	org config.OrganizationConfig,
	client *transport.Client,
	collectedAt time.Time,
	interval time.Duration,
) (OrgAgentSnapshot, error) {
	if client == nil {
		return OrgAgentSnapshot{}, fmt.Errorf("agents: transport client must not be nil")
	}
	if org.Name == "" {
		return OrgAgentSnapshot{}, fmt.Errorf("agents: organization name must not be empty")
	}
	if collectedAt.IsZero() {
		collectedAt = c.clock().UTC()
	} else {
		collectedAt = collectedAt.UTC()
	}
	if interval <= 0 {
		interval = c.interval
	}

	host := extractHost(client.Origin(), org.EffectiveAPIURL())
	effectiveName := org.EffectiveName()

	inv, hasInv := c.lookupInventory(org)
	invFresh := false
	invStale := false
	if hasInv {
		if inv.CollectedAt.IsZero() || collectedAt.Sub(inv.CollectedAt) > c.inventoryMaxAge {
			invStale = true
		} else {
			invFresh = true
		}
	}
	orgID, err := c.resolveOrgID(ctx, org, client, inv, hasInv)
	if err != nil {
		// No ID yet: the configured name is not an ID, so record nothing. The
		// returned error keeps the job failing on /status.
		if fallbackKey, known := c.failurePartitionKey(effectiveName, host, org); known {
			c.recordFailure(ctx, fallbackKey, interval, collectedAt, err)
		}
		return OrgAgentSnapshot{}, err
	}

	partKey := snapshot.PartitionKey{
		Product:        productName,
		Host:           host,
		OrganizationID: orgID,
		Collector:      collectorName,
		Scope:          telemetry.ScopeOrganization,
	}

	pools, poolIDs, err := c.fetchAgentPools(ctx, org.Name, client)
	if err != nil {
		c.recordFailure(ctx, partKey, interval, collectedAt, err)
		return OrgAgentSnapshot{}, err
	}

	seenAgentIDs := make(map[string]struct{})
	duplicatesSkipped := 0
	var partialPools []string

	for _, poolID := range poolIDs {
		pool := pools[poolID]
		agents, readable, skipped, err := c.fetchPoolAgents(ctx, poolID, client, collectedAt, seenAgentIDs)
		if err != nil {
			c.recordFailure(ctx, partKey, interval, collectedAt, err)
			return OrgAgentSnapshot{}, err
		}
		duplicatesSkipped += skipped
		pool.AgentsReadable = readable
		if !readable {
			partialPools = append(partialPools, poolID)
			pools[poolID] = pool
			continue
		}

		c.populatePoolAgentStats(&pool, agents, collectedAt)
		pools[poolID] = pool
	}

	queuedOverride, hasQueuedOverride := c.lookupQueuedWork(org)
	joinWorkspaceData(pools, poolIDs, inv, invFresh, queuedOverride, hasQueuedOverride)

	coverage := snapshot.CoverageHealthy
	if len(partialPools) > 0 || invStale {
		coverage = snapshot.CoveragePartial
	}

	observations, err := c.buildObservations(orgID, poolIDs, pools, collectedAt)
	if err != nil {
		c.recordFailure(ctx, partKey, interval, collectedAt, err)
		return OrgAgentSnapshot{}, err
	}

	if err := c.writer.Publish(snapshot.PartitionUpdate{
		Key:          partKey,
		Observations: observations,
		Coverage:     coverage,
		CollectedAt:  collectedAt,
		Interval:     interval,
		Complete:     true,
	}); err != nil {
		return OrgAgentSnapshot{}, fmt.Errorf("agents: publish snapshot for %q: %w", effectiveName, err)
	}

	snap := OrgAgentSnapshot{
		OrganizationName:       org.Name,
		OrganizationID:         orgID,
		Host:                   host,
		CollectedAt:            collectedAt,
		Coverage:               coverage,
		Pools:                  pools,
		DuplicateAgentsSkipped: duplicatesSkipped,
		PartialPools:           partialPools,
		InventoryStale:         invStale,
	}

	c.mu.Lock()
	st := c.ensureOrgStateLocked(effectiveName)
	st.resolvedOrgID = orgID
	c.snapshots[effectiveName] = snap
	if org.Name != effectiveName {
		c.aliases[org.Name] = effectiveName
	}
	c.mu.Unlock()

	return snap.Clone(), nil
}

// Job returns a ClassStandard scheduler.Job (default 2m interval) ready to
// register on scheduler.Scheduler.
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
		orgID = org.EffectiveName()
	}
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

func (c *Collector) lookupInventory(org config.OrganizationConfig) (inventory.OrgInventory, bool) {
	if c.invProvider == nil {
		return inventory.OrgInventory{}, false
	}
	if inv, ok := c.invProvider.Snapshot(org.EffectiveName()); ok {
		return inv, true
	}
	if org.Name != org.EffectiveName() {
		return c.invProvider.Snapshot(org.Name)
	}
	return inventory.OrgInventory{}, false
}

func (c *Collector) lookupQueuedWork(org config.OrganizationConfig) (map[string]int, bool) {
	if c.queuedWork == nil {
		return nil, false
	}
	if q, ok := c.queuedWork.QueuedRunsByPool(org.EffectiveName()); ok {
		return q, true
	}
	if org.Name != org.EffectiveName() {
		return c.queuedWork.QueuedRunsByPool(org.Name)
	}
	return nil, false
}

type organizationAttributes struct {
	ExternalID string `json:"external-id"`
}

func (c *Collector) resolveOrgID(
	ctx context.Context,
	org config.OrganizationConfig,
	client *transport.Client,
	inv inventory.OrgInventory,
	hasInv bool,
) (string, error) {
	if hasInv && inv.OrganizationID != "" {
		return inv.OrganizationID, nil
	}
	if org.ID != "" {
		return org.ID, nil
	}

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
		return "", fmt.Errorf("fetch organization %q: %w", org.Name, err)
	}

	var attrs organizationAttributes
	if err := res.Data.DecodeAttributes(&attrs); err != nil {
		return "", &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("decode organization %q attributes", org.Name),
			Cause:   err,
		}
	}

	orgID := attrs.ExternalID
	if orgID == "" {
		orgID = res.Data.ID
	}
	return orgID, nil
}

type agentPoolAttributes struct {
	Name               string     `json:"name"`
	CreatedAt          *time.Time `json:"created-at"`
	OrganizationScoped *bool      `json:"organization-scoped"`
	AgentCount         *int       `json:"agent-count"`
}

func (c *Collector) fetchAgentPools(
	ctx context.Context,
	orgName string,
	client *transport.Client,
) (map[string]PoolSnapshot, []string, error) {
	escapedOrg, err := transport.EscapePathSegment(orgName)
	if err != nil {
		return nil, nil, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("invalid organization name %q: %v", orgName, err),
			Cause:   err,
		}
	}

	opts := c.listOptions(transport.WithNotFoundAsHidden())
	pools := make(map[string]PoolSnapshot)

	err = client.IterateJSONAPI(
		ctx,
		"/api/v2/organizations/"+escapedOrg+"/agent-pools",
		func(page *transport.JSONAPIPage) error {
			for _, item := range page.Data {
				var attrs agentPoolAttributes
				if decErr := item.DecodeAttributes(&attrs); decErr != nil {
					return &transport.Error{
						Class:   transport.ClassMalformed,
						Message: fmt.Sprintf("decode agent pool %q attributes", item.ID),
						Cause:   decErr,
					}
				}
				if _, exists := pools[item.ID]; exists {
					// Deduplicate pools across pagination churn.
					continue
				}
				var orgScoped *bool
				if attrs.OrganizationScoped != nil {
					v := *attrs.OrganizationScoped
					orgScoped = &v
				}
				var reportedCount *int
				if attrs.AgentCount != nil {
					v := *attrs.AgentCount
					reportedCount = &v
				}
				var createdAt *time.Time
				if attrs.CreatedAt != nil && !attrs.CreatedAt.IsZero() {
					t := attrs.CreatedAt.UTC()
					createdAt = &t
				}
				pools[item.ID] = PoolSnapshot{
					ID:                 item.ID,
					Name:               attrs.Name,
					OrganizationScoped: orgScoped,
					ReportedAgentCount: reportedCount,
					ConcurrencyLimit:   nil, // Unknown: never exposed by HCP Terraform pool API.
					CreatedAt:          createdAt,
				}
			}
			return nil
		},
		opts...,
	)
	if err != nil {
		return nil, nil, fmt.Errorf("fetch agent pools for %q: %w", orgName, err)
	}

	poolIDs := make([]string, 0, len(pools))
	for id := range pools {
		poolIDs = append(poolIDs, id)
	}
	slices.Sort(poolIDs)
	return pools, poolIDs, nil
}

type agentAttributes struct {
	Name       string     `json:"name"`
	Status     string     `json:"status"`
	LastPingAt *time.Time `json:"last-ping-at"`
	CreatedAt  *time.Time `json:"created-at"`
}

func (c *Collector) fetchPoolAgents(
	ctx context.Context,
	poolID string,
	client *transport.Client,
	collectedAt time.Time,
	seenAgentIDs map[string]struct{},
) ([]AgentRecord, bool, int, error) {
	escapedPool, err := transport.EscapePathSegment(poolID)
	if err != nil {
		return nil, false, 0, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("invalid agent pool ID %q: %v", poolID, err),
			Cause:   err,
		}
	}

	opts := c.listOptions(transport.WithNotFoundAsHidden())
	var records []AgentRecord
	skipped := 0

	err = client.IterateJSONAPI(
		ctx,
		"/api/v2/agent-pools/"+escapedPool+"/agents",
		func(page *transport.JSONAPIPage) error {
			for _, item := range page.Data {
				var attrs agentAttributes
				if decErr := item.DecodeAttributes(&attrs); decErr != nil {
					return &transport.Error{
						Class:   transport.ClassMalformed,
						Message: fmt.Sprintf("decode agent %q attributes", item.ID),
						Cause:   decErr,
					}
				}
				if _, dup := seenAgentIDs[item.ID]; dup {
					skipped++
					continue
				}
				seenAgentIDs[item.ID] = struct{}{}

				status := c.statusSpec.Normalize(attrs.Status)
				var lastPingAt *time.Time
				stale := true
				if attrs.LastPingAt != nil && !attrs.LastPingAt.IsZero() {
					t := attrs.LastPingAt.UTC()
					lastPingAt = &t
					age := collectedAt.Sub(t)
					stale = age > c.offlineThreshold
				}
				var createdAt *time.Time
				if attrs.CreatedAt != nil && !attrs.CreatedAt.IsZero() {
					t := attrs.CreatedAt.UTC()
					createdAt = &t
				}

				online := (status == "idle" || status == "busy") && !stale
				records = append(records, AgentRecord{
					ID:           item.ID,
					PoolID:       poolID,
					Name:         attrs.Name,
					Status:       status,
					LastPingAt:   lastPingAt,
					CreatedAt:    createdAt,
					StaleContact: stale,
					Online:       online,
				})
			}
			return nil
		},
		opts...,
	)
	if err != nil {
		err = transport.AsHidden(err)
		if transport.IsDeniedOrHidden(err) {
			return nil, false, skipped, nil
		}
		return nil, false, skipped, fmt.Errorf("fetch agents for pool %q: %w", poolID, err)
	}
	return records, true, skipped, nil
}

func (c *Collector) populatePoolAgentStats(pool *PoolSnapshot, agents []AgentRecord, collectedAt time.Time) {
	statusCounts := make(map[string]int, len(c.statusSpec.AllowedValues))
	for _, s := range c.statusSpec.AllowedValues {
		statusCounts[s] = 0
	}

	var latestPing *time.Time
	onlineIdle := 0
	onlineBusy := 0
	offline := 0
	staleCount := 0

	for _, ag := range agents {
		statusCounts[ag.Status]++
		if ag.StaleContact {
			staleCount++
		}
		if ag.Online {
			switch ag.Status {
			case "idle":
				onlineIdle++
			case "busy":
				onlineBusy++
			}
		} else {
			offline++
		}
		if ag.LastPingAt != nil {
			if latestPing == nil || ag.LastPingAt.After(*latestPing) {
				t := *ag.LastPingAt
				latestPing = &t
			}
		}
	}

	pool.Agents = agents
	pool.StatusCounts = statusCounts
	pool.OnlineIdleCount = onlineIdle
	pool.OnlineBusyCount = onlineBusy
	pool.OfflineCount = offline
	pool.StaleContactCount = staleCount
	pool.LastContactAt = latestPing
	if latestPing != nil {
		age := max(collectedAt.Sub(*latestPing), 0)
		pool.LastContactAge = &age
	}
}

func joinWorkspaceData(
	pools map[string]PoolSnapshot,
	poolIDs []string,
	inv inventory.OrgInventory,
	hasInv bool,
	queuedOverride map[string]int,
	hasQueuedOverride bool,
) {
	wsByPool := make(map[string][]inventory.WorkspaceRecord)
	if hasInv {
		for _, ws := range inv.Workspaces {
			if ws.ExecutionMode != "agent" || ws.AgentPoolID == "" {
				continue
			}
			wsByPool[ws.AgentPoolID] = append(wsByPool[ws.AgentPoolID], ws)
		}
	}

	for _, poolID := range poolIDs {
		pool := pools[poolID]
		if hasInv {
			assigned := wsByPool[poolID]
			wsIDs := make([]string, 0, len(assigned))
			queued := 0
			unknownRunStatus := false
			for _, ws := range assigned {
				wsIDs = append(wsIDs, ws.ID)
				if isQueuedRunStatus(ws.CurrentRunStatus) {
					queued++
				} else if ws.CurrentRunID != "" && ws.CurrentRunStatus == "" {
					unknownRunStatus = true
				}
			}
			slices.Sort(wsIDs)
			pool.WorkspacesKnown = true
			pool.WorkspaceIDs = wsIDs
			pool.WorkspaceCount = len(wsIDs)
			if !unknownRunStatus {
				pool.QueuedWorkKnown = true
				pool.QueuedRuns = queued
			}
		}

		if hasQueuedOverride {
			pool.QueuedWorkKnown = true
			pool.QueuedRuns = max(queuedOverride[poolID], 0)
		}

		onlineTotal := pool.OnlineIdleCount + pool.OnlineBusyCount
		if pool.AgentsReadable && pool.QueuedWorkKnown && onlineTotal > 0 {
			sat := float64(pool.OnlineBusyCount+pool.QueuedRuns) / float64(onlineTotal)
			pool.Saturation = &sat
		}
		pools[poolID] = pool
	}
}

func isQueuedRunStatus(status string) bool {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "pending", "queued", "plan_queued", "apply_queued", "pre_plan_queued", "post_plan_queued", "pre_apply_queued":
		return true
	default:
		return false
	}
}

func (c *Collector) buildObservations(
	orgID string,
	poolIDs []string,
	pools map[string]PoolSnapshot,
	collectedAt time.Time,
) ([]telemetry.Observation, error) {
	var obs []telemetry.Observation

	for _, poolID := range poolIDs {
		pool := pools[poolID]
		poolAttr := telemetry.Attribute{Key: telemetry.AttrPool, Value: poolID}

		if pool.AgentsReadable {
			for _, status := range c.statusSpec.AllowedValues {
				obs = append(obs, telemetry.NewGauge(
					telemetry.MetricAgentCount,
					telemetry.ScopeOrganization,
					orgID,
					float64(pool.StatusCounts[status]),
					poolAttr,
					telemetry.Attribute{Key: telemetry.AttrStatus, Value: status},
				).WithObservedAt(collectedAt))
			}

			if c.hasIdleCapacityMetric {
				obs = append(obs, telemetry.NewGauge(
					MetricPoolIdleCapacity,
					telemetry.ScopeOrganization,
					orgID,
					float64(pool.OnlineIdleCount),
					poolAttr,
				).WithObservedAt(collectedAt))
			}
			if c.hasOfflineMetric {
				obs = append(obs, telemetry.NewGauge(
					MetricPoolOffline,
					telemetry.ScopeOrganization,
					orgID,
					float64(pool.OfflineCount),
					poolAttr,
				).WithObservedAt(collectedAt))
			}
			if c.hasLastContactAgeMetric && pool.LastContactAge != nil {
				obs = append(obs, telemetry.NewGauge(
					MetricPoolLastContactAge,
					telemetry.ScopeOrganization,
					orgID,
					pool.LastContactAge.Seconds(),
					poolAttr,
				).WithObservedAt(collectedAt))
			}
		}

		if c.hasWorkspacesMetric && pool.WorkspacesKnown {
			obs = append(obs, telemetry.NewGauge(
				MetricPoolWorkspaces,
				telemetry.ScopeOrganization,
				orgID,
				float64(pool.WorkspaceCount),
				poolAttr,
			).WithObservedAt(collectedAt))
		}
		if c.hasQueuedRunsMetric && pool.QueuedWorkKnown {
			obs = append(obs, telemetry.NewGauge(
				MetricPoolQueuedRuns,
				telemetry.ScopeOrganization,
				orgID,
				float64(pool.QueuedRuns),
				poolAttr,
			).WithObservedAt(collectedAt))
		}
		if c.hasSaturationMetric && pool.Saturation != nil {
			obs = append(obs, telemetry.NewGauge(
				MetricPoolSaturation,
				telemetry.ScopeOrganization,
				orgID,
				*pool.Saturation,
				poolAttr,
			).WithObservedAt(collectedAt))
		}
	}

	for i, o := range obs {
		if err := c.catalogue.ValidateObservation(o); err != nil {
			return nil, fmt.Errorf("agents: validate observation[%d] (%s): %w", i, o.Instrument, err)
		}
	}
	return obs, nil
}

func (c *Collector) listOptions(base ...transport.RequestOption) []transport.RequestOption {
	if c.pageSize > 0 {
		return append(base, transport.WithPage(1, c.pageSize))
	}
	return base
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

// failurePartitionKey returns the partition to record a failure under. The configured
// organisation name is never an ID: known is false until the immutable ID is
// configured or has been resolved, and then nothing is recorded.
func (c *Collector) failurePartitionKey(effectiveName, host string, org config.OrganizationConfig) (snapshot.PartitionKey, bool) {
	c.mu.RLock()
	own := ""
	if st := c.orgState[effectiveName]; st != nil {
		own = st.resolvedOrgID
	}
	c.mu.RUnlock()
	orgID, known := orgid.Resolve(org.ID, own, c.invProvider, effectiveName, org.Name)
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

func (c *Collector) ensureOrgStateLocked(effectiveName string) *orgRuntimeState {
	st := c.orgState[effectiveName]
	if st == nil {
		st = &orgRuntimeState{}
		c.orgState[effectiveName] = st
	}
	return st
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

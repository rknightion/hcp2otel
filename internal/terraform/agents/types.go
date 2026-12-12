package agents

import (
	"maps"
	"slices"
	"time"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
)

const (
	// DefaultOfflineThreshold is the maximum elapsed duration since last-ping-at
	// before an agent reporting idle or busy is treated as stale/offline.
	DefaultOfflineThreshold = 5 * time.Minute

	// DefaultInventoryMaxAge is the maximum age of an inventory snapshot before
	// joined workspace counts, queued runs, and saturation are treated as stale
	// (3 inventory intervals, matching snapshot.Store expiry).
	DefaultInventoryMaxAge = time.Duration(snapshot.DefaultStaleMultiplier) * config.DefaultInventoryInterval

	// MetricPoolQueuedRuns counts queued/pending agent-mode workspace runs per pool.
	MetricPoolQueuedRuns = "hcp.terraform.agent.pool.queued_runs"
	// MetricPoolWorkspaces counts visible agent-mode workspaces assigned to each pool.
	MetricPoolWorkspaces = "hcp.terraform.agent.pool.workspaces"
	// MetricPoolIdleCapacity counts observed online idle agents per pool (distinct from unknown plan limits).
	MetricPoolIdleCapacity = "hcp.terraform.agent.pool.idle_capacity"
	// MetricPoolOffline counts offline or stale-contact agents per pool.
	MetricPoolOffline = "hcp.terraform.agent.pool.offline"
	// MetricPoolLastContactAge measures seconds since the most recent agent last-ping-at per pool.
	MetricPoolLastContactAge = "hcp.terraform.agent.pool.last_contact_age"
	// MetricPoolSaturation measures (online_busy + queued_runs) / online_agents per pool when capacity > 0.
	MetricPoolSaturation = "hcp.terraform.agent.pool.saturation"
)

// ExtraInstruments returns the additional pool capacity, last-contact, queued-work,
// and saturation gauge instruments emitted by this package for registration via
// telemetry.Catalogue.WithExtra.
func ExtraInstruments() []telemetry.Instrument {
	orgOnly := []telemetry.Scope{telemetry.ScopeOrganization}
	poolDim := []telemetry.DimensionSpec{
		{
			Key:              telemetry.AttrPool,
			Description:      "Agent pool identifier.",
			Kind:             telemetry.DimensionBoundedEntity,
			CardinalityClass: telemetry.CardinalityAgentPool,
			Required:         true,
		},
	}

	return []telemetry.Instrument{
		{
			Name:          MetricPoolQueuedRuns,
			Description:   "Number of queued or pending agent-mode workspace runs targeting an agent pool.",
			Kind:          telemetry.KindGauge,
			Unit:          "{run}",
			AllowedScopes: orgOnly,
			Dimensions:    poolDim,
			Collector:     collectorName,
			Default:       telemetry.DefaultEnabled,
			Availability:  "Requires agent pool read permission plus workspace run visibility (Explorer or queued-work provider).",
			Sensitivity:   telemetry.SensitivityLow,
		},
		{
			Name:          MetricPoolWorkspaces,
			Description:   "Number of visible agent-mode workspaces assigned to an agent pool.",
			Kind:          telemetry.KindGauge,
			Unit:          "{workspace}",
			AllowedScopes: orgOnly,
			Dimensions:    poolDim,
			Collector:     collectorName,
			Default:       telemetry.DefaultEnabled,
			Availability:  "Requires agent pool and workspace inventory read permissions.",
			Sensitivity:   telemetry.SensitivityLow,
		},
		{
			Name:          MetricPoolIdleCapacity,
			Description:   "Observed online idle agents with fresh last-ping-at contact in an agent pool (distinct from unknown plan concurrency limits).",
			Kind:          telemetry.KindGauge,
			Unit:          "{agent}",
			AllowedScopes: orgOnly,
			Dimensions:    poolDim,
			Collector:     collectorName,
			Default:       telemetry.DefaultEnabled,
			Availability:  "Requires readable /agent-pools/{id}/agents endpoint; omitted on 403/404.",
			Sensitivity:   telemetry.SensitivityLow,
		},
		{
			Name:          MetricPoolOffline,
			Description:   "Number of offline agents in an agent pool (exited, errored, unknown, or stale last-ping-at beyond the offline threshold).",
			Kind:          telemetry.KindGauge,
			Unit:          "{agent}",
			AllowedScopes: orgOnly,
			Dimensions:    poolDim,
			Collector:     collectorName,
			Default:       telemetry.DefaultEnabled,
			Availability:  "Requires readable /agent-pools/{id}/agents endpoint; omitted on 403/404.",
			Sensitivity:   telemetry.SensitivityLow,
		},
		{
			Name:          MetricPoolLastContactAge,
			Description:   "Seconds elapsed since the most recent agent last-ping-at contact in an agent pool.",
			Kind:          telemetry.KindGauge,
			Unit:          "s",
			AllowedScopes: orgOnly,
			Dimensions:    poolDim,
			Collector:     collectorName,
			Default:       telemetry.DefaultEnabled,
			Availability:  "Requires readable /agent-pools/{id}/agents endpoint and at least one non-null last-ping-at.",
			Sensitivity:   telemetry.SensitivityLow,
		},
		{
			Name:          MetricPoolSaturation,
			Description:   "Pool demand ratio (online busy agents plus queued runs divided by online agents) when online agent capacity > 0.",
			Kind:          telemetry.KindGauge,
			Unit:          "1",
			AllowedScopes: orgOnly,
			Dimensions:    poolDim,
			Collector:     collectorName,
			Default:       telemetry.DefaultEnabled,
			Availability:  "Requires readable pool agents, positive online capacity, and known queued work.",
			Sensitivity:   telemetry.SensitivityLow,
		},
	}
}

// QueuedWorkProvider optionally supplies queued/pending run counts keyed by
// agent pool ID for an organization (for example from a dedicated runs collector).
// When nil or returning ok == false, queued work is derived from inventory.Provider
// when workspace run statuses are available.
type QueuedWorkProvider interface {
	QueuedRunsByPool(orgName string) (map[string]int, bool)
}

// Config configures an agents Collector.
type Config struct {
	// Writer receives published agent pool gauge partitions and failure coverage.
	Writer snapshot.Writer
	// Catalogue validates emitted observations. When nil, uses the Writer's
	// Catalogue() if exposed, otherwise telemetry.DefaultCatalogue().
	Catalogue *telemetry.Catalogue
	// Inventory optionally provides workspace-to-pool assignments and current run
	// statuses without performing upstream HTTP calls.
	Inventory inventory.Provider
	// QueuedWork optionally overrides queued run counts per agent pool ID.
	QueuedWork QueuedWorkProvider
	// Interval is the target polling interval recorded on snapshot partitions (defaults to 2m).
	Interval time.Duration
	// OfflineThreshold is the maximum age of last-ping-at before an agent is
	// classified as stale/offline (defaults to DefaultOfflineThreshold = 5m).
	OfflineThreshold time.Duration
	// InventoryMaxAge is the maximum age of an inventory snapshot
	// (collectedAt - inv.CollectedAt) before inventory-derived workspace counts,
	// queued work, and saturation are treated as stale and omitted (defaults to
	// DefaultInventoryMaxAge = 15m).
	InventoryMaxAge time.Duration
	// CapabilityRecheckInterval sets the default denied-read suspension interval on Job (defaults to 1h).
	CapabilityRecheckInterval time.Duration
	// PageSize optionally sets page[size] (1..100) on paginated list queries.
	// Zero lets the upstream server or fixture default apply.
	PageSize int
	// Clock supplies current UTC time when Collect is called directly (defaults to time.Now).
	Clock func() time.Time
}

// JobOption customizes the scheduler.Job returned by Collector.Job.
type JobOption func(*jobOptions)

type jobOptions struct {
	interval                  time.Duration
	timeout                   time.Duration
	maxJitter                 time.Duration
	capabilityRecheckInterval time.Duration
}

// WithJobInterval overrides the polling interval for the agents job.
func WithJobInterval(d time.Duration) JobOption {
	return func(o *jobOptions) {
		if d > 0 {
			o.interval = d
		}
	}
}

// WithJobTimeout configures a per-run timeout on the scheduled job.
func WithJobTimeout(d time.Duration) JobOption {
	return func(o *jobOptions) {
		if d > 0 {
			o.timeout = d
		}
	}
}

// WithJobMaxJitter overrides initial startup jitter on the scheduled job
// (pass scheduler.NoJitter to start immediately).
func WithJobMaxJitter(d time.Duration) JobOption {
	return func(o *jobOptions) {
		o.maxJitter = d
	}
}

// WithJobCapabilityRecheckInterval overrides the denied-read suspension interval.
func WithJobCapabilityRecheckInterval(d time.Duration) JobOption {
	return func(o *jobOptions) {
		if d > 0 {
			o.capabilityRecheckInterval = d
		}
	}
}

// AgentRecord describes one deduplicated HCP Terraform agent inside a pool.
// Sensitive attributes such as ip-address are intentionally excluded.
type AgentRecord struct {
	ID           string
	PoolID       string
	Name         string
	Status       string
	LastPingAt   *time.Time
	CreatedAt    *time.Time
	StaleContact bool
	Online       bool
}

// Clone returns a deep copy of a.
func (a AgentRecord) Clone() AgentRecord {
	out := a
	if a.LastPingAt != nil {
		t := *a.LastPingAt
		out.LastPingAt = &t
	}
	if a.CreatedAt != nil {
		t := *a.CreatedAt
		out.CreatedAt = &t
	}
	return out
}

// PoolSnapshot summarizes one agent pool, its deduplicated agents, observed
// online capacity, unknown plan concurrency limits, and joined queued work.
type PoolSnapshot struct {
	ID                 string
	Name               string
	OrganizationScoped *bool
	ReportedAgentCount *int
	// ConcurrencyLimit records any API-provided pool concurrency limit. Because
	// HCP Terraform does not expose plan agent concurrency limits on pool reads,
	// this remains nil (unknown) rather than fabricated as zero or idle capacity.
	ConcurrencyLimit  *int
	AgentsReadable    bool
	Agents            []AgentRecord
	StatusCounts      map[string]int
	OnlineIdleCount   int
	OnlineBusyCount   int
	OfflineCount      int
	StaleContactCount int
	LastContactAt     *time.Time
	LastContactAge    *time.Duration
	WorkspacesKnown   bool
	WorkspaceIDs      []string
	WorkspaceCount    int
	QueuedWorkKnown   bool
	QueuedRuns        int
	Saturation        *float64
	CreatedAt         *time.Time
}

// Clone returns a deep copy of p.
func (p PoolSnapshot) Clone() PoolSnapshot {
	out := p
	if p.OrganizationScoped != nil {
		v := *p.OrganizationScoped
		out.OrganizationScoped = &v
	}
	if p.ReportedAgentCount != nil {
		v := *p.ReportedAgentCount
		out.ReportedAgentCount = &v
	}
	if p.ConcurrencyLimit != nil {
		v := *p.ConcurrencyLimit
		out.ConcurrencyLimit = &v
	}
	if p.Agents != nil {
		out.Agents = make([]AgentRecord, len(p.Agents))
		for i, ag := range p.Agents {
			out.Agents[i] = ag.Clone()
		}
	}
	if p.StatusCounts != nil {
		out.StatusCounts = maps.Clone(p.StatusCounts)
	}
	if p.LastContactAt != nil {
		t := *p.LastContactAt
		out.LastContactAt = &t
	}
	if p.LastContactAge != nil {
		d := *p.LastContactAge
		out.LastContactAge = &d
	}
	out.WorkspaceIDs = slices.Clone(p.WorkspaceIDs)
	if p.Saturation != nil {
		v := *p.Saturation
		out.Saturation = &v
	}
	if p.CreatedAt != nil {
		t := *p.CreatedAt
		out.CreatedAt = &t
	}
	return out
}

// OrgAgentSnapshot is an immutable point-in-time snapshot of an organization's
// visible agent pools, deduplicated agents, and joined queued work.
type OrgAgentSnapshot struct {
	OrganizationName       string
	OrganizationID         string
	Host                   string
	CollectedAt            time.Time
	Coverage               snapshot.Coverage
	Pools                  map[string]PoolSnapshot
	DuplicateAgentsSkipped int
	PartialPools           []string
	InventoryStale         bool
}

// Clone returns a deep copy of o.
func (o OrgAgentSnapshot) Clone() OrgAgentSnapshot {
	out := o
	if o.Pools != nil {
		out.Pools = make(map[string]PoolSnapshot, len(o.Pools))
		for id, pool := range o.Pools {
			out.Pools[id] = pool.Clone()
		}
	}
	out.PartialPools = slices.Clone(o.PartialPools)
	return out
}

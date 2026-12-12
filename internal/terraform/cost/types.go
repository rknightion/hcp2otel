package cost

import (
	"maps"
	"slices"
	"time"

	"github.com/rknightion/hcp2otel/internal/checkpoint"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
)

const (
	// MetricCostEstimateCount is the optional gauge family counting observed run
	// cost estimates by coverage status. Register via ExtraInstruments().
	MetricCostEstimateCount = "hcp.terraform.cost.estimate.count"

	// MetricCostPrior is the optional gauge family reporting aggregate prior
	// monthly cost by currency when FinancialDetailEnabled is true. Register via
	// ExtraInstruments().
	MetricCostPrior = "hcp.terraform.cost.prior"

	// MetricCostProposed is the optional gauge family reporting aggregate proposed
	// monthly cost by currency when FinancialDetailEnabled is true. Register via
	// ExtraInstruments().
	MetricCostProposed = "hcp.terraform.cost.proposed"

	// DefaultInterval is the default polling interval for the cost detail job.
	DefaultInterval = 1 * time.Minute

	// DefaultMaxFetchesPerTick bounds how many /api/v2/cost-estimates/{id} reads
	// a single Collect/CollectAt pass performs before deferring remaining work.
	DefaultMaxFetchesPerTick = 50

	// DefaultMaxTrackedRunsPerOrg bounds how many run estimate records are
	// retained in memory per organization.
	DefaultMaxTrackedRunsPerOrg = 10_000

	// DefaultInventoryMaxAge bounds how old an inventory snapshot may be before
	// it is no longer treated as authoritative for pruning disappeared workspaces.
	DefaultInventoryMaxAge = 15 * time.Minute
)

// EstimateStatus classifies a run's cost-estimate coverage into a bounded enum.
type EstimateStatus string

const (
	StatusComplete    EstimateStatus = "complete"
	StatusPartial     EstimateStatus = "partial"
	StatusPending     EstimateStatus = "pending"
	StatusErrored     EstimateStatus = "errored"
	StatusUnavailable EstimateStatus = "unavailable"
	StatusUnknown     EstimateStatus = telemetry.ValueUnknown
)

// EstimateStatuses lists all bounded cost-estimate coverage status values in
// canonical order.
var EstimateStatuses = []string{
	string(StatusComplete),
	string(StatusPartial),
	string(StatusPending),
	string(StatusErrored),
	string(StatusUnavailable),
	telemetry.ValueUnknown,
}

// IsValid reports whether s is a recognized EstimateStatus value.
func (s EstimateStatus) IsValid() bool {
	switch s {
	case StatusComplete, StatusPartial, StatusPending, StatusErrored, StatusUnavailable, StatusUnknown:
		return true
	default:
		return false
	}
}

// String returns the canonical string value of s.
func (s EstimateStatus) String() string { return string(s) }

// ExtraInstruments returns optional cost-collector metric definitions for
// callers extending telemetry.DefaultCatalogue via WithExtra:
//   - hcp.terraform.cost.estimate.count (coverage counts by status, low sensitivity)
//   - hcp.terraform.cost.prior (prior monthly cost by currency, medium sensitivity)
//   - hcp.terraform.cost.proposed (proposed monthly cost by currency, medium sensitivity)
func ExtraInstruments() []telemetry.Instrument {
	orgProjWS := []telemetry.Scope{
		telemetry.ScopeOrganization,
		telemetry.ScopeProject,
		telemetry.ScopeWorkspace,
	}
	return []telemetry.Instrument{
		{
			Name:          MetricCostEstimateCount,
			Description:   "Number of observed HCP Terraform run cost estimates by coverage status.",
			Kind:          telemetry.KindGauge,
			Unit:          "{estimate}",
			AllowedScopes: slices.Clone(orgProjWS),
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           telemetry.AttrStatus,
					Description:   "Cost estimate coverage status.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: slices.Clone(EstimateStatuses),
					Required:      true,
				},
			},
			Collector:    collectorName,
			Default:      telemetry.DefaultOptIn,
			Availability: "Standard or Premium with cost estimation enabled (run read permission).",
			Sensitivity:  telemetry.SensitivityLow,
		},
		{
			Name:          MetricCostPrior,
			Description:   "Aggregate prior monthly cost estimate across visible workspaces when financial detail is enabled.",
			Kind:          telemetry.KindGauge,
			Unit:          "{currency}",
			AllowedScopes: slices.Clone(orgProjWS),
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           telemetry.AttrCurrency,
					Description:   "ISO-4217 currency code.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: slices.Clone(telemetry.KnownCurrencies),
					Required:      true,
				},
			},
			Collector:    collectorName,
			Default:      telemetry.DefaultOptIn,
			Availability: "Standard or Premium with cost estimation enabled and financial detail opted in (run read permission).",
			Sensitivity:  telemetry.SensitivityMedium,
		},
		{
			Name:          MetricCostProposed,
			Description:   "Aggregate proposed monthly cost estimate across visible workspaces when financial detail is enabled.",
			Kind:          telemetry.KindGauge,
			Unit:          "{currency}",
			AllowedScopes: slices.Clone(orgProjWS),
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           telemetry.AttrCurrency,
					Description:   "ISO-4217 currency code.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: slices.Clone(telemetry.KnownCurrencies),
					Required:      true,
				},
			},
			Collector:    collectorName,
			Default:      telemetry.DefaultOptIn,
			Availability: "Standard or Premium with cost estimation enabled and financial detail opted in (run read permission).",
			Sensitivity:  telemetry.SensitivityMedium,
		},
	}
}

// Config configures a cost Collector.
type Config struct {
	// Writer receives published cost gauge partitions and failure coverage. Required.
	Writer snapshot.Writer
	// Checkpoints optionally persists tracked cost state and pending retries
	// across process restarts independently of runs transition deduplication.
	// When FinancialDetailEnabled is false, no monetary amounts are persisted.
	Checkpoints *checkpoint.Store
	// Inventory supplies immutable OrgInventory snapshots for workspace-to-project
	// joins, shared workspace cardinality admission, and pruning disappeared workspaces.
	// Optional.
	Inventory inventory.Provider
	// InventoryMaxAge sets the maximum age of an inventory snapshot considered
	// authoritative for pruning disappeared workspaces (defaults to DefaultInventoryMaxAge).
	InventoryMaxAge time.Duration
	// Catalogue validates emitted telemetry observations. When nil, uses
	// Writer's catalogue if exposed, otherwise telemetry.DefaultCatalogue().
	Catalogue *telemetry.Catalogue
	// Admitter optionally supplies a fallback EntityAdmitter when Inventory has
	// not yet populated an organization snapshot.
	Admitter *telemetry.EntityAdmitter
	// WorkspaceLimit caps admitted workspace-scoped series when Admitter is nil
	// and Inventory has no snapshot yet (defaults to telemetry.DefaultWorkspaceLimit).
	WorkspaceLimit *int
	// Interval is the target polling interval recorded on snapshot partitions
	// (defaults to DefaultInterval).
	Interval time.Duration
	// CapabilityRecheckInterval controls how long denied reads remain suspended
	// in scheduler.Job (defaults to scheduler.DefaultCapabilityRecheckInterval).
	CapabilityRecheckInterval time.Duration
	// MaxFetchesPerTick bounds GET /api/v2/cost-estimates/{id} fetches per tick
	// (defaults to DefaultMaxFetchesPerTick).
	MaxFetchesPerTick int
	// MaxTrackedRunsPerOrg bounds retained run estimate entries per organization
	// (defaults to DefaultMaxTrackedRunsPerOrg).
	MaxTrackedRunsPerOrg int
	// FinancialDetailEnabled opts into emitting monetary amounts
	// (telemetry.MetricCostDelta and optional MetricCostPrior/MetricCostProposed).
	// Defaults to false: only coverage/status counts are emitted and no monetary
	// amounts are retained or surfaced in metrics, logs, snapshots, or errors.
	FinancialDetailEnabled bool
	// Clock supplies current UTC time when Collect is called directly
	// (defaults to time.Now).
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

// WithJobInterval overrides the polling interval for the cost detail job.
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

// RunEstimateRecord captures the normalized cost-estimate coverage state (and
// opt-in monetary totals when FinancialDetailEnabled is true) for one run.
// Upstream error messages and per-resource pricing details are strictly excluded.
type RunEstimateRecord struct {
	RunID                   string
	CostEstimateID          string
	OrganizationID          string
	WorkspaceID             string
	ProjectID               string
	RunStatus               string
	Status                  EstimateStatus
	ResourcesCount          *int
	MatchedResourcesCount   *int
	UnmatchedResourcesCount *int
	Currency                string
	DeltaMonthlyCost        *float64
	PriorMonthlyCost        *float64
	ProposedMonthlyCost     *float64
	ObservedAt              time.Time
}

// Clone returns a deep copy of r.
func (r RunEstimateRecord) Clone() RunEstimateRecord {
	out := r
	out.ResourcesCount = cloneIntPtr(r.ResourcesCount)
	out.MatchedResourcesCount = cloneIntPtr(r.MatchedResourcesCount)
	out.UnmatchedResourcesCount = cloneIntPtr(r.UnmatchedResourcesCount)
	out.DeltaMonthlyCost = cloneFloatPtr(r.DeltaMonthlyCost)
	out.PriorMonthlyCost = cloneFloatPtr(r.PriorMonthlyCost)
	out.ProposedMonthlyCost = cloneFloatPtr(r.ProposedMonthlyCost)
	return out
}

// CollectResult summarizes one cost collection pass for an organization.
type CollectResult struct {
	OrganizationName string
	OrganizationID   string
	CollectedAt      time.Time
	Coverage         snapshot.Coverage
	StatusCounts     map[EstimateStatus]int
	Records          []RunEstimateRecord
	FetchesAttempted int
	FetchesSucceeded int
	FetchesFailed    int
	DeduplicatedHits int
	PendingQueueLen  int
	Observations     []telemetry.Observation
}

// Clone returns a deep copy of res.
func (res CollectResult) Clone() CollectResult {
	out := res
	if res.StatusCounts != nil {
		out.StatusCounts = maps.Clone(res.StatusCounts)
	}
	if len(res.Records) > 0 {
		out.Records = make([]RunEstimateRecord, len(res.Records))
		for i, r := range res.Records {
			out.Records[i] = r.Clone()
		}
	}
	if len(res.Observations) > 0 {
		out.Observations = make([]telemetry.Observation, len(res.Observations))
		for i, o := range res.Observations {
			out.Observations[i] = o.Clone()
		}
	}
	return out
}

func cloneIntPtr(p *int) *int {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func cloneFloatPtr(p *float64) *float64 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

package policy

import (
	"slices"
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
	// DefaultInterval is the default polling interval for the policy collector job.
	DefaultInterval = 5 * time.Minute

	// DefaultMaxFetchesPerTick bounds detail policy/task HTTP fetches per tick.
	DefaultMaxFetchesPerTick = 50

	// DefaultMaxPolicySetPages bounds /organizations/{org}/policy-sets pages per tick.
	DefaultMaxPolicySetPages = 20

	// DefaultMaxPendingRuns bounds queued changed runs waiting for detail fetches.
	DefaultMaxPendingRuns = 1000

	// DefaultGaugeRetention bounds how long observed policy checks remain in the
	// MetricPolicyCount gauge snapshot.
	DefaultGaugeRetention = 24 * time.Hour

	// DefaultMaxTrackedChecks bounds how many tracked policy check records are
	// retained in the gauge snapshot.
	DefaultMaxTrackedChecks = 5000

	// DefaultMaxMemoryDedup bounds the in-memory deduplication cache when no
	// checkpoint.Store is configured.
	DefaultMaxMemoryDedup = checkpoint.DefaultMaxDedupEntries

	// OutboxKindPolicyDecision is the checkpoint.OutboxPayload.Kind emitted for
	// deduplicated policy check/evaluation decisions.
	OutboxKindPolicyDecision = "policy.decision"

	// OutboxKindTaskOutcome is the checkpoint.OutboxPayload.Kind emitted for
	// deduplicated run-task stage and result outcomes.
	OutboxKindTaskOutcome = "task.outcome"
)

// Extra instrument names exported by ExtraInstruments and ExtendCatalogue.
const (
	MetricPolicySetCount         = "hcp.terraform.policy_set.count"
	MetricPolicySetPostureCount  = "hcp.terraform.policy_set.posture.count"
	MetricPolicyEvaluationCount  = "hcp.terraform.policy_evaluation.count"
	MetricPolicySetOutcomeCount  = "hcp.terraform.policy_set_outcome.count"
	MetricPolicyOverrideCount    = "hcp.terraform.policy_override.count"
	MetricTaskStageCount         = "hcp.terraform.task_stage.count"
	MetricTaskResultCount        = "hcp.terraform.task_result.count"
	MetricTaskResultOutcomeCount = "hcp.terraform.task_result.outcome.count"
)

// Dimension attribute keys introduced by the policy collector's extra instruments.
const (
	AttrKind        = "kind"
	AttrPolicyScope = "policy_scope"
	AttrPolicyKind  = "policy_kind"
	AttrStage       = "stage"
	AttrOverridable = "overridable"
	AttrGlobal      = "global"
)

// Bounded enumeration values for extra instrument dimensions.
var (
	PolicyKinds      = []string{"sentinel", "opa", telemetry.ValueUnknown}
	PolicySetScopes  = []string{"global", "project", "workspace", "stack", "tag", telemetry.ValueUnknown}
	TaskStageNames   = []string{"pre_plan", "post_plan", "pre_apply", "post_apply", telemetry.ValueUnknown}
	TaskStatuses     = []string{"passed", "failed", "errored", "canceled", "unreachable", telemetry.ValueUnknown}
	TaskEnforcements = []string{"advisory", "mandatory", telemetry.ValueUnknown}
	BoolStrings      = []string{"true", "false", telemetry.ValueUnknown}
)

// PolicySetRecord is a metadata-only view of one organization policy set.
// Policy bodies, tarballs, VCS repos, tag selectors, names, policies-path,
// parameters, and descriptions are excluded.
type PolicySetRecord struct {
	ID               string
	OrganizationID   string
	Kind             string
	PolicyScope      string
	Global           bool
	GlobalState      string
	Overridable      bool
	OverridableState string
	PolicyCount      int
	WorkspaceCount   int
	ProjectCount     int
	StackCount       int
	Versioned        bool
	AgentEnabled     bool
	CreatedAt        time.Time
	UpdatedAt        time.Time
}

// PolicyCheckRecord is a metadata-only normalized view of either a legacy
// Sentinel policy check (/policy-checks) or a current policy evaluation
// (/tf-policy-evaluations or /policy-evaluations).
type PolicyCheckRecord struct {
	ID                   string    `json:"id"`
	RunID                string    `json:"run_id,omitempty"`
	TaskStageID          string    `json:"task_stage_id,omitempty"`
	OrganizationID       string    `json:"organization_id"`
	WorkspaceID          string    `json:"workspace_id,omitempty"`
	ProjectID            string    `json:"project_id,omitempty"`
	Source               string    `json:"source"`
	PolicyKind           string    `json:"policy_kind"`
	Stage                string    `json:"stage"`
	Scope                string    `json:"scope,omitempty"`
	RawStatus            string    `json:"raw_status"`
	Terminal             bool      `json:"terminal"`
	HasOutcome           bool      `json:"has_outcome"`
	Overridden           bool      `json:"overridden"`
	Enforcement          string    `json:"enforcement"`
	Result               string    `json:"result"`
	PassedCount          int       `json:"passed_count,omitempty"`
	AdvisoryFailedCount  int       `json:"advisory_failed_count,omitempty"`
	SoftFailedCount      int       `json:"soft_failed_count,omitempty"`
	HardFailedCount      int       `json:"hard_failed_count,omitempty"`
	MandatoryFailedCount int       `json:"mandatory_failed_count,omitempty"`
	ErroredCount         int       `json:"errored_count,omitempty"`
	ShouldFetchOutcomes  bool      `json:"should_fetch_outcomes,omitempty"`
	SourceTime           time.Time `json:"source_time,omitempty"`
	ObservedAt           time.Time `json:"observed_at,omitempty"`
}

// PolicySetOutcomeRecord is a metadata-only normalized view of one
// policy-set-outcome or tf-policy-set-outcome entry. Policy set names,
// descriptions, result URLs, parameter values, and console logs are excluded.
type PolicySetOutcomeRecord struct {
	ID                   string
	EvaluationID         string
	RunID                string
	OrganizationID       string
	WorkspaceID          string
	ProjectID            string
	Source               string
	PolicyKind           string
	Stage                string
	Overridable          bool
	OverridableState     string
	Overridden           bool
	Enforcement          string
	Result               string
	PassedCount          int
	AdvisoryFailedCount  int
	SoftFailedCount      int
	HardFailedCount      int
	MandatoryFailedCount int
	ErroredCount         int
	SourceTime           time.Time
	ObservedAt           time.Time
}

// TaskStageRecord is a metadata-only normalized view of a run task stage.
type TaskStageRecord struct {
	ID                  string    `json:"id"`
	RunID               string    `json:"run_id,omitempty"`
	OrganizationID      string    `json:"organization_id"`
	WorkspaceID         string    `json:"workspace_id,omitempty"`
	ProjectID           string    `json:"project_id,omitempty"`
	Stage               string    `json:"stage"`
	Status              string    `json:"status"`
	RawStatus           string    `json:"raw_status"`
	Terminal            bool      `json:"terminal"`
	TaskResultIDs       []string  `json:"task_result_ids,omitempty"`
	PolicyEvaluationIDs []string  `json:"policy_evaluation_ids,omitempty"`
	DiscoverPolicyEvals bool      `json:"discover_policy_evals,omitempty"`
	SourceTime          time.Time `json:"source_time,omitempty"`
	ObservedAt          time.Time `json:"observed_at,omitempty"`
}

// Clone returns a deep copy of r.
func (r TaskStageRecord) Clone() TaskStageRecord {
	out := r
	out.TaskResultIDs = slices.Clone(r.TaskResultIDs)
	out.PolicyEvaluationIDs = slices.Clone(r.PolicyEvaluationIDs)
	return out
}

// TaskResultRecord is a metadata-only normalized view of a run task result.
// Task messages, task names, callback URLs, task URLs, and body text are excluded.
type TaskResultRecord struct {
	ID                  string    `json:"id"`
	TaskStageID         string    `json:"task_stage_id,omitempty"`
	RunID               string    `json:"run_id,omitempty"`
	OrganizationID      string    `json:"organization_id"`
	WorkspaceID         string    `json:"workspace_id,omitempty"`
	ProjectID           string    `json:"project_id,omitempty"`
	Stage               string    `json:"stage"`
	Enforcement         string    `json:"enforcement"`
	Status              string    `json:"status"`
	RawStatus           string    `json:"raw_status"`
	Terminal            bool      `json:"terminal"`
	IsSpeculative       bool      `json:"is_speculative,omitempty"`
	OutcomesCount       int       `json:"outcomes_count,omitempty"`
	ShouldFetchOutcomes bool      `json:"should_fetch_outcomes,omitempty"`
	SourceTime          time.Time `json:"source_time,omitempty"`
	ObservedAt          time.Time `json:"observed_at,omitempty"`
}

// TaskResultOutcomeRecord is a metadata-only normalized view of a run-task
// result outcome summary. Outcome IDs, descriptions, tags, URLs, and body text
// are excluded.
type TaskResultOutcomeRecord struct {
	ID             string
	TaskResultID   string
	TaskStageID    string
	RunID          string
	OrganizationID string
	WorkspaceID    string
	ProjectID      string
	Stage          string
	Enforcement    string
	Status         string
	SourceTime     time.Time
	ObservedAt     time.Time
}

// CollectResult summarizes one policy collector pass.
type CollectResult struct {
	OrganizationName     string
	OrganizationID       string
	CollectedAt          time.Time
	Coverage             snapshot.Coverage
	PolicySets           []PolicySetRecord
	PolicyChecks         []PolicyCheckRecord
	PolicySetOutcomes    []PolicySetOutcomeRecord
	TaskStages           []TaskStageRecord
	TaskResults          []TaskResultRecord
	TaskResultOutcomes   []TaskResultOutcomeRecord
	PendingRunsRemaining int
	FetchesUsed          int
	Capped               bool
}

// Config configures a policy Collector.
type Config struct {
	// Writer receives published policy gauge partitions and cumulative counter deltas. Required.
	Writer snapshot.Writer
	// Checkpoints optionally persists deduplication keys, tracked policy gauges,
	// pending checks, cumulative counters, and allowlisted decision outbox logs.
	// When nil, bounded in-memory deduplication is used.
	Checkpoints *checkpoint.Store
	// Inventory supplies immutable OrgInventory snapshots for workspace-to-project
	// joins and shared workspace cardinality admission. Optional.
	Inventory inventory.Provider
	// Catalogue validates emitted telemetry observations. Defaults to Writer's
	// catalogue if exposed, otherwise telemetry.DefaultCatalogue().
	Catalogue *telemetry.Catalogue
	// Admitter optionally supplies a fallback EntityAdmitter when Inventory has
	// not yet populated an organization snapshot.
	Admitter *telemetry.EntityAdmitter
	// WorkspaceLimit caps admitted workspace-scoped series when Admitter is nil
	// and Inventory has no snapshot yet (defaults to telemetry.DefaultWorkspaceLimit).
	WorkspaceLimit *int
	// Interval sets the target polling interval recorded on snapshot partitions (defaults to 5m).
	Interval time.Duration
	// CapabilityRecheckInterval controls how long a denied /policy-sets read
	// remains suspended before re-probing (defaults to 1h).
	CapabilityRecheckInterval time.Duration
	// PageSize optionally sets page[size] (1..100) on paginated policy-sets/list reads.
	PageSize int
	// MaxFetchesPerTick bounds detail policy/task fetches per CollectAt tick (defaults to 50).
	MaxFetchesPerTick int
	// MaxPolicySetPages bounds /organizations/{org}/policy-sets pages per tick (defaults to 20).
	MaxPolicySetPages int
	// MaxPendingRuns bounds queued changed runs per organization (defaults to 1000).
	MaxPendingRuns int
	// GaugeRetention bounds how long observed checks stay in MetricPolicyCount (defaults to 24h).
	GaugeRetention time.Duration
	// MaxTrackedChecks caps tracked checks retained in MetricPolicyCount (defaults to 5000).
	MaxTrackedChecks int
	// JobClass selects scheduler.ClassDetail (default) or scheduler.ClassStandard for Job().
	JobClass scheduler.JobClass
	// EmitDecisionLogs controls whether deduplicated policy decision and task
	// outcome events are enqueued into Checkpoints' outbox (defaults to true when
	// Checkpoints is non-nil).
	EmitDecisionLogs *bool
	// DiscoverStagePolicyEvaluations probes /task-stages/{id}/policy-evaluations
	// even when a task-stage resource omits the policy-evaluations relationship key.
	DiscoverStagePolicyEvaluations bool
	// CollectPolicySetOutcomes probes /policy-evaluations/{id}/policy-set-outcomes
	// and /tf-policy-evaluations/{id}/tf-policy-set-outcomes even when the
	// evaluation resource omits the outcome relationship key. When false,
	// outcomes are still fetched whenever the evaluation advertises the relation.
	CollectPolicySetOutcomes bool
	// CollectTaskResultOutcomes probes /task-results/{id}/outcomes even when
	// task-result-outcomes-count is 0 and the relationship key is omitted.
	// When false, outcomes are still fetched whenever count > 0 or the relation is present.
	CollectTaskResultOutcomes bool
	// ClientProvider optionally supplies a *transport.Client for immediate
	// change-driven fetches inside OnRunsChanged when FetchOnChange is true.
	ClientProvider func(org config.OrganizationConfig) *transport.Client
	// FetchOnChange enables immediate bounded fetching inside OnRunsChanged when
	// a client is available via ClientProvider or RegisterClient. Default false
	// so OnRunsChanged never blocks the runs worker unless explicitly requested.
	FetchOnChange bool
	// OnHint is invoked after OnRunsChanged queues run changes, allowing callers
	// (such as the scheduler wiring) to wake the policy job via TriggerHint.
	OnHint func(org config.OrganizationConfig)
	// Clock supplies current UTC time when Collect/OnRunsChanged run directly.
	Clock func() time.Time
}

// JobOption customizes the scheduler.Job returned by Collector.Job.
type JobOption func(*jobOptions)

type jobOptions struct {
	interval                  time.Duration
	timeout                   time.Duration
	maxJitter                 time.Duration
	capabilityRecheckInterval time.Duration
	class                     scheduler.JobClass
}

// WithJobInterval overrides the polling interval for the policy job.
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

// WithJobMaxJitter overrides initial startup jitter on the scheduled job.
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

// WithJobClass overrides the scheduler JobClass (scheduler.ClassDetail or scheduler.ClassStandard).
func WithJobClass(class scheduler.JobClass) JobOption {
	return func(o *jobOptions) {
		if class == scheduler.ClassDetail || class == scheduler.ClassStandard {
			o.class = class
		}
	}
}

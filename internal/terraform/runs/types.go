package runs

import (
	"context"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/rknightion/hcp2otel/internal/checkpoint"
	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
)

const (
	// DefaultMaxOrgRunPages bounds how many organization run pages a single tick
	// will scan before deferring deeper history to subsequent ticks.
	DefaultMaxOrgRunPages = 20

	// DefaultMaxFallbackWorkspacesPerTick bounds how many visible workspaces are
	// polled per tick when /organizations/{org}/runs is inaccessible (403/404).
	DefaultMaxFallbackWorkspacesPerTick = 20

	// DefaultMaxFallbackPagesPerWorkspace bounds pages read per workspace during
	// workspace fallback or targeted workspace reconciliation.
	DefaultMaxFallbackPagesPerWorkspace = 2

	// DefaultMaxActiveReconcilePerTick bounds direct GET /api/v2/runs/{run_id}
	// calls per tick when reconciling persisted active runs.
	DefaultMaxActiveReconcilePerTick = 100

	// DefaultAbsentGraceCount is the number of consecutive HTTP 404 responses on
	// GET /api/v2/runs/{run_id} before an active run is retired from active state.
	DefaultAbsentGraceCount = 3

	// OutboxKindRunTransition is the checkpoint.OutboxPayload.Kind emitted for
	// deduplicated run status transitions.
	OutboxKindRunTransition = "run.transition"

	// OutboxKindRunMetricDelta is the checkpoint.OutboxPayload.Kind used to
	// persist completed-run counter and histogram observations atomically with
	// terminal run deduplication keys so crashes between CommitPage and
	// snapshot.Writer.ApplyDeltas recover without loss or double-counting.
	OutboxKindRunMetricDelta = "run.metric_delta"
)

// StatusTimestamps records parsed UTC source timestamps from a run's
// attributes.status-timestamps object. Zero values indicate absent or invalid
// timestamps.
type StatusTimestamps struct {
	PlanQueuedAt         time.Time
	PlanningAt           time.Time
	PlannedAt            time.Time
	PlannedAndFinishedAt time.Time
	PlannedAndSavedAt    time.Time
	CostEstimatingAt     time.Time
	CostEstimatedAt      time.Time
	PolicyCheckingAt     time.Time
	PolicyCheckedAt      time.Time
	PolicySoftFailedAt   time.Time
	ConfirmedAt          time.Time
	ApplyQueuedAt        time.Time
	ApplyingAt           time.Time
	AppliedAt            time.Time
	ErroredAt            time.Time
	CanceledAt           time.Time
	ForceCanceledAt      time.Time
	DiscardedAt          time.Time
	Raw                  map[string]time.Time
}

// Clone returns a deep copy of s.
func (s StatusTimestamps) Clone() StatusTimestamps {
	out := s
	if s.Raw != nil {
		out.Raw = maps.Clone(s.Raw)
	}
	return out
}

// RunDurations holds validated, non-negative phase durations in seconds
// computed strictly from ordered source status-timestamps. A nil pointer means
// required source timestamps were missing or reversed and the sample must be
// omitted.
type RunDurations struct {
	QueueSeconds *float64
	PlanSeconds  *float64
	ApplySeconds *float64
	TotalSeconds *float64
}

// Clone returns a deep copy of d.
func (d RunDurations) Clone() RunDurations {
	return RunDurations{
		QueueSeconds: cloneFloatPtr(d.QueueSeconds),
		PlanSeconds:  cloneFloatPtr(d.PlanSeconds),
		ApplySeconds: cloneFloatPtr(d.ApplySeconds),
		TotalSeconds: cloneFloatPtr(d.TotalSeconds),
	}
}

func cloneFloatPtr(p *float64) *float64 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

// RunRecord is a safe, metadata-only normalized view of one HCP Terraform run,
// including normalized phase/outcome/operation enums, source timestamps,
// validated durations, and approved downstream relation IDs for Wave 6
// collectors (#15, #16, #17). Free-text fields (such as run messages), raw
// payloads, and actor details are intentionally excluded.
type RunRecord struct {
	ID                     string
	OrganizationID         string
	OrganizationName       string
	WorkspaceID            string
	ProjectID              string
	Status                 string
	Terminal               bool
	ActivePhase            string
	Outcome                string
	Operation              string
	Source                 string
	TriggerReason          string
	IsDestroy              bool
	PlanOnly               bool
	Speculative            bool
	RefreshOnly            bool
	SavePlan               bool
	AutoApply              bool
	HasChanges             bool
	TerraformVersion       string
	CreatedAt              time.Time
	UpdatedAt              time.Time
	CanceledAt             time.Time
	StatusTimestamps       StatusTimestamps
	Durations              RunDurations
	PlanID                 string
	ApplyID                string
	ConfigurationVersionID string
	CostEstimateID         string
	PolicyCheckIDs         []string
	TFPolicyEvaluationIDs  []string
	TaskStageIDs           []string
}

// Clone returns a deep copy of r so callers and observers cannot mutate shared state.
func (r RunRecord) Clone() RunRecord {
	out := r
	out.StatusTimestamps = r.StatusTimestamps.Clone()
	out.Durations = r.Durations.Clone()
	out.PolicyCheckIDs = slices.Clone(r.PolicyCheckIDs)
	out.TFPolicyEvaluationIDs = slices.Clone(r.TFPolicyEvaluationIDs)
	out.TaskStageIDs = slices.Clone(r.TaskStageIDs)
	return out
}

// CompletedRunEvent records an eligible run reaching a terminal state for the
// first (and only) time.
type CompletedRunEvent struct {
	EventID         string
	Run             RunRecord
	Outcome         string
	DurationOutcome string
	Operation       string
	CompletedAt     time.Time
	ObservedAt      time.Time
	Durations       RunDurations
}

// Clone returns a deep copy of e.
func (e CompletedRunEvent) Clone() CompletedRunEvent {
	out := e
	out.Run = e.Run.Clone()
	out.Durations = e.Durations.Clone()
	return out
}

// ChangeKind classifies why a run is surfaced to downstream Wave 6 collectors.
type ChangeKind string

const (
	// ChangeDiscovered indicates a run was observed for the first time in an active state.
	ChangeDiscovered ChangeKind = "discovered"
	// ChangeTransition indicates an active run moved to a new non-terminal status.
	ChangeTransition ChangeKind = "transition"
	// ChangeCompleted indicates a run reached a terminal status for the first time.
	ChangeCompleted ChangeKind = "completed"
)

// ChangedRun describes one newly observed run transition or completion passed
// to ChangeObserver hooks after durable checkpoint commit.
type ChangedRun struct {
	Kind           ChangeKind
	PreviousStatus string
	Run            RunRecord
	ObservedAt     time.Time
}

// Clone returns a deep copy of c.
func (c ChangedRun) Clone() ChangedRun {
	out := c
	out.Run = c.Run.Clone()
	return out
}

// ChangeObserver receives batches of changed runs after durable checkpoint
// commit and snapshot updates succeed. Downstream collectors (#15 plan/apply/
// configuration versions, #16 policy/task stages, #17 cost estimates) implement
// this interface to follow approved relations once per change.
type ChangeObserver interface {
	OnRunsChanged(ctx context.Context, org config.OrganizationConfig, changes []ChangedRun)
}

// ChangeObserverFunc adapts a function to ChangeObserver.
type ChangeObserverFunc func(ctx context.Context, org config.OrganizationConfig, changes []ChangedRun)

// OnRunsChanged invokes f.
func (f ChangeObserverFunc) OnRunsChanged(ctx context.Context, org config.OrganizationConfig, changes []ChangedRun) {
	if f != nil {
		f(ctx, org, changes)
	}
}

// ActiveSnapshot is the set of active runs behind the most recently published
// active-run gauges for one organization.
type ActiveSnapshot struct {
	CollectedAt time.Time
	Coverage    snapshot.Coverage
	// UsedFallback is true when organization run listing was denied and the
	// set was built from bounded workspace scans, so it may be incomplete.
	UsedFallback bool
	Runs         []RunRecord
}

// Clone returns a deep copy of s.
func (s ActiveSnapshot) Clone() ActiveSnapshot {
	out := s
	out.Runs = cloneRunRecords(s.Runs)
	return out
}

func cloneRunRecords(in []RunRecord) []RunRecord {
	out := make([]RunRecord, len(in))
	for i, r := range in {
		out[i] = r.Clone()
	}
	return out
}

// CollectResult summarizes one collection or targeted reconciliation pass.
type CollectResult struct {
	OrganizationName string
	OrganizationID   string
	CollectedAt      time.Time
	Coverage         snapshot.Coverage
	UsedFallback     bool
	ActiveRuns       []RunRecord
	CompletedEvents  []CompletedRunEvent
	ChangedRuns      []ChangedRun
	HighWaterMark    time.Time
}

// Config configures a runs Collector.
type Config struct {
	// Writer receives published active-run gauges and cumulative completed-run
	// counter and duration histogram deltas. Required.
	Writer snapshot.Writer
	// Checkpoints persists run cursors, deduplication keys, cumulative counters,
	// active run IDs, and allowlisted transition outbox payloads. Required.
	Checkpoints *checkpoint.Store
	// Inventory supplies immutable OrgInventory snapshots for workspace-to-project
	// joins, cardinality admission, and bounded workspace fallback. Optional.
	Inventory inventory.Provider
	// Catalogue validates emitted telemetry observations (defaults to telemetry.DefaultCatalogue()).
	Catalogue *telemetry.Catalogue
	// Admitter optionally supplies a fallback EntityAdmitter when Inventory has
	// not yet populated an organization snapshot.
	Admitter *telemetry.EntityAdmitter
	// WorkspaceLimit caps admitted workspace-scoped series when Admitter is nil
	// and Inventory has no snapshot yet (defaults to telemetry.DefaultWorkspaceLimit).
	WorkspaceLimit *int
	// Interval is the target polling interval recorded on snapshot partitions (defaults to 1m).
	Interval time.Duration
	// InitialLookback sets how far back a cold-start scan looks (defaults to 1h).
	InitialLookback time.Duration
	// Overlap sets the overlap window when scanning from a persisted high-water
	// mark (defaults to 5m; pass a pointer to 0 to disable overlap explicitly).
	Overlap *time.Duration
	// CapabilityRecheckInterval controls how long a denied /organizations/{org}/runs
	// list remains suspended before re-probing (defaults to 1h).
	CapabilityRecheckInterval time.Duration
	// PageSize optionally sets page[size] (1..100) on paginated run list reads.
	PageSize int
	// MaxOrgRunPages bounds organization run list pages per tick (defaults to 20).
	MaxOrgRunPages int
	// MaxFallbackWorkspacesPerTick bounds workspaces polled per tick when org
	// run listing is denied (defaults to 20).
	MaxFallbackWorkspacesPerTick int
	// MaxFallbackPagesPerWorkspace bounds pages read per workspace during
	// workspace fallback or ReconcileWorkspace (defaults to 2).
	MaxFallbackPagesPerWorkspace int
	// MaxActiveReconcilePerTick bounds direct GET /api/v2/runs/{id} calls per
	// tick (defaults to 100).
	MaxActiveReconcilePerTick int
	// AbsentGraceCount sets consecutive 404 responses on GET /api/v2/runs/{id}
	// before retiring an active run (defaults to 3).
	AbsentGraceCount int
	// EmitTransitionLogs controls whether deduplicated run transition events are
	// enqueued into checkpoint.Store's outbox (defaults to true; set false for
	// Prometheus-only deployments without an OTLP log sink).
	EmitTransitionLogs *bool
	// Observers registers initial Wave 6 ChangeObserver listeners.
	Observers []ChangeObserver
	// CommitMetricDeltas optionally replaces the default ApplyDeltas +
	// AckOutbox sequence when draining OutboxKindRunMetricDelta records so a
	// service host (internal/app) can persist cumulative snapshot state and
	// acknowledge those outbox sequences in a single atomic bbolt transaction.
	CommitMetricDeltas func(streamKey checkpoint.StreamKey, seqs []uint64, deltas []telemetry.Observation) error
	// Clock supplies current UTC time when Collect/Reconcile are called directly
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

// WithJobInterval overrides the polling interval for the runs job.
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

// IsTerminalStatus reports whether rawStatus is a terminal HCP Terraform run status.
func IsTerminalStatus(rawStatus string) bool {
	switch normalizeRawStatus(rawStatus) {
	case "applied",
		"planned_and_finished",
		"planned_and_saved",
		"errored",
		"canceled",
		"force_canceled",
		"discarded",
		"policy_soft_failed":
		return true
	default:
		return false
	}
}

// OutcomeForStatus maps a terminal HCP Terraform run status to a bounded
// telemetry.RunOutcomes value. Non-terminal statuses return "".
func OutcomeForStatus(rawStatus string) string {
	switch normalizeRawStatus(rawStatus) {
	case "applied":
		return "applied"
	case "planned_and_finished":
		return "planned_and_finished"
	case "planned_and_saved":
		return "planned_and_saved"
	case "errored":
		return "errored"
	case "canceled", "force_canceled":
		return "canceled"
	case "discarded":
		return "discarded"
	case "policy_soft_failed":
		return "policy_soft_failed"
	default:
		return ""
	}
}

// ActivePhaseForStatus maps a non-terminal HCP Terraform run status to a
// bounded telemetry.ActiveRunPhases value. Terminal statuses return "".
func ActivePhaseForStatus(rawStatus string) string {
	norm := normalizeRawStatus(rawStatus)
	if IsTerminalStatus(norm) {
		return ""
	}
	switch norm {
	case "pending", "fetching", "fetching_completed", "pre_plan_running", "pre_plan_completed":
		return "pending"
	case "queuing", "plan_queued", "apply_queued", "queuing_apply", "confirmed":
		return "queued"
	case "planning", "post_plan_running", "post_plan_completed":
		return "planning"
	case "cost_estimating":
		return "cost_estimating"
	case "policy_checking":
		return "policy_checking"
	case "planned", "cost_estimated", "policy_checked", "policy_override", "post_plan_awaiting_decision":
		return "awaiting_confirmation"
	case "applying", "pre_apply_running", "pre_apply_completed", "post_apply_running":
		return "applying"
	default:
		return telemetry.ValueUnknown
	}
}

// OperationForRun classifies a run's execution flags into a bounded
// telemetry.RunOperations value.
func OperationForRun(isDestroy, refreshOnly, savePlan, planOnly bool) string {
	switch {
	case isDestroy:
		return "destroy"
	case refreshOnly:
		return "refresh_only"
	case savePlan:
		return "save_plan"
	case planOnly:
		return "plan_only"
	default:
		return "plan_apply"
	}
}

func normalizeRawStatus(raw string) string {
	return strings.ToLower(strings.TrimSpace(raw))
}

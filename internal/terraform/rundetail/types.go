package rundetail

import (
	"maps"
	"time"

	"github.com/rknightion/hcp2otel/internal/checkpoint"
	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/otlp"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
)

const (
	// DefaultInterval is the default polling/flush interval for the ClassDetail job.
	DefaultInterval = 1 * time.Minute

	// DefaultMaxQueueSize bounds how many pending changed runs are retained per
	// organization when runs arrive faster than detail enrichment drains them.
	DefaultMaxQueueSize = 1024

	// DefaultMaxBatchPerTick bounds how many queued changed runs are processed
	// per enrichment pass or scheduler tick.
	DefaultMaxBatchPerTick = 50

	// OutboxKindPlanStatus is the checkpoint.OutboxPayload.Kind emitted for
	// deduplicated plan status events.
	OutboxKindPlanStatus = "rundetail.plan.status"

	// OutboxKindApplyStatus is the checkpoint.OutboxPayload.Kind emitted for
	// deduplicated apply status events.
	OutboxKindApplyStatus = "rundetail.apply.status"

	// OutboxKindConfigVersionStatus is the checkpoint.OutboxPayload.Kind emitted
	// for deduplicated configuration version status and upload failure events.
	OutboxKindConfigVersionStatus = "rundetail.configuration_version.status"
)

// PhaseDurations holds validated, non-negative phase durations in seconds
// computed strictly from ordered upstream status-timestamps. A nil pointer
// means required timestamps were absent or out of order and the sample is omitted.
type PhaseDurations struct {
	QueueSeconds     *float64
	ExecutionSeconds *float64
	TotalSeconds     *float64
}

// Clone returns a deep copy of d.
func (d PhaseDurations) Clone() PhaseDurations {
	return PhaseDurations{
		QueueSeconds:     cloneFloatPtr(d.QueueSeconds),
		ExecutionSeconds: cloneFloatPtr(d.ExecutionSeconds),
		TotalSeconds:     cloneFloatPtr(d.TotalSeconds),
	}
}

// PlanRecord is a safe, metadata-only normalized representation of an HCP
// Terraform plan. Content, logs, and download URLs are strictly excluded.
type PlanRecord struct {
	ID                         string
	RunID                      string
	OrganizationID             string
	WorkspaceID                string
	ProjectID                  string
	Status                     string
	RawStatus                  string
	Terminal                   bool
	HasChanges                 *bool
	ResourceAdditions          *int
	ResourceChanges            *int
	ResourceDestructions       *int
	ResourceImports            *int
	StructuredRunOutputEnabled *bool
	StatusTimestamps           map[string]time.Time
	Durations                  PhaseDurations
}

// Clone returns a deep copy of p.
func (p PlanRecord) Clone() PlanRecord {
	out := p
	out.HasChanges = cloneBoolPtr(p.HasChanges)
	out.ResourceAdditions = cloneIntPtr(p.ResourceAdditions)
	out.ResourceChanges = cloneIntPtr(p.ResourceChanges)
	out.ResourceDestructions = cloneIntPtr(p.ResourceDestructions)
	out.ResourceImports = cloneIntPtr(p.ResourceImports)
	out.StructuredRunOutputEnabled = cloneBoolPtr(p.StructuredRunOutputEnabled)
	if p.StatusTimestamps != nil {
		out.StatusTimestamps = maps.Clone(p.StatusTimestamps)
	}
	out.Durations = p.Durations.Clone()
	return out
}

// ApplyRecord is a safe, metadata-only normalized representation of an HCP
// Terraform apply. Content, logs, and errored-state downloads are excluded.
type ApplyRecord struct {
	ID                   string
	RunID                string
	OrganizationID       string
	WorkspaceID          string
	ProjectID            string
	Status               string
	RawStatus            string
	Terminal             bool
	ResourceAdditions    *int
	ResourceChanges      *int
	ResourceDestructions *int
	ResourceImports      *int
	StatusTimestamps     map[string]time.Time
	Durations            PhaseDurations
}

// Clone returns a deep copy of a.
func (a ApplyRecord) Clone() ApplyRecord {
	out := a
	out.ResourceAdditions = cloneIntPtr(a.ResourceAdditions)
	out.ResourceChanges = cloneIntPtr(a.ResourceChanges)
	out.ResourceDestructions = cloneIntPtr(a.ResourceDestructions)
	out.ResourceImports = cloneIntPtr(a.ResourceImports)
	if a.StatusTimestamps != nil {
		out.StatusTimestamps = maps.Clone(a.StatusTimestamps)
	}
	out.Durations = a.Durations.Clone()
	return out
}

// ConfigVersionRecord is a safe, metadata-only normalized representation of an
// HCP Terraform configuration version. Raw error messages, upload URLs, archive
// downloads, and ingress commit/PR payloads are strictly excluded.
type ConfigVersionRecord struct {
	ID               string
	RunID            string
	OrganizationID   string
	WorkspaceID      string
	ProjectID        string
	Status           string
	RawStatus        string
	Terminal         bool
	Source           string
	Speculative      *bool
	AutoQueueRuns    *bool
	Provisional      *bool
	IsUploadFailure  bool
	FailureReason    string
	StatusTimestamps map[string]time.Time
}

// Clone returns a deep copy of c.
func (c ConfigVersionRecord) Clone() ConfigVersionRecord {
	out := c
	out.Speculative = cloneBoolPtr(c.Speculative)
	out.AutoQueueRuns = cloneBoolPtr(c.AutoQueueRuns)
	out.Provisional = cloneBoolPtr(c.Provisional)
	if c.StatusTimestamps != nil {
		out.StatusTimestamps = maps.Clone(c.StatusTimestamps)
	}
	return out
}

// CollectResult summarizes one bounded enrichment pass.
type CollectResult struct {
	OrganizationName    string
	OrganizationID      string
	CollectedAt         time.Time
	Coverage            snapshot.Coverage
	ProcessedRuns       int
	DeferredRuns        int
	Plans               []PlanRecord
	Applies             []ApplyRecord
	ConfigVersions      []ConfigVersionRecord
	LogEvents           []otlp.LogEvent
	DeniedCount         int
	AbsentCount         int
	TransientErrorCount int
}

// Config configures a rundetail Collector.
type Config struct {
	// Writer receives published partition coverage and cumulative counter/histogram
	// deltas. Required.
	Writer snapshot.Writer
	// Checkpoints persists deduplication keys (terminal entities and status
	// transitions) and optional outbox payloads across restarts. Optional; when
	// nil, bounded in-memory deduplication is used.
	Checkpoints *checkpoint.Store
	// Inventory supplies immutable OrgInventory snapshots for workspace-to-project
	// joins and shared cardinality admission. Optional.
	Inventory inventory.Provider
	// Catalogue validates emitted observations. When nil, defaults to
	// ExtendCatalogue(telemetry.DefaultCatalogue()).
	Catalogue *telemetry.Catalogue
	// Admitter optionally supplies a fallback EntityAdmitter when Inventory has
	// not yet populated an organization snapshot.
	Admitter *telemetry.EntityAdmitter
	// WorkspaceLimit caps admitted workspace-scoped series when Admitter is nil
	// and Inventory has no snapshot yet (defaults to telemetry.DefaultWorkspaceLimit).
	WorkspaceLimit *int
	// LogSink optionally receives structured, allowlisted OTLP log events for
	// newly observed plan, apply, and configuration version statuses.
	LogSink otlp.LogSink
	// EmitOutboxLogs enables durable checkpoint outbox enqueuing for allowlisted
	// detail status events when Checkpoints is non-nil (defaults to false).
	EmitOutboxLogs bool
	// Interval is the target polling interval recorded on snapshot partitions
	// (defaults to DefaultInterval).
	Interval time.Duration
	// MaxQueueSize bounds queued changed runs per organization (defaults to
	// DefaultMaxQueueSize).
	MaxQueueSize int
	// MaxBatchPerTick bounds changed runs drained per enrichment pass (defaults
	// to DefaultMaxBatchPerTick).
	MaxBatchPerTick int
	// CapabilityRecheckInterval sets the scheduler recheck duration on Job().
	CapabilityRecheckInterval time.Duration
	// OnQueueActivity is invoked after OnRunsChanged enqueues new work for an
	// organization so a scheduler can trigger a ClassDetail hint. Optional.
	OnQueueActivity func(org config.OrganizationConfig, part snapshot.PartitionKey)
	// Clock supplies UTC timestamps when Collect/EnrichChanges are called directly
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

// WithJobInterval overrides the polling interval for the rundetail job.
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

func cloneFloatPtr(p *float64) *float64 {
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

func cloneBoolPtr(p *bool) *bool {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

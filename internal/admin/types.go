package admin

import (
	"net/http"
	"time"

	"github.com/rknightion/hcp2otel/internal/checkpoint"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
)

// FailureClass is a bounded, sanitized classification of collector or export
// failures. Raw upstream or transport error strings are never surfaced.
type FailureClass string

const (
	FailureNone             FailureClass = "none"
	FailureDenied           FailureClass = "denied"
	FailureRateLimited      FailureClass = "rate_limited"
	FailureTimeout          FailureClass = "timeout"
	FailureUnavailable      FailureClass = "unavailable"
	FailureTransient        FailureClass = "transient"
	FailureStale            FailureClass = "stale"
	FailurePartial          FailureClass = "partial"
	FailureCanceled         FailureClass = "canceled"
	FailurePermanent        FailureClass = "permanent"
	FailureRejected         FailureClass = "rejected"
	FailurePartialRejection FailureClass = "partial_rejection"
	FailureQueueFull        FailureClass = "queue_full"
	FailureOutboxFull       FailureClass = "outbox_full"
	FailureInvalid          FailureClass = "invalid"
	FailureShutdown         FailureClass = "shutdown"
	FailureUnknown          FailureClass = "unknown"
)

// CheckpointReader provides read-only access to checkpoint store statistics and
// stream snapshots without exposing write or mutation operations.
type CheckpointReader interface {
	Stats() (checkpoint.StoreStats, error)
	ListStreams() ([]checkpoint.StreamKey, error)
	StreamSnapshot(key checkpoint.StreamKey) (checkpoint.StreamSnapshot, error)
}

// SchedulerReader provides read-only access to scheduler status and job stats.
type SchedulerReader interface {
	Stats() scheduler.SchedulerStats
}

// BudgetReader provides read-only access to rolling request budget stats.
type BudgetReader interface {
	Stats() scheduler.BudgetStats
}

// OrganizationInfo identifies a configured organization by display name/alias
// and immutable organization ID (configured, or learned by inventory; empty
// while unknown) without exposing credentials or URLs.
type OrganizationInfo struct {
	Name string
	ID   string
}

// RuntimeState describes process lifecycle state and local listener/exporter
// flags supplied by the host service. It excludes all secrets, config paths,
// and OTLP endpoints.
type RuntimeState struct {
	Version            string
	InstanceID         string
	ExportMode         string
	Started            bool
	Stopping           bool
	Stopped            bool
	StartedAt          time.Time
	AdminListen        string
	PrometheusListen   string
	PrometheusEnabled  bool
	OTLPMetricsEnabled bool
	OTLPLogsEnabled    bool
	OTLPTracesEnabled  bool
	Organizations      []OrganizationInfo
}

// Config configures the read-only admin HTTP handler.
type Config struct {
	// StatusPageEnabled controls whether the HTML admin status page (/, /admin,
	// /admin/status.json, and HTML negotiation on /status) is active. When false,
	// those routes return 404 Not Found while /healthz, /readyz, and JSON /status
	// remain active.
	StatusPageEnabled bool
	// Clock supplies the current UTC time for age and staleness calculations.
	// Defaults to time.Now.
	Clock func() time.Time
	// SnapshotReader reads immutable collector partition, counter, and gauge views.
	SnapshotReader snapshot.Reader
	// CheckpointReader reads stream cursors (by age only) and outbox depth.
	CheckpointReader CheckpointReader
	// SchedulerReader reads scheduler worker, lag, and job status.
	SchedulerReader SchedulerReader
	// BudgetReader optionally reads rolling rate-limit budget utilization.
	// When nil, SchedulerStats.Budget is used if populated.
	BudgetReader BudgetReader
	// RuntimeProvider supplies current service lifecycle state and org names.
	RuntimeProvider func() RuntimeState
	// HealthzHandler optionally overrides the built-in GET /healthz handler.
	HealthzHandler http.Handler
	// ReadyzHandler optionally overrides the built-in GET /readyz handler.
	ReadyzHandler http.Handler
}

// ListenerSummary reports local bind addresses only (never OTLP endpoints).
type ListenerSummary struct {
	Admin      string `json:"admin,omitempty"`
	Prometheus string `json:"prometheus,omitempty"`
}

// ExporterStatusSummary reports which export signals are enabled without
// exposing endpoints, headers, or credentials.
type ExporterStatusSummary struct {
	OTLPMetrics bool `json:"otlp_metrics"`
	OTLPLogs    bool `json:"otlp_logs"`
	OTLPTraces  bool `json:"otlp_traces"`
	Prometheus  bool `json:"prometheus"`
}

// CoverageCounts summarizes partition counts across coverage states.
type CoverageCounts struct {
	Total       int `json:"total"`
	Healthy     int `json:"healthy"`
	Partial     int `json:"partial"`
	Stale       int `json:"stale"`
	Denied      int `json:"denied"`
	Unavailable int `json:"unavailable"`
	Unknown     int `json:"unknown"`
}

// CollectorCoverage describes one collector partition rollup for an organization.
type CollectorCoverage struct {
	Collector             string            `json:"collector"`
	Scope                 telemetry.Scope   `json:"scope"`
	Coverage              snapshot.Coverage `json:"coverage"`
	ReportedCoverage      snapshot.Coverage `json:"reported_coverage"`
	Stale                 bool              `json:"stale"`
	HasSuccess            bool              `json:"has_success"`
	LastSuccessAt         time.Time         `json:"last_success_at,omitempty"`
	LastAttemptAt         time.Time         `json:"last_attempt_at,omitempty"`
	AgeSeconds            float64           `json:"age_seconds"`
	IntervalSeconds       float64           `json:"interval_seconds"`
	StaleThresholdSeconds float64           `json:"stale_threshold_seconds"`
	ExpiresAt             time.Time         `json:"expires_at,omitempty"`
	FailureClass          FailureClass      `json:"failure_class"`
	Generation            uint64            `json:"generation"`
	ObservationCount      int               `json:"observation_count"`
	RetainedCount         int               `json:"retained_count"`
}

// OrganizationCoverage summarizes coverage across all collectors for one organization.
type OrganizationCoverage struct {
	Organization    string              `json:"organization"`
	OrganizationID  string              `json:"organization_id,omitempty"`
	OverallCoverage snapshot.Coverage   `json:"overall_coverage"`
	CollectorCount  int                 `json:"collector_count"`
	StaleCount      int                 `json:"stale_count"`
	Collectors      []CollectorCoverage `json:"collectors"`
}

// PartitionStatusView is a strictly redacted operational view of one snapshot partition.
type PartitionStatusView struct {
	Product               string            `json:"product"`
	Host                  string            `json:"host"`
	Organization          string            `json:"organization,omitempty"`
	OrganizationID        string            `json:"organization_id,omitempty"`
	Collector             string            `json:"collector"`
	Scope                 telemetry.Scope   `json:"scope"`
	Coverage              snapshot.Coverage `json:"coverage"`
	ReportedCoverage      snapshot.Coverage `json:"reported_coverage"`
	Stale                 bool              `json:"stale"`
	Expired               bool              `json:"expired"`
	HasSuccess            bool              `json:"has_success"`
	LastSuccessAt         time.Time         `json:"last_success_at,omitempty"`
	LastAttemptAt         time.Time         `json:"last_attempt_at,omitempty"`
	AgeSeconds            float64           `json:"age_seconds"`
	IntervalSeconds       float64           `json:"interval_seconds"`
	StaleThresholdSeconds float64           `json:"stale_threshold_seconds"`
	ExpiresAt             time.Time         `json:"expires_at,omitempty"`
	FailureClass          FailureClass      `json:"failure_class"`
	Generation            uint64            `json:"generation"`
	ObservationCount      int               `json:"observation_count"`
	RetainedCount         int               `json:"retained_count"`
}

// BudgetBucketView reports rolling utilization, throttling, and headroom for one bucket.
type BudgetBucketView struct {
	ID                       string                `json:"id"`
	Name                     string                `json:"name"`
	Scope                    scheduler.BucketScope `json:"scope"`
	Key                      string                `json:"key"`
	Limit                    int                   `json:"limit"`
	WindowSeconds            float64               `json:"window_seconds"`
	UsedInWindow             int                   `json:"used_in_window"`
	Headroom                 int                   `json:"headroom"`
	UtilizationPercent       float64               `json:"utilization_percent"`
	Throttled                bool                  `json:"throttled"`
	BlockedUntil             time.Time             `json:"blocked_until,omitempty"`
	CooldownRemainingSeconds float64               `json:"cooldown_remaining_seconds,omitempty"`
	TotalAcquired            uint64                `json:"total_acquired"`
	TotalRateLimited         uint64                `json:"total_rate_limited"`
}

// BudgetSummary reports aggregate rolling rate-limit utilization and headroom.
type BudgetSummary struct {
	Available        bool               `json:"available"`
	Waiting          int                `json:"waiting"`
	ThrottledBuckets int                `json:"throttled_buckets"`
	TotalAcquired    uint64             `json:"total_acquired"`
	TotalRateLimited uint64             `json:"total_rate_limited"`
	Buckets          []BudgetBucketView `json:"buckets"`
}

// JobSummary is a strictly redacted scheduler job snapshot with no raw error text.
type JobSummary struct {
	ID                  string                `json:"id"`
	Partition           snapshot.PartitionKey `json:"Partition"`
	Organization        string                `json:"organization"`
	Principal           string                `json:"principal"`
	Class               scheduler.JobClass    `json:"class"`
	IntervalSeconds     float64               `json:"interval_seconds"`
	State               scheduler.JobState    `json:"state"`
	NextRunAt           time.Time             `json:"next_run_at,omitempty"`
	LastSuccessAt       time.Time             `json:"last_success_at,omitempty"`
	LastCompletedAt     time.Time             `json:"last_completed_at,omitempty"`
	LastDurationSeconds float64               `json:"last_duration_seconds"`
	CurrentBacklogSec   float64               `json:"current_backlog_seconds"`
	MaxBacklogSec       float64               `json:"max_backlog_seconds"`
	SuspendedUntil      time.Time             `json:"suspended_until,omitempty"`
	ConsecutiveFailures int                   `json:"consecutive_failures"`
	TotalRuns           uint64                `json:"total_runs"`
	TotalSuccesses      uint64                `json:"TotalSuccesses"`
	TotalFailures       uint64                `json:"total_failures"`
	OverrunScans        uint64                `json:"overrun_scans"`
	AbandonedScans      uint64                `json:"abandoned_scans"`
	LastErrorClass      scheduler.ErrorKind   `json:"last_error_class,omitempty"`
}

// SchedulerSummary reports bounded scheduler health, worker usage, and backlog lag.
type SchedulerSummary struct {
	Available                 bool         `json:"available"`
	Running                   bool         `json:"running"`
	Workers                   int          `json:"workers"`
	ReservedWorkers           int          `json:"reserved_workers"`
	ActiveWorkers             int          `json:"active_workers"`
	ActiveReserved            int          `json:"active_reserved"`
	ActiveGeneral             int          `json:"active_general"`
	ReadyJobs                 int          `json:"ready_jobs"`
	SuspendedJobs             int          `json:"suspended_jobs"`
	TotalDispatches           uint64       `json:"total_dispatches"`
	TotalOverrunScans         uint64       `json:"total_overrun_scans"`
	TotalAbandonedScans       uint64       `json:"total_abandoned_scans"`
	MaxCurrentBacklogSeconds  float64      `json:"max_current_backlog_seconds"`
	MaxObservedBacklogSeconds float64      `json:"max_observed_backlog_seconds"`
	Jobs                      []JobSummary `json:"Jobs"`
}

// ExportDropEntry reports cumulative dropped telemetry counts by signal and reason.
type ExportDropEntry struct {
	Signal         string `json:"signal"`
	Reason         string `json:"reason"`
	OrganizationID string `json:"organization_id,omitempty"`
	Count          uint64 `json:"count"`
}

// CardinalityExcludedEntry reports excluded entity counts per organization and type.
type CardinalityExcludedEntry struct {
	OrganizationID string `json:"organization_id,omitempty"`
	EntityType     string `json:"entity_type"`
	Count          uint64 `json:"count"`
}

// OutboxStreamEntry reports pending outbox depth and parked batches for one stream.
type OutboxStreamEntry struct {
	Product       string `json:"product"`
	Source        string `json:"source"`
	Organization  string `json:"organization"`
	Stream        string `json:"stream"`
	OutboxRecords int64  `json:"outbox_records"`
	OutboxBytes   int64  `json:"outbox_bytes"`
	ParkedBatches int64  `json:"parked_batches"`
}

// DropsSummary summarizes telemetry drops, cardinality exclusions, and outbox depth.
type DropsSummary struct {
	ExportDroppedTotal       uint64                     `json:"export_dropped_total"`
	CardinalityExcludedTotal uint64                     `json:"cardinality_excluded_total"`
	OutboxBytes              int64                      `json:"outbox_bytes"`
	OutboxRecords            int64                      `json:"outbox_records"`
	ParkedBatches            int64                      `json:"parked_batches"`
	CheckpointStreams        int                        `json:"checkpoint_streams"`
	ExportDropped            []ExportDropEntry          `json:"export_dropped"`
	CardinalityExcluded      []CardinalityExcludedEntry `json:"cardinality_excluded"`
	OutboxByStream           []OutboxStreamEntry        `json:"outbox_by_stream"`
}

// CursorAgeView reports durable stream cursor freshness without ever exposing
// raw cursor continuation tokens or retention detail strings.
type CursorAgeView struct {
	Product                 string    `json:"product"`
	Source                  string    `json:"source"`
	Organization            string    `json:"organization"`
	Stream                  string    `json:"stream"`
	UpdatedAt               time.Time `json:"updated_at"`
	UpdatedAgeSeconds       float64   `json:"updated_age_seconds"`
	HighWaterMark           time.Time `json:"high_water_mark,omitempty"`
	HighWaterMarkAgeSeconds float64   `json:"high_water_mark_age_seconds,omitempty"`
	RetentionGap            bool      `json:"retention_gap"`
}

// ExportFailureEntry reports export failure counts by exporter, signal, and
// bounded failure class.
type ExportFailureEntry struct {
	Exporter       string       `json:"exporter"`
	Signal         string       `json:"signal"`
	FailureClass   FailureClass `json:"failure_class"`
	OrganizationID string       `json:"organization_id,omitempty"`
	Count          uint64       `json:"count"`
}

// ExportFailuresSummary summarizes OTLP/Prometheus export failures with bounded
// classes. Counts add dropped records and failed deliveries of retained batches.
type ExportFailuresSummary struct {
	TotalFailures    uint64               `json:"total_failures"`
	LastFailureClass FailureClass         `json:"last_failure_class"`
	LastFailureAt    time.Time            `json:"last_failure_at,omitzero"`
	ParkedBatches    int64                `json:"parked_batches"`
	BySignal         []ExportFailureEntry `json:"by_signal"`
}

// StatusReport is the complete, strictly redacted operational status snapshot
// served by the read-only admin HTML and JSON endpoints.
type StatusReport struct {
	GeneratedAt          time.Time              `json:"generated_at"`
	Version              string                 `json:"version"`
	InstanceID           string                 `json:"instance_id"`
	ExportMode           string                 `json:"export_mode"`
	Ready                bool                   `json:"ready"`
	ReadyReason          string                 `json:"ready_reason,omitempty"`
	Degraded             bool                   `json:"degraded"`
	StartedAt            time.Time              `json:"started_at,omitempty"`
	UptimeSeconds        float64                `json:"uptime_seconds"`
	StatusPageEnabled    bool                   `json:"status_page_enabled"`
	Listeners            ListenerSummary        `json:"listeners"`
	Exporters            ExporterStatusSummary  `json:"exporters"`
	Organizations        []string               `json:"organizations"`
	CoverageSummary      CoverageCounts         `json:"coverage_summary"`
	OrganizationCoverage []OrganizationCoverage `json:"organization_coverage"`
	Partitions           []PartitionStatusView  `json:"partitions"`
	StalePartitions      []PartitionStatusView  `json:"stale_partitions"`
	Budget               BudgetSummary          `json:"budget"`
	Scheduler            SchedulerSummary       `json:"scheduler"`
	Drops                DropsSummary           `json:"drops"`
	Cursors              []CursorAgeView        `json:"cursors"`
	ExportFailures       ExportFailuresSummary  `json:"export_failures"`
}

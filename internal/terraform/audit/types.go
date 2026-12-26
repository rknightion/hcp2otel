package audit

import (
	"errors"
	"time"

	"github.com/rknightion/hcp2otel/internal/checkpoint"
	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/otlp"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry/semconv"
	"github.com/rknightion/hcp2otel/internal/terraform/schedule"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

const (
	// ProductName is the canonical product identifier for partition and stream keys.
	ProductName = "terraform"
	// CollectorName matches telemetry.CollectorNames for audit trail collection.
	CollectorName = "audit"
	// StreamName is the checkpoint stream name for organisation audit trails.
	StreamName = "audit"
	// EventName is the OTLP log event name emitted for sanitised audit records.
	EventName = semconv.TerraformAuditActionEvent
	// OutboxKind identifies allowlisted audit records stored in checkpoint.Store.
	OutboxKind = "audit.event"

	// DefaultPageSize is the HCP Terraform audit trail default and maximum page size.
	DefaultPageSize = 1000
	// MaxPageSize is the documented upper bound for audit trail page[size].
	MaxPageSize = 1000
	// DefaultRetentionWindow is the documented 14-day HCP Terraform audit retention window.
	DefaultRetentionWindow = 14 * 24 * time.Hour
	// DefaultDeliveryBatchSize is the maximum number of pending outbox records
	// exported per OTLP ExportLogs call.
	DefaultDeliveryBatchSize = 128
	// DefaultBudgetRequestsPerSecond is the default isolated audit rate cap when
	// wiring DefaultBudgetOverride into scheduler.Budget.
	DefaultBudgetRequestsPerSecond = 10
)

var (
	// ErrInvalidConfig indicates invalid or incomplete audit collector configuration.
	ErrInvalidConfig = errors.New("audit: invalid configuration")
	// ErrMalformedEvent indicates an upstream audit record failed structural or
	// timestamp validation.
	ErrMalformedEvent = errors.New("audit: malformed audit event")
	// ErrTruncatedPagination indicates an upstream audit response stopped with
	// next_page=null before reaching pagination.total_pages.
	ErrTruncatedPagination = errors.New("audit: truncated pagination response")
)

// Config configures an isolated per-organisation audit trail [Collector].
type Config struct {
	// OrganizationID is the immutable HCP Terraform organisation identifier used
	// to scope checkpoints, snapshot partitions, and exported OTLP logs. Required.
	OrganizationID string
	// OrganizationName is the optional display or config alias used for
	// scheduler round-robin fairness (defaults to Client.Organization()).
	OrganizationName string
	// Principal is the optional scheduler principal name (defaults to
	// Client.Principal() or config.DefaultPrincipal).
	Principal string
	// Client is the dedicated audit trail transport client bound to
	// transport.AuthScopeAudit. Required.
	Client *transport.AuditClient
	// Checkpoints is the durable local store persisting cursors, event ID
	// deduplication sets, pending outbox records, and parked batches. Required.
	Checkpoints *checkpoint.Store
	// Logs is the OTLP log sink receiving sanitised audit events. Required.
	Logs otlp.LogSink
	// Snapshot optionally receives collector freshness and coverage updates.
	Snapshot snapshot.Writer
	// Clock supplies current UTC time when not driven by a scheduler RunContext.
	// Defaults to time.Now.
	Clock func() time.Time
	// Interval is the target polling interval (defaults to config.DefaultAuditInterval).
	Interval time.Duration
	// InitialLookback is the initial history window when no cursor exists
	// (defaults to config.DefaultAuditInitialLookback).
	InitialLookback time.Duration
	// Overlap controls how far behind the durable high-water mark subsequent
	// polls query. Nil uses config.DefaultAuditOverlap (5m); a pointer to 0s
	// explicitly disables the extra overlap window while still preventing
	// same-second loss across the exclusive since boundary.
	Overlap *time.Duration
	// RetentionWindow is the upstream audit history retention window used to
	// detect irrecoverable retention overruns (defaults to 14 days).
	RetentionWindow time.Duration
	// PageSize configures page[size] for /api/v2/organization/audit-trail
	// (defaults to DefaultPageSize = 1000, must be in 1..MaxPageSize).
	PageSize int
	// MaxPages optionally bounds pagination depth per tick (0 uses client default).
	MaxPages int
	// DeliveryBatchSize bounds how many outbox records are exported in one
	// ExportLogs batch (defaults to DefaultDeliveryBatchSize = 128).
	DeliveryBatchSize int
	// AllowActorIDs opts in to retaining and exporting sanitised actor IDs
	// (mapped from auth.accessor_id). Defaults to false (strictly excluded).
	AllowActorIDs bool
	// DedupRetention optionally overrides the per-commit deduplication retention
	// policy. When nil, a safe floor covering at least DefaultDedupRetention and
	// 2*Overlap is used.
	DedupRetention *checkpoint.RetentionPolicy
}

// FromOrganizationConfig constructs a [Config] from a validated
// [config.OrganizationConfig] and its wired dependencies, preserving explicit
// zero overlap and per-organisation actor ID opt-in.
func FromOrganizationConfig(
	org config.OrganizationConfig,
	orgID string,
	client *transport.AuditClient,
	checkpoints *checkpoint.Store,
	logs otlp.LogSink,
	snap snapshot.Writer,
) Config {
	resolvedOrgID := orgID
	if resolvedOrgID == "" {
		resolvedOrgID = org.ID
	}
	overlap := org.Audit.OverlapDuration()
	return Config{
		OrganizationID:   resolvedOrgID,
		OrganizationName: org.EffectiveName(),
		Principal:        org.EffectivePrincipal(),
		Client:           client,
		Checkpoints:      checkpoints,
		Logs:             logs,
		Snapshot:         snap,
		Interval:         org.Audit.Interval.Std(),
		InitialLookback:  org.Audit.InitialLookback.Std(),
		Overlap:          &overlap,
		AllowActorIDs:    org.Collectors.ActorIDs,
	}
}

// IsolatedBudgetOverride returns a [scheduler.BudgetOverride] isolating audit
// trail requests onto their own per-organisation rolling bucket so dedicated
// audit tokens neither consume from nor pause shared core API principal buckets.
func IsolatedBudgetOverride(limit scheduler.RateLimit) scheduler.BudgetOverride {
	return scheduler.BudgetOverride{
		Name:     CollectorName,
		Source:   schedule.SourceAudit,
		Scope:    scheduler.BucketScopeOrganization,
		Limit:    limit,
		Isolated: true,
	}
}

// DefaultBudgetOverride returns the default isolated audit budget override
// (10 requests per second per organisation).
func DefaultBudgetOverride() scheduler.BudgetOverride {
	return IsolatedBudgetOverride(scheduler.RateLimit{
		Limit:  DefaultBudgetRequestsPerSecond,
		Window: time.Second,
	})
}

// DeliverResult summarizes one pass of draining pending audit records from the
// durable outbox to the OTLP log sink.
type DeliverResult struct {
	AckedRecords  int
	ParkedBatches int
	ParkedRecords int
	Remaining     int64
}

// CollectResult summarizes one complete audit poll, atomic persistence, and
// OTLP delivery cycle.
type CollectResult struct {
	Since           time.Time
	HighWaterMark   time.Time
	PagesFetched    int
	EventsFetched   int
	EventsApplied   int
	EventsDuplicate int
	RetentionGap    bool
	RetentionDetail string
	OutboxPaused    bool
	Delivery        DeliverResult
}

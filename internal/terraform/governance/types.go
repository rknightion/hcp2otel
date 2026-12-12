package governance

import (
	"time"

	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
)

const (
	productName   = "terraform"
	collectorName = "governance"

	// DefaultInterval is the default polling interval for workspace governance
	// and integration health scans.
	DefaultInterval = 30 * time.Minute
)

// SurfaceStatus describes the runtime availability of a governance sub-surface.
type SurfaceStatus string

const (
	SurfaceAvailable SurfaceStatus = "available"
	SurfacePartial   SurfaceStatus = "partial"
	SurfaceDenied    SurfaceStatus = "denied"
	SurfaceExcluded  SurfaceStatus = "excluded"
)

// WorkspaceGovernance summarizes safe governance metadata for a single visible
// workspace without retaining repository identifiers, URLs, variable values, or
// credentials.
type WorkspaceGovernance struct {
	ID                      string
	ProjectID               string
	ExecutionMode           string
	AutoApply               string
	AssessmentsSetting      string
	RetentionMode           string
	VCSState                string
	InboundRunTriggerCount  *int
	OutboundRunTriggerCount *int
	GlobalVarsetCount       *int
	ProjectVarsetCount      *int
	WorkspaceVarsetCount    *int
}

// Clone returns an independent deep copy of w.
func (w WorkspaceGovernance) Clone() WorkspaceGovernance {
	out := w
	out.InboundRunTriggerCount = cloneIntPtr(w.InboundRunTriggerCount)
	out.OutboundRunTriggerCount = cloneIntPtr(w.OutboundRunTriggerCount)
	out.GlobalVarsetCount = cloneIntPtr(w.GlobalVarsetCount)
	out.ProjectVarsetCount = cloneIntPtr(w.ProjectVarsetCount)
	out.WorkspaceVarsetCount = cloneIntPtr(w.WorkspaceVarsetCount)
	return out
}

func cloneIntPtr(p *int) *int {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

// OrgGovernance is the immutable governance summary returned by Collect / CollectAt.
type OrgGovernance struct {
	OrganizationName           string
	OrganizationID             string
	Host                       string
	CollectedAt                time.Time
	Coverage                   snapshot.Coverage
	RunTriggersStatus          SurfaceStatus
	VarsetsStatus              SurfaceStatus
	NotificationDeliveryStatus SurfaceStatus
	Workspaces                 map[string]WorkspaceGovernance
	Admission                  telemetry.AdmissionResult
}

// Clone returns a deep copy of o.
func (o OrgGovernance) Clone() OrgGovernance {
	out := o
	if o.Workspaces != nil {
		out.Workspaces = make(map[string]WorkspaceGovernance, len(o.Workspaces))
		for k, ws := range o.Workspaces {
			out.Workspaces[k] = ws.Clone()
		}
	}
	return out
}

// Config configures a governance Collector.
type Config struct {
	// Writer receives published governance gauge partitions and failure coverage.
	Writer snapshot.Writer
	// Inventory optionally provides cached organization IDs and workspace admission.
	Inventory inventory.Provider
	// Catalogue validates emitted telemetry observations. When nil,
	// ExtendCatalogue(telemetry.DefaultCatalogue()) is used.
	Catalogue *telemetry.Catalogue
	// Admitter optionally supplies a pre-configured workspace EntityAdmitter.
	Admitter *telemetry.EntityAdmitter
	// WorkspaceLimit caps admitted workspace-scoped series per organization when Admitter is nil.
	WorkspaceLimit *int
	// Interval is the target polling interval recorded on snapshot partitions (defaults to 30m).
	Interval time.Duration
	// CapabilityRecheckInterval controls denied-read suspension on the scheduled Job (defaults to 1h).
	CapabilityRecheckInterval time.Duration
	// PageSize optionally sets page[size] (1..100) on paginated list queries.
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

// WithJobInterval overrides the polling interval for the governance job.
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

// varsetCounts tracks deduplicated varset attachments per workspace.
type varsetCounts struct {
	global    int
	project   int
	workspace int
}

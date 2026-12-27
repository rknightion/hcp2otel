package inventory

import (
	"maps"
	"time"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/schedule"
)

// Provider exposes the latest immutable inventory snapshot per organization
// to downstream collectors without performing upstream HTTP calls.
type Provider interface {
	Snapshot(orgName string) (OrgInventory, bool)
}

// LookupSnapshot prefers the organisation's effective name and falls back to its
// configured name when distinct and non-empty. A nil provider or miss returns no snapshot.
func LookupSnapshot(provider Provider, org config.OrganizationConfig) (OrgInventory, bool) {
	if provider == nil {
		return OrgInventory{}, false
	}
	name := org.EffectiveName()
	if snap, ok := provider.Snapshot(name); ok {
		return snap, true
	}
	if org.Name != "" && org.Name != name {
		if snap, ok := provider.Snapshot(org.Name); ok {
			return snap, true
		}
	}
	return OrgInventory{}, false
}

// OrgInventory is an immutable point-in-time snapshot of an organization's
// resolved identity, capabilities, visible projects, visible workspaces, and
// workspace cardinality admission.
type OrgInventory struct {
	OrganizationName  string
	OrganizationID    string
	Host              string
	CollectedAt       time.Time
	ExpiresAt         time.Time
	ExplorerAvailable bool
	Projects          map[string]ProjectRecord
	Workspaces        map[string]WorkspaceRecord
	Admission         telemetry.AdmissionResult
	Capabilities      map[string]bool
}

// Clone returns a deep copy of o so callers cannot mutate shared snapshot state.
func (o OrgInventory) Clone() OrgInventory {
	out := o
	if o.Projects != nil {
		out.Projects = maps.Clone(o.Projects)
	}
	if o.Workspaces != nil {
		out.Workspaces = make(map[string]WorkspaceRecord, len(o.Workspaces))
		for id, ws := range o.Workspaces {
			out.Workspaces[id] = ws.Clone()
		}
	}
	if o.Capabilities != nil {
		out.Capabilities = maps.Clone(o.Capabilities)
	}
	return out
}

// ProjectRecord describes a visible HCP Terraform project joined by immutable ID.
// Name is the upstream value and must be sanitised before export.
type ProjectRecord struct {
	ID   string
	Name string
}

// WorkspaceRecord describes a visible HCP Terraform workspace joined across
// Explorer and workspace metadata by immutable workspace ID.
type WorkspaceRecord struct {
	ID                 string
	Name               string // Exact name for Explorer joins. Sanitise before export.
	ProjectID          string
	ExecutionMode      string
	Locked             bool
	LockState          string // Distinguishes unknown from an explicitly unlocked workspace.
	TerraformVersion   string
	ResourceCount      *int // Explorer current-rum-count, nil when unknown.
	ResourceAllCount   *int // Workspace resource-count, independent of Explorer.
	CurrentRunID       string
	CurrentRunStatus   string
	AssessmentsEnabled bool
	AgentPoolID        string
	AutoApply          bool
	AutoApplyKnown     bool // False when auto-apply is absent or null.
	Drifted            *bool
	AllChecksSucceeded *bool
	UpdatedAt          time.Time

	CurrentStateVersionID string // Empty when the workspace list omits the relationship.

	// LatestChangeAt is the workspace latest-change-at timestamp; zero when absent.
	LatestChangeAt time.Time
	// KPIs from the workspaces list. A nil value is unknown and never zero.
	RunFailures         *int
	PolicyCheckFailures *int
	KPIRuns             *int
	PlanDurationAverage *time.Duration
	// ApplyDurationAverage is the average apply duration.
	ApplyDurationAverage *time.Duration
	// HasVCSRepo is true when the workspaces list reports a VCS repository; the
	// Explorer rows carry no VCS data, so this is always from the list.
	HasVCSRepo bool
	// VCSProvider is the raw vcs-repo service provider; empty when absent.
	VCSProvider string
	// Settings holds boolean settings by catalogue setting name; unreported settings are absent.
	Settings map[string]bool
}

// Clone returns a deep copy of w with pointer fields copied independently.
func (w WorkspaceRecord) Clone() WorkspaceRecord {
	out := w
	out.ResourceCount = cloneInt(w.ResourceCount)
	out.ResourceAllCount = cloneInt(w.ResourceAllCount)
	if w.Drifted != nil {
		v := *w.Drifted
		out.Drifted = &v
	}
	if w.AllChecksSucceeded != nil {
		v := *w.AllChecksSucceeded
		out.AllChecksSucceeded = &v
	}
	out.RunFailures = cloneInt(w.RunFailures)
	out.PolicyCheckFailures = cloneInt(w.PolicyCheckFailures)
	out.KPIRuns = cloneInt(w.KPIRuns)
	out.PlanDurationAverage = cloneDuration(w.PlanDurationAverage)
	out.ApplyDurationAverage = cloneDuration(w.ApplyDurationAverage)
	if w.Settings != nil {
		out.Settings = maps.Clone(w.Settings)
	}
	return out
}

func cloneInt(p *int) *int {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func cloneDuration(p *time.Duration) *time.Duration {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

// Config configures an inventory Collector.
type Config struct {
	// Writer receives published inventory gauge partitions and failure coverage.
	Writer snapshot.Writer
	// Catalogue validates emitted telemetry observations (defaults to telemetry.DefaultCatalogue()).
	Catalogue *telemetry.Catalogue
	// Admitter optionally supplies a pre-configured workspace EntityAdmitter.
	// When nil, WorkspaceLimit (or telemetry.DefaultWorkspaceLimit) is used.
	Admitter *telemetry.EntityAdmitter
	// WorkspaceLimit caps admitted workspace-scoped series per organization when Admitter is nil.
	WorkspaceLimit *int
	// Interval is the target polling interval recorded on snapshot partitions (defaults to 5m).
	Interval time.Duration
	// CapabilityRecheckInterval controls how long Explorer remains suspended after a 403/404 (defaults to 1h).
	CapabilityRecheckInterval time.Duration
	// PageSize optionally sets page[size] (1..100) on paginated list and Explorer queries.
	// Zero lets the upstream server or fixture default apply.
	PageSize int
	// Clock supplies current UTC time when Collect is called directly (defaults to time.Now).
	Clock func() time.Time
}

// JobOption and the WithJob functions customize the scheduler.Job returned by
// Collector.Job. They are shared by the Terraform collectors.
type JobOption = schedule.JobOption

// Job option constructors, documented in the schedule package.
var (
	WithJobInterval                  = schedule.WithJobInterval
	WithJobTimeout                   = schedule.WithJobTimeout
	WithJobMaxJitter                 = schedule.WithJobMaxJitter
	WithJobCapabilityRecheckInterval = schedule.WithJobCapabilityRecheckInterval
)

// CollectOption customizes a single Collect or CollectAt invocation.
type CollectOption func(*collectOptions)

type collectOptions struct {
	capabilityRecheckInterval time.Duration
	runTimeout                time.Duration
	startedAt                 time.Time
	clock                     func() time.Time
}

// WithCollectCapabilityRecheckInterval overrides the Explorer denied-read
// suspension interval for this collection run.
func WithCollectCapabilityRecheckInterval(d time.Duration) CollectOption {
	return func(o *collectOptions) {
		if d > 0 {
			o.capabilityRecheckInterval = d
		}
	}
}

func withRunTimeout(startedAt time.Time, timeout time.Duration, clock func() time.Time) CollectOption {
	return func(o *collectOptions) {
		o.startedAt = startedAt
		o.runTimeout = timeout
		o.clock = clock
	}
}

package state

import (
	"maps"
	"time"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
)

const (
	// DefaultInterval is the default polling interval for state metadata and
	// resource trend collection (DESIGN.md: 30m).
	DefaultInterval = 30 * time.Minute

	// DefaultInventoryMaxAge bounds how old an upstream inventory snapshot may
	// be before state collection treats it as stale (3 x 5m inventory intervals).
	DefaultInventoryMaxAge = snapshot.DefaultStaleMultiplier * config.DefaultInventoryInterval

	// ManagedResourceBreakdownAvailable records that Explorer and safe
	// state-version metadata do not expose per-resource breakdowns without
	// accessing sensitive state payloads.
	ManagedResourceBreakdownAvailable = false

	// MetricStateSerial is the current state serial gauge per workspace.
	MetricStateSerial = "hcp.terraform.state.serial"
	// MetricStateAge is the elapsed time in seconds since the current state
	// version was created.
	MetricStateAge = "hcp.terraform.state.age"
	// MetricStateSize is the size in bytes of the current state version.
	MetricStateSize = "hcp.terraform.state.size"
	// MetricStateResourceDelta is the net resource count change between
	// consecutive observations with known resource counts.
	MetricStateResourceDelta = "hcp.terraform.state.resource.delta"
	// MetricStateResourceChanges is the cumulative count of resource additions
	// and removals inferred across consecutive observations.
	MetricStateResourceChanges = "hcp.terraform.state.resource.changes"
	// MetricStateSerialResets is the cumulative count of detected state serial
	// regressions (newSerial < prevSerial).
	MetricStateSerialResets = "hcp.terraform.state.serial.resets"

	// AttrDirection partitions cumulative resource changes into added and removed.
	AttrDirection = "direction"
)

// Directions lists the bounded values for AttrDirection on
// MetricStateResourceChanges.
var Directions = []string{"added", "removed", telemetry.ValueUnknown}

// ExtraInstruments returns the opt-in telemetry instruments emitted by the
// state metadata and resource trends collector for registration via
// telemetry.Catalogue.WithExtra.
func ExtraInstruments() []telemetry.Instrument {
	orgProjWS := []telemetry.Scope{
		telemetry.ScopeOrganization,
		telemetry.ScopeProject,
		telemetry.ScopeWorkspace,
	}
	wsOnly := []telemetry.Scope{telemetry.ScopeWorkspace}

	return []telemetry.Instrument{
		{
			Name:          MetricStateSerial,
			Description:   "Current Terraform state version serial per admitted workspace.",
			Kind:          telemetry.KindGauge,
			Unit:          "{serial}",
			AllowedScopes: wsOnly,
			Collector:     collectorName,
			Default:       telemetry.DefaultOptIn,
			Availability:  "All HCP Terraform editions (workspace read permission; current-state-version metadata only).",
			Sensitivity:   telemetry.SensitivityLow,
		},
		{
			Name:          MetricStateAge,
			Description:   "Elapsed seconds since the current Terraform state version was created.",
			Kind:          telemetry.KindGauge,
			Unit:          "s",
			AllowedScopes: wsOnly,
			Collector:     collectorName,
			Default:       telemetry.DefaultOptIn,
			Availability:  "All HCP Terraform editions (workspace read permission; current-state-version metadata only).",
			Sensitivity:   telemetry.SensitivityLow,
		},
		{
			Name:          MetricStateSize,
			Description:   "Size in bytes of the current Terraform state version.",
			Kind:          telemetry.KindGauge,
			Unit:          "By",
			AllowedScopes: orgProjWS,
			Collector:     collectorName,
			Default:       telemetry.DefaultOptIn,
			Availability:  "All HCP Terraform editions (workspace read permission; current-state-version metadata only).",
			Sensitivity:   telemetry.SensitivityLow,
		},
		{
			Name:          MetricStateResourceDelta,
			Description:   "Net managed resource count delta since the prior observation when both counts are known.",
			Kind:          telemetry.KindGauge,
			Unit:          "{resource}",
			AllowedScopes: orgProjWS,
			Collector:     collectorName,
			Default:       telemetry.DefaultOptIn,
			Availability:  "All HCP Terraform editions (omitted when resource count is null/unknown or serial resets).",
			Sensitivity:   telemetry.SensitivityLow,
		},
		{
			Name:          MetricStateResourceChanges,
			Description:   "Cumulative count of managed resource additions and removals inferred across state observations.",
			Kind:          telemetry.KindCounter,
			Unit:          "{resource}",
			AllowedScopes: orgProjWS,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           AttrDirection,
					Description:   "Direction of inferred resource count change.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: Directions,
					Required:      true,
				},
			},
			Collector:    collectorName,
			Default:      telemetry.DefaultOptIn,
			Availability: "All HCP Terraform editions (omitted when resource count is null/unknown or serial resets).",
			Sensitivity:  telemetry.SensitivityLow,
		},
		{
			Name:          MetricStateSerialResets,
			Description:   "Cumulative count of detected Terraform state serial resets (new serial < previous serial).",
			Kind:          telemetry.KindCounter,
			Unit:          "{reset}",
			AllowedScopes: orgProjWS,
			Collector:     collectorName,
			Default:       telemetry.DefaultOptIn,
			Availability:  "All HCP Terraform editions (workspace read permission; current-state-version metadata only).",
			Sensitivity:   telemetry.SensitivityLow,
		},
	}
}

// Config configures a state metadata and resource trends Collector.
type Config struct {
	// Writer receives published state gauge partitions and cumulative trend counters.
	Writer snapshot.Writer
	// Inventory supplies visible workspaces, organization identity, admission,
	// and fallback resource counts without triggering upstream inventory calls.
	Inventory inventory.Provider
	// Catalogue validates emitted telemetry observations. When nil, a default
	// catalogue extended with ExtraInstruments() is built.
	Catalogue *telemetry.Catalogue
	// Interval is the target polling interval recorded on snapshot partitions
	// (defaults to DefaultInterval = 30m).
	Interval time.Duration
	// InventoryMaxAge bounds how old an inventory.OrgInventory snapshot may be
	// before it is rejected as stale (defaults to DefaultInventoryMaxAge = 15m).
	InventoryMaxAge time.Duration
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

// WithJobInterval overrides the polling interval for the state metadata job.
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

// StateVersionMetadata holds strictly safe, allowlisted metadata from
// GET /api/v2/workspaces/{workspace_id}/current-state-version.
type StateVersionMetadata struct {
	ID                 string
	Serial             *int64
	CreatedAt          time.Time
	Status             string
	SizeBytes          *int64
	ResourcesProcessed *bool
	BillableRUMCount   *int
	TerraformVersion   string
}

// Clone returns a deep copy of m.
func (m StateVersionMetadata) Clone() StateVersionMetadata {
	out := m
	if m.Serial != nil {
		v := *m.Serial
		out.Serial = &v
	}
	if m.SizeBytes != nil {
		v := *m.SizeBytes
		out.SizeBytes = &v
	}
	if m.ResourcesProcessed != nil {
		v := *m.ResourcesProcessed
		out.ResourcesProcessed = &v
	}
	if m.BillableRUMCount != nil {
		v := *m.BillableRUMCount
		out.BillableRUMCount = &v
	}
	return out
}

// WorkspaceState captures the latest safe state metadata and resource change
// trend computed for a single workspace.
type WorkspaceState struct {
	WorkspaceID      string
	ProjectID        string
	HasState         bool
	Denied           bool
	AccessUnknown    bool
	Metadata         StateVersionMetadata
	ResourceCount    *int
	HasResourceDelta bool
	ResourceDelta    int
	ResourcesAdded   int
	ResourcesRemoved int
	SerialReset      bool
}

// Clone returns a deep copy of w.
func (w WorkspaceState) Clone() WorkspaceState {
	out := w
	out.Metadata = w.Metadata.Clone()
	if w.ResourceCount != nil {
		v := *w.ResourceCount
		out.ResourceCount = &v
	}
	return out
}

// OrgStateSnapshot is an immutable point-in-time snapshot of safe state
// metadata and resource change trends for an organization.
type OrgStateSnapshot struct {
	OrganizationName          string
	OrganizationID            string
	Host                      string
	CollectedAt               time.Time
	ManagedBreakdownAvailable bool
	Workspaces                map[string]WorkspaceState
	Admission                 telemetry.AdmissionResult
}

// Clone returns a deep copy of s so callers cannot mutate shared state.
func (s OrgStateSnapshot) Clone() OrgStateSnapshot {
	out := s
	if s.Workspaces != nil {
		out.Workspaces = make(map[string]WorkspaceState, len(s.Workspaces))
		for id, ws := range s.Workspaces {
			out.Workspaces[id] = ws.Clone()
		}
	}
	return out
}

// CopyWorkspaces returns a shallow-keyed deep-copied map of workspace states.
func (s OrgStateSnapshot) CopyWorkspaces() map[string]WorkspaceState {
	if s.Workspaces == nil {
		return nil
	}
	out := maps.Clone(s.Workspaces)
	for id, ws := range out {
		out[id] = ws.Clone()
	}
	return out
}

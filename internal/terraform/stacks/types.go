package stacks

import (
	"fmt"
	"time"

	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/telemetry/semconv"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
	"github.com/rknightion/hcp2otel/internal/terraform/schedule"
)

// DefaultInterval is the default polling interval for the opt-in Stacks
// collector, matching DESIGN.md's 30m detail stream cadence.
const DefaultInterval = 30 * time.Minute

// Canonical OTLP metric names exported by the Stacks collector via ExtraInstruments.
const (
	MetricStackCount                = semconv.TerraformStackCountName
	MetricStackDeploymentCount      = semconv.TerraformStackDeploymentCountName
	MetricStackDeploymentsCount     = semconv.TerraformStackDeploymentsCountName
	MetricStackDeploymentRunCount   = semconv.TerraformStackDeploymentRunCountName
	MetricStackPendingApprovalCount = semconv.TerraformStackDeploymentPendingApprovalCountName
	MetricStackFailedStepCount      = semconv.TerraformStackFailedStepCountName
	MetricStackDeploymentLatestAge  = semconv.TerraformStackDeploymentLatestAgeName
	MetricStackResourceCount        = semconv.TerraformStackResourceCountName
)

// Bounded enumeration values for stack deployment metrics.
var (
	StackDeploymentStatuses = []string{
		"pending",
		"pending_operator",
		"pre_deploying",
		"pre_deploying_pending_operator",
		"acquiring_lock",
		"pending_capacity",
		"deploying",
		"deploying_pending_operator",
		"succeeded",
		"failed",
		"canceled",
		"abandoned",
		telemetry.ValueUnknown,
	}

	StackDeploymentOutcomes = []string{
		"succeeded",
		"failed",
		"canceled",
		"abandoned",
		"in_progress",
		telemetry.ValueUnknown,
	}
)

// ExtraInstruments returns the bounded-cardinality telemetry instruments owned
// by the Stacks collector for registration via (*telemetry.Catalogue).WithExtra.
func ExtraInstruments() []telemetry.Instrument {
	orgAndProj := []telemetry.Scope{telemetry.ScopeOrganization, telemetry.ScopeProject}

	return []telemetry.Instrument{
		{
			Name:          MetricStackCount,
			Description:   semconv.TerraformStackCountDescription,
			Kind:          telemetry.KindGauge,
			Unit:          semconv.TerraformStackCountUnit,
			AllowedScopes: orgAndProj,
			Collector:     collectorName,
			Default:       telemetry.DefaultOptIn,
			Availability:  "HCP Terraform Standard or Plus/Enterprise with Stacks enabled (project read permission).",
			Sensitivity:   telemetry.SensitivityLow,
		},
		{
			Name:          MetricStackDeploymentCount,
			Description:   semconv.TerraformStackDeploymentCountDescription,
			Kind:          telemetry.KindGauge,
			Unit:          semconv.TerraformStackDeploymentCountUnit,
			AllowedScopes: orgAndProj,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           telemetry.AttrStatus,
					Description:   "Normalized Stack deployment run status.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: StackDeploymentStatuses,
					Required:      true,
				},
				{
					Key:           telemetry.AttrOutcome,
					Description:   "Coarse Stack deployment outcome classification.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: StackDeploymentOutcomes,
					Required:      true,
				},
			},
			Collector:    collectorName,
			Default:      telemetry.DefaultOptIn,
			Availability: "HCP Terraform Standard or Plus/Enterprise with Stacks enabled (project read permission).",
			Sensitivity:  telemetry.SensitivityLow,
		},
		{
			Name:          MetricStackFailedStepCount,
			Description:   semconv.TerraformStackFailedStepCountDescription,
			Kind:          telemetry.KindGauge,
			Unit:          semconv.TerraformStackFailedStepCountUnit,
			AllowedScopes: orgAndProj,
			Collector:     collectorName,
			Default:       telemetry.DefaultOptIn,
			Availability:  "HCP Terraform Standard or Plus/Enterprise with Stacks enabled (project read permission).",
			Sensitivity:   telemetry.SensitivityLow,
		},
		{
			Name:          MetricStackDeploymentLatestAge,
			Description:   semconv.TerraformStackDeploymentLatestAgeDescription,
			Kind:          telemetry.KindGauge,
			Unit:          semconv.TerraformStackDeploymentLatestAgeUnit,
			AllowedScopes: orgAndProj,
			Collector:     collectorName,
			Default:       telemetry.DefaultOptIn,
			Availability:  "HCP Terraform Standard or Plus/Enterprise with Stacks enabled (omitted when no deployments exist).",
			Sensitivity:   telemetry.SensitivityLow,
		},
		{
			Name:          MetricStackResourceCount,
			Description:   semconv.TerraformStackResourceCountDescription,
			Kind:          telemetry.KindGauge,
			Unit:          semconv.TerraformStackResourceCountUnit,
			AllowedScopes: orgAndProj,
			Collector:     collectorName,
			Default:       telemetry.DefaultOptIn,
			Availability:  "HCP Terraform Standard or Plus/Enterprise with Stacks enabled (null stack resource counts omitted as unknown).",
			Sensitivity:   telemetry.SensitivityLow,
		},
		{
			Name:          MetricStackDeploymentsCount,
			Description:   semconv.TerraformStackDeploymentsCountDescription,
			Kind:          telemetry.KindGauge,
			Unit:          semconv.TerraformStackDeploymentsCountUnit,
			AllowedScopes: orgAndProj,
			Collector:     collectorName,
			Default:       telemetry.DefaultOptIn,
			Availability:  "HCP Terraform Standard or Plus/Enterprise with Stacks deployments enabled (opt-in via IncludeDeployments).",
			Sensitivity:   telemetry.SensitivityLow,
		},
		{
			Name:          MetricStackDeploymentRunCount,
			Description:   semconv.TerraformStackDeploymentRunCountDescription,
			Kind:          telemetry.KindGauge,
			Unit:          semconv.TerraformStackDeploymentRunCountUnit,
			AllowedScopes: orgAndProj,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           telemetry.AttrStatus,
					Description:   "Normalized Stack deployment run status.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: StackDeploymentStatuses,
					Required:      true,
				},
			},
			Collector:    collectorName,
			Default:      telemetry.DefaultOptIn,
			Availability: "HCP Terraform Standard or Plus/Enterprise with Stacks deployments enabled (opt-in via IncludeDeployments).",
			Sensitivity:  telemetry.SensitivityLow,
		},
		{
			Name:          MetricStackPendingApprovalCount,
			Description:   semconv.TerraformStackDeploymentPendingApprovalCountDescription,
			Kind:          telemetry.KindGauge,
			Unit:          semconv.TerraformStackDeploymentPendingApprovalCountUnit,
			AllowedScopes: orgAndProj,
			Collector:     collectorName,
			Default:       telemetry.DefaultOptIn,
			Availability:  "HCP Terraform Standard or Plus/Enterprise with Stacks deployments enabled (opt-in via IncludeDeployments).",
			Sensitivity:   telemetry.SensitivityLow,
		},
	}
}

// ExtendCatalogue returns a validated Catalogue extending base (or
// telemetry.DefaultCatalogue() when base is nil) with any missing Stack
// instruments from ExtraInstruments.
func ExtendCatalogue(base *telemetry.Catalogue) (*telemetry.Catalogue, error) {
	if base == nil {
		base = telemetry.DefaultCatalogue()
	}
	var missing []telemetry.Instrument
	for _, inst := range ExtraInstruments() {
		if _, ok := base.Lookup(inst.Name); !ok {
			missing = append(missing, inst)
		}
	}
	if len(missing) == 0 {
		return base, nil
	}
	return base.WithExtra(missing...)
}

var defaultStacksCatalogue = mustBuildDefaultCatalogue()

func mustBuildDefaultCatalogue() *telemetry.Catalogue {
	cat, err := telemetry.DefaultCatalogue().WithExtra(ExtraInstruments()...)
	if err != nil {
		panic(fmt.Sprintf("stacks: invalid extra instruments: %v", err))
	}
	return cat
}

// Config configures a Stacks Collector.
type Config struct {
	// Writer receives published Stacks gauge partitions and failure coverage.
	Writer snapshot.Writer
	// Inventory optionally supplies cached organization IDs and capabilities
	// without issuing a separate /api/v2/organizations/{org} read when present.
	Inventory inventory.Provider
	// Catalogue validates emitted telemetry observations (defaults to
	// telemetry.DefaultCatalogue() extended with ExtraInstruments()).
	Catalogue *telemetry.Catalogue
	// Interval is the target polling interval recorded on snapshot partitions
	// (defaults to DefaultInterval = 30m).
	Interval time.Duration
	// CapabilityRecheckInterval controls how long denied reads stay suspended
	// in the scheduler (defaults to scheduler.DefaultCapabilityRecheckInterval = 1h).
	CapabilityRecheckInterval time.Duration
	// PageSize optionally sets page[size] (1..100) on paginated list queries.
	// Zero lets the upstream server or fixture default apply.
	PageSize int
	// IncludeDeployments enables opt-in collection of
	// /api/v2/stacks/{stack_id}/stack-deployments and
	// /api/v2/stacks/{stack_id}/stack-deployments/{deployment}/stack-deployment-runs.
	// Defaults to false to preserve existing base collector behavior.
	IncludeDeployments bool
	// Clock supplies current UTC time when Collect is called directly (defaults to time.Now).
	Clock func() time.Time
}

// OrgStacksSummary summarizes the safe metadata collected for an organization's
// Stacks in a single scan.
type OrgStacksSummary struct {
	OrganizationName         string
	OrganizationID           string
	Host                     string
	CollectedAt              time.Time
	StackCount               int
	DeploymentCount          int
	FailedStepCount          int
	LatestDeploymentAt       time.Time
	AvailableResourceTotal   *int
	DirectDeploymentCount    *int
	DirectDeploymentRunCount *int
	PendingApprovalCount     *int
	Coverage                 snapshot.Coverage
}

// Clone returns a deep copy of s.
func (s OrgStacksSummary) Clone() OrgStacksSummary {
	out := s
	if s.AvailableResourceTotal != nil {
		v := *s.AvailableResourceTotal
		out.AvailableResourceTotal = &v
	}
	if s.DirectDeploymentCount != nil {
		v := *s.DirectDeploymentCount
		out.DirectDeploymentCount = &v
	}
	if s.DirectDeploymentRunCount != nil {
		v := *s.DirectDeploymentRunCount
		out.DirectDeploymentRunCount = &v
	}
	if s.PendingApprovalCount != nil {
		v := *s.PendingApprovalCount
		out.PendingApprovalCount = &v
	}
	return out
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

package stacks

import (
	"fmt"
	"time"

	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
)

// DefaultInterval is the default polling interval for the opt-in Stacks
// collector, matching DESIGN.md's 30m detail stream cadence.
const DefaultInterval = 30 * time.Minute

// Canonical OTLP metric names exported by the Stacks collector via ExtraInstruments.
const (
	MetricStackCount                = "hcp.terraform.stack.count"
	MetricStackDeploymentCount      = "hcp.terraform.stack.deployment.count"
	MetricStackDeploymentsCount     = "hcp.terraform.stack.deployments.count"
	MetricStackDeploymentRunCount   = "hcp.terraform.stack.deployment.run.count"
	MetricStackPendingApprovalCount = "hcp.terraform.stack.deployment.pending_approval.count"
	MetricStackFailedStepCount      = "hcp.terraform.stack.failed_step.count"
	MetricStackDeploymentLatestAge  = "hcp.terraform.stack.deployment.latest.age"
	MetricStackResourceCount        = "hcp.terraform.stack.resource.count"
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
			Description:   "Number of visible HCP Terraform Stacks.",
			Kind:          telemetry.KindGauge,
			Unit:          "{stack}",
			AllowedScopes: orgAndProj,
			Collector:     collectorName,
			Default:       telemetry.DefaultOptIn,
			Availability:  "HCP Terraform Standard or Plus/Enterprise with Stacks enabled (project read permission).",
			Sensitivity:   telemetry.SensitivityLow,
		},
		{
			Name:          MetricStackDeploymentCount,
			Description:   "Number of HCP Terraform Stack deployment runs by status and outcome.",
			Kind:          telemetry.KindGauge,
			Unit:          "{deployment}",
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
			Description:   "Number of failed HCP Terraform Stack deployment steps across visible deployment runs.",
			Kind:          telemetry.KindGauge,
			Unit:          "{step}",
			AllowedScopes: orgAndProj,
			Collector:     collectorName,
			Default:       telemetry.DefaultOptIn,
			Availability:  "HCP Terraform Standard or Plus/Enterprise with Stacks enabled (project read permission).",
			Sensitivity:   telemetry.SensitivityLow,
		},
		{
			Name:          MetricStackDeploymentLatestAge,
			Description:   "Elapsed seconds since the most recent observed HCP Terraform Stack deployment activity.",
			Kind:          telemetry.KindGauge,
			Unit:          "s",
			AllowedScopes: orgAndProj,
			Collector:     collectorName,
			Default:       telemetry.DefaultOptIn,
			Availability:  "HCP Terraform Standard or Plus/Enterprise with Stacks enabled (omitted when no deployments exist).",
			Sensitivity:   telemetry.SensitivityLow,
		},
		{
			Name:          MetricStackResourceCount,
			Description:   "Total managed resources reported across HCP Terraform Stacks (null/unknown totals omitted).",
			Kind:          telemetry.KindGauge,
			Unit:          "{resource}",
			AllowedScopes: orgAndProj,
			Collector:     collectorName,
			Default:       telemetry.DefaultOptIn,
			Availability:  "HCP Terraform Standard or Plus/Enterprise with Stacks enabled (null stack resource counts omitted as unknown).",
			Sensitivity:   telemetry.SensitivityLow,
		},
		{
			Name:          MetricStackDeploymentsCount,
			Description:   "Number of configured HCP Terraform Stack deployments.",
			Kind:          telemetry.KindGauge,
			Unit:          "{deployment}",
			AllowedScopes: orgAndProj,
			Collector:     collectorName,
			Default:       telemetry.DefaultOptIn,
			Availability:  "HCP Terraform Standard or Plus/Enterprise with Stacks deployments enabled (opt-in via IncludeDeployments).",
			Sensitivity:   telemetry.SensitivityLow,
		},
		{
			Name:          MetricStackDeploymentRunCount,
			Description:   "Number of HCP Terraform Stack deployment runs by bounded status enum.",
			Kind:          telemetry.KindGauge,
			Unit:          "{run}",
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
			Description:   "Number of HCP Terraform Stack deployment runs awaiting operator approval.",
			Kind:          telemetry.KindGauge,
			Unit:          "{approval}",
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

// JobOption customizes the scheduler.Job returned by Collector.Job.
type JobOption func(*jobOptions)

type jobOptions struct {
	interval                  time.Duration
	timeout                   time.Duration
	maxJitter                 time.Duration
	capabilityRecheckInterval time.Duration
}

// WithJobInterval overrides the polling interval for the Stacks job.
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

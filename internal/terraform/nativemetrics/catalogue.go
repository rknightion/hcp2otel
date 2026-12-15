package nativemetrics

import (
	"fmt"
	"slices"
	"strings"
	"sync"

	dto "github.com/prometheus/client_model/go"

	"github.com/rknightion/hcp2otel/internal/telemetry"
)

// CollectorName is the canonical snapshot collector name for HCP native metrics.
const CollectorName = "native_metrics"

// Canonical OTLP metric names exported by ExtraInstruments().
const (
	MetricNativeAgentCount                     = "hcp.terraform.native.agent.count"
	MetricNativeWorkspaceCurrentRunStatusCount = "hcp.terraform.native.workspace.current_run_status.count"
	MetricNativeRunTransitions                 = "hcp.terraform.native.run.transitions"
	MetricNativeRunCompleted                   = "hcp.terraform.native.run.completed"
	MetricNativeRunConcurrent                  = "hcp.terraform.native.run.concurrent"
	MetricNativeWorkspaceManagedResources      = "hcp.terraform.native.workspace.managed_resources"
	MetricNativeStacksBillableResources        = "hcp.terraform.native.stacks.billable_resources"
	MetricNativeVCSIngressRequests             = "hcp.terraform.native.vcs.ingress.requests"
	MetricNativeVCSEgressRequests              = "hcp.terraform.native.vcs.egress.requests"
	MetricNativeTeamTokenAgeCount              = "hcp.terraform.native.team_token.age.count" //nolint:gosec // metric instrument name, not a credential
	MetricNativeProjectCount                   = "hcp.terraform.native.project.count"
	MetricNativeFamiliesUnmatched              = "hcp.terraform.native.families.unmatched"
)

// Additional bounded attribute keys specific to native metrics instruments.
const (
	AttrVCSProvider = "vcs_provider"
	AttrAgeBucket   = "age_bucket"
)

// Bounded enumeration values for native-metrics-only dimensions.
var (
	WorkspaceRunStatuses = []string{
		"pending",
		"queued",
		"plan_queued",
		"planning",
		"cost_estimating",
		"policy_checking",
		"awaiting_confirmation",
		"confirmed",
		"apply_queued",
		"applying",
		"applied",
		"planned_and_finished",
		"planned_and_saved",
		"errored",
		"canceled",
		"discarded",
		"policy_soft_failed",
		telemetry.ValueUnknown,
	}

	VCSProviders = []string{
		"github",
		"github_enterprise",
		"gitlab",
		"gitlab_hosted",
		"gitlab_enterprise",
		"bitbucket",
		"bitbucket_server",
		"azure_devops",
		"azure_devops_server",
		telemetry.ValueUnknown,
	}

	TeamTokenAgeBuckets = []string{
		"0-30d",
		"30-90d",
		"90d+",
		telemetry.ValueUnknown,
	}
)

// FamilySpec describes one allowlisted upstream Prometheus metric family from
// /telemetry/hcpt/{organization_id}/metrics, its overlap relationship with core
// API collectors, and its target OTLP instrument.
type FamilySpec struct {
	// SourceName is the exact Prometheus metric family name in HCP native metrics.
	SourceName string
	// InstrumentName is the canonical OTLP instrument name in ExtraInstruments().
	InstrumentName string
	// ExpectedType is the expected Prometheus exposition metric type.
	ExpectedType dto.MetricType
	// Overlapping reports whether this family overlaps with an existing API collector.
	Overlapping bool
	// APICollector names the primary API collector stream that takes precedence
	// when Overlapping is true and OverlapPolicy is OverlapPreferAPI.
	APICollector string
	// AllowedSourceLabels lists the exact Prometheus label keys retained during
	// normalization; all other non-forbidden labels are dropped. A label that
	// the instrument has no dimension for (such as workspace_id on run counters)
	// still keeps its source series apart, so counter deltas are computed per
	// source series and then summed into the bounded instrument series.
	AllowedSourceLabels []string
	// Canonical names the primary spec whose normalization this spec shares. It
	// is set only on specs for a documented family name that maps onto an
	// instrument another spec already serves.
	Canonical string
}

// canonicalSource is the source name that selects the normalization branch.
func (s FamilySpec) canonicalSource() string {
	if s.Canonical != "" {
		return s.Canonical
	}
	return s.SourceName
}

// labelRenames maps the label keys HashiCorp documents onto the keys the
// normalizer uses. A rename applies only when the source key is not itself an
// allowed label for the family.
var labelRenames = map[string]string{
	"vcs.provider": "vcs_provider",
	"project_id":   "project",
	"workspace_id": "workspace",
	"run_status":   "status",
}

// knownUnmappedFamilies are documented terraform_ families that are
// deliberately not mapped (per-workspace series or histograms with no bounded
// instrument). They are not a rename signal, so they are not counted as unmatched.
var knownUnmappedFamilies = map[string]struct{}{
	"terraform_workspace_current_run_status":              {},
	"terraform_vcs_egress_request_duration_seconds":       {},
	"terraform_vcs_webhook_exists_check_duration_seconds": {},
	"terraform_vcs_webhook_exists_check_total":            {},
}

// unmatchedFamilyPrefix limits the unmatched count to HCP Terraform families so
// runtime metrics served on the same endpoint stay out of it.
const unmatchedFamilyPrefix = "terraform_"

var allowedFamilySpecs = []FamilySpec{
	{
		SourceName:          "terraform_tfc_agents",
		InstrumentName:      MetricNativeAgentCount,
		ExpectedType:        dto.MetricType_GAUGE,
		Overlapping:         true,
		APICollector:        "agents",
		AllowedSourceLabels: []string{"organization_id", "agent_pool_id", "status"},
	},
	{
		SourceName:          "terraform_workspace_current_run_status_count",
		InstrumentName:      MetricNativeWorkspaceCurrentRunStatusCount,
		ExpectedType:        dto.MetricType_GAUGE,
		Overlapping:         true,
		APICollector:        "inventory",
		AllowedSourceLabels: []string{"organization_id", "project", "status"},
	},
	{
		SourceName:          "terraform_run_transitions_total",
		InstrumentName:      MetricNativeRunTransitions,
		ExpectedType:        dto.MetricType_COUNTER,
		Overlapping:         false,
		AllowedSourceLabels: []string{"organization_id", "phase"},
	},
	{
		SourceName:          "terraform_runs_completed_total",
		InstrumentName:      MetricNativeRunCompleted,
		ExpectedType:        dto.MetricType_COUNTER,
		Overlapping:         true,
		APICollector:        "runs",
		AllowedSourceLabels: []string{"organization_id", "status"},
	},
	{
		SourceName:          "terraform_concurrent_remote_run_count",
		InstrumentName:      MetricNativeRunConcurrent,
		ExpectedType:        dto.MetricType_GAUGE,
		Overlapping:         false,
		AllowedSourceLabels: []string{"organization_id", "project"},
	},
	{
		SourceName:          "terraform_workspace_managed_resources",
		InstrumentName:      MetricNativeWorkspaceManagedResources,
		ExpectedType:        dto.MetricType_GAUGE,
		Overlapping:         true,
		APICollector:        "inventory",
		AllowedSourceLabels: []string{"organization_id", "project", "workspace"},
	},
	{
		SourceName:          "terraform_stacks_billable_resources",
		InstrumentName:      MetricNativeStacksBillableResources,
		ExpectedType:        dto.MetricType_GAUGE,
		Overlapping:         false,
		AllowedSourceLabels: []string{"organization_id"},
	},
	{
		SourceName:          "terraform_vcs_ingress_request_total",
		InstrumentName:      MetricNativeVCSIngressRequests,
		ExpectedType:        dto.MetricType_COUNTER,
		Overlapping:         false,
		AllowedSourceLabels: []string{"organization_id", "project", "workspace", "vcs_provider", "status"},
	},
	{
		SourceName:          "terraform_vcs_egress_request_total",
		InstrumentName:      MetricNativeVCSEgressRequests,
		ExpectedType:        dto.MetricType_COUNTER,
		Overlapping:         false,
		AllowedSourceLabels: []string{"organization_id", "project", "workspace", "vcs_provider", "status"},
	},
	{
		SourceName:          "terraform_team_token_age_count",
		InstrumentName:      MetricNativeTeamTokenAgeCount,
		ExpectedType:        dto.MetricType_GAUGE,
		Overlapping:         false,
		AllowedSourceLabels: []string{"organization_id", "age_bucket"},
	},
	{
		SourceName:          "terraform_projects",
		InstrumentName:      MetricNativeProjectCount,
		ExpectedType:        dto.MetricType_GAUGE,
		Overlapping:         false,
		AllowedSourceLabels: []string{"organization_id"},
	},
}

// documentedFamilySpecs accept the family names and label sets on HashiCorp's
// Organization metrics page
// (https://developer.hashicorp.com/terraform/cloud-docs/users-teams-organizations/organizations/metrics).
// Each feeds an instrument an allowlisted spec above already serves, so no
// published metric name changes. The older names stay accepted. Where the page
// lists a per-workspace label the instrument has no dimension for
// (workspace_id on run counters), series are summed into the bounded series.
var documentedFamilySpecs = []FamilySpec{
	{
		SourceName:          "terraform_run_phase_transitions_total",
		Canonical:           "terraform_run_transitions_total",
		InstrumentName:      MetricNativeRunTransitions,
		ExpectedType:        dto.MetricType_COUNTER,
		AllowedSourceLabels: []string{"organization_id", "workspace_id", "phase"},
	},
	{
		SourceName:          "terraform_run_status_total",
		Canonical:           "terraform_runs_completed_total",
		InstrumentName:      MetricNativeRunCompleted,
		ExpectedType:        dto.MetricType_COUNTER,
		Overlapping:         true,
		APICollector:        "runs",
		AllowedSourceLabels: []string{"organization_id", "workspace_id", "status"},
	},
	{
		SourceName:          "terraform_concurrent_remote_runs",
		Canonical:           "terraform_concurrent_remote_run_count",
		InstrumentName:      MetricNativeRunConcurrent,
		ExpectedType:        dto.MetricType_GAUGE,
		AllowedSourceLabels: []string{"organization_id", "project"},
	},
	{
		SourceName:          "terraform_workspace_resources",
		Canonical:           "terraform_workspace_managed_resources",
		InstrumentName:      MetricNativeWorkspaceManagedResources,
		ExpectedType:        dto.MetricType_GAUGE,
		Overlapping:         true,
		APICollector:        "inventory",
		AllowedSourceLabels: []string{"organization_id", "project", "workspace"},
	},
	{
		SourceName:          "terraform_organization_team_token_age_days",
		Canonical:           "terraform_team_token_age_count",
		InstrumentName:      MetricNativeTeamTokenAgeCount,
		ExpectedType:        dto.MetricType_GAUGE,
		AllowedSourceLabels: []string{"organization_id", "age_bucket"},
	},
}

// everyFamilySpec lists the primary and documented specs.
var everyFamilySpec = slices.Concat(allowedFamilySpecs, documentedFamilySpecs)

var familySpecBySource = func() map[string]FamilySpec {
	m := make(map[string]FamilySpec, len(everyFamilySpec))
	for _, spec := range everyFamilySpec {
		m[spec.SourceName] = spec
	}
	return m
}()

// AllowedFamilies returns a copy of the primary allowlisted HCP Terraform
// native metric family specifications in canonical order. Documented-name
// specs that feed the same instruments are reachable through LookupFamily.
func AllowedFamilies() []FamilySpec {
	out := make([]FamilySpec, len(allowedFamilySpecs))
	for i, spec := range allowedFamilySpecs {
		spec.AllowedSourceLabels = slices.Clone(spec.AllowedSourceLabels)
		out[i] = spec
	}
	return out
}

// LookupFamily returns the FamilySpec for an upstream Prometheus metric family name.
func LookupFamily(sourceName string) (FamilySpec, bool) {
	spec, ok := familySpecBySource[sourceName]
	if !ok {
		return FamilySpec{}, false
	}
	spec.AllowedSourceLabels = slices.Clone(spec.AllowedSourceLabels)
	return spec, true
}

// ExtraInstruments returns the bounded telemetry.Instrument definitions for all
// allowlisted HCP Terraform native metrics so callers can register them via
// telemetry.DefaultCatalogue().WithExtra(nativemetrics.ExtraInstruments()...).
func ExtraInstruments() []telemetry.Instrument {
	orgOnly := []telemetry.Scope{telemetry.ScopeOrganization}
	orgProj := []telemetry.Scope{telemetry.ScopeOrganization, telemetry.ScopeProject}
	orgProjWS := []telemetry.Scope{telemetry.ScopeOrganization, telemetry.ScopeProject, telemetry.ScopeWorkspace}

	return []telemetry.Instrument{
		{
			Name:          MetricNativeProjectCount,
			Description:   "Native HCP Terraform metric: number of projects in the organisation.",
			Kind:          telemetry.KindGauge,
			Unit:          "{project}",
			AllowedScopes: orgOnly,
			Collector:     CollectorName,
			Default:       telemetry.DefaultOptIn,
			Availability:  "Standard or Premium with HCP native metrics bearer token.",
			Sensitivity:   telemetry.SensitivityLow,
		},
		{
			Name:          MetricNativeFamiliesUnmatched,
			Description:   "Number of terraform_ metric families in the last native metrics scrape that no mapping recognises. A non-zero value after a steady zero means upstream renamed or added a family.",
			Kind:          telemetry.KindGauge,
			Unit:          "{family}",
			AllowedScopes: orgOnly,
			Collector:     CollectorName,
			Default:       telemetry.DefaultOptIn,
			Availability:  "Standard or Premium with HCP native metrics bearer token.",
			Sensitivity:   telemetry.SensitivityLow,
		},
		{
			Name:          MetricNativeAgentCount,
			Description:   "Native HCP Terraform metric: number of agents by pool and status (used when API agents partition is unavailable or native overlap emission is enabled).",
			Kind:          telemetry.KindGauge,
			Unit:          "{agent}",
			AllowedScopes: orgOnly,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:              telemetry.AttrPool,
					Description:      "Agent pool identifier.",
					Kind:             telemetry.DimensionBoundedEntity,
					CardinalityClass: telemetry.CardinalityAgentPool,
					Required:         true,
				},
				{
					Key:           telemetry.AttrStatus,
					Description:   "Reported agent status.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: telemetry.AgentStatuses,
					Required:      true,
				},
			},
			Collector:    CollectorName,
			Default:      telemetry.DefaultOptIn,
			Availability: "Standard or Premium with HCP native metrics bearer token.",
			Sensitivity:  telemetry.SensitivityLow,
		},
		{
			Name:          MetricNativeWorkspaceCurrentRunStatusCount,
			Description:   "Native HCP Terraform metric: number of workspaces grouped by current run status (used when API inventory partition is unavailable or native overlap emission is enabled).",
			Kind:          telemetry.KindGauge,
			Unit:          "{workspace}",
			AllowedScopes: orgProj,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           telemetry.AttrStatus,
					Description:   "Current workspace run status.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: WorkspaceRunStatuses,
					Required:      true,
				},
			},
			Collector:    CollectorName,
			Default:      telemetry.DefaultOptIn,
			Availability: "Standard or Premium with HCP native metrics bearer token.",
			Sensitivity:  telemetry.SensitivityLow,
		},
		{
			Name:          MetricNativeRunTransitions,
			Description:   "Native HCP Terraform metric: cumulative count of run transitions into each execution phase.",
			Kind:          telemetry.KindCounter,
			Unit:          "{transition}",
			AllowedScopes: orgOnly,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           telemetry.AttrPhase,
					Description:   "Terraform run execution phase entered.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: telemetry.ActiveRunPhases,
					Required:      true,
				},
			},
			Collector:    CollectorName,
			Default:      telemetry.DefaultOptIn,
			Availability: "Standard or Premium with HCP native metrics bearer token.",
			Sensitivity:  telemetry.SensitivityLow,
		},
		{
			Name:          MetricNativeRunCompleted,
			Description:   "Native HCP Terraform metric: cumulative count of completed runs by final status (used when API runs partition is unavailable or native overlap emission is enabled).",
			Kind:          telemetry.KindCounter,
			Unit:          "{run}",
			AllowedScopes: orgOnly,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           telemetry.AttrStatus,
					Description:   "Final completed run status.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: telemetry.RunOutcomes,
					Required:      true,
				},
			},
			Collector:    CollectorName,
			Default:      telemetry.DefaultOptIn,
			Availability: "Standard or Premium with HCP native metrics bearer token.",
			Sensitivity:  telemetry.SensitivityLow,
		},
		{
			Name:          MetricNativeRunConcurrent,
			Description:   "Native HCP Terraform metric: number of concurrent remote runs.",
			Kind:          telemetry.KindGauge,
			Unit:          "{run}",
			AllowedScopes: orgProj,
			Collector:     CollectorName,
			Default:       telemetry.DefaultOptIn,
			Availability:  "Standard or Premium with HCP native metrics bearer token.",
			Sensitivity:   telemetry.SensitivityLow,
		},
		{
			Name:          MetricNativeWorkspaceManagedResources,
			Description:   "Native HCP Terraform metric: current number of managed resources per workspace (used when API inventory partition is unavailable or native overlap emission is enabled).",
			Kind:          telemetry.KindGauge,
			Unit:          "{resource}",
			AllowedScopes: orgProjWS,
			Collector:     CollectorName,
			Default:       telemetry.DefaultOptIn,
			Availability:  "Standard or Premium with HCP native metrics bearer token.",
			Sensitivity:   telemetry.SensitivityLow,
		},
		{
			Name:          MetricNativeStacksBillableResources,
			Description:   "Native HCP Terraform metric: number of billable resources under management across Stacks in the organisation.",
			Kind:          telemetry.KindGauge,
			Unit:          "{resource}",
			AllowedScopes: orgOnly,
			Collector:     CollectorName,
			Default:       telemetry.DefaultOptIn,
			Availability:  "Standard or Premium with HCP native metrics bearer token.",
			Sensitivity:   telemetry.SensitivityLow,
		},
		{
			Name:          MetricNativeVCSIngressRequests,
			Description:   "Native HCP Terraform metric: cumulative count of webhook requests from VCS providers to HCP Terraform.",
			Kind:          telemetry.KindCounter,
			Unit:          "{request}",
			AllowedScopes: orgProjWS,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           AttrVCSProvider,
					Description:   "Bounded VCS provider type.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: VCSProviders,
					Required:      true,
				},
				{
					Key:           telemetry.AttrStatusClass,
					Description:   "Bounded HTTP response status class.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: telemetry.StatusClasses,
					Required:      true,
				},
			},
			Collector:    CollectorName,
			Default:      telemetry.DefaultOptIn,
			Availability: "Standard or Premium with HCP native metrics bearer token.",
			Sensitivity:  telemetry.SensitivityLow,
		},
		{
			Name:          MetricNativeVCSEgressRequests,
			Description:   "Native HCP Terraform metric: cumulative count of requests from HCP Terraform to VCS providers.",
			Kind:          telemetry.KindCounter,
			Unit:          "{request}",
			AllowedScopes: orgProjWS,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           AttrVCSProvider,
					Description:   "Bounded VCS provider type.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: VCSProviders,
					Required:      true,
				},
				{
					Key:           telemetry.AttrStatusClass,
					Description:   "Bounded HTTP response status class.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: telemetry.StatusClasses,
					Required:      true,
				},
			},
			Collector:    CollectorName,
			Default:      telemetry.DefaultOptIn,
			Availability: "Standard or Premium with HCP native metrics bearer token.",
			Sensitivity:  telemetry.SensitivityLow,
		},
		{
			Name:          MetricNativeTeamTokenAgeCount,
			Description:   "Native HCP Terraform metric: number of team tokens grouped by age bucket (age does not indicate token expiry).",
			Kind:          telemetry.KindGauge,
			Unit:          "{token}",
			AllowedScopes: orgOnly,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           AttrAgeBucket,
					Description:   "Team token age bucket.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: TeamTokenAgeBuckets,
					Required:      true,
				},
			},
			Collector:    CollectorName,
			Default:      telemetry.DefaultOptIn,
			Availability: "Standard or Premium with HCP native metrics bearer token.",
			Sensitivity:  telemetry.SensitivityMedium,
		},
	}
}

var (
	defaultExtraCatalogueOnce sync.Once
	defaultExtraCatalogue     *telemetry.Catalogue
	defaultExtraCatalogueErr  error
)

// DefaultCatalogueWithExtra returns telemetry.DefaultCatalogue() extended with
// ExtraInstruments().
func DefaultCatalogueWithExtra() (*telemetry.Catalogue, error) {
	defaultExtraCatalogueOnce.Do(func() {
		defaultExtraCatalogue, defaultExtraCatalogueErr = telemetry.DefaultCatalogue().WithExtra(ExtraInstruments()...)
	})
	return defaultExtraCatalogue, defaultExtraCatalogueErr
}

func normalizeEnum(allowed []string, raw string) string {
	spec := telemetry.DimensionSpec{
		Kind:          telemetry.DimensionEnum,
		AllowedValues: allowed,
	}
	return spec.Normalize(raw)
}

// normalizeTeamTokenAgeBucket folds the documented token age buckets (0-30,
// 30-60, 60-90, 90-180, 180-365, 365+ days) and the older bucket names onto
// the bounded TeamTokenAgeBuckets values.
func normalizeTeamTokenAgeBucket(raw string) string {
	switch strings.TrimSuffix(strings.ToLower(strings.TrimSpace(raw)), "d") {
	case "0-30":
		return "0-30d"
	case "30-60", "60-90", "30-90":
		return "30-90d"
	case "90-180", "180-365", "365+", "90+":
		return "90d+"
	}
	return normalizeEnum(TeamTokenAgeBuckets, raw)
}

func normalizeStatusClass(raw string) string {
	trimmed := strings.ToLower(strings.TrimSpace(raw))
	switch trimmed {
	case "429":
		return "429"
	case "2xx", "3xx", "4xx", "5xx", "error":
		return trimmed
	}
	if len(trimmed) == 3 && trimmed[1] >= '0' && trimmed[1] <= '9' && trimmed[2] >= '0' && trimmed[2] <= '9' {
		switch trimmed[0] {
		case '2':
			return "2xx"
		case '3':
			return "3xx"
		case '4':
			return "4xx"
		case '5':
			return "5xx"
		}
	}
	return telemetry.ValueUnknown
}

func validateSupportedCatalogue(cat *telemetry.Catalogue) error {
	if cat == nil {
		return fmt.Errorf("%w: catalogue must not be nil", telemetry.ErrInvalidInstrument)
	}
	for _, spec := range everyFamilySpec {
		if _, ok := cat.Lookup(spec.InstrumentName); !ok {
			return fmt.Errorf("%w: catalogue missing native metrics instrument %q (register ExtraInstruments)", telemetry.ErrUnknownInstrument, spec.InstrumentName)
		}
	}
	return nil
}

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
	// normalization; all other non-forbidden labels are dropped.
	AllowedSourceLabels []string
}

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
}

var familySpecBySource = func() map[string]FamilySpec {
	m := make(map[string]FamilySpec, len(allowedFamilySpecs))
	for _, spec := range allowedFamilySpecs {
		m[spec.SourceName] = spec
	}
	return m
}()

// AllowedFamilies returns a copy of the allowlisted HCP Terraform native metric
// family specifications in canonical order.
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
	for _, spec := range allowedFamilySpecs {
		if _, ok := cat.Lookup(spec.InstrumentName); !ok {
			return fmt.Errorf("%w: catalogue missing native metrics instrument %q (register ExtraInstruments)", telemetry.ErrUnknownInstrument, spec.InstrumentName)
		}
	}
	return nil
}

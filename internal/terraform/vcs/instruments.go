package vcs

import (
	"slices"

	"github.com/rknightion/hcp2otel/internal/telemetry"
)

// CollectorName is the canonical collector stream name for VCS health.
const CollectorName = "vcs"

// Canonical OTLP metric names exported by ExtraInstruments.
const (
	MetricVCSEventCount                 = "hcp.terraform.vcs.event.count"
	MetricOAuthClientCount              = "hcp.terraform.oauth_client.count"
	MetricOAuthClientAffectedWorkspaces = "hcp.terraform.oauth_client.affected_workspaces.count"
	MetricGitHubAppInstallationCount    = "hcp.terraform.github_app.installation.count"
)

// Bounded dimension attribute keys for VCS instruments.
const (
	AttrEventLevel         = "level"
	AttrSuggestedAction    = "suggested_action"
	AttrServiceProvider    = "service_provider"
	AttrOrganizationScoped = "organization_scoped"
	AttrInstallationType   = "installation_type"
	AttrHealthStatus       = "health_status"
)

// Bounded enumeration values for VCS dimensions. Every slice includes
// telemetry.ValueUnknown ("unknown") as a safe fallback.
var (
	EventLevels = []string{
		"info",
		"warning",
		"error",
		telemetry.ValueUnknown,
	}

	SuggestedActions = []string{
		"none",
		"reauthorize",
		"reconnect",
		"check_permissions",
		"action_required",
		telemetry.ValueUnknown,
	}

	ServiceProviders = []string{
		"github",
		"github_enterprise",
		"gitlab_hosted",
		"gitlab_community_edition",
		"gitlab_enterprise_edition",
		"bitbucket_hosted",
		"bitbucket_server",
		"bitbucket_data_center",
		"ado_services",
		"ado_server",
		telemetry.ValueUnknown,
	}

	BoolStrings = []string{
		"true",
		"false",
		telemetry.ValueUnknown,
	}

	InstallationTypes = []string{
		"organization",
		"user",
		telemetry.ValueUnknown,
	}

	GitHubAppHealthStatuses = []string{
		"connected",
		"disconnected",
		"suspended",
		telemetry.ValueUnknown,
	}
)

// ExtraInstruments returns the validated VCS, OAuth client, and GitHub App
// health instruments for registration with telemetry.Catalogue.WithExtra.
func ExtraInstruments() []telemetry.Instrument {
	orgOnly := []telemetry.Scope{telemetry.ScopeOrganization}
	raw := []telemetry.Instrument{
		{
			Name:          MetricVCSEventCount,
			Description:   "Number of visible organization VCS integration events grouped by severity level and bounded suggested action category.",
			Kind:          telemetry.KindGauge,
			Unit:          "{event}",
			AllowedScopes: orgOnly,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           AttrEventLevel,
					Description:   "Bounded VCS event severity level.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: slices.Clone(EventLevels),
					Required:      true,
				},
				{
					Key:           AttrSuggestedAction,
					Description:   "Bounded suggested remediation category (free-text messages and URLs are never emitted).",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: slices.Clone(SuggestedActions),
					Required:      true,
				},
			},
			Collector:    CollectorName,
			Default:      telemetry.DefaultOptIn,
			Availability: "All HCP Terraform editions (organization VCS event read permission; free-text message redacted).",
			Sensitivity:  telemetry.SensitivityLow,
		},
		{
			Name:          MetricOAuthClientCount,
			Description:   "Number of configured organization VCS OAuth clients grouped by service provider and organization-scoped posture.",
			Kind:          telemetry.KindGauge,
			Unit:          "{client}",
			AllowedScopes: orgOnly,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           AttrServiceProvider,
					Description:   "Bounded VCS OAuth service provider enum.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: slices.Clone(ServiceProviders),
					Required:      true,
				},
				{
					Key:           AttrOrganizationScoped,
					Description:   "Whether the OAuth client is scoped to the whole organization.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: slices.Clone(BoolStrings),
					Required:      true,
				},
			},
			Collector:    CollectorName,
			Default:      telemetry.DefaultOptIn,
			Availability: "All HCP Terraform editions (OAuth client read permission; secrets, keys, URLs, and names redacted).",
			Sensitivity:  telemetry.SensitivityLow,
		},
		{
			Name:          MetricOAuthClientAffectedWorkspaces,
			Description:   "Total affected workspaces reported across visible organization VCS OAuth clients by service provider and scope.",
			Kind:          telemetry.KindGauge,
			Unit:          "{workspace}",
			AllowedScopes: orgOnly,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           AttrServiceProvider,
					Description:   "Bounded VCS OAuth service provider enum.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: slices.Clone(ServiceProviders),
					Required:      true,
				},
				{
					Key:           AttrOrganizationScoped,
					Description:   "Whether the OAuth client is scoped to the whole organization.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: slices.Clone(BoolStrings),
					Required:      true,
				},
			},
			Collector:    CollectorName,
			Default:      telemetry.DefaultOptIn,
			Availability: "All HCP Terraform editions (OAuth client read permission; omitted when affected-workspaces-count is absent or access is denied).",
			Sensitivity:  telemetry.SensitivityLow,
		},
		{
			Name:          MetricGitHubAppInstallationCount,
			Description:   "Number of organization GitHub App installations grouped by installation type and bounded connection health status.",
			Kind:          telemetry.KindGauge,
			Unit:          "{installation}",
			AllowedScopes: orgOnly,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           AttrInstallationType,
					Description:   "Bounded GitHub App installation target type.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: slices.Clone(InstallationTypes),
					Required:      true,
				},
				{
					Key:           AttrHealthStatus,
					Description:   "Bounded GitHub App installation health status derived from disconnected and suspended flags.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: slices.Clone(GitHubAppHealthStatuses),
					Required:      true,
				},
			},
			Collector:    CollectorName,
			Default:      telemetry.DefaultOptIn,
			Availability: "All HCP Terraform editions (organization read permission; names, URLs, and installation IDs redacted).",
			Sensitivity:  telemetry.SensitivityLow,
		},
	}

	out := make([]telemetry.Instrument, len(raw))
	for i, inst := range raw {
		out[i] = inst.Clone()
	}
	return out
}

// ExtendCatalogue returns a new validated Catalogue extending base with ExtraInstruments.
// If base is nil, telemetry.DefaultCatalogue() is used.
func ExtendCatalogue(base *telemetry.Catalogue) (*telemetry.Catalogue, error) {
	if base == nil {
		base = telemetry.DefaultCatalogue()
	}
	return base.WithExtra(ExtraInstruments()...)
}

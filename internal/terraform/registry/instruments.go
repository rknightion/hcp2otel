package registry

import (
	"slices"
	"time"

	"github.com/rknightion/hcp2otel/internal/telemetry"
)

const (
	// DefaultInterval is the default polling interval for registry and dependency adoption scans.
	DefaultInterval = 30 * time.Minute

	// OTLP metric names exported by ExtraInstruments.
	MetricVersionCount            = "hcp.terraform.version.count"
	MetricRegistryCount           = "hcp.terraform.registry.count"
	MetricDependencyCount         = "hcp.terraform.dependency.count"
	MetricDependencyOutdatedCount = "hcp.terraform.dependency.outdated.count"

	// Bounded dimension attribute keys.
	AttrDependencyKind = "dependency_kind"
	AttrSourceType     = "source_type"
	AttrVersionStatus  = "version_status"

	// Bounded dependency_kind values.
	KindTerraform = "terraform"
	KindModule    = "module"
	KindProvider  = "provider"

	// Bounded source_type values.
	SourcePrivate = "private"
	SourcePublic  = "public"
	SourceUnknown = telemetry.ValueUnknown

	// Bounded version_status values.
	StatusCurrent     = "current"
	StatusOutdated    = "outdated"
	StatusPrerelease  = "prerelease"
	StatusUnavailable = "unavailable"
	StatusUnknown     = telemetry.ValueUnknown
)

var (
	// DependencyKinds enumerates all bounded dependency categories.
	DependencyKinds = []string{KindTerraform, KindModule, KindProvider, telemetry.ValueUnknown}
	// RegistryDependencyKinds enumerates bounded package kinds in the private/public registry.
	RegistryDependencyKinds = []string{KindModule, KindProvider, telemetry.ValueUnknown}
	// SourceTypes enumerates bounded registry source classifications.
	SourceTypes = []string{SourcePrivate, SourcePublic, telemetry.ValueUnknown}
	// VersionStatuses enumerates bounded SemVer adoption classifications.
	VersionStatuses = []string{StatusCurrent, StatusOutdated, StatusPrerelease, StatusUnavailable, telemetry.ValueUnknown}
)

// ExtraInstruments returns the opt-in registry and dependency adoption metrics
// to register via telemetry.Catalogue.WithExtra.
func ExtraInstruments() []telemetry.Instrument {
	orgOnly := []telemetry.Scope{telemetry.ScopeOrganization}
	raw := []telemetry.Instrument{
		{
			Name:          MetricVersionCount,
			Description:   "Number of visible HCP Terraform workspaces grouped by bounded Terraform version adoption status.",
			Kind:          telemetry.KindGauge,
			Unit:          "{workspace}",
			AllowedScopes: orgOnly,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           AttrVersionStatus,
					Description:   "Bounded Terraform version comparison status against the latest comparable stable release.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: slices.Clone(VersionStatuses),
					Required:      true,
				},
			},
			Collector:    "registry",
			Default:      telemetry.DefaultOptIn,
			Availability: "All HCP Terraform editions (from workspace inventory; opt-in per organization).",
			Sensitivity:  telemetry.SensitivityLow,
		},
		{
			Name:          MetricRegistryCount,
			Description:   "Number of modules and providers registered in the organization's Terraform registry.",
			Kind:          telemetry.KindGauge,
			Unit:          "{entry}",
			AllowedScopes: orgOnly,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           AttrDependencyKind,
					Description:   "Registered package kind (module or provider).",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: slices.Clone(RegistryDependencyKinds),
					Required:      true,
				},
				{
					Key:           AttrSourceType,
					Description:   "Bounded registry source visibility (private, public, or unknown).",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: slices.Clone(SourceTypes),
					Required:      true,
				},
			},
			Collector:    "registry",
			Default:      telemetry.DefaultOptIn,
			Availability: "All HCP Terraform editions (organization registry read permission; opt-in per organization).",
			Sensitivity:  telemetry.SensitivityLow,
		},
		{
			Name:          MetricDependencyCount,
			Description:   "Number of deduplicated workspace dependency adoptions grouped by kind, source type, and version status.",
			Kind:          telemetry.KindGauge,
			Unit:          "{dependency}",
			AllowedScopes: orgOnly,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           AttrDependencyKind,
					Description:   "Dependency kind (terraform, module, or provider).",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: slices.Clone(DependencyKinds),
					Required:      true,
				},
				{
					Key:           AttrSourceType,
					Description:   "Bounded source classification (private, public, or unknown).",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: slices.Clone(SourceTypes),
					Required:      true,
				},
				{
					Key:           AttrVersionStatus,
					Description:   "Bounded SemVer comparison status (current, outdated, prerelease, unavailable, or unknown).",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: slices.Clone(VersionStatuses),
					Required:      true,
				},
			},
			Collector:    "registry",
			Default:      telemetry.DefaultOptIn,
			Availability: "HCP Terraform Explorer and private registry metadata (opt-in per organization).",
			Sensitivity:  telemetry.SensitivityLow,
		},
		{
			Name:          MetricDependencyOutdatedCount,
			Description:   "Number of deduplicated dependencies confirmed outdated where both current and latest comparable stable SemVer releases exist.",
			Kind:          telemetry.KindGauge,
			Unit:          "{dependency}",
			AllowedScopes: orgOnly,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           AttrDependencyKind,
					Description:   "Dependency kind (terraform, module, or provider).",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: slices.Clone(DependencyKinds),
					Required:      true,
				},
				{
					Key:           AttrSourceType,
					Description:   "Bounded source classification (private, public, or unknown).",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: slices.Clone(SourceTypes),
					Required:      true,
				},
			},
			Collector:    "registry",
			Default:      telemetry.DefaultOptIn,
			Availability: "HCP Terraform Explorer and private registry metadata (opt-in per organization).",
			Sensitivity:  telemetry.SensitivityLow,
		},
	}

	out := make([]telemetry.Instrument, len(raw))
	for i, inst := range raw {
		out[i] = inst.Clone()
	}
	return out
}

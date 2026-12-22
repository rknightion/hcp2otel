package registry

import (
	"slices"
	"time"

	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/telemetry/semconv"
)

const (
	// DefaultInterval is the default polling interval for registry and dependency adoption scans.
	DefaultInterval = 30 * time.Minute

	// OTLP metric names exported by ExtraInstruments.
	MetricVersionCount            = semconv.TerraformVersionCountName
	MetricRegistryCount           = semconv.TerraformRegistryCountName
	MetricDependencyCount         = semconv.TerraformDependencyCountName
	MetricDependencyOutdatedCount = semconv.TerraformDependencyOutdatedCountName
	MetricModuleWorkspaceCount    = semconv.TerraformModuleWorkspaceCountName
	MetricModuleLatestVersionInfo = semconv.TerraformModuleLatestVersionInfoName
	MetricModuleAdoptionCount     = semconv.TerraformModuleAdoptionCountName

	// Bounded dimension attribute keys.
	AttrDependencyKind = string(semconv.DependencyKindKey)
	AttrSourceType     = string(semconv.SourceTypeKey)
	AttrVersionStatus  = string(semconv.VersionStatusKey)
	AttrModule         = string(semconv.ModuleKey)
	AttrModuleVersion  = string(semconv.ModuleVersionKey)
	AttrAdoption       = string(semconv.AdoptionKey)

	// Bounded dependency_kind values.
	KindTerraform = "terraform"
	KindModule    = "module"
	KindProvider  = "provider"

	// Bounded source_type values.
	SourcePrivate     = "private"
	SourcePublic      = "public"
	SourceUnknown     = telemetry.ValueUnknown
	SourceNonRegistry = "non_registry"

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

// ExtraInstruments returns the default module usage gauges and the opt-in
// registry and dependency adoption metrics.
func ExtraInstruments() []telemetry.Instrument {
	orgOnly := []telemetry.Scope{telemetry.ScopeOrganization}
	pair := []telemetry.DimensionSpec{
		{Key: AttrModule, Description: "Registry coordinate, non_registry or other.", Kind: telemetry.DimensionBoundedEntity, CardinalityClass: telemetry.CardinalityModulePair, Required: true},
		{Key: AttrModuleVersion, Description: "Exact semantic version, unknown or other.", Kind: telemetry.DimensionBoundedEntity, CardinalityClass: telemetry.CardinalityModulePair, Required: true},
	}
	raw := []telemetry.Instrument{
		{
			Name:          MetricModuleWorkspaceCount,
			Description:   semconv.TerraformModuleWorkspaceCountDescription,
			Kind:          telemetry.KindGauge,
			Unit:          semconv.TerraformModuleWorkspaceCountUnit,
			AllowedScopes: []telemetry.Scope{telemetry.ScopeOrganization, telemetry.ScopeProject},
			Dimensions: append(slices.Clone(pair),
				telemetry.DimensionSpec{Key: AttrSourceType, Description: "Module source category.", Kind: telemetry.DimensionEnum, AllowedValues: append(slices.Clone(SourceTypes), SourceNonRegistry), Required: true},
				telemetry.DimensionSpec{Key: AttrVersionStatus, Description: "Comparison with the latest known stable version.", Kind: telemetry.DimensionEnum, AllowedValues: slices.Clone(VersionStatuses), Required: true}),
			Collector:    ModuleCollectorName,
			Default:      telemetry.DefaultEnabled,
			Availability: "Explorer modules access. Project counts require a matching workspace in inventory.",
			Sensitivity:  telemetry.SensitivityMedium,
		},
		{
			Name:          MetricModuleLatestVersionInfo,
			Description:   semconv.TerraformModuleLatestVersionInfoDescription,
			Kind:          telemetry.KindGauge,
			Unit:          semconv.TerraformModuleLatestVersionInfoUnit,
			AllowedScopes: orgOnly,
			Dimensions:    pair,
			Collector:     ModuleCollectorName,
			Default:       telemetry.DefaultEnabled,
			Availability:  "Explorer modules access and a known stable private registry version.",
			Sensitivity:   telemetry.SensitivityMedium,
		},
		{
			Name:          MetricModuleAdoptionCount,
			Description:   semconv.TerraformModuleAdoptionCountDescription,
			Kind:          telemetry.KindGauge,
			Unit:          semconv.TerraformModuleAdoptionCountUnit,
			AllowedScopes: []telemetry.Scope{telemetry.ScopeOrganization, telemetry.ScopeProject},
			Dimensions: []telemetry.DimensionSpec{
				{Key: AttrModule, Description: "Private registry coordinate with at least one admitted module and version pair.", Kind: telemetry.DimensionBoundedEntity, CardinalityClass: telemetry.CardinalityModulePair, Required: true},
				{Key: AttrAdoption, Description: "Whether all uses are on the latest stable version.", Kind: telemetry.DimensionEnum, AllowedValues: []string{"latest", "other", telemetry.ValueUnknown}, Required: true},
			},
			Collector:    ModuleCollectorName,
			Default:      telemetry.DefaultEnabled,
			Availability: "Explorer modules access, a known private latest stable version and complete workspace and project joins.",
			Sensitivity:  telemetry.SensitivityMedium,
		},
		{
			Name:          MetricVersionCount,
			Description:   semconv.TerraformVersionCountDescription,
			Kind:          telemetry.KindGauge,
			Unit:          semconv.TerraformVersionCountUnit,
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
			Description:   semconv.TerraformRegistryCountDescription,
			Kind:          telemetry.KindGauge,
			Unit:          semconv.TerraformRegistryCountUnit,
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
			Description:   semconv.TerraformDependencyCountDescription,
			Kind:          telemetry.KindGauge,
			Unit:          semconv.TerraformDependencyCountUnit,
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
			Description:   semconv.TerraformDependencyOutdatedCountDescription,
			Kind:          telemetry.KindGauge,
			Unit:          semconv.TerraformDependencyOutdatedCountUnit,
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

package rundetail

import (
	"fmt"

	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/telemetry/semconv"
)

const (
	productName   = "terraform"
	collectorName = "run_details"
	streamName    = "run_details"
)

// Canonical OTLP metric names exported by the rundetail collector.
const (
	MetricPlanCount                   = semconv.TerraformPlanCountName
	MetricPlanResourceChanges         = semconv.TerraformPlanResourceChangesName
	MetricPlanDuration                = semconv.TerraformPlanDurationName
	MetricApplyCount                  = semconv.TerraformApplyCountName
	MetricApplyResourceChanges        = semconv.TerraformApplyResourceChangesName
	MetricApplyDuration               = semconv.TerraformApplyDurationName
	MetricConfigVersionCount          = semconv.TerraformConfigurationVersionCountName
	MetricConfigVersionUploadFailures = semconv.TerraformConfigurationVersionUploadFailuresName
)

// Extra bounded dimension keys used by rundetail instruments.
const (
	AttrChangeType    = string(semconv.ChangeTypeKey)
	AttrHasChanges    = string(semconv.HasChangesKey)
	AttrSource        = string(semconv.SourceKey)
	AttrFailureReason = string(semconv.FailureReasonKey)
)

// Bounded enumeration sets for rundetail dimensions. Every slice includes
// telemetry.ValueUnknown as the mandatory safe fallback.
var (
	PlanStatuses = []string{
		"pending",
		"queued",
		"managed_queued",
		"running",
		"finished",
		"errored",
		"canceled",
		"unreachable",
		telemetry.ValueUnknown,
	}

	PlanDurationStatuses = []string{
		"finished",
		"errored",
		"canceled",
		"unreachable",
		telemetry.ValueUnknown,
	}

	ApplyStatuses = []string{
		"pending",
		"queued",
		"managed_queued",
		"running",
		"finished",
		"errored",
		"canceled",
		"unreachable",
		telemetry.ValueUnknown,
	}

	ApplyDurationStatuses = []string{
		"finished",
		"errored",
		"canceled",
		"unreachable",
		telemetry.ValueUnknown,
	}

	DetailDurationPhases = []string{
		"queue",
		"execution",
		"total",
		telemetry.ValueUnknown,
	}

	BoolStrings = []string{
		"true",
		"false",
		telemetry.ValueUnknown,
	}

	ResourceChangeTypes = []string{
		"addition",
		"change",
		"destruction",
		"import",
		telemetry.ValueUnknown,
	}

	ConfigVersionSources = []string{
		"tfe-api",
		"tfe-ui",
		"tfe-configuration-version",
		"github",
		"gitlab",
		"bitbucket",
		"ado",
		"terraform",
		telemetry.ValueUnknown,
	}

	ConfigVersionStatuses = []string{
		"pending",
		"fetching",
		"uploaded",
		"archived",
		"errored",
		telemetry.ValueUnknown,
	}

	UploadFailureReasons = []string{
		"vcs_fetch_failed",
		"upload_timeout",
		"archive_invalid",
		"permission_denied",
		"not_found",
		"storage_error",
		telemetry.ValueUnknown,
	}
)

// ExtraInstruments returns the validated low-cardinality telemetry instruments
// owned by the rundetail collector. Callers should extend the base telemetry
// catalogue with ExtendCatalogue before creating a snapshot.Store.
func ExtraInstruments() []telemetry.Instrument {
	orgProjWS := []telemetry.Scope{
		telemetry.ScopeOrganization,
		telemetry.ScopeProject,
		telemetry.ScopeWorkspace,
	}
	orgOnly := []telemetry.Scope{telemetry.ScopeOrganization}

	return []telemetry.Instrument{
		{
			Name:          MetricPlanCount,
			Description:   semconv.TerraformPlanCountDescription,
			Kind:          telemetry.KindCounter,
			Unit:          semconv.TerraformPlanCountUnit,
			AllowedScopes: orgProjWS,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           telemetry.AttrStatus,
					Description:   "Normalized HCP Terraform plan status.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: PlanStatuses,
					Required:      true,
				},
				{
					Key:           AttrHasChanges,
					Description:   "Whether the plan reported infrastructure or output changes.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: BoolStrings,
					Required:      true,
				},
			},
			Collector:    collectorName,
			Default:      telemetry.DefaultEnabled,
			Availability: "All HCP Terraform editions (workspace read permission; on-change enrichment).",
			Sensitivity:  telemetry.SensitivityLow,
		},
		{
			Name:          MetricPlanResourceChanges,
			Description:   semconv.TerraformPlanResourceChangesDescription,
			Kind:          telemetry.KindCounter,
			Unit:          semconv.TerraformPlanResourceChangesUnit,
			AllowedScopes: orgProjWS,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           AttrChangeType,
					Description:   "Planned resource operation category.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: ResourceChangeTypes,
					Required:      true,
				},
			},
			Collector:    collectorName,
			Default:      telemetry.DefaultEnabled,
			Availability: "All HCP Terraform editions (workspace read permission; omitted when counts are null/absent).",
			Sensitivity:  telemetry.SensitivityLow,
		},
		{
			Name:          MetricPlanDuration,
			Description:   semconv.TerraformPlanDurationDescription,
			Kind:          telemetry.KindHistogram,
			Unit:          semconv.TerraformPlanDurationUnit,
			AllowedScopes: orgOnly,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           telemetry.AttrPhase,
					Description:   "Measured plan phase.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: DetailDurationPhases,
					Required:      true,
				},
				{
					Key:           telemetry.AttrStatus,
					Description:   "Terminal plan status.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: PlanDurationStatuses,
					Required:      true,
				},
			},
			Buckets:      telemetry.DefaultRunDurationBuckets,
			Collector:    collectorName,
			Default:      telemetry.DefaultEnabled,
			Availability: "All HCP Terraform editions (computed only from ordered source timestamps; organization scope).",
			Sensitivity:  telemetry.SensitivityLow,
		},
		{
			Name:          MetricApplyCount,
			Description:   semconv.TerraformApplyCountDescription,
			Kind:          telemetry.KindCounter,
			Unit:          semconv.TerraformApplyCountUnit,
			AllowedScopes: orgProjWS,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           telemetry.AttrStatus,
					Description:   "Normalized HCP Terraform apply status.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: ApplyStatuses,
					Required:      true,
				},
			},
			Collector:    collectorName,
			Default:      telemetry.DefaultEnabled,
			Availability: "All HCP Terraform editions (workspace read permission; on-change enrichment).",
			Sensitivity:  telemetry.SensitivityLow,
		},
		{
			Name:          MetricApplyResourceChanges,
			Description:   semconv.TerraformApplyResourceChangesDescription,
			Kind:          telemetry.KindCounter,
			Unit:          semconv.TerraformApplyResourceChangesUnit,
			AllowedScopes: orgProjWS,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           AttrChangeType,
					Description:   "Applied resource operation category.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: ResourceChangeTypes,
					Required:      true,
				},
			},
			Collector:    collectorName,
			Default:      telemetry.DefaultEnabled,
			Availability: "All HCP Terraform editions (workspace read permission; omitted when counts are null/absent).",
			Sensitivity:  telemetry.SensitivityLow,
		},
		{
			Name:          MetricApplyDuration,
			Description:   semconv.TerraformApplyDurationDescription,
			Kind:          telemetry.KindHistogram,
			Unit:          semconv.TerraformApplyDurationUnit,
			AllowedScopes: orgOnly,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           telemetry.AttrPhase,
					Description:   "Measured apply phase.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: DetailDurationPhases,
					Required:      true,
				},
				{
					Key:           telemetry.AttrStatus,
					Description:   "Terminal apply status.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: ApplyDurationStatuses,
					Required:      true,
				},
			},
			Buckets:      telemetry.DefaultRunDurationBuckets,
			Collector:    collectorName,
			Default:      telemetry.DefaultEnabled,
			Availability: "All HCP Terraform editions (computed only from ordered source timestamps; organization scope).",
			Sensitivity:  telemetry.SensitivityLow,
		},
		{
			Name:          MetricConfigVersionCount,
			Description:   semconv.TerraformConfigurationVersionCountDescription,
			Kind:          telemetry.KindCounter,
			Unit:          semconv.TerraformConfigurationVersionCountUnit,
			AllowedScopes: orgProjWS,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           AttrSource,
					Description:   "Bounded configuration version origin source.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: ConfigVersionSources,
					Required:      true,
				},
				{
					Key:           telemetry.AttrStatus,
					Description:   "Normalized configuration version status.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: ConfigVersionStatuses,
					Required:      true,
				},
			},
			Collector:    collectorName,
			Default:      telemetry.DefaultEnabled,
			Availability: "All HCP Terraform editions (workspace read permission; on-change enrichment).",
			Sensitivity:  telemetry.SensitivityLow,
		},
		{
			Name:          MetricConfigVersionUploadFailures,
			Description:   semconv.TerraformConfigurationVersionUploadFailuresDescription,
			Kind:          telemetry.KindCounter,
			Unit:          semconv.TerraformConfigurationVersionUploadFailuresUnit,
			AllowedScopes: orgProjWS,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           AttrSource,
					Description:   "Bounded configuration version origin source.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: ConfigVersionSources,
					Required:      true,
				},
				{
					Key:           AttrFailureReason,
					Description:   "Bounded upload or fetch failure reason classification (never raw error text).",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: UploadFailureReasons,
					Required:      true,
				},
			},
			Collector:    collectorName,
			Default:      telemetry.DefaultEnabled,
			Availability: "All HCP Terraform editions (workspace read permission; on-change enrichment).",
			Sensitivity:  telemetry.SensitivityLow,
		},
	}
}

// ExtendCatalogue extends base (or telemetry.DefaultCatalogue() when nil) with
// ExtraInstruments(), validating that all instruments and Prometheus mappings
// are collision-free. If base already includes all rundetail instruments, it is
// returned as-is.
func ExtendCatalogue(base *telemetry.Catalogue) (*telemetry.Catalogue, error) {
	if base == nil {
		base = telemetry.DefaultCatalogue()
	}
	extra := ExtraInstruments()
	missing := make([]telemetry.Instrument, 0, len(extra))
	for _, inst := range extra {
		if _, ok := base.Lookup(inst.Name); !ok {
			missing = append(missing, inst)
		}
	}
	if len(missing) == 0 {
		return base, nil
	}
	cat, err := base.WithExtra(missing...)
	if err != nil {
		return nil, fmt.Errorf("rundetail: extend telemetry catalogue: %w", err)
	}
	return cat, nil
}

package policy

import (
	"slices"

	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/telemetry/semconv"
)

// ExtraInstruments returns the bounded opt-in telemetry instruments for policy
// sets, policy evaluations, overrides, run-task stages, and run-task results.
func ExtraInstruments() []telemetry.Instrument {
	orgOnly := []telemetry.Scope{telemetry.ScopeOrganization}
	orgProjWS := []telemetry.Scope{telemetry.ScopeOrganization, telemetry.ScopeProject, telemetry.ScopeWorkspace}

	return []telemetry.Instrument{
		{
			Name:          MetricPolicySetCount,
			Description:   semconv.TerraformPolicySetCountDescription,
			Kind:          telemetry.KindGauge,
			Unit:          semconv.TerraformPolicySetCountUnit,
			AllowedScopes: orgOnly,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           AttrKind,
					Description:   "Policy framework kind.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: slices.Clone(PolicyKinds),
					Required:      true,
				},
				{
					Key:           AttrPolicyScope,
					Description:   "Policy set attachment scope.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: slices.Clone(PolicySetScopes),
					Required:      true,
				},
			},
			Collector:    "policy",
			Default:      telemetry.DefaultOptIn,
			Availability: "Standard or Premium (organization read permission).",
			Sensitivity:  telemetry.SensitivityLow,
		},
		{
			Name:          MetricPolicySetPostureCount,
			Description:   semconv.TerraformPolicySetPostureCountDescription,
			Kind:          telemetry.KindGauge,
			Unit:          semconv.TerraformPolicySetPostureCountUnit,
			AllowedScopes: orgOnly,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           AttrKind,
					Description:   "Policy framework kind.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: slices.Clone(PolicyKinds),
					Required:      true,
				},
				{
					Key:           AttrOverridable,
					Description:   "Whether soft-mandatory failures in the policy set can be overridden.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: slices.Clone(BoolStrings),
					Required:      true,
				},
				{
					Key:           AttrGlobal,
					Description:   "Whether the policy set applies globally across the organization.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: slices.Clone(BoolStrings),
					Required:      true,
				},
			},
			Collector:    "policy",
			Default:      telemetry.DefaultOptIn,
			Availability: "Standard or Premium (organization read permission).",
			Sensitivity:  telemetry.SensitivityLow,
		},
		{
			Name:          MetricPolicyEvaluationCount,
			Description:   semconv.TerraformPolicyEvaluationCountDescription,
			Kind:          telemetry.KindCounter,
			Unit:          semconv.TerraformPolicyEvaluationCountUnit,
			AllowedScopes: orgProjWS,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           AttrPolicyKind,
					Description:   "Policy framework kind.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: slices.Clone(PolicyKinds),
					Required:      true,
				},
				{
					Key:           AttrStage,
					Description:   "Run lifecycle stage where the evaluation executed.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: slices.Clone(TaskStageNames),
					Required:      true,
				},
				{
					Key:           telemetry.AttrResult,
					Description:   "Policy evaluation result.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: slices.Clone(telemetry.PolicyResults),
					Required:      true,
				},
			},
			Collector:    "policy",
			Default:      telemetry.DefaultOptIn,
			Availability: "Standard or Premium (run read permission).",
			Sensitivity:  telemetry.SensitivityLow,
		},
		{
			Name:          MetricPolicySetOutcomeCount,
			Description:   semconv.TerraformPolicySetOutcomeCountDescription,
			Kind:          telemetry.KindCounter,
			Unit:          semconv.TerraformPolicySetOutcomeCountUnit,
			AllowedScopes: orgProjWS,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           telemetry.AttrEnforcement,
					Description:   "Policy set outcome enforcement level.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: slices.Clone(telemetry.PolicyEnforcements),
					Required:      true,
				},
				{
					Key:           telemetry.AttrResult,
					Description:   "Policy set outcome evaluation result.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: slices.Clone(telemetry.PolicyResults),
					Required:      true,
				},
				{
					Key:           AttrOverridable,
					Description:   "Whether the policy set permits overrides.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: slices.Clone(BoolStrings),
					Required:      true,
				},
			},
			Collector:    "policy",
			Default:      telemetry.DefaultOptIn,
			Availability: "Standard or Premium (run read permission).",
			Sensitivity:  telemetry.SensitivityLow,
		},
		{
			Name:          MetricPolicyOverrideCount,
			Description:   semconv.TerraformPolicyOverrideCountDescription,
			Kind:          telemetry.KindCounter,
			Unit:          semconv.TerraformPolicyOverrideCountUnit,
			AllowedScopes: orgProjWS,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           AttrPolicyKind,
					Description:   "Policy framework kind.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: slices.Clone(PolicyKinds),
					Required:      true,
				},
			},
			Collector:    "policy",
			Default:      telemetry.DefaultOptIn,
			Availability: "Free (limited), Standard or Premium (run read permission).",
			Sensitivity:  telemetry.SensitivityLow,
		},
		{
			Name:          MetricTaskStageCount,
			Description:   semconv.TerraformTaskStageCountDescription,
			Kind:          telemetry.KindCounter,
			Unit:          semconv.TerraformTaskStageCountUnit,
			AllowedScopes: orgProjWS,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           AttrStage,
					Description:   "Run task lifecycle stage.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: slices.Clone(TaskStageNames),
					Required:      true,
				},
				{
					Key:           telemetry.AttrStatus,
					Description:   "Terminal task stage status.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: slices.Clone(TaskStatuses),
					Required:      true,
				},
			},
			Collector:    "policy",
			Default:      telemetry.DefaultOptIn,
			Availability: "Standard or Premium (run read permission).",
			Sensitivity:  telemetry.SensitivityLow,
		},
		{
			Name:          MetricTaskResultCount,
			Description:   semconv.TerraformTaskResultCountDescription,
			Kind:          telemetry.KindCounter,
			Unit:          semconv.TerraformTaskResultCountUnit,
			AllowedScopes: orgProjWS,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           AttrStage,
					Description:   "Run task lifecycle stage.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: slices.Clone(TaskStageNames),
					Required:      true,
				},
				{
					Key:           telemetry.AttrEnforcement,
					Description:   "Run task enforcement level.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: slices.Clone(TaskEnforcements),
					Required:      true,
				},
				{
					Key:           telemetry.AttrStatus,
					Description:   "Terminal task result status.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: slices.Clone(TaskStatuses),
					Required:      true,
				},
			},
			Collector:    "policy",
			Default:      telemetry.DefaultOptIn,
			Availability: "Standard or Premium (run read permission).",
			Sensitivity:  telemetry.SensitivityLow,
		},
		{
			Name:          MetricTaskResultOutcomeCount,
			Description:   semconv.TerraformTaskResultOutcomeCountDescription,
			Kind:          telemetry.KindCounter,
			Unit:          semconv.TerraformTaskResultOutcomeCountUnit,
			AllowedScopes: orgProjWS,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           AttrStage,
					Description:   "Run task lifecycle stage.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: slices.Clone(TaskStageNames),
					Required:      true,
				},
				{
					Key:           telemetry.AttrEnforcement,
					Description:   "Run task enforcement level.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: slices.Clone(TaskEnforcements),
					Required:      true,
				},
				{
					Key:           telemetry.AttrStatus,
					Description:   "Parent task result status.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: slices.Clone(TaskStatuses),
					Required:      true,
				},
			},
			Collector:    "policy",
			Default:      telemetry.DefaultOptIn,
			Availability: "Standard or Premium (run read permission).",
			Sensitivity:  telemetry.SensitivityLow,
		},
	}
}

// ExtendCatalogue returns a new validated Catalogue extending base (or
// telemetry.DefaultCatalogue() when base is nil) with ExtraInstruments().
// Instruments already present in base are not added twice.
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
	return base.WithExtra(missing...)
}

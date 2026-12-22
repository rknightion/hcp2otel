package subscription

import (
	"fmt"
	"slices"
	"time"

	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/telemetry/semconv"
)

const (
	productName = "terraform"

	// CollectorName is the canonical snapshot collector name for organization
	// subscription ceilings and feature-set entitlements.
	CollectorName = "subscription"

	// DefaultInterval is the default polling interval for subscription and
	// feature-set metadata scans.
	DefaultInterval = 1 * time.Hour
)

// Canonical OTLP metric names exported by ExtraInstruments.
const (
	MetricSubscriptionCeiling         = semconv.TerraformSubscriptionCeilingName
	MetricSubscriptionFeature         = semconv.TerraformSubscriptionFeatureEnabledName
	MetricSubscriptionStatus          = semconv.TerraformSubscriptionStatusName
	MetricSubscriptionExpiryRemaining = semconv.TerraformSubscriptionExpiryRemainingName
	MetricSubscriptionExpiryTimestamp = semconv.TerraformSubscriptionExpiryTimestampName
)

// Bounded dimension attribute keys for subscription instruments.
const (
	AttrCeiling = string(semconv.CeilingKey)
	AttrFeature = string(semconv.FeatureKey)
)

// Bounded ceiling enum values covering allowlisted /subscriptions/{id} and
// /organizations/{organization_name}/feature-sets numeric limits.
const (
	CeilingAgents                   = "agents"
	CeilingRuns                     = "runs"
	CeilingContractManagedResources = "contract_managed_resources"
	CeilingRUMAlertThreshold        = "rum_alert_threshold"
	CeilingContractApply            = "contract_apply"
	CeilingContractUser             = "contract_user"
	CeilingDefaultAgents            = "default_agents"
	CeilingDefaultRuns              = "default_runs"
	CeilingPolicy                   = "policy"
	CeilingPolicySet                = "policy_set"
	CeilingRunTask                  = "run_task"
	CeilingUser                     = "user"
)

// Bounded feature entitlement enum values from /feature-sets.
const (
	FeatureAssessments         = "assessments"
	FeatureAuditLogging        = "audit_logging"
	FeatureCostEstimation      = "cost_estimation"
	FeatureHYOK                = "hyok"
	FeaturePolicyEnforcement   = "policy_enforcement"
	FeatureRecoverableItems    = "recoverable_items"
	FeatureRunTasks            = "run_tasks"
	FeatureSentinel            = "sentinel"
	FeatureSSO                 = "sso"
	FeatureStacks              = "stacks"
	FeatureTeams               = "teams"
	FeatureFreeTier            = "free_tier"
	FeatureManagedResourcePlan = "managed_resource_plan"
)

// Bounded subscription status enum values.
const (
	StatusActive      = "active"
	StatusInactive    = "inactive"
	StatusExpired     = "expired"
	StatusUnavailable = "unavailable"
	StatusDenied      = "denied"
)

// Bounded enumeration slices used by catalogue validation.
var (
	CeilingKinds = []string{
		CeilingAgents,
		CeilingRuns,
		CeilingContractManagedResources,
		CeilingRUMAlertThreshold,
		CeilingContractApply,
		CeilingContractUser,
		CeilingDefaultAgents,
		CeilingDefaultRuns,
		CeilingPolicy,
		CeilingPolicySet,
		CeilingRunTask,
		CeilingUser,
		telemetry.ValueUnknown,
	}

	FeatureNames = []string{
		FeatureAssessments,
		FeatureAuditLogging,
		FeatureCostEstimation,
		FeatureHYOK,
		FeaturePolicyEnforcement,
		FeatureRecoverableItems,
		FeatureRunTasks,
		FeatureSentinel,
		FeatureSSO,
		FeatureStacks,
		FeatureTeams,
		FeatureFreeTier,
		FeatureManagedResourcePlan,
		telemetry.ValueUnknown,
	}

	SubscriptionStatuses = []string{
		StatusActive,
		StatusInactive,
		StatusExpired,
		StatusUnavailable,
		StatusDenied,
		telemetry.ValueUnknown,
	}
)

// ExtraInstruments returns the validated organization-scoped subscription and
// feature-set instruments for registration via (*telemetry.Catalogue).WithExtra.
func ExtraInstruments() []telemetry.Instrument {
	orgOnly := []telemetry.Scope{telemetry.ScopeOrganization}

	defs := []telemetry.Instrument{
		{
			Name:          MetricSubscriptionCeiling,
			Description:   semconv.TerraformSubscriptionCeilingDescription,
			Kind:          telemetry.KindGauge,
			Unit:          semconv.TerraformSubscriptionCeilingUnit,
			AllowedScopes: orgOnly,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           AttrCeiling,
					Description:   "Bounded subscription or feature-set ceiling identifier.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: slices.Clone(CeilingKinds),
					Required:      true,
				},
			},
			Collector:    CollectorName,
			Default:      telemetry.DefaultOptIn,
			Availability: "HCP Terraform feature-sets (organization read) and subscriptions (organization admin/owner); null or denied ceilings omitted without zero fabrication.",
			Sensitivity:  telemetry.SensitivityLow,
		},
		{
			Name:          MetricSubscriptionFeature,
			Description:   semconv.TerraformSubscriptionFeatureEnabledDescription,
			Kind:          telemetry.KindGauge,
			Unit:          semconv.TerraformSubscriptionFeatureEnabledUnit,
			AllowedScopes: orgOnly,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           AttrFeature,
					Description:   "Bounded HCP Terraform feature entitlement or tier flag.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: slices.Clone(FeatureNames),
					Required:      true,
				},
			},
			Collector:    CollectorName,
			Default:      telemetry.DefaultOptIn,
			Availability: "HCP Terraform /organizations/{org}/feature-sets (organization read permission; omitted when denied or absent).",
			Sensitivity:  telemetry.SensitivityLow,
		},
		{
			Name:          MetricSubscriptionStatus,
			Description:   semconv.TerraformSubscriptionStatusDescription,
			Kind:          telemetry.KindGauge,
			Unit:          semconv.TerraformSubscriptionStatusUnit,
			AllowedScopes: orgOnly,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           telemetry.AttrStatus,
					Description:   "Bounded subscription lifecycle or access status.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: slices.Clone(SubscriptionStatuses),
					Required:      true,
				},
			},
			Collector:    CollectorName,
			Default:      telemetry.DefaultOptIn,
			Availability: "HCP Terraform /subscriptions/{id} (organization admin/owner; degrades to unavailable when unlinked or denied on 403/404).",
			Sensitivity:  telemetry.SensitivityLow,
		},
		{
			Name:          MetricSubscriptionExpiryRemaining,
			Description:   semconv.TerraformSubscriptionExpiryRemainingDescription,
			Kind:          telemetry.KindGauge,
			Unit:          semconv.TerraformSubscriptionExpiryRemainingUnit,
			AllowedScopes: orgOnly,
			Collector:     CollectorName,
			Default:       telemetry.DefaultOptIn,
			Availability:  "HCP Terraform /subscriptions/{id} when end-at is present (omitted when null, unlinked, or denied).",
			Sensitivity:   telemetry.SensitivityLow,
		},
		{
			Name:          MetricSubscriptionExpiryTimestamp,
			Description:   semconv.TerraformSubscriptionExpiryTimestampDescription,
			Kind:          telemetry.KindGauge,
			Unit:          semconv.TerraformSubscriptionExpiryTimestampUnit,
			AllowedScopes: orgOnly,
			Collector:     CollectorName,
			Default:       telemetry.DefaultOptIn,
			Availability:  "HCP Terraform /subscriptions/{id} when end-at is present (omitted when null, unlinked, or denied).",
			Sensitivity:   telemetry.SensitivityLow,
		},
	}

	out := make([]telemetry.Instrument, len(defs))
	for i, inst := range defs {
		out[i] = inst.Clone()
	}
	return out
}

// ExtendCatalogue returns a validated Catalogue extending base (or
// telemetry.DefaultCatalogue() when base is nil) with any missing subscription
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

var defaultSubscriptionCatalogue = mustBuildDefaultCatalogue()

func mustBuildDefaultCatalogue() *telemetry.Catalogue {
	cat, err := telemetry.DefaultCatalogue().WithExtra(ExtraInstruments()...)
	if err != nil {
		panic(fmt.Sprintf("subscription: invalid extra instruments: %v", err))
	}
	return cat
}

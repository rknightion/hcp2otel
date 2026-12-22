package audit

import (
	"slices"

	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/telemetry/semconv"
)

const (
	// MetricEventCount is the cumulative count of audit trail events seen once
	// each, by resource type and action.
	MetricEventCount = semconv.TerraformAuditEventCountName

	// AttrResourceType and AttrAction are the metric dimension keys. They are
	// bounded by [ResourceTypes] and [Actions]; anything else becomes "unknown".
	AttrResourceType = string(semconv.ResourceTypeKey)
	AttrAction       = string(semconv.ActionKey)
)

// ResourceTypes lists the audit event resource types documented at
// https://developer.hashicorp.com/terraform/cloud-docs/api-docs/audit-trails
// (checked 2026-12-15): the table of events with only standard fields, plus
// the resource types named by the payload sections (data_retention_policy,
// task_result, workspace_comment, workspace_task) and the workspace and team
// sections. Anything else is reported as "unknown".
var ResourceTypes = []string{
	"agent",
	"authentication_token",
	"configuration_version",
	"data_retention_policy",
	"notification_configuration",
	"oauth_client",
	"oauth_token",
	"organization",
	"organization_user",
	"policy",
	"policy_check",
	"policy_config",
	"policy_set",
	"policy_version",
	"project",
	"registry_module",
	"registry_provider",
	"registry_provider_platform",
	"registry_provider_version",
	"run",
	"run_trigger",
	"saml_configuration",
	"ssh_key",
	"stack",
	"state_version",
	"task_result",
	"task_stage",
	"team",
	"user",
	"var",
	"vcs_repo",
	"workspace",
	"workspace_comment",
	"workspace_task",
	telemetry.ValueUnknown,
}

// Actions lists every audit event action documented on the same page: the
// standard-field table plus the payload sections (project, workspace and team
// access, policy checks and evaluations, registry modules, run tasks, teams).
// Anything else is reported as "unknown".
var Actions = []string{
	"add_member",
	"add_team",
	"apply",
	"callback",
	"cancel",
	"canceled",
	"create",
	"destroy",
	"destroy_version",
	"discard",
	"disable",
	"download",
	"enable",
	"error",
	"errored",
	"fail",
	"force_cancel",
	"force_canceled",
	"force_execute",
	"hard_failed",
	"index",
	"override",
	"overridden",
	"pass",
	"passed",
	"permanently_delete_backing_data",
	"queue",
	"queued",
	"remove_member",
	"remove_team",
	"restore_backing_data",
	"run",
	"show",
	"soft_delete_backing_data",
	"soft_failed",
	"update",
	"update_team_permissions",
	telemetry.ValueUnknown,
}

// ExtraInstruments returns the opt-in audit event counter for registration via
// telemetry.Catalogue.WithExtra. Dimensions are bounded enums only: no actor,
// resource or request identifiers ever reach a metric.
func ExtraInstruments() []telemetry.Instrument {
	return []telemetry.Instrument{
		{
			Name:          MetricEventCount,
			Description:   semconv.TerraformAuditEventCountDescription,
			Kind:          telemetry.KindCounter,
			Unit:          semconv.TerraformAuditEventCountUnit,
			AllowedScopes: []telemetry.Scope{telemetry.ScopeOrganization},
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           AttrResourceType,
					Description:   "Audited resource type from the documented audit trail list.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: slices.Clone(ResourceTypes),
					Required:      true,
				},
				{
					Key:           AttrAction,
					Description:   "Audited action from the documented audit trail list.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: slices.Clone(Actions),
					Required:      true,
				},
			},
			Collector:    CollectorName,
			Default:      telemetry.DefaultOptIn,
			Availability: "Organisations with audit trail access (audit trails token with can-manage-auditing).",
			Sensitivity:  telemetry.SensitivityLow,
		},
	}
}

var (
	resourceTypeSpec = telemetry.DimensionSpec{Kind: telemetry.DimensionEnum, AllowedValues: ResourceTypes}
	actionSpec       = telemetry.DimensionSpec{Kind: telemetry.DimensionEnum, AllowedValues: Actions}
)

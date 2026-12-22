package governance

import (
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/telemetry/semconv"
)

// Canonical OTLP metric names exported by ExtraInstruments.
const (
	MetricExecutionCount                    = semconv.TerraformGovernanceExecutionCountName
	MetricRetentionCount                    = semconv.TerraformGovernanceRetentionCountName
	MetricAssessmentsCount                  = semconv.TerraformGovernanceAssessmentsCountName
	MetricVCSCount                          = semconv.TerraformGovernanceVcsCountName
	MetricRunTriggerCount                   = semconv.TerraformGovernanceRunTriggerCountName
	MetricVarsetAttachmentCount             = semconv.TerraformGovernanceVarsetAttachmentCountName
	MetricNotificationDeliveryCount         = semconv.TerraformGovernanceNotificationDeliveryCountName
	MetricRecoverableItemCount              = semconv.TerraformGovernanceRecoverableItemCountName
	MetricRecoverableUnmanagedResourceCount = semconv.TerraformGovernanceRecoverableItemUnmanagedResourceCountName
	MetricWorkspaceTransferCount            = semconv.TerraformGovernanceWorkspaceTransferCountName
	MetricHYOKConfigurationCount            = semconv.TerraformGovernanceHyokConfigurationCountName
	MetricHYOKKeyVersionCount               = semconv.TerraformGovernanceHyokKeyVersionCountName
	MetricHYOKWorkspacesSecuredCount        = semconv.TerraformGovernanceHyokWorkspacesSecuredCountName
)

// Governance-specific bounded dimension keys.
const (
	AttrAutoApply       = string(semconv.AutoApplyKey)
	AttrRetentionMode   = string(semconv.RetentionModeKey)
	AttrSetting         = string(semconv.SettingKey)
	AttrVCSState        = string(semconv.VcsStateKey)
	AttrDirection       = string(semconv.DirectionKey)
	AttrAttachmentScope = string(semconv.AttachmentScopeKey)
	AttrDeliveryStatus  = string(semconv.DeliveryStatusKey)
	AttrPrimary         = string(semconv.PrimaryKey)
)

// Bounded enumeration values for governance dimensions.
var (
	AutoApplyValues = []string{"enabled", "disabled", telemetry.ValueUnknown}

	RetentionModes = []string{"delete_older", "dont_delete", "inherited", "none", telemetry.ValueUnknown}

	SettingStates = []string{"enabled", "disabled", telemetry.ValueUnknown}

	VCSStates = []string{"connected", "disconnected", "unconfigured", telemetry.ValueUnknown}

	RunTriggerDirections = []string{"inbound", "outbound", telemetry.ValueUnknown}

	VarsetAttachmentScopes = []string{"global", "project", "workspace", telemetry.ValueUnknown}

	NotificationDeliveryStatuses = []string{"excluded", "unavailable", telemetry.ValueUnknown}

	RecoverableExpiryBands = []string{"expired", "0-7d", "7-30d", "later", "none", telemetry.ValueUnknown}

	WorkspaceTransferStatuses = []string{"queued", "in_progress", "paused", "completed", "failed", "canceled", telemetry.ValueUnknown}

	HYOKStatuses = []string{
		"untested",
		"available",
		"testing",
		"test_failed",
		"errored",
		"revoking",
		"revoked",
		"revocation_failed",
		telemetry.ValueUnknown,
	}

	HYOKPrimaryStates = []string{"true", "false", telemetry.ValueUnknown}
)

// ExtraInstruments returns the validated governance and integration health
// metric instruments for registration with telemetry.Catalogue.WithExtra.
func ExtraInstruments() []telemetry.Instrument {
	orgProjWS := []telemetry.Scope{
		telemetry.ScopeOrganization,
		telemetry.ScopeProject,
		telemetry.ScopeWorkspace,
	}
	orgOnly := []telemetry.Scope{telemetry.ScopeOrganization}

	return []telemetry.Instrument{
		{
			Name:          MetricExecutionCount,
			Description:   semconv.TerraformGovernanceExecutionCountDescription,
			Kind:          telemetry.KindGauge,
			Unit:          semconv.TerraformGovernanceExecutionCountUnit,
			AllowedScopes: orgProjWS,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           telemetry.AttrExecutionMode,
					Description:   "Workspace execution mode.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: telemetry.ExecutionModes,
					Required:      true,
				},
				{
					Key:           AttrAutoApply,
					Description:   "Workspace auto-apply setting.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: AutoApplyValues,
					Required:      true,
				},
			},
			Collector:    collectorName,
			Default:      telemetry.DefaultOptIn,
			Availability: "All HCP Terraform editions (workspace read permission; opt-in per organization).",
			Sensitivity:  telemetry.SensitivityLow,
		},
		{
			Name:          MetricRetentionCount,
			Description:   semconv.TerraformGovernanceRetentionCountDescription,
			Kind:          telemetry.KindGauge,
			Unit:          semconv.TerraformGovernanceRetentionCountUnit,
			AllowedScopes: orgProjWS,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           AttrRetentionMode,
					Description:   "Workspace data retention policy mode derived from safe metadata.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: RetentionModes,
					Required:      true,
				},
			},
			Collector:    collectorName,
			Default:      telemetry.DefaultOptIn,
			Availability: "All HCP Terraform editions (workspace metadata only; excludes TFE-only retention endpoints).",
			Sensitivity:  telemetry.SensitivityLow,
		},
		{
			Name:          MetricAssessmentsCount,
			Description:   semconv.TerraformGovernanceAssessmentsCountDescription,
			Kind:          telemetry.KindGauge,
			Unit:          semconv.TerraformGovernanceAssessmentsCountUnit,
			AllowedScopes: orgProjWS,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           AttrSetting,
					Description:   "Whether health assessments are enabled on the workspace.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: SettingStates,
					Required:      true,
				},
			},
			Collector:    collectorName,
			Default:      telemetry.DefaultOptIn,
			Availability: "All HCP Terraform editions (workspace read permission; opt-in per organization).",
			Sensitivity:  telemetry.SensitivityLow,
		},
		{
			Name:          MetricVCSCount,
			Description:   semconv.TerraformGovernanceVcsCountDescription,
			Kind:          telemetry.KindGauge,
			Unit:          semconv.TerraformGovernanceVcsCountUnit,
			AllowedScopes: orgProjWS,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           AttrVCSState,
					Description:   "Workspace VCS connection state without exposing repository identifiers or URLs.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: VCSStates,
					Required:      true,
				},
			},
			Collector:    collectorName,
			Default:      telemetry.DefaultOptIn,
			Availability: "All HCP Terraform editions (workspace metadata only; excludes OAuth tokens and repo identifiers).",
			Sensitivity:  telemetry.SensitivityLow,
		},
		{
			Name:          MetricRunTriggerCount,
			Description:   semconv.TerraformGovernanceRunTriggerCountDescription,
			Kind:          telemetry.KindGauge,
			Unit:          semconv.TerraformGovernanceRunTriggerCountUnit,
			AllowedScopes: orgProjWS,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           AttrDirection,
					Description:   "Run trigger direction (inbound or outbound).",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: RunTriggerDirections,
					Required:      true,
				},
			},
			Collector:    collectorName,
			Default:      telemetry.DefaultOptIn,
			Availability: "All HCP Terraform editions (workspace read permission; omitted on 403 without fabricating zero).",
			Sensitivity:  telemetry.SensitivityLow,
		},
		{
			Name:          MetricVarsetAttachmentCount,
			Description:   semconv.TerraformGovernanceVarsetAttachmentCountDescription,
			Kind:          telemetry.KindGauge,
			Unit:          semconv.TerraformGovernanceVarsetAttachmentCountUnit,
			AllowedScopes: orgProjWS,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           AttrAttachmentScope,
					Description:   "Variable set attachment scope (global, project, or workspace).",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: VarsetAttachmentScopes,
					Required:      true,
				},
			},
			Collector:    collectorName,
			Default:      telemetry.DefaultOptIn,
			Availability: "All HCP Terraform editions (varset relationship metadata only; /vars is strictly excluded).",
			Sensitivity:  telemetry.SensitivityLow,
		},
		{
			Name:          MetricNotificationDeliveryCount,
			Description:   semconv.TerraformGovernanceNotificationDeliveryCountDescription,
			Kind:          telemetry.KindGauge,
			Unit:          semconv.TerraformGovernanceNotificationDeliveryCountUnit,
			AllowedScopes: orgOnly,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           AttrDeliveryStatus,
					Description:   "Notification delivery metadata status.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: NotificationDeliveryStatuses,
					Required:      true,
				},
			},
			Collector:    collectorName,
			Default:      telemetry.DefaultOptIn,
			Availability: "Outbound /notification-configurations is excluded as credential_or_secret.",
			Sensitivity:  telemetry.SensitivityLow,
		},
		{
			Name:          MetricRecoverableItemCount,
			Description:   semconv.TerraformGovernanceRecoverableItemCountDescription,
			Kind:          telemetry.KindGauge,
			Unit:          semconv.TerraformGovernanceRecoverableItemCountUnit,
			AllowedScopes: orgOnly,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           telemetry.AttrExpiryBand,
					Description:   "Remaining retention window before permanent deletion.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: RecoverableExpiryBands,
					Required:      true,
				},
			},
			Collector:    collectorName,
			Default:      telemetry.DefaultOptIn,
			Availability: "HCP Terraform Plus/Enterprise (organization admin/owner permission; opt-in via IncludeRecoverableItems).",
			Sensitivity:  telemetry.SensitivityLow,
		},
		{
			Name:          MetricRecoverableUnmanagedResourceCount,
			Description:   semconv.TerraformGovernanceRecoverableItemUnmanagedResourceCountDescription,
			Kind:          telemetry.KindGauge,
			Unit:          semconv.TerraformGovernanceRecoverableItemUnmanagedResourceCountUnit,
			AllowedScopes: orgOnly,
			Collector:     collectorName,
			Default:       telemetry.DefaultOptIn,
			Availability:  "HCP Terraform Plus/Enterprise (organization admin/owner permission; opt-in via IncludeRecoverableItems).",
			Sensitivity:   telemetry.SensitivityLow,
		},
		{
			Name:          MetricWorkspaceTransferCount,
			Description:   semconv.TerraformGovernanceWorkspaceTransferCountDescription,
			Kind:          telemetry.KindGauge,
			Unit:          semconv.TerraformGovernanceWorkspaceTransferCountUnit,
			AllowedScopes: orgOnly,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           telemetry.AttrStatus,
					Description:   "Normalized workspace transfer status.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: WorkspaceTransferStatuses,
					Required:      true,
				},
			},
			Collector:    collectorName,
			Default:      telemetry.DefaultOptIn,
			Availability: "HCP Terraform Plus/Enterprise (organization admin/owner permission; opt-in via IncludeWorkspaceTransfers).",
			Sensitivity:  telemetry.SensitivityLow,
		},
		{
			Name:          MetricHYOKConfigurationCount,
			Description:   semconv.TerraformGovernanceHyokConfigurationCountDescription,
			Kind:          telemetry.KindGauge,
			Unit:          semconv.TerraformGovernanceHyokConfigurationCountUnit,
			AllowedScopes: orgOnly,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           telemetry.AttrStatus,
					Description:   "HYOK configuration validation status.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: HYOKStatuses,
					Required:      true,
				},
				{
					Key:           AttrPrimary,
					Description:   "Whether the HYOK configuration is marked primary.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: HYOKPrimaryStates,
					Required:      true,
				},
			},
			Collector:    collectorName,
			Default:      telemetry.DefaultOptIn,
			Availability: "HCP Terraform Plus/Enterprise (team/access admin permission; opt-in via IncludeHYOK).",
			Sensitivity:  telemetry.SensitivityLow,
		},
		{
			Name:          MetricHYOKKeyVersionCount,
			Description:   semconv.TerraformGovernanceHyokKeyVersionCountDescription,
			Kind:          telemetry.KindGauge,
			Unit:          semconv.TerraformGovernanceHyokKeyVersionCountUnit,
			AllowedScopes: orgOnly,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           telemetry.AttrStatus,
					Description:   "HYOK customer key version validation status.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: HYOKStatuses,
					Required:      true,
				},
			},
			Collector:    collectorName,
			Default:      telemetry.DefaultOptIn,
			Availability: "HCP Terraform Plus/Enterprise (team/access admin permission; opt-in via IncludeHYOK).",
			Sensitivity:  telemetry.SensitivityLow,
		},
		{
			Name:          MetricHYOKWorkspacesSecuredCount,
			Description:   semconv.TerraformGovernanceHyokWorkspacesSecuredCountDescription,
			Kind:          telemetry.KindGauge,
			Unit:          semconv.TerraformGovernanceHyokWorkspacesSecuredCountUnit,
			AllowedScopes: orgOnly,
			Collector:     collectorName,
			Default:       telemetry.DefaultOptIn,
			Availability:  "HCP Terraform Plus/Enterprise (team/access admin permission; opt-in via IncludeHYOK).",
			Sensitivity:   telemetry.SensitivityLow,
		},
	}
}

// ExtendCatalogue returns a new validated Catalogue extending base with ExtraInstruments.
// If base is nil, telemetry.DefaultCatalogue() is used.
func ExtendCatalogue(base *telemetry.Catalogue) (*telemetry.Catalogue, error) {
	if base == nil {
		base = telemetry.DefaultCatalogue()
	}
	return base.WithExtra(ExtraInstruments()...)
}

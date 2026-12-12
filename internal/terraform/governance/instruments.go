package governance

import "github.com/rknightion/hcp2otel/internal/telemetry"

// Canonical OTLP metric names exported by ExtraInstruments.
const (
	MetricExecutionCount                    = "hcp.terraform.governance.execution.count"
	MetricRetentionCount                    = "hcp.terraform.governance.retention.count"
	MetricAssessmentsCount                  = "hcp.terraform.governance.assessments.count"
	MetricVCSCount                          = "hcp.terraform.governance.vcs.count"
	MetricRunTriggerCount                   = "hcp.terraform.governance.run_trigger.count"
	MetricVarsetAttachmentCount             = "hcp.terraform.governance.varset.attachment.count"
	MetricNotificationDeliveryCount         = "hcp.terraform.governance.notification.delivery.count"
	MetricRecoverableItemCount              = "hcp.terraform.governance.recoverable_item.count"
	MetricRecoverableUnmanagedResourceCount = "hcp.terraform.governance.recoverable_item.unmanaged_resource.count"
	MetricWorkspaceTransferCount            = "hcp.terraform.governance.workspace_transfer.count"
	MetricHYOKConfigurationCount            = "hcp.terraform.governance.hyok.configuration.count"
	MetricHYOKKeyVersionCount               = "hcp.terraform.governance.hyok.key_version.count"
	MetricHYOKWorkspacesSecuredCount        = "hcp.terraform.governance.hyok.workspaces_secured.count"
)

// Governance-specific bounded dimension keys.
const (
	AttrAutoApply       = "auto_apply"
	AttrRetentionMode   = "retention_mode"
	AttrSetting         = "setting"
	AttrVCSState        = "vcs_state"
	AttrDirection       = "direction"
	AttrAttachmentScope = "attachment_scope"
	AttrDeliveryStatus  = "delivery_status"
	AttrPrimary         = "primary"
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
			Description:   "Number of visible HCP Terraform workspaces by execution mode and auto-apply setting.",
			Kind:          telemetry.KindGauge,
			Unit:          "{workspace}",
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
			Description:   "Number of visible HCP Terraform workspaces by effective data retention policy mode.",
			Kind:          telemetry.KindGauge,
			Unit:          "{workspace}",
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
			Description:   "Number of visible HCP Terraform workspaces by health assessments configuration state.",
			Kind:          telemetry.KindGauge,
			Unit:          "{workspace}",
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
			Description:   "Number of visible HCP Terraform workspaces by VCS repository connection health.",
			Kind:          telemetry.KindGauge,
			Unit:          "{workspace}",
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
			Description:   "Number of configured HCP Terraform workspace run triggers by direction.",
			Kind:          telemetry.KindGauge,
			Unit:          "{trigger}",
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
			Description:   "Number of variable set attachments per workspace scope using relationship IDs only.",
			Kind:          telemetry.KindGauge,
			Unit:          "{varset}",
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
			Description:   "Availability status of notification delivery metadata (explicitly excluded when endpoints expose secrets).",
			Kind:          telemetry.KindGauge,
			Unit:          "{surface}",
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
			Description:   "Number of soft-deleted recoverable items in the organization by bounded expiry band.",
			Kind:          telemetry.KindGauge,
			Unit:          "{item}",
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
			Description:   "Total unmanaged resources across visible soft-deleted recoverable items.",
			Kind:          telemetry.KindGauge,
			Unit:          "{resource}",
			AllowedScopes: orgOnly,
			Collector:     collectorName,
			Default:       telemetry.DefaultOptIn,
			Availability:  "HCP Terraform Plus/Enterprise (organization admin/owner permission; opt-in via IncludeRecoverableItems).",
			Sensitivity:   telemetry.SensitivityLow,
		},
		{
			Name:          MetricWorkspaceTransferCount,
			Description:   "Number of workspace transfers scoped to the monitored organization by bounded status.",
			Kind:          telemetry.KindGauge,
			Unit:          "{transfer}",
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
			Description:   "Number of HYOK configurations by status and primary flag (excluding kek-id, kms-options, name, and error text).",
			Kind:          telemetry.KindGauge,
			Unit:          "{configuration}",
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
			Description:   "Number of HYOK customer key versions across visible HYOK configurations by status.",
			Kind:          telemetry.KindGauge,
			Unit:          "{key_version}",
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
			Description:   "Total workspaces secured across visible HYOK customer key versions.",
			Kind:          telemetry.KindGauge,
			Unit:          "{workspace}",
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

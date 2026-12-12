package governance

import "github.com/rknightion/hcp2otel/internal/telemetry"

// Canonical OTLP metric names exported by ExtraInstruments.
const (
	MetricExecutionCount            = "hcp.terraform.governance.execution.count"
	MetricRetentionCount            = "hcp.terraform.governance.retention.count"
	MetricAssessmentsCount          = "hcp.terraform.governance.assessments.count"
	MetricVCSCount                  = "hcp.terraform.governance.vcs.count"
	MetricRunTriggerCount           = "hcp.terraform.governance.run_trigger.count"
	MetricVarsetAttachmentCount     = "hcp.terraform.governance.varset.attachment.count"
	MetricNotificationDeliveryCount = "hcp.terraform.governance.notification.delivery.count"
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

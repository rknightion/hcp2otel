package telemetry

import (
	"strings"

	"github.com/rknightion/hcp2otel/internal/telemetry/semconv"
)

// Attributes only log records carry, from telemetry/registry/log-attributes.yaml.
// The workspace settings have one attribute each, named by WorkspaceSettingLogAttr.
const (
	AttrEventID                     = string(semconv.EventIDKey)
	AttrActorID                     = string(semconv.ActorIDKey)
	AttrAuditedResourceType         = string(semconv.AuditedResourceTypeKey)
	AttrAuditedResourceID           = string(semconv.AuditedResourceIDKey)
	AttrAuditType                   = string(semconv.AuditTypeKey)
	AttrAuditVersion                = string(semconv.AuditVersionKey)
	AttrAuthType                    = string(semconv.AuthTypeKey)
	AttrRunID                       = string(semconv.RunIDKey)
	AttrPlanID                      = string(semconv.PlanIDKey)
	AttrApplyID                     = string(semconv.ApplyIDKey)
	AttrConfigurationVersionID      = string(semconv.ConfigurationVersionIDKey)
	AttrAssessmentID                = string(semconv.AssessmentIDKey)
	AttrSpeculative                 = string(semconv.SpeculativeKey)
	AttrIsDestroy                   = string(semconv.IsDestroyKey)
	AttrTriggerReason               = string(semconv.TriggerReasonKey)
	AttrAutoQueueRuns               = string(semconv.AutoQueueRunsKey)
	AttrResourceAdditions           = string(semconv.ResourceAdditionsKey)
	AttrResourceChanges             = string(semconv.ResourceChangesKey)
	AttrResourceDestructions        = string(semconv.ResourceDestructionsKey)
	AttrResourceImports             = string(semconv.ResourceImportsKey)
	AttrPreviousResult              = string(semconv.PreviousResultKey)
	AttrCurrentResult               = string(semconv.CurrentResultKey)
	AttrResourcesDrifted            = string(semconv.ResourcesDriftedKey)
	AttrResourcesUndrifted          = string(semconv.ResourcesUndriftedKey)
	AttrAssessmentResult            = string(semconv.AssessmentResultKey)
	AttrChecksPassed                = string(semconv.ChecksPassedKey)
	AttrChecksFailed                = string(semconv.ChecksFailedKey)
	AttrChecksErrored               = string(semconv.ChecksErroredKey)
	AttrChecksUnknown               = string(semconv.ChecksUnknownKey)
	AttrLocked                      = string(semconv.LockedKey)
	AttrTerraformVersion            = string(semconv.TerraformVersionKey)
	AttrCurrentRunStatus            = string(semconv.CurrentRunStatusKey)
	AttrLatestChangeAt              = string(semconv.LatestChangeAtKey)
	AttrResourceCount               = string(semconv.ResourceCountKey)
	AttrCurrentRUMCount             = string(semconv.CurrentRumCountKey)
	AttrRunFailures                 = string(semconv.RunFailuresKey)
	AttrPolicyCheckFailures         = string(semconv.PolicyCheckFailuresKey)
	AttrKPIRuns                     = string(semconv.KpiRunsKey)
	AttrPlanDurationAverageSeconds  = string(semconv.PlanDurationAverageSecondsKey)
	AttrApplyDurationAverageSeconds = string(semconv.ApplyDurationAverageSecondsKey)
)

// AttrAction is what a log record reports, or the audited action.
const AttrAction = string(semconv.ActionKey)

// WorkspaceSettingLogAttr returns the log attribute for one of WorkspaceSettings.
// The _enabled suffix distinguishes these flags from the state and plan keys the
// OTLP exporter removes from a record.
func WorkspaceSettingLogAttr(setting string) string {
	return "setting_" + strings.TrimSuffix(setting, "_enabled") + "_enabled"
}

package assessments

import (
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/rknightion/hcp2otel/internal/otlp"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
	"github.com/rknightion/hcp2otel/internal/terraform/runs"
)

// Only version settings can cross the log boundary. A workspace may pin a
// prerelease, track latest, or specify a comma-separated range of versions.
const versionOperand = `(?:~>|!=|[<>]=?|=)? *v?[0-9]+(?:\.[0-9]+){0,2}(?:-[a-zA-Z0-9.-]+)?(?:\+[a-zA-Z0-9.-]+)?`

var versionSetting = regexp.MustCompile(`^(?:latest|` + versionOperand + `(?: *, *` + versionOperand + `)*)$`)

// WorkspaceSnapshots builds the current log content for all visible workspaces,
// including those outside metric admission. The caller adds permitted names
// before comparing scans, then assigns delivery IDs and timestamps.
func WorkspaceSnapshots(inv inventory.OrgInventory, health OrgAssessments, includeHealth bool, at time.Time) []otlp.LogEvent {
	// Assessment scans can continue while the inventory job is failing.
	if inv.ExpiresAt.IsZero() || at.After(inv.ExpiresAt) {
		return nil
	}
	includeHealth = includeHealth && !health.ExpiresAt.IsZero() && !at.After(health.ExpiresAt) && inv.OrganizationID == health.OrganizationID
	events := make([]otlp.LogEvent, 0, len(inv.Workspaces))
	for _, id := range sortedWorkspaceIDs(inv.Workspaces) {
		ws := inv.Workspaces[id]
		attrs := workspaceAttributes(ws)
		if wa, ok := health.Workspaces[id]; ok && includeHealth {
			attrs["assessment_result"] = wa.Result.TelemetryValue()
			putCount(attrs, "resources_drifted", wa.ResourcesDrifted)
			putCount(attrs, "resources_undrifted", wa.ResourcesUndrifted)
			putCount(attrs, "checks_passed", wa.ChecksPassed)
			putCount(attrs, "checks_failed", wa.ChecksFailed)
			putCount(attrs, "checks_errored", wa.ChecksErrored)
			putCount(attrs, "checks_unknown", wa.ChecksUnknown)
		}
		events = append(events, otlp.LogEvent{
			EventName:      "hcp.terraform.workspace.snapshot",
			Body:           "Workspace snapshot",
			Action:         "workspace_snapshot",
			OrganizationID: inv.OrganizationID,
			ProjectID:      ws.ProjectID,
			WorkspaceID:    id,
			Attributes:     attrs,
		})
	}
	return events
}

func workspaceAttributes(ws inventory.WorkspaceRecord) map[string]string {
	attrs := map[string]string{"vcs_provider": ws.VCSProviderKind()}
	if slices.Contains(telemetry.ExecutionModes, ws.ExecutionMode) {
		attrs["execution_mode"] = ws.ExecutionMode
	}
	if ws.LockState == "locked" || ws.LockState == "unlocked" {
		attrs["locked"] = strconv.FormatBool(ws.LockState == "locked")
	}
	if ws.AutoApplyKnown {
		attrs["auto_apply"] = strconv.FormatBool(ws.AutoApply)
	}
	if v := strings.TrimSpace(ws.TerraformVersion); versionSetting.MatchString(v) && telemetry.SafeName(v) == v {
		attrs["terraform_version"] = v
	}
	// Preserve the specific status (including terminal outcomes), using the
	// runs collector's recognised statuses to exclude arbitrary upstream text.
	status := strings.ToLower(strings.TrimSpace(ws.CurrentRunStatus))
	if runs.ActivePhaseForStatus(status) != telemetry.ValueUnknown || slices.Contains(telemetry.ActiveRunPhases, status) {
		attrs["current_run_status"] = status
	}
	if !ws.LatestChangeAt.IsZero() {
		attrs["latest_change_at"] = ws.LatestChangeAt.UTC().Format(time.RFC3339Nano)
	}
	putCount(attrs, "resource_count", ws.ResourceAllCount)
	putCount(attrs, "current_rum_count", ws.ResourceCount)
	putCount(attrs, "run_failures", ws.RunFailures)
	putCount(attrs, "policy_check_failures", ws.PolicyCheckFailures)
	putCount(attrs, "kpi_runs", ws.KPIRuns)
	if ws.PlanDurationAverage != nil {
		attrs["plan_duration_average_seconds"] = strconv.FormatFloat(ws.PlanDurationAverage.Seconds(), 'f', -1, 64)
	}
	if ws.ApplyDurationAverage != nil {
		attrs["apply_duration_average_seconds"] = strconv.FormatFloat(ws.ApplyDurationAverage.Seconds(), 'f', -1, 64)
	}
	// The _enabled suffix distinguishes these flags from forbidden state
	// and plan payload keys when the OTLP exporter sanitises the record.
	for _, key := range telemetry.WorkspaceSettings {
		if enabled, ok := ws.Settings[key]; ok && key != telemetry.ValueUnknown {
			attrs["setting_"+strings.TrimSuffix(key, "_enabled")+"_enabled"] = strconv.FormatBool(enabled)
		}
	}
	return attrs
}

func putCount(attrs map[string]string, key string, value *int) {
	if value != nil && *value >= 0 {
		attrs[key] = strconv.Itoa(*value)
	}
}

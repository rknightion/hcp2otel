package assessments

import (
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/rknightion/hcp2otel/internal/otlp"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/telemetry/semconv"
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
			attrs[telemetry.AttrAssessmentResult] = wa.Result.TelemetryValue()
			putCount(attrs, telemetry.AttrResourcesDrifted, wa.ResourcesDrifted)
			putCount(attrs, telemetry.AttrResourcesUndrifted, wa.ResourcesUndrifted)
			putCount(attrs, telemetry.AttrChecksPassed, wa.ChecksPassed)
			putCount(attrs, telemetry.AttrChecksFailed, wa.ChecksFailed)
			putCount(attrs, telemetry.AttrChecksErrored, wa.ChecksErrored)
			putCount(attrs, telemetry.AttrChecksUnknown, wa.ChecksUnknown)
		}
		events = append(events, otlp.LogEvent{
			EventName:      semconv.TerraformWorkspaceSnapshotEvent,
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
	attrs := map[string]string{telemetry.AttrVCSProvider: ws.VCSProviderKind()}
	if slices.Contains(telemetry.ExecutionModes, ws.ExecutionMode) {
		attrs[telemetry.AttrExecutionMode] = ws.ExecutionMode
	}
	if ws.LockState == telemetry.AttrLocked || ws.LockState == "unlocked" {
		attrs[telemetry.AttrLocked] = strconv.FormatBool(ws.LockState == telemetry.AttrLocked)
	}
	if ws.AutoApplyKnown {
		attrs[string(semconv.AutoApplyKey)] = strconv.FormatBool(ws.AutoApply)
	}
	if v := strings.TrimSpace(ws.TerraformVersion); versionSetting.MatchString(v) && telemetry.SafeName(v) == v {
		attrs[telemetry.AttrTerraformVersion] = v
	}
	// Preserve the specific status (including terminal outcomes), using the
	// runs collector's recognised statuses to exclude arbitrary upstream text.
	status := strings.ToLower(strings.TrimSpace(ws.CurrentRunStatus))
	if runs.ActivePhaseForStatus(status) != telemetry.ValueUnknown || slices.Contains(telemetry.ActiveRunPhases, status) {
		attrs[telemetry.AttrCurrentRunStatus] = status
	}
	if !ws.LatestChangeAt.IsZero() {
		attrs[telemetry.AttrLatestChangeAt] = ws.LatestChangeAt.UTC().Format(time.RFC3339Nano)
	}
	putCount(attrs, telemetry.AttrResourceCount, ws.ResourceAllCount)
	putCount(attrs, telemetry.AttrCurrentRUMCount, ws.ResourceCount)
	putCount(attrs, telemetry.AttrRunFailures, ws.RunFailures)
	putCount(attrs, telemetry.AttrPolicyCheckFailures, ws.PolicyCheckFailures)
	putCount(attrs, telemetry.AttrKPIRuns, ws.KPIRuns)
	if ws.PlanDurationAverage != nil {
		attrs[telemetry.AttrPlanDurationAverageSeconds] = strconv.FormatFloat(ws.PlanDurationAverage.Seconds(), 'f', -1, 64)
	}
	if ws.ApplyDurationAverage != nil {
		attrs[telemetry.AttrApplyDurationAverageSeconds] = strconv.FormatFloat(ws.ApplyDurationAverage.Seconds(), 'f', -1, 64)
	}
	for _, key := range telemetry.WorkspaceSettings {
		if enabled, ok := ws.Settings[key]; ok && key != telemetry.ValueUnknown {
			attrs[telemetry.WorkspaceSettingLogAttr(key)] = strconv.FormatBool(enabled)
		}
	}
	return attrs
}

func putCount(attrs map[string]string, key string, value *int) {
	if value != nil && *value >= 0 {
		attrs[key] = strconv.Itoa(*value)
	}
}

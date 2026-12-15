package runs

import (
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

type runAttributes struct {
	CreatedAt        string            `json:"created-at"`
	UpdatedAt        string            `json:"updated-at"`
	CanceledAt       string            `json:"canceled-at"`
	Status           string            `json:"status"`
	Source           string            `json:"source"`
	TriggerReason    string            `json:"trigger-reason"`
	IsDestroy        bool              `json:"is-destroy"`
	PlanOnly         bool              `json:"plan-only"`
	RefreshOnly      bool              `json:"refresh-only"`
	SavePlan         bool              `json:"save-plan"`
	AutoApply        bool              `json:"auto-apply"`
	HasChanges       bool              `json:"has-changes"`
	TerraformVersion string            `json:"terraform-version"`
	StatusTimestamps map[string]string `json:"status-timestamps"`
}

type enumNormalizers struct {
	activePhase     telemetry.DimensionSpec
	outcome         telemetry.DimensionSpec
	operation       telemetry.DimensionSpec
	durationPhase   telemetry.DimensionSpec
	durationOutcome telemetry.DimensionSpec

	createdSource    telemetry.DimensionSpec
	createdOperation telemetry.DimensionSpec
}

func decodeRunResource(
	item transport.Resource,
	orgID, orgName string,
	projectByWorkspace map[string]string,
	norm enumNormalizers,
) (RunRecord, error) {
	var attrs runAttributes
	if err := item.DecodeAttributes(&attrs); err != nil {
		return RunRecord{}, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("decode run %q attributes", item.ID),
			Cause:   err,
		}
	}

	rawStatus := normalizeRawStatus(attrs.Status)
	if rawStatus == "" {
		rawStatus = telemetry.ValueUnknown
	}
	terminal := IsTerminalStatus(rawStatus)

	activePhase := ""
	outcome := ""
	if terminal {
		outcome = norm.outcome.Normalize(OutcomeForStatus(rawStatus))
	} else {
		activePhase = norm.activePhase.Normalize(ActivePhaseForStatus(rawStatus))
	}

	op := norm.operation.Normalize(OperationForRun(
		attrs.IsDestroy,
		attrs.RefreshOnly,
		attrs.SavePlan,
		attrs.PlanOnly,
	))

	workspaceID, _ := item.RelationshipID("workspace")
	projectID := ""
	if workspaceID != "" && projectByWorkspace != nil {
		projectID = projectByWorkspace[workspaceID]
	}

	planID, _ := item.RelationshipID("plan")
	applyID, _ := item.RelationshipID("apply")
	configVersionID, _ := item.RelationshipID("configuration-version")
	costEstimateID, _ := item.RelationshipID("cost-estimate")
	policyCheckIDs := item.RelationshipIDs("policy-checks")
	tfPolicyEvalIDs := item.RelationshipIDs("tf-policy-evaluations")
	taskStageIDs := item.RelationshipIDs("task-stages")

	createdAt := parseOptionalTime(attrs.CreatedAt)
	updatedAt := parseOptionalTime(attrs.UpdatedAt)
	canceledAt := parseOptionalTime(attrs.CanceledAt)
	st := parseStatusTimestamps(attrs.StatusTimestamps)

	rec := RunRecord{
		ID:                     item.ID,
		OrganizationID:         orgID,
		OrganizationName:       orgName,
		WorkspaceID:            workspaceID,
		ProjectID:              projectID,
		Status:                 rawStatus,
		Terminal:               terminal,
		ActivePhase:            activePhase,
		Outcome:                outcome,
		Operation:              op,
		Source:                 strings.TrimSpace(attrs.Source),
		TriggerReason:          strings.TrimSpace(attrs.TriggerReason),
		IsDestroy:              attrs.IsDestroy,
		PlanOnly:               attrs.PlanOnly,
		Speculative:            attrs.PlanOnly,
		RefreshOnly:            attrs.RefreshOnly,
		SavePlan:               attrs.SavePlan,
		AutoApply:              attrs.AutoApply,
		HasChanges:             attrs.HasChanges,
		TerraformVersion:       strings.TrimSpace(attrs.TerraformVersion),
		CreatedAt:              createdAt,
		UpdatedAt:              updatedAt,
		CanceledAt:             canceledAt,
		StatusTimestamps:       st,
		PlanID:                 planID,
		ApplyID:                applyID,
		ConfigurationVersionID: configVersionID,
		CostEstimateID:         costEstimateID,
		PolicyCheckIDs:         policyCheckIDs,
		TFPolicyEvaluationIDs:  tfPolicyEvalIDs,
		TaskStageIDs:           taskStageIDs,
	}

	if terminal {
		rec.Durations = computeRunDurations(rec)
	}
	return rec, nil
}

func parseOptionalTime(raw string) time.Time {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return time.Time{}
	}
	if t, err := time.Parse(time.RFC3339Nano, trimmed); err == nil {
		return t.UTC()
	}
	if t, err := time.Parse(time.RFC3339, trimmed); err == nil {
		return t.UTC()
	}
	return time.Time{}
}

func parseStatusTimestamps(raw map[string]string) StatusTimestamps {
	if len(raw) == 0 {
		return StatusTimestamps{}
	}
	var st StatusTimestamps
	parsed := make(map[string]time.Time, len(raw))
	for k, v := range raw {
		ts := parseOptionalTime(v)
		if ts.IsZero() {
			continue
		}
		key := strings.ToLower(strings.TrimSpace(k))
		parsed[key] = ts
		switch key {
		case "plan-queued-at":
			st.PlanQueuedAt = ts
		case "planning-at":
			st.PlanningAt = ts
		case "planned-at":
			st.PlannedAt = ts
		case "planned-and-finished-at":
			st.PlannedAndFinishedAt = ts
		case "planned-and-saved-at":
			st.PlannedAndSavedAt = ts
		case "cost-estimating-at":
			st.CostEstimatingAt = ts
		case "cost-estimated-at":
			st.CostEstimatedAt = ts
		case "policy-checking-at":
			st.PolicyCheckingAt = ts
		case "policy-checked-at":
			st.PolicyCheckedAt = ts
		case "policy-soft-failed-at":
			st.PolicySoftFailedAt = ts
		case "confirmed-at":
			st.ConfirmedAt = ts
		case "apply-queued-at":
			st.ApplyQueuedAt = ts
		case "applying-at":
			st.ApplyingAt = ts
		case "applied-at":
			st.AppliedAt = ts
		case "errored-at":
			st.ErroredAt = ts
		case "canceled-at":
			st.CanceledAt = ts
		case "force-canceled-at":
			st.ForceCanceledAt = ts
		case "discarded-at":
			st.DiscardedAt = ts
		}
	}
	if len(parsed) > 0 {
		st.Raw = parsed
	}
	return st
}

// terminalSourceTimestamp returns the terminal completion timestamp strictly
// from status-timestamps (never updated-at or discovery time).
func terminalSourceTimestamp(rec RunRecord) time.Time {
	st := rec.StatusTimestamps
	switch rec.Status {
	case "applied":
		return st.AppliedAt
	case "planned_and_finished":
		if !st.PlannedAndFinishedAt.IsZero() {
			return st.PlannedAndFinishedAt
		}
		return st.PlannedAt
	case "planned_and_saved":
		if !st.PlannedAndSavedAt.IsZero() {
			return st.PlannedAndSavedAt
		}
		return st.PlannedAt
	case "errored":
		return st.ErroredAt
	case "canceled":
		return st.CanceledAt
	case "force_canceled":
		if !st.ForceCanceledAt.IsZero() {
			return st.ForceCanceledAt
		}
		return st.CanceledAt
	case "discarded":
		return st.DiscardedAt
	case "policy_soft_failed":
		return st.PolicySoftFailedAt
	default:
		return time.Time{}
	}
}

// transitionSourceTimestamp returns the best source timestamp for a run's
// current status (for transition outbox logs).
func transitionSourceTimestamp(rec RunRecord) time.Time {
	if rec.Terminal {
		if ts := terminalSourceTimestamp(rec); !ts.IsZero() {
			return ts
		}
	}
	if rec.StatusTimestamps.Raw != nil {
		hyphenKey := strings.ReplaceAll(rec.Status, "_", "-") + "-at"
		if ts, ok := rec.StatusTimestamps.Raw[hyphenKey]; ok && !ts.IsZero() {
			return ts
		}
	}
	if !rec.UpdatedAt.IsZero() {
		return rec.UpdatedAt
	}
	return rec.CreatedAt
}

// computeRunDurations derives queue, plan, apply, and total durations strictly
// from ordered source status-timestamps. Any segment whose required timestamps
// are missing or out-of-order (end < start) is omitted as nil. Discovery time
// and updated-at are never used.
func computeRunDurations(rec RunRecord) RunDurations {
	st := rec.StatusTimestamps
	if len(st.Raw) == 0 {
		return RunDurations{}
	}

	var out RunDurations

	// Queue wait: plan queue wait + apply queue wait (only when timestamps are ordered).
	// If any present queue pair is reversed (end < start), omit queue duration
	// rather than publishing a partial or fabricated wait time.
	var queueTotal float64
	hasQueue := false
	queueInvalid := false

	if !st.PlanQueuedAt.IsZero() && !st.PlanningAt.IsZero() {
		if d, ok := orderedDurationSeconds(st.PlanQueuedAt, st.PlanningAt); ok {
			queueTotal += d
			hasQueue = true
		} else {
			queueInvalid = true
		}
	}
	if !st.ApplyQueuedAt.IsZero() && !st.ApplyingAt.IsZero() {
		if d, ok := orderedDurationSeconds(st.ApplyQueuedAt, st.ApplyingAt); ok {
			queueTotal += d
			hasQueue = true
		} else {
			queueInvalid = true
		}
	}
	if hasQueue && !queueInvalid {
		out.QueueSeconds = floatPtr(queueTotal)
	}

	// Plan execution: planned-at - planning-at.
	if !st.PlanningAt.IsZero() && !st.PlannedAt.IsZero() {
		if d, ok := orderedDurationSeconds(st.PlanningAt, st.PlannedAt); ok {
			out.PlanSeconds = floatPtr(d)
		}
	}

	// Apply execution: applied-at - applying-at.
	if !st.ApplyingAt.IsZero() && !st.AppliedAt.IsZero() {
		if d, ok := orderedDurationSeconds(st.ApplyingAt, st.AppliedAt); ok {
			out.ApplySeconds = floatPtr(d)
		}
	}

	// Total run duration: terminal status-timestamp minus run start (created-at,
	// falling back to plan-queued-at if created-at is absent), only when
	// terminalAt is strictly >= start and >= every earlier milestone recorded in
	// status-timestamps.
	terminalAt := terminalSourceTimestamp(rec)
	if !terminalAt.IsZero() {
		startAt := rec.CreatedAt
		if startAt.IsZero() {
			startAt = st.PlanQueuedAt
		}
		if !startAt.IsZero() && !hasLaterMilestone(st.Raw, terminalAt) {
			if d, ok := orderedDurationSeconds(startAt, terminalAt); ok {
				out.TotalSeconds = floatPtr(d)
			}
		}
	}

	return out
}

func hasLaterMilestone(raw map[string]time.Time, terminalAt time.Time) bool {
	for _, ts := range raw {
		if ts.After(terminalAt) {
			return true
		}
	}
	return false
}

func orderedDurationSeconds(start, end time.Time) (float64, bool) {
	if start.IsZero() || end.IsZero() || end.Before(start) {
		return 0, false
	}
	secs := end.Sub(start).Seconds()
	if math.IsNaN(secs) || math.IsInf(secs, 0) || secs < 0 {
		return 0, false
	}
	return secs, true
}

func floatPtr(v float64) *float64 {
	return &v
}

// preferRunRecord resolves duplicate observations of the same run ID within one
// scan (for example due to page overlap/movement), preferring terminal state
// over active state and otherwise newer UpdatedAt / richer timestamps.
func preferRunRecord(existing, candidate RunRecord) RunRecord {
	if existing.ID == "" {
		return candidate
	}
	if candidate.Terminal != existing.Terminal {
		if candidate.Terminal {
			return candidate
		}
		return existing
	}
	if candidate.UpdatedAt.After(existing.UpdatedAt) {
		return candidate
	}
	if existing.UpdatedAt.After(candidate.UpdatedAt) {
		return existing
	}
	if len(candidate.StatusTimestamps.Raw) > len(existing.StatusTimestamps.Raw) {
		return candidate
	}
	// Preserve relation IDs if candidate has them and existing did not.
	if len(candidate.PolicyCheckIDs) > len(existing.PolicyCheckIDs) ||
		len(candidate.TaskStageIDs) > len(existing.TaskStageIDs) ||
		(candidate.CostEstimateID != "" && existing.CostEstimateID == "") {
		return candidate
	}
	return existing
}

func durationSamples(d RunDurations) []struct {
	phase   string
	seconds float64
} {
	var out []struct {
		phase   string
		seconds float64
	}
	if d.QueueSeconds != nil {
		out = append(out, struct {
			phase   string
			seconds float64
		}{phase: "queue", seconds: *d.QueueSeconds})
	}
	if d.PlanSeconds != nil {
		out = append(out, struct {
			phase   string
			seconds float64
		}{phase: "plan", seconds: *d.PlanSeconds})
	}
	if d.ApplySeconds != nil {
		out = append(out, struct {
			phase   string
			seconds float64
		}{phase: "apply", seconds: *d.ApplySeconds})
	}
	if d.TotalSeconds != nil {
		out = append(out, struct {
			phase   string
			seconds float64
		}{phase: "total", seconds: *d.TotalSeconds})
	}
	return out
}

func sortedRunIDs(m map[string]RunRecord) []string {
	ids := make([]string, 0, len(m))
	for id := range m {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

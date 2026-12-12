package rundetail

import (
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/runs"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

type planAttributes struct {
	HasChanges                 *bool             `json:"has-changes"`
	ResourceAdditions          *int              `json:"resource-additions"`
	ResourceChanges            *int              `json:"resource-changes"`
	ResourceDestructions       *int              `json:"resource-destructions"`
	ResourceImports            *int              `json:"resource-imports"`
	Status                     string            `json:"status"`
	StatusTimestamps           map[string]string `json:"status-timestamps"`
	StructuredRunOutputEnabled *bool             `json:"structured-run-output-enabled"`
}

type applyAttributes struct {
	Status               string            `json:"status"`
	StatusTimestamps     map[string]string `json:"status-timestamps"`
	ResourceAdditions    *int              `json:"resource-additions"`
	ResourceChanges      *int              `json:"resource-changes"`
	ResourceDestructions *int              `json:"resource-destructions"`
	ResourceImports      *int              `json:"resource-imports"`
}

type configVersionAttributes struct {
	AutoQueueRuns    *bool             `json:"auto-queue-runs"`
	Error            string            `json:"error"`
	ErrorMessage     string            `json:"error-message"`
	Provisional      *bool             `json:"provisional"`
	Source           string            `json:"source"`
	Speculative      *bool             `json:"speculative"`
	Status           string            `json:"status"`
	StatusTimestamps map[string]string `json:"status-timestamps"`
}

type enumNormalizers struct {
	planStatus          telemetry.DimensionSpec
	planDurationStatus  telemetry.DimensionSpec
	applyStatus         telemetry.DimensionSpec
	applyDurationStatus telemetry.DimensionSpec
	durationPhase       telemetry.DimensionSpec
	hasChanges          telemetry.DimensionSpec
	cvSource            telemetry.DimensionSpec
	cvStatus            telemetry.DimensionSpec
	uploadFailureReason telemetry.DimensionSpec
}

// IsTerminalPlanStatus reports whether rawStatus is a final HCP Terraform plan status.
func IsTerminalPlanStatus(rawStatus string) bool {
	switch normalizeRawEnum(rawStatus) {
	case "finished", "errored", "canceled", "unreachable":
		return true
	default:
		return false
	}
}

// IsTerminalApplyStatus reports whether rawStatus is a final HCP Terraform apply status.
func IsTerminalApplyStatus(rawStatus string) bool {
	switch normalizeRawEnum(rawStatus) {
	case "finished", "errored", "canceled", "unreachable":
		return true
	default:
		return false
	}
}

// IsTerminalConfigVersionStatus reports whether rawStatus is a settled
// configuration version processing status (uploaded, archived, or errored).
func IsTerminalConfigVersionStatus(rawStatus string) bool {
	switch normalizeRawEnum(rawStatus) {
	case "uploaded", "archived", "errored":
		return true
	default:
		return false
	}
}

func decodePlanResource(
	item transport.Resource,
	run runs.RunRecord,
	norm enumNormalizers,
) (PlanRecord, error) {
	var attrs planAttributes
	if err := item.DecodeAttributes(&attrs); err != nil {
		return PlanRecord{}, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("decode plan %q attributes", item.ID),
			Cause:   err,
		}
	}

	rawStatus := normalizeRawEnum(attrs.Status)
	normStatus := norm.planStatus.Normalize(rawStatus)
	terminal := IsTerminalPlanStatus(rawStatus)
	st := parseStatusTimestamps(attrs.StatusTimestamps)
	var durations PhaseDurations
	if terminal {
		durations = computePhaseDurations(st, rawStatus)
	}

	return PlanRecord{
		ID:                         item.ID,
		RunID:                      run.ID,
		OrganizationID:             run.OrganizationID,
		WorkspaceID:                run.WorkspaceID,
		ProjectID:                  run.ProjectID,
		Status:                     normStatus,
		RawStatus:                  rawStatus,
		Terminal:                   terminal,
		HasChanges:                 cloneBoolPtr(attrs.HasChanges),
		ResourceAdditions:          sanitizeNonNegativeIntPtr(attrs.ResourceAdditions),
		ResourceChanges:            sanitizeNonNegativeIntPtr(attrs.ResourceChanges),
		ResourceDestructions:       sanitizeNonNegativeIntPtr(attrs.ResourceDestructions),
		ResourceImports:            sanitizeNonNegativeIntPtr(attrs.ResourceImports),
		StructuredRunOutputEnabled: cloneBoolPtr(attrs.StructuredRunOutputEnabled),
		StatusTimestamps:           st,
		Durations:                  durations,
	}, nil
}

func decodeApplyResource(
	item transport.Resource,
	run runs.RunRecord,
	norm enumNormalizers,
) (ApplyRecord, error) {
	var attrs applyAttributes
	if err := item.DecodeAttributes(&attrs); err != nil {
		return ApplyRecord{}, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("decode apply %q attributes", item.ID),
			Cause:   err,
		}
	}

	rawStatus := normalizeRawEnum(attrs.Status)
	normStatus := norm.applyStatus.Normalize(rawStatus)
	terminal := IsTerminalApplyStatus(rawStatus)
	st := parseStatusTimestamps(attrs.StatusTimestamps)
	var durations PhaseDurations
	if terminal {
		durations = computePhaseDurations(st, rawStatus)
	}

	return ApplyRecord{
		ID:                   item.ID,
		RunID:                run.ID,
		OrganizationID:       run.OrganizationID,
		WorkspaceID:          run.WorkspaceID,
		ProjectID:            run.ProjectID,
		Status:               normStatus,
		RawStatus:            rawStatus,
		Terminal:             terminal,
		ResourceAdditions:    sanitizeNonNegativeIntPtr(attrs.ResourceAdditions),
		ResourceChanges:      sanitizeNonNegativeIntPtr(attrs.ResourceChanges),
		ResourceDestructions: sanitizeNonNegativeIntPtr(attrs.ResourceDestructions),
		ResourceImports:      sanitizeNonNegativeIntPtr(attrs.ResourceImports),
		StatusTimestamps:     st,
		Durations:            durations,
	}, nil
}

func decodeConfigVersionResource(
	item transport.Resource,
	run runs.RunRecord,
	norm enumNormalizers,
) (ConfigVersionRecord, error) {
	var attrs configVersionAttributes
	if err := item.DecodeAttributes(&attrs); err != nil {
		return ConfigVersionRecord{}, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("decode configuration-version %q attributes", item.ID),
			Cause:   err,
		}
	}

	rawStatus := normalizeRawEnum(attrs.Status)
	normStatus := norm.cvStatus.Normalize(rawStatus)
	normSource := norm.cvSource.Normalize(normalizeConfigSource(attrs.Source))
	terminal := IsTerminalConfigVersionStatus(rawStatus)
	st := parseStatusTimestamps(attrs.StatusTimestamps)

	// Map upstream error / error-message strictly to a bounded enum reason and
	// immediately discard raw error text so free text never leaves this function.
	isFailure, reason := classifyUploadFailure(rawStatus, attrs.Error, attrs.ErrorMessage, norm.uploadFailureReason)

	return ConfigVersionRecord{
		ID:               item.ID,
		RunID:            run.ID,
		OrganizationID:   run.OrganizationID,
		WorkspaceID:      run.WorkspaceID,
		ProjectID:        run.ProjectID,
		Status:           normStatus,
		RawStatus:        rawStatus,
		Terminal:         terminal,
		Source:           normSource,
		Speculative:      cloneBoolPtr(attrs.Speculative),
		AutoQueueRuns:    cloneBoolPtr(attrs.AutoQueueRuns),
		Provisional:      cloneBoolPtr(attrs.Provisional),
		IsUploadFailure:  isFailure,
		FailureReason:    reason,
		StatusTimestamps: st,
	}, nil
}

func normalizeRawEnum(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	s = strings.ReplaceAll(s, "-", "_")
	return s
}

func normalizeConfigSource(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	return strings.ReplaceAll(s, "_", "-")
}

func sanitizeNonNegativeIntPtr(p *int) *int {
	if p == nil || *p < 0 {
		return nil
	}
	v := *p
	return &v
}

func classifyUploadFailure(rawStatus, rawErr, rawErrMsg string, reasonSpec telemetry.DimensionSpec) (bool, string) {
	hasErrText := strings.TrimSpace(rawErr) != "" || strings.TrimSpace(rawErrMsg) != ""
	if rawStatus != "errored" && !hasErrText {
		return false, "none"
	}

	combined := strings.ToLower(strings.TrimSpace(rawErr) + " " + strings.TrimSpace(rawErrMsg))
	var candidate string
	switch {
	case containsAny(combined, "timeout", "timed out", "deadline"):
		candidate = "upload_timeout"
	case containsAny(combined, "permission", "unauthorized", "forbidden", "access denied", "401", "403", "token"):
		candidate = "permission_denied"
	case containsAny(combined, "not found", "404", "does not exist", "missing"):
		candidate = "not_found"
	case containsAny(combined, "tar", "gzip", "zip", "archive", "corrupt", "malformed", "too large", "size limit"):
		candidate = "archive_invalid"
	case containsAny(combined, "vcs", "git", "clone", "fetch", "repository", "branch", "commit", "ssh", "oauth", "webhook", "ingress"):
		candidate = "vcs_fetch_failed"
	case containsAny(combined, "storage", "bucket", "s3", "gcs", "blob", "upload"):
		candidate = "storage_error"
	default:
		candidate = telemetry.ValueUnknown
	}
	return true, reasonSpec.Normalize(candidate)
}

func containsAny(haystack string, needles ...string) bool {
	for _, n := range needles {
		if strings.Contains(haystack, n) {
			return true
		}
	}
	return false
}

func parseStatusTimestamps(raw map[string]string) map[string]time.Time {
	if len(raw) == 0 {
		return nil
	}
	out := make(map[string]time.Time, len(raw))
	for k, v := range raw {
		ts := parseOptionalTime(v)
		if ts.IsZero() {
			continue
		}
		key := strings.ToLower(strings.TrimSpace(k))
		if key != "" {
			out[key] = ts
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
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

// computePhaseDurations derives queue, execution, and total durations strictly
// from ordered upstream status-timestamps. Any segment whose timestamps are
// missing or reversed (end < start) is omitted as nil.
func computePhaseDurations(st map[string]time.Time, rawStatus string) PhaseDurations {
	if len(st) == 0 {
		return PhaseDurations{}
	}

	var out PhaseDurations
	queuedAt := firstNonZeroTime(st["queued-at"], st["managed-queued-at"], st["agent-queued-at"])
	startedAt := st["started-at"]
	terminalAt := terminalPhaseTimestamp(st, rawStatus)

	if !queuedAt.IsZero() && !startedAt.IsZero() {
		if d, ok := orderedDurationSeconds(queuedAt, startedAt); ok {
			out.QueueSeconds = floatPtr(d)
		}
	}

	if !startedAt.IsZero() && !terminalAt.IsZero() {
		if d, ok := orderedDurationSeconds(startedAt, terminalAt); ok {
			out.ExecutionSeconds = floatPtr(d)
		}
	}

	if !terminalAt.IsZero() {
		startAt := firstNonZeroTime(queuedAt, startedAt)
		if !startAt.IsZero() && !hasLaterTimestamp(st, terminalAt) {
			if d, ok := orderedDurationSeconds(startAt, terminalAt); ok {
				out.TotalSeconds = floatPtr(d)
			}
		}
	}

	return out
}

func terminalPhaseTimestamp(st map[string]time.Time, rawStatus string) time.Time {
	switch rawStatus {
	case "finished":
		return st["finished-at"]
	case "errored":
		return firstNonZeroTime(st["errored-at"], st["finished-at"])
	case "canceled":
		return firstNonZeroTime(st["force-canceled-at"], st["canceled-at"])
	case "unreachable":
		return st["unreachable-at"]
	default:
		return time.Time{}
	}
}

func firstNonZeroTime(candidates ...time.Time) time.Time {
	for _, t := range candidates {
		if !t.IsZero() {
			return t
		}
	}
	return time.Time{}
}

func hasLaterTimestamp(st map[string]time.Time, bound time.Time) bool {
	for _, ts := range st {
		if ts.After(bound) {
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

func durationSamples(d PhaseDurations) []struct {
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
	if d.ExecutionSeconds != nil {
		out = append(out, struct {
			phase   string
			seconds float64
		}{phase: "execution", seconds: *d.ExecutionSeconds})
	}
	if d.TotalSeconds != nil {
		out = append(out, struct {
			phase   string
			seconds float64
		}{phase: "total", seconds: *d.TotalSeconds})
	}
	return out
}

func bestSourceTimestamp(st map[string]time.Time, rawStatus string, fallback time.Time) time.Time {
	if len(st) > 0 {
		if ts := terminalPhaseTimestamp(st, rawStatus); !ts.IsZero() {
			return ts
		}
		hyphenKey := strings.ReplaceAll(rawStatus, "_", "-") + "-at"
		if ts, ok := st[hyphenKey]; ok && !ts.IsZero() {
			return ts
		}
		if rawStatus == "running" {
			if ts, ok := st["started-at"]; ok && !ts.IsZero() {
				return ts
			}
		}
		var latest time.Time
		for _, ts := range st {
			if ts.After(latest) {
				latest = ts
			}
		}
		if !latest.IsZero() {
			return latest
		}
	}
	return fallback.UTC()
}

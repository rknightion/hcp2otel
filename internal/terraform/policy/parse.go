package policy

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

// Narrow metadata-only attribute structs. Policy bodies, Sentinel/OPA output
// text, advisory/failure messages, override comments, task result messages,
// descriptions, VCS configs, tag selectors, and callback URLs are intentionally
// omitted so they are never decoded or retained in memory.

type policySetAttributes struct {
	Kind           string `json:"kind"`
	Global         *bool  `json:"global"`
	ScopingType    string `json:"scoping-type"`
	Overridable    *bool  `json:"overridable"`
	PolicyCount    int    `json:"policy-count"`
	WorkspaceCount int    `json:"workspace-count"`
	ProjectCount   int    `json:"project-count"`
	StackCount     int    `json:"stack-count"`
	Versioned      bool   `json:"versioned"`
	AgentEnabled   bool   `json:"agent-enabled"`
	CreatedAt      string `json:"created-at"`
	UpdatedAt      string `json:"updated-at"`
}

type policyCheckResultAttributes struct {
	Result         bool `json:"result"`
	Passed         int  `json:"passed"`
	TotalFailed    int  `json:"total-failed"`
	HardFailed     int  `json:"hard-failed"`
	SoftFailed     int  `json:"soft-failed"`
	AdvisoryFailed int  `json:"advisory-failed"`
	DurationMS     int  `json:"duration-ms"`
}

type policyCheckAttributes struct {
	Scope            string                       `json:"scope"`
	Status           string                       `json:"status"`
	Result           *policyCheckResultAttributes `json:"result"`
	StatusTimestamps map[string]string            `json:"status-timestamps"`
}

type policyEvaluationResultCount struct {
	Passed          int `json:"passed"`
	AdvisoryFailed  int `json:"advisory-failed"`
	MandatoryFailed int `json:"mandatory-failed"`
	SoftFailed      int `json:"soft-failed"`
	HardFailed      int `json:"hard-failed"`
	Errored         int `json:"errored"`
}

type policyEvaluationAttributes struct {
	Status           string                       `json:"status"`
	StageType        string                       `json:"stage-type"`
	PolicyKind       string                       `json:"policy-kind"`
	EnforcementLevel string                       `json:"enforcement-level"`
	Overridable      *bool                        `json:"overridable"`
	ResultCount      *policyEvaluationResultCount `json:"result-count"`
	CreatedAt        string                       `json:"created-at"`
	UpdatedAt        string                       `json:"updated-at"`
	StatusTimestamps map[string]string            `json:"status-timestamps"`
}

type taskStageAttributes struct {
	Stage            string            `json:"stage"`
	Status           string            `json:"status"`
	CreatedAt        string            `json:"created-at"`
	UpdatedAt        string            `json:"updated-at"`
	StatusTimestamps map[string]string `json:"status-timestamps"`
}

type taskResultAttributes struct {
	Stage                    string            `json:"stage"`
	Status                   string            `json:"status"`
	WorkspaceTaskEnforcement string            `json:"workspace-task-enforcement-level"`
	EnforcementLevel         string            `json:"enforcement-level"`
	IsSpeculative            bool              `json:"is-speculative"`
	OutcomesCount            int               `json:"task-result-outcomes-count"`
	CreatedAt                string            `json:"created-at"`
	UpdatedAt                string            `json:"updated-at"`
	StatusTimestamps         map[string]string `json:"status-timestamps"`
}

// policySetOutcomeAttributes decodes only bounded outcome counts and override
// posture. policy-set-name, policy-set-description, policy-set-result-url,
// error, outcomes, warnings, parameter values, and console logs are omitted.
type policySetOutcomeAttributes struct {
	Overridable      *bool                        `json:"overridable"`
	Overridden       *bool                        `json:"overridden"`
	Status           string                       `json:"status"`
	EnforcementLevel string                       `json:"enforcement-level"`
	ResultCount      *policyEvaluationResultCount `json:"result-count"`
	CreatedAt        string                       `json:"created-at"`
	UpdatedAt        string                       `json:"updated-at"`
}

// taskResultOutcomeAttributes decodes only safe creation timestamp metadata.
// outcome-id, description, tags, url, message, and body are intentionally omitted.
type taskResultOutcomeAttributes struct {
	CreatedAt string `json:"created-at"`
}

// NormalizePolicyKind maps an upstream policy kind to PolicyKinds.
func NormalizePolicyKind(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "sentinel":
		return "sentinel"
	case "opa":
		return "opa"
	default:
		return telemetry.ValueUnknown
	}
}

// NormalizePolicySetScope maps policy-set scoping metadata to PolicySetScopes.
func NormalizePolicySetScope(
	global bool,
	scopingType string,
	projCount, wsCount, stackCount int,
	hasProjRel, hasWSRel, hasStackRel bool,
) string {
	if global {
		return "global"
	}
	switch strings.ToLower(strings.TrimSpace(scopingType)) {
	case "global":
		return "global"
	case "project", "projects":
		return "project"
	case "workspace", "workspaces":
		return "workspace"
	case "stack", "stacks":
		return "stack"
	case "tag", "tags":
		return "tag"
	}
	switch {
	case projCount > 0 || hasProjRel:
		return "project"
	case wsCount > 0 || hasWSRel:
		return "workspace"
	case stackCount > 0 || hasStackRel:
		return "stack"
	default:
		return telemetry.ValueUnknown
	}
}

// NormalizePolicyEnforcement maps an upstream enforcement level to telemetry.PolicyEnforcements.
func NormalizePolicyEnforcement(raw string) string {
	norm := strings.ReplaceAll(strings.ToLower(strings.TrimSpace(raw)), "-", "_")
	switch norm {
	case "advisory":
		return "advisory"
	case "soft_mandatory":
		return "soft_mandatory"
	case "hard_mandatory":
		return "hard_mandatory"
	default:
		return telemetry.ValueUnknown
	}
}

// NormalizeTaskStage maps a run task stage name to TaskStageNames.
func NormalizeTaskStage(raw string) string {
	norm := strings.ReplaceAll(strings.ToLower(strings.TrimSpace(raw)), "-", "_")
	switch norm {
	case "pre_plan":
		return "pre_plan"
	case "post_plan":
		return "post_plan"
	case "pre_apply":
		return "pre_apply"
	case "post_apply":
		return "post_apply"
	default:
		return telemetry.ValueUnknown
	}
}

// NormalizeTaskStatus maps a task stage or task result status to TaskStatuses.
func NormalizeTaskStatus(raw string) string {
	norm := strings.ReplaceAll(strings.ToLower(strings.TrimSpace(raw)), "-", "_")
	switch norm {
	case "passed":
		return "passed"
	case "failed":
		return "failed"
	case "errored":
		return "errored"
	case "canceled", "cancelled":
		return "canceled"
	case "unreachable":
		return "unreachable"
	default:
		return telemetry.ValueUnknown
	}
}

// NormalizeTaskEnforcement maps a run task enforcement level to TaskEnforcements.
func NormalizeTaskEnforcement(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "advisory":
		return "advisory"
	case "mandatory":
		return "mandatory"
	default:
		return telemetry.ValueUnknown
	}
}

func isInProgressPolicyStatus(normStatus string) bool {
	switch normStatus {
	case "pending", "queued", "running", "checking":
		return true
	default:
		return false
	}
}

func isInProgressTaskStatus(normStatus string) bool {
	switch normStatus {
	case "pending", "queued", "running":
		return true
	default:
		return false
	}
}

func decodePolicySetResource(item transport.Resource, orgID string) (PolicySetRecord, error) {
	var attrs policySetAttributes
	if err := item.DecodeAttributes(&attrs); err != nil {
		return PolicySetRecord{}, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("malformed policy-set attributes for %q", item.ID),
		}
	}

	hasProjRel := len(item.RelationshipIDs("projects")) > 0
	hasWSRel := len(item.RelationshipIDs("workspaces")) > 0
	hasStackRel := len(item.RelationshipIDs("stacks")) > 0

	globalVal := attrs.Global != nil && *attrs.Global
	globalState := boolPtrState(attrs.Global)
	overridableVal := attrs.Overridable != nil && *attrs.Overridable
	overridableState := boolPtrState(attrs.Overridable)

	return PolicySetRecord{
		ID:             item.ID,
		OrganizationID: orgID,
		Kind:           NormalizePolicyKind(attrs.Kind),
		PolicyScope: NormalizePolicySetScope(
			globalVal,
			attrs.ScopingType,
			attrs.ProjectCount,
			attrs.WorkspaceCount,
			attrs.StackCount,
			hasProjRel,
			hasWSRel,
			hasStackRel,
		),
		Global:           globalVal,
		GlobalState:      globalState,
		Overridable:      overridableVal,
		OverridableState: overridableState,
		PolicyCount:      attrs.PolicyCount,
		WorkspaceCount:   attrs.WorkspaceCount,
		ProjectCount:     attrs.ProjectCount,
		StackCount:       attrs.StackCount,
		Versioned:        attrs.Versioned,
		AgentEnabled:     attrs.AgentEnabled,
		CreatedAt:        parseOptionalTime(attrs.CreatedAt),
		UpdatedAt:        parseOptionalTime(attrs.UpdatedAt),
	}, nil
}

func decodePolicyCheckResource(
	item transport.Resource,
	orgID, runID, workspaceID, projectID string,
	runTerminal bool,
	observedAt time.Time,
) (PolicyCheckRecord, error) {
	var attrs policyCheckAttributes
	if err := item.DecodeAttributes(&attrs); err != nil {
		return PolicyCheckRecord{}, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("malformed policy-check attributes for %q", item.ID),
		}
	}

	if relRunID, ok := item.RelationshipID("run"); ok && runID == "" {
		runID = relRunID
	}

	rawStatus := normalizeRawToken(attrs.Status)
	rec := PolicyCheckRecord{
		ID:             item.ID,
		RunID:          runID,
		OrganizationID: orgID,
		WorkspaceID:    workspaceID,
		ProjectID:      projectID,
		Source:         "policy_check",
		PolicyKind:     "sentinel",
		Stage:          "post_plan",
		Scope:          strings.ToLower(strings.TrimSpace(attrs.Scope)),
		RawStatus:      rawStatus,
		SourceTime:     bestTimestamp(attrs.StatusTimestamps, "", "", rawStatus),
		ObservedAt:     observedAt.UTC(),
	}

	if attrs.Result != nil {
		rec.PassedCount = attrs.Result.Passed
		rec.AdvisoryFailedCount = attrs.Result.AdvisoryFailed
		rec.SoftFailedCount = attrs.Result.SoftFailed
		rec.HardFailedCount = attrs.Result.HardFailed
	}

	if isInProgressPolicyStatus(rawStatus) {
		rec.HasOutcome = false
		rec.Terminal = false
		rec.Enforcement = telemetry.ValueUnknown
		rec.Result = telemetry.ValueUnknown
		return rec, nil
	}

	rec.HasOutcome = true
	switch rawStatus {
	case "overridden":
		rec.Enforcement = "soft_mandatory"
		rec.Result = "overridden"
		rec.Overridden = true
		rec.Terminal = true
	case "hard_failed":
		rec.Enforcement = "hard_mandatory"
		rec.Result = "hard_failed"
		rec.Terminal = true
	case "soft_failed":
		rec.Enforcement = "soft_mandatory"
		rec.Result = "soft_failed"
		rec.Terminal = runTerminal
	case "errored", "unreachable":
		rec.Enforcement = telemetry.ValueUnknown
		rec.Result = "errored"
		rec.Terminal = true
	case "canceled", "cancelled":
		rec.Enforcement = telemetry.ValueUnknown
		rec.Result = "canceled"
		rec.Terminal = true
	case "passed":
		if rec.AdvisoryFailedCount > 0 {
			rec.Enforcement = "advisory"
			rec.Result = "soft_failed"
		} else {
			rec.Enforcement = telemetry.ValueUnknown
			rec.Result = "passed"
		}
		rec.Terminal = true
	default:
		rec.Enforcement = telemetry.ValueUnknown
		rec.Result = telemetry.ValueUnknown
		rec.Terminal = true
	}
	return rec, nil
}

func decodePolicyEvaluationResource(
	item transport.Resource,
	source string,
	orgID, runID, workspaceID, projectID, fallbackStage string,
	runTerminal bool,
	observedAt time.Time,
) (PolicyCheckRecord, error) {
	var attrs policyEvaluationAttributes
	if err := item.DecodeAttributes(&attrs); err != nil {
		return PolicyCheckRecord{}, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("malformed policy-evaluation attributes for %q", item.ID),
		}
	}

	if relRunID, ok := item.RelationshipID("run"); ok && runID == "" {
		runID = relRunID
	}

	rawStatus := normalizeRawToken(attrs.Status)
	stage := NormalizeTaskStage(attrs.StageType)
	if stage == telemetry.ValueUnknown && fallbackStage != "" {
		stage = NormalizeTaskStage(fallbackStage)
	}

	rec := PolicyCheckRecord{
		ID:             item.ID,
		RunID:          runID,
		OrganizationID: orgID,
		WorkspaceID:    workspaceID,
		ProjectID:      projectID,
		Source:         source,
		PolicyKind:     NormalizePolicyKind(attrs.PolicyKind),
		Stage:          stage,
		RawStatus:      rawStatus,
		SourceTime:     bestTimestamp(attrs.StatusTimestamps, attrs.UpdatedAt, attrs.CreatedAt, rawStatus),
		ObservedAt:     observedAt.UTC(),
	}

	if attrs.ResultCount != nil {
		rec.PassedCount = attrs.ResultCount.Passed
		rec.AdvisoryFailedCount = attrs.ResultCount.AdvisoryFailed
		rec.MandatoryFailedCount = attrs.ResultCount.MandatoryFailed
		rec.SoftFailedCount = attrs.ResultCount.SoftFailed
		rec.HardFailedCount = attrs.ResultCount.HardFailed
		rec.ErroredCount = attrs.ResultCount.Errored
	}

	if isInProgressPolicyStatus(rawStatus) {
		rec.HasOutcome = false
		rec.Terminal = false
		rec.Enforcement = telemetry.ValueUnknown
		rec.Result = telemetry.ValueUnknown
		return rec, nil
	}

	explicitEnf := NormalizePolicyEnforcement(attrs.EnforcementLevel)
	rec.HasOutcome = true

	switch rawStatus {
	case "overridden":
		rec.Enforcement = "soft_mandatory"
		rec.Result = "overridden"
		rec.Overridden = true
		rec.Terminal = true
	case "soft_failed":
		rec.Enforcement = "soft_mandatory"
		rec.Result = "soft_failed"
		rec.Terminal = runTerminal
	case "hard_failed":
		rec.Enforcement = "hard_mandatory"
		rec.Result = "hard_failed"
		rec.Terminal = true
	case "errored", "unreachable":
		rec.Enforcement = telemetry.ValueUnknown
		rec.Result = "errored"
		rec.Terminal = true
	case "canceled", "cancelled":
		rec.Enforcement = telemetry.ValueUnknown
		rec.Result = "canceled"
		rec.Terminal = true
	case "failed":
		rec.Enforcement, rec.Result, rec.Terminal = classifyFailedPolicyEvaluation(attrs, explicitEnf, runTerminal)
	case "passed":
		if rec.AdvisoryFailedCount > 0 {
			rec.Enforcement = "advisory"
			rec.Result = "soft_failed"
		} else {
			rec.Enforcement = explicitEnf
			rec.Result = "passed"
		}
		rec.Terminal = true
	default:
		rec.Enforcement = explicitEnf
		rec.Result = telemetry.ValueUnknown
		rec.Terminal = true
	}

	return rec, nil
}

func classifyFailedPolicyEvaluation(
	attrs policyEvaluationAttributes,
	explicitEnf string,
	runTerminal bool,
) (enforcement, result string, terminal bool) {
	overridable := attrs.Overridable != nil && *attrs.Overridable
	if rc := attrs.ResultCount; rc != nil {
		switch {
		case rc.HardFailed > 0:
			return "hard_mandatory", "hard_failed", true
		case rc.SoftFailed > 0:
			return "soft_mandatory", "soft_failed", runTerminal
		case rc.MandatoryFailed > 0:
			if overridable || explicitEnf == "soft_mandatory" {
				return "soft_mandatory", "soft_failed", runTerminal
			}
			return "hard_mandatory", "hard_failed", true
		case rc.AdvisoryFailed > 0:
			return "advisory", "soft_failed", true
		case rc.Errored > 0:
			return telemetry.ValueUnknown, "errored", true
		}
	}

	switch {
	case explicitEnf == "soft_mandatory" || overridable:
		return "soft_mandatory", "soft_failed", runTerminal
	case explicitEnf == "advisory":
		return "advisory", "soft_failed", true
	case explicitEnf == "hard_mandatory":
		return "hard_mandatory", "hard_failed", true
	default:
		return "hard_mandatory", "hard_failed", true
	}
}

func decodeTaskStageResource(
	item transport.Resource,
	orgID, runID, workspaceID, projectID string,
	observedAt time.Time,
) (TaskStageRecord, error) {
	var attrs taskStageAttributes
	if err := item.DecodeAttributes(&attrs); err != nil {
		return TaskStageRecord{}, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("malformed task-stage attributes for %q", item.ID),
		}
	}

	if relRunID, ok := item.RelationshipID("run"); ok && runID == "" {
		runID = relRunID
	}

	rawStatus := normalizeRawToken(attrs.Status)
	terminal := !isInProgressTaskStatus(rawStatus)
	status := NormalizeTaskStatus(rawStatus)
	if !terminal {
		status = rawStatus
	}

	return TaskStageRecord{
		ID:                  item.ID,
		RunID:               runID,
		OrganizationID:      orgID,
		WorkspaceID:         workspaceID,
		ProjectID:           projectID,
		Stage:               NormalizeTaskStage(attrs.Stage),
		Status:              status,
		RawStatus:           rawStatus,
		Terminal:            terminal,
		TaskResultIDs:       item.RelationshipIDs("task-results"),
		PolicyEvaluationIDs: item.RelationshipIDs("policy-evaluations"),
		SourceTime:          bestTimestamp(attrs.StatusTimestamps, attrs.UpdatedAt, attrs.CreatedAt, rawStatus),
		ObservedAt:          observedAt.UTC(),
	}, nil
}

func decodeTaskResultResource(
	item transport.Resource,
	orgID, runID, taskStageID, workspaceID, projectID, fallbackStage string,
	observedAt time.Time,
) (TaskResultRecord, error) {
	var attrs taskResultAttributes
	if err := item.DecodeAttributes(&attrs); err != nil {
		return TaskResultRecord{}, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("malformed task-result attributes for %q", item.ID),
		}
	}

	if relStageID, ok := item.RelationshipID("task-stage"); ok && taskStageID == "" {
		taskStageID = relStageID
	}

	stage := NormalizeTaskStage(attrs.Stage)
	if stage == telemetry.ValueUnknown && fallbackStage != "" {
		stage = NormalizeTaskStage(fallbackStage)
	}

	enfRaw := attrs.WorkspaceTaskEnforcement
	if strings.TrimSpace(enfRaw) == "" {
		enfRaw = attrs.EnforcementLevel
	}

	rawStatus := normalizeRawToken(attrs.Status)
	terminal := !isInProgressTaskStatus(rawStatus)
	status := NormalizeTaskStatus(rawStatus)
	if !terminal {
		status = rawStatus
	}

	return TaskResultRecord{
		ID:             item.ID,
		TaskStageID:    taskStageID,
		RunID:          runID,
		OrganizationID: orgID,
		WorkspaceID:    workspaceID,
		ProjectID:      projectID,
		Stage:          stage,
		Enforcement:    NormalizeTaskEnforcement(enfRaw),
		Status:         status,
		RawStatus:      rawStatus,
		Terminal:       terminal,
		IsSpeculative:  attrs.IsSpeculative,
		OutcomesCount:  attrs.OutcomesCount,
		SourceTime:     bestTimestamp(attrs.StatusTimestamps, attrs.UpdatedAt, attrs.CreatedAt, rawStatus),
		ObservedAt:     observedAt.UTC(),
	}, nil
}

func decodePolicySetOutcomeResource(
	item transport.Resource,
	source string,
	parent PolicyCheckRecord,
	observedAt time.Time,
) (PolicySetOutcomeRecord, error) {
	var attrs policySetOutcomeAttributes
	if err := item.DecodeAttributes(&attrs); err != nil {
		return PolicySetOutcomeRecord{}, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("malformed policy-set-outcome attributes for %q", item.ID),
		}
	}

	overridableVal := attrs.Overridable != nil && *attrs.Overridable
	overridableState := boolPtrState(attrs.Overridable)
	rawStatus := normalizeRawToken(attrs.Status)
	explicitEnf := NormalizePolicyEnforcement(attrs.EnforcementLevel)

	sourceTime := parseOptionalTime(attrs.UpdatedAt)
	if sourceTime.IsZero() {
		sourceTime = parseOptionalTime(attrs.CreatedAt)
	}
	if sourceTime.IsZero() {
		sourceTime = parent.SourceTime
	}

	rec := PolicySetOutcomeRecord{
		ID:               item.ID,
		EvaluationID:     parent.ID,
		RunID:            parent.RunID,
		OrganizationID:   parent.OrganizationID,
		WorkspaceID:      parent.WorkspaceID,
		ProjectID:        parent.ProjectID,
		Source:           source,
		PolicyKind:       parent.PolicyKind,
		Stage:            parent.Stage,
		Overridable:      overridableVal,
		OverridableState: overridableState,
		SourceTime:       sourceTime,
		ObservedAt:       observedAt.UTC(),
	}

	if rc := attrs.ResultCount; rc != nil {
		rec.PassedCount = clampNonNegative(rc.Passed)
		rec.AdvisoryFailedCount = clampNonNegative(rc.AdvisoryFailed)
		rec.MandatoryFailedCount = clampNonNegative(rc.MandatoryFailed)
		rec.SoftFailedCount = clampNonNegative(rc.SoftFailed)
		rec.HardFailedCount = clampNonNegative(rc.HardFailed)
		rec.ErroredCount = clampNonNegative(rc.Errored)
	}

	explicitOverriddenTrue := attrs.Overridden != nil && *attrs.Overridden
	explicitOverriddenFalse := attrs.Overridden != nil && !*attrs.Overridden
	hasSoftOrOverridableFailure := rec.SoftFailedCount > 0 ||
		(rec.MandatoryFailedCount > 0 && overridableVal) ||
		rawStatus == "soft_failed" ||
		(rawStatus == "failed" && overridableVal && rec.HardFailedCount == 0)
	if explicitOverriddenTrue || rawStatus == "overridden" ||
		(parent.Overridden && !explicitOverriddenFalse && rawStatus != "passed" && hasSoftOrOverridableFailure) {
		rec.Overridden = true
		rec.Enforcement = "soft_mandatory"
		rec.Result = "overridden"
		return rec, nil
	}

	switch rawStatus {
	case "soft_failed":
		rec.Enforcement = "soft_mandatory"
		rec.Result = "soft_failed"
	case "hard_failed":
		rec.Enforcement = "hard_mandatory"
		rec.Result = "hard_failed"
	case "errored", "unreachable":
		rec.Enforcement = telemetry.ValueUnknown
		rec.Result = "errored"
	case "canceled", "cancelled":
		rec.Enforcement = telemetry.ValueUnknown
		rec.Result = "canceled"
	case "failed":
		evalAttrs := policyEvaluationAttributes{
			Overridable: attrs.Overridable,
			ResultCount: attrs.ResultCount,
		}
		rec.Enforcement, rec.Result, _ = classifyFailedPolicyEvaluation(evalAttrs, explicitEnf, true)
	case "passed":
		if rec.AdvisoryFailedCount > 0 {
			rec.Enforcement = "advisory"
			rec.Result = "soft_failed"
		} else {
			rec.Enforcement = explicitEnf
			rec.Result = "passed"
		}
	case "":
		rec.Enforcement, rec.Result = classifyPolicySetOutcomeFromCounts(attrs.ResultCount, overridableVal, explicitEnf)
	default:
		rec.Enforcement = explicitEnf
		rec.Result = telemetry.ValueUnknown
	}

	return rec, nil
}

func classifyPolicySetOutcomeFromCounts(
	rc *policyEvaluationResultCount,
	overridable bool,
	explicitEnf string,
) (enforcement, result string) {
	if rc == nil {
		return explicitEnf, telemetry.ValueUnknown
	}
	switch {
	case rc.HardFailed > 0:
		return "hard_mandatory", "hard_failed"
	case rc.SoftFailed > 0:
		return "soft_mandatory", "soft_failed"
	case rc.MandatoryFailed > 0:
		if overridable || explicitEnf == "soft_mandatory" {
			return "soft_mandatory", "soft_failed"
		}
		return "hard_mandatory", "hard_failed"
	case rc.Errored > 0:
		return telemetry.ValueUnknown, "errored"
	case rc.AdvisoryFailed > 0:
		return "advisory", "soft_failed"
	case rc.Passed > 0:
		return explicitEnf, "passed"
	default:
		return explicitEnf, "passed"
	}
}

func decodeTaskResultOutcomeResource(
	item transport.Resource,
	parent TaskResultRecord,
	observedAt time.Time,
) (TaskResultOutcomeRecord, error) {
	var attrs taskResultOutcomeAttributes
	if err := item.DecodeAttributes(&attrs); err != nil {
		return TaskResultOutcomeRecord{}, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("malformed task-result-outcome attributes for %q", item.ID),
		}
	}

	sourceTime := parseOptionalTime(attrs.CreatedAt)
	if sourceTime.IsZero() {
		sourceTime = parent.SourceTime
	}

	return TaskResultOutcomeRecord{
		ID:             item.ID,
		TaskResultID:   parent.ID,
		TaskStageID:    parent.TaskStageID,
		RunID:          parent.RunID,
		OrganizationID: parent.OrganizationID,
		WorkspaceID:    parent.WorkspaceID,
		ProjectID:      parent.ProjectID,
		Stage:          parent.Stage,
		Enforcement:    parent.Enforcement,
		Status:         parent.Status,
		SourceTime:     sourceTime,
		ObservedAt:     observedAt.UTC(),
	}, nil
}

func boolPtrState(v *bool) string {
	if v == nil {
		return telemetry.ValueUnknown
	}
	if *v {
		return "true"
	}
	return "false"
}

func clampNonNegative(n int) int {
	if n < 0 {
		return 0
	}
	return n
}

func hasRelatedCollection(item transport.Resource, relName string) bool {
	rel, ok := item.Relationships[relName]
	if !ok {
		return false
	}
	if ids, manyOK := rel.Many(); manyOK && len(ids) == 0 {
		return false
	}
	return true
}

func normalizeRawToken(raw string) string {
	return strings.ReplaceAll(strings.ToLower(strings.TrimSpace(raw)), "-", "_")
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

func bestTimestamp(statusTimestamps map[string]string, updatedAt, createdAt, rawStatus string) time.Time {
	if len(statusTimestamps) > 0 && rawStatus != "" {
		hyphenKey := strings.ReplaceAll(rawStatus, "_", "-") + "-at"
		if raw, ok := statusTimestamps[hyphenKey]; ok {
			if t := parseOptionalTime(raw); !t.IsZero() {
				return t
			}
		}
		// Pick the latest valid status timestamp if the exact key wasn't matched.
		var latest time.Time
		for _, raw := range statusTimestamps {
			if t := parseOptionalTime(raw); t.After(latest) {
				latest = t
			}
		}
		if !latest.IsZero() {
			return latest
		}
	}
	if t := parseOptionalTime(updatedAt); !t.IsZero() {
		return t
	}
	return parseOptionalTime(createdAt)
}

// sanitizeTransportError strips raw upstream JSON:API error details and
// arbitrary error strings so policy bodies, messages, or override comments
// echoed by an upstream error cannot leak into collector errors or logs, while
// preserving transport classification and Retry-After metadata.
func sanitizeTransportError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) {
		return context.Canceled
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return context.DeadlineExceeded
	}
	var te *transport.Error
	if errors.As(err, &te) {
		route := te.RouteTemplate
		if route == "" {
			route = telemetry.ValueUnknown
		}
		msg := fmt.Sprintf("upstream %s (route=%s status=%d)", te.Class, route, te.StatusCode)
		return &transport.Error{
			Class:          te.Class,
			AuthScope:      te.AuthScope,
			RouteTemplate:  te.RouteTemplate,
			PathTemplate:   te.PathTemplate,
			StatusCode:     te.StatusCode,
			RetryAfter:     te.RetryAfter,
			RateLimitReset: te.RateLimitReset,
			MayBeHidden:    te.MayBeHidden,
			Attempts:       te.Attempts,
			Message:        msg,
		}
	}
	return fmt.Errorf("policy: upstream request failed")
}

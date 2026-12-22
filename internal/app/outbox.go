package app

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/rknightion/hcp2otel/internal/checkpoint"
	"github.com/rknightion/hcp2otel/internal/otlp"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/telemetry/semconv"
	"github.com/rknightion/hcp2otel/internal/terraform/audit"
	"github.com/rknightion/hcp2otel/internal/terraform/policy"
	"github.com/rknightion/hcp2otel/internal/terraform/rundetail"
	"github.com/rknightion/hcp2otel/internal/terraform/runs"
)

const outboxDrainBatchSize = 128

// DrainOutboxResult summarizes one pass of draining durable log outbox records.
type DrainOutboxResult struct {
	AckedRecords  int
	ParkedBatches int
	ParkedRecords int
}

// DrainOutbox synchronously drains pending allowlisted log records from the
// durable checkpoint outbox to the OTLP log sink. It drains
// runs.OutboxKindRunTransition records directly and delegates audit streams to
// active audit collectors; runs.OutboxKindRunMetricDelta records are strictly
// left untouched for runs.Collector.
func (s *Service) DrainOutbox(ctx context.Context) (DrainOutboxResult, error) {
	if s.otlpPipeline == nil || !s.otlpPipeline.LogsEnabled() {
		return DrainOutboxResult{}, nil
	}

	s.drainMu.Lock()
	defer s.drainMu.Unlock()

	var total DrainOutboxResult
	var errs []error

	// 1. Drain active audit collectors (eager or lazily resolved) through their
	// synchronized Deliver path.
	auditStreams := make(map[checkpoint.StreamKey]struct{}, len(s.auditDeliverers))
	for _, ad := range s.auditDeliverers {
		if sk, ok := ad.ActiveStreamKey(); ok {
			auditStreams[sk] = struct{}{}
		}
		res, err := ad.Deliver(ctx)
		total.AckedRecords += res.AckedRecords
		total.ParkedBatches += res.ParkedBatches
		total.ParkedRecords += res.ParkedRecords
		if err != nil {
			errs = append(errs, err)
		}
	}

	// 2. Drain runs.OutboxKindRunTransition records across all non-audit streams,
	// strictly leaving runs.OutboxKindRunMetricDelta untouched.
	streams, err := s.checkpoints.ListStreams()
	if err != nil {
		if errors.Is(err, checkpoint.ErrClosed) {
			return total, errors.Join(errs...)
		}
		errs = append(errs, fmt.Errorf("app: list checkpoint streams: %w", err))
		return total, errors.Join(errs...)
	}

	for _, sk := range streams {
		if sk == snapshotStateStreamKey {
			continue
		}
		if _, isAudit := auditStreams[sk]; isAudit {
			continue
		}
		if ctx.Err() != nil {
			errs = append(errs, ctx.Err())
			break
		}
		res, streamErr := s.drainRunTransitionStream(ctx, sk)
		total.AckedRecords += res.AckedRecords
		total.ParkedBatches += res.ParkedBatches
		total.ParkedRecords += res.ParkedRecords
		if streamErr != nil {
			errs = append(errs, streamErr)
		}
	}

	// Replaceable snapshots go last. No outage can consume the space
	// reserved for run, policy or audit records with a snapshot.
	if s.details != nil && ctx.Err() == nil {
		if err := s.details.drain(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	return total, errors.Join(errs...)
}

func (s *Service) drainRunTransitionStream(ctx context.Context, streamKey checkpoint.StreamKey) (DrainOutboxResult, error) {
	var total DrainOutboxResult

	for {
		if err := ctx.Err(); err != nil {
			return total, err
		}

		records, err := s.checkpoints.PeekOutbox(streamKey, 0)
		if err != nil {
			return total, fmt.Errorf("app: peek outbox %s: %w", streamKey, err)
		}

		batch := make([]checkpoint.OutboxRecord, 0, min(len(records), outboxDrainBatchSize))
		for _, rec := range records {
			// NEVER touch runs.OutboxKindRunMetricDelta or unknown/audit kinds here.
			switch rec.Payload.Kind {
			case runs.OutboxKindRunTransition,
				policy.OutboxKindPolicyDecision,
				policy.OutboxKindTaskOutcome,
				rundetail.OutboxKindPlanStatus,
				rundetail.OutboxKindApplyStatus,
				rundetail.OutboxKindConfigVersionStatus:
			default:
				continue
			}
			batch = append(batch, rec)
			if len(batch) >= outboxDrainBatchSize {
				break
			}
		}
		if len(batch) == 0 {
			return total, nil
		}

		events := make([]otlp.LogEvent, len(batch))
		seqs := make([]uint64, len(batch))
		for i, rec := range batch {
			events[i] = outboxRecordToLogEvent(rec)
			if s.details != nil {
				events[i] = s.details.withNames(events[i])
			}
			seqs[i] = rec.Seq
		}

		exportRes, exportErr := s.otlpPipeline.ExportLogs(ctx, events)
		switch {
		case exportErr == nil && exportRes.Acknowledged():
			acked, ackErr := s.checkpoints.AckOutbox(streamKey, seqs)
			if ackErr != nil {
				return total, fmt.Errorf("app: ack outbox %s: %w", streamKey, ackErr)
			}
			total.AckedRecords += acked

		case isOutboxRejection(exportRes, exportErr):
			reason := formatOutboxParkReason(exportRes, exportErr)
			resolved, parkErr := s.checkpoints.ResolveOutbox(streamKey, nil, seqs, reason)
			if parkErr != nil {
				return total, fmt.Errorf("app: park outbox %s: %w", streamKey, parkErr)
			}
			if resolved.ParkedBatch != nil {
				total.ParkedBatches++
				total.ParkedRecords += len(resolved.ParkedBatch.Records)
			}

		default:
			// Transient failure or timeout: leave records in outbox unacknowledged.
			if exportErr == nil {
				exportErr = fmt.Errorf("otlp log delivery failed with status %q", exportRes.Status)
			}
			return total, exportErr
		}
	}
}

func outboxRecordToLogEvent(rec checkpoint.OutboxRecord) otlp.LogEvent {
	switch rec.Payload.Kind {
	case policy.OutboxKindPolicyDecision:
		return policyDecisionOutboxToLogEvent(rec)
	case policy.OutboxKindTaskOutcome:
		return taskOutcomeOutboxToLogEvent(rec)
	case rundetail.OutboxKindPlanStatus, rundetail.OutboxKindApplyStatus, rundetail.OutboxKindConfigVersionStatus:
		return rundetailOutboxToLogEvent(rec)
	default:
		return runTransitionOutboxToLogEvent(rec)
	}
}

func rundetailOutboxToLogEvent(rec checkpoint.OutboxRecord) otlp.LogEvent {
	attrs := rec.Payload.Attributes
	orgID := strings.TrimSpace(attrs[telemetry.AttrOrganizationID])
	if orgID == "" {
		orgID = rec.Stream.Organization
	}
	status := strings.TrimSpace(attrs[telemetry.AttrStatus])
	outcome := strings.TrimSpace(attrs[telemetry.AttrOutcome])
	if outcome == "" {
		outcome = status
	}

	extra := make(map[string]string, len(attrs))
	for k, v := range attrs {
		switch k {
		case telemetry.AttrOrganizationID, telemetry.AttrProjectID, telemetry.AttrWorkspaceID, telemetry.AttrOutcome:
			continue
		default:
			extra[k] = v
		}
	}

	severity := otlp.SeverityInfo
	if status == "errored" {
		severity = otlp.SeverityError
	}

	var eventName, action, body string
	switch rec.Payload.Kind {
	case rundetail.OutboxKindPlanStatus:
		eventName = semconv.TerraformPlanStatusEvent
		action = "plan_" + status
		body = "plan " + status
	case rundetail.OutboxKindApplyStatus:
		eventName = semconv.TerraformApplyStatusEvent
		action = "apply_" + status
		body = "apply " + status
	default:
		eventName = semconv.TerraformConfigurationVersionStatusEvent
		action = "configuration_version_" + status
		body = "configuration version " + status
		if failureReason := strings.TrimSpace(attrs[rundetail.AttrFailureReason]); failureReason != "" {
			body += " (" + failureReason + ")"
			severity = otlp.SeverityError
		}
	}

	return otlp.LogEvent{
		EventID:        rec.Payload.EventID,
		EventName:      eventName,
		SourceTime:     rec.Payload.SourceTime,
		ObservedTime:   rec.Payload.ObservedTime,
		OrganizationID: orgID,
		ProjectID:      attrs[telemetry.AttrProjectID],
		WorkspaceID:    attrs[telemetry.AttrWorkspaceID],
		Outcome:        outcome,
		Action:         action,
		Severity:       severity,
		Body:           strings.TrimSpace(body),
		Attributes:     extra,
	}
}

func policyDecisionOutboxToLogEvent(rec checkpoint.OutboxRecord) otlp.LogEvent {
	attrs := rec.Payload.Attributes
	orgID := strings.TrimSpace(attrs[telemetry.AttrOrganizationID])
	if orgID == "" {
		orgID = rec.Stream.Organization
	}
	result := strings.TrimSpace(attrs[telemetry.AttrResult])

	extra := make(map[string]string, len(attrs))
	for k, v := range attrs {
		switch k {
		case telemetry.AttrOrganizationID, telemetry.AttrProjectID, telemetry.AttrWorkspaceID:
			continue
		default:
			extra[k] = v
		}
	}

	severity := otlp.SeverityInfo
	switch result {
	case "hard_failed", "errored":
		severity = otlp.SeverityError
	case "soft_failed", "overridden", "canceled":
		severity = otlp.SeverityWarn
	}

	body := "terraform policy decision"
	if result != "" {
		body = "terraform policy decision: " + result
	}

	return otlp.LogEvent{
		EventID:        rec.Payload.EventID,
		EventName:      semconv.TerraformPolicyDecisionEvent,
		SourceTime:     rec.Payload.SourceTime,
		ObservedTime:   rec.Payload.ObservedTime,
		OrganizationID: orgID,
		ProjectID:      attrs[telemetry.AttrProjectID],
		WorkspaceID:    attrs[telemetry.AttrWorkspaceID],
		Outcome:        result,
		Action:         "policy_decision",
		Severity:       severity,
		Body:           body,
		Attributes:     extra,
	}
}

func taskOutcomeOutboxToLogEvent(rec checkpoint.OutboxRecord) otlp.LogEvent {
	attrs := rec.Payload.Attributes
	orgID := strings.TrimSpace(attrs[telemetry.AttrOrganizationID])
	if orgID == "" {
		orgID = rec.Stream.Organization
	}
	status := strings.TrimSpace(attrs[telemetry.AttrStatus])

	extra := make(map[string]string, len(attrs))
	for k, v := range attrs {
		switch k {
		case telemetry.AttrOrganizationID, telemetry.AttrProjectID, telemetry.AttrWorkspaceID:
			continue
		default:
			extra[k] = v
		}
	}

	severity := otlp.SeverityInfo
	switch status {
	case "failed", "errored", "unreachable":
		severity = otlp.SeverityError
	case "canceled":
		severity = otlp.SeverityWarn
	}

	body := "terraform run task outcome"
	if status != "" {
		body = "terraform run task outcome: " + status
	}

	return otlp.LogEvent{
		EventID:        rec.Payload.EventID,
		EventName:      semconv.TerraformTaskOutcomeEvent,
		SourceTime:     rec.Payload.SourceTime,
		ObservedTime:   rec.Payload.ObservedTime,
		OrganizationID: orgID,
		ProjectID:      attrs[telemetry.AttrProjectID],
		WorkspaceID:    attrs[telemetry.AttrWorkspaceID],
		Outcome:        status,
		Action:         "task_outcome",
		Severity:       severity,
		Body:           body,
		Attributes:     extra,
	}
}

func runTransitionOutboxToLogEvent(rec checkpoint.OutboxRecord) otlp.LogEvent {
	attrs := rec.Payload.Attributes
	orgID := strings.TrimSpace(attrs[telemetry.AttrOrganizationID])
	if orgID == "" {
		orgID = rec.Stream.Organization
	}
	status := strings.TrimSpace(attrs[telemetry.AttrStatus])
	outcome := strings.TrimSpace(attrs[telemetry.AttrOutcome])

	extra := make(map[string]string, len(attrs))
	for k, v := range attrs {
		switch k {
		case telemetry.AttrOrganizationID, telemetry.AttrProjectID, telemetry.AttrWorkspaceID, telemetry.AttrOutcome:
			continue
		default:
			extra[k] = v
		}
	}

	severity := otlp.SeverityInfo
	switch outcome {
	case "errored":
		severity = otlp.SeverityError
	case "policy_soft_failed", "canceled", "discarded":
		severity = otlp.SeverityWarn
	}

	body := "terraform run transition"
	if status != "" {
		body = "terraform run transition: " + status
	}

	return otlp.LogEvent{
		EventID:        rec.Payload.EventID,
		EventName:      semconv.TerraformRunTransitionEvent,
		SourceTime:     rec.Payload.SourceTime,
		ObservedTime:   rec.Payload.ObservedTime,
		OrganizationID: orgID,
		ProjectID:      attrs[telemetry.AttrProjectID],
		WorkspaceID:    attrs[telemetry.AttrWorkspaceID],
		Outcome:        outcome,
		Action:         "run_transition",
		Severity:       severity,
		Body:           body,
		Attributes:     extra,
	}
}

func isOutboxRejection(res otlp.LogExportResult, err error) bool {
	if res.Status == otlp.LogDeliveryPartialRejection {
		return true
	}
	var partial *otlp.PartialRejectionError
	if errors.As(err, &partial) {
		return true
	}
	return errors.Is(err, otlp.ErrInvalidEvent)
}

func formatOutboxParkReason(res otlp.LogExportResult, err error) string {
	if res.ErrorMessage != "" {
		return fmt.Sprintf("otlp partial rejection (%d/%d): %s", res.RejectedCount, res.Submitted, otlp.SanitizeErrorMessage(res.ErrorMessage))
	}
	if err != nil {
		return otlp.SanitizeErrorMessage(err.Error())
	}
	return fmt.Sprintf("otlp rejection (%s)", res.Status)
}

// Keep an explicit reference to audit.OutboxKind so package documentation and
// compile-time assertions remain aligned with internal/terraform/audit.
var _ = audit.OutboxKind

// Package runs collects HCP Terraform run history, active phase state,
// transitions, queue/plan/apply/total durations, and terminal outcomes.
//
// Collection separates two distinct telemetry models:
//   - Latest active state: hcp.terraform.run.active gauge partitioned by phase
//     and rolled up across organization, project, and admitted workspace scopes
//     using the immutable inventory snapshot's telemetry.AdmissionResult.
//   - Completed events: hcp.terraform.run.completed counter (by outcome and
//     operation across organization, project, and admitted workspace scopes) and
//     hcp.terraform.run.duration histogram (organization-scoped by phase and
//     outcome).
//
// Crash recovery and exact once-only counting rely on checkpoint.Store:
//   - Non-terminal runs are persisted in ActiveEntities independently of the
//     creation high-water mark and reconciled directly via GET /api/v2/runs/{id}
//     on every tick and immediately after restart.
//   - Terminal run outcomes are deduplicated atomically under the scoped key
//     "run:<run_id>:terminal" alongside durable cumulative counter deltas,
//     recoverable pending metric delta payloads ("run.metric_delta"), and
//     allowlisted transition log records ("run:<run_id>:status:<status>").
//   - Deep organization scans that hit MaxOrgRunPages persist a resumable
//     continuation token in checkpoint.Cursor.Token (fixing the lookback window
//     and target high-water mark) and resume across ticks while reserving page 1
//     for fresh runs.
//   - Phase durations are computed strictly from ordered source status-timestamps
//     and omitted whenever required timestamps are absent or reversed; discovery
//     time is never used as completion time.
//
// Wave 6 integration points:
//   - App wiring (#12): Collector.Job registers a scheduler.ClassEvent job.
//   - Detail collectors (#15 plan/apply/config, #16 policy/tasks, #17 cost):
//     ChangeObserver receives RunRecord snapshots carrying approved relation IDs
//     once per status transition or completion.
//   - Webhook ingress (#19): Collector.ReconcileRun and
//     Collector.ReconcileWorkspace execute bounded hint-driven reconciliations
//     sharing the same checkpoint deduplication and active-run state.
package runs

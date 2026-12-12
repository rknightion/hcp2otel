// Package cost collects HCP Terraform run cost-estimate coverage states and
// opt-in monthly monetary deltas.
//
// Collection follows approved /api/v2/cost-estimates/{id} relationships for
// changed runs delivered by [runs.Collector] via [runs.ChangeObserver]:
//   - Changed runs without a cost-estimate relationship (or returning HTTP 404)
//     are tracked distinctly as [StatusUnavailable] without fabricating 0 deltas.
//   - Non-terminal queued/pending, errored/canceled, partial (unmatched or
//     missing resource pricing), and complete estimates are classified into the
//     bounded [EstimateStatus] enumeration.
//   - Outbound fetches are bounded per tick by MaxFetchesPerTick and
//     deduplicated by (cost_estimate_id, status).
//
// Privacy and financial-detail boundary:
//   - FinancialDetailEnabled defaults to false. When disabled, no monetary
//     amounts (prior, proposed, delta) are stored or emitted in metrics,
//     snapshots, logs, or errors; only coverage/status counts are published
//     when [ExtraInstruments] are registered on the telemetry catalogue.
//   - When FinancialDetailEnabled is true, [telemetry.MetricCostDelta] (and
//     optional prior/proposed gauges via [ExtraInstruments]) are emitted
//     strictly separated by normalized ISO-4217 currency; estimates with
//     omitted or unsupported currencies keep coverage counts while withholding
//     monetary amounts, and workspace scope is bounded via
//     [telemetry.EntityAdmitter].
//   - Upstream error-message strings and per-resource pricing breakdowns are
//     strictly excluded from parsing, telemetry, snapshots, checkpoints, and errors.
//   - Optional [checkpoint.Store] persistence preserves tracked cost state and
//     pending retries across restarts independently of runs transition
//     deduplication (never persisting monetary amounts when
//     FinancialDetailEnabled is false), and fresh complete inventory snapshots
//     prune disappeared workspaces.
//
// App wiring (#12):
//   - Register [Collector] on [runs.Collector.RegisterObserver].
//   - Register [Collector.Job] on [scheduler.Scheduler] as a [scheduler.ClassDetail] job.
//   - Optionally extend [telemetry.DefaultCatalogue] with [ExtraInstruments].
package cost

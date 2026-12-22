// Package snapshot provides the product-generic immutable snapshot and
// cumulative event instrument store shared by collectors, the scheduler, OTLP
// push export, Prometheus pull exposition and admin status endpoints.
//
// Collectors publish complete snapshot partitions keyed by product, host,
// organization ID, collector and scope. Every observation is validated against
// internal/telemetry.Catalogue before atomic partition replacement:
//   - Complete healthy or partial-visibility scans replace the partition
//     atomically and remove disappeared entities such as deleted workspaces.
//   - Incomplete or failed scans retain the prior good generation's gauges
//     intact while updating reported coverage so partial failures do not drop
//     healthy series.
//   - Stale gauges expire after three scheduled intervals (configurable) using
//     an injected clock while freshness (hcp2otel.collection.age,
//     io.m7kni.exporter.collector.last_success.timestamp) and coverage
//     (hcp2otel.collection.status) continue to be emitted so a silent
//     organization never looks healthy.
//   - Valid empty scans publish explicit zero gauges with healthy coverage,
//     whereas denied or unavailable scans omit unknown gauge values rather than
//     fabricating zero.
//
// Cumulative counters and histograms live alongside partitions and are counted
// once across all readers: OTLP and Prometheus read identical totals, bucket
// counts and start times without mutating shared state or triggering upstream
// calls. Persisted cumulative state can be exported and restored across process
// restarts without double-counting, while a fresh store starts a new epoch
// timestamp to make counter resets explicit.
package snapshot

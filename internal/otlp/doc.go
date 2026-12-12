// Package otlp exports metrics, structured logs, and optional self traces over
// OpenTelemetry OTLP (http/protobuf and gRPC).
//
// The package is product-generic and keeps all Terraform API types outside its
// boundary. Service wiring (#12) constructs a [Pipeline] from
// [config.OTLPConfig] and [telemetry.Resource], drives periodic or on-demand
// snapshots from a [snapshot.Reader] via [Pipeline.StartMetricsLoop] or
// [Pipeline.EnqueueSnapshot], wraps outbound HTTP clients with
// [Pipeline.HTTPTransport], and calls [Pipeline.Shutdown] for a bounded final
// flush.
//
// Durable outbox callers (#18) deliver structured operational and audit events
// synchronously through [LogSink.ExportLogs] (implemented by [LogExporter] and
// [Pipeline]). Outbox records must only be acknowledged and retired when the
// returned [LogExportResult.Acknowledged] reports true; partial rejections
// return [PartialRejectionError] so the caller can park affected batches, and
// transport errors leave records unacknowledged for retry.
//
// For buffered non-durable dispatch, [MetricsExporter] and [LogExporter] use
// bounded in-memory queues that apply explicit backpressure or drop with
// hcp2otel.export.dropped counters without blocking concurrent snapshot reads or
// Prometheus scrapes. All log records and trace spans pass through a strict
// redaction sanitizer before protobuf serialization.
package otlp

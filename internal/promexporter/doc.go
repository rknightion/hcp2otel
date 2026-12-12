// Package promexporter exposes immutable snapshot observations over a dedicated
// Prometheus HTTP scrape endpoint and provides export-mode feature gating.
//
// Translation and collision rules:
//   - Every metric family, series suffix (_total, _bucket, _sum, _count), and
//     label name is derived from internal/telemetry.Catalogue via
//     PrometheusTranslation and SanitizePrometheusLabel.
//   - Resource identity is exported on hcp2otel_target_info (= 1) with
//     service_name, service_version, and service_instance_id labels.
//   - NewCollector and NewServer enforce telemetry.CheckPrometheusCollisions
//     and register into a dedicated prometheus.Registry (never
//     prometheus.DefaultRegisterer), failing fast at construction on any
//     metric family, series, or label collision.
//   - Scrapes read a single immutable snapshot.ReadView per Collect call and
//     never trigger upstream API calls or reset cumulative counters or
//     histograms.
//
// Export mode gating:
//   - ResolveExportMode, FeaturesForConfig, EventInputsEnabled, and
//     AuditInputEnabled distinguish OTLP-only, Prometheus-only, and dual
//     (OTLP + Prometheus) modes. In Prometheus-only mode, event-only inputs
//     (audit trail polling, OTLP logs, and OTLP traces) are disabled while all
//     metric collectors continue populating the shared snapshot store.
package promexporter

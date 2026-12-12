// Package nativemetrics scrapes, parses, normalizes, and publishes HCP
// Terraform's native Prometheus metrics exposition
// (/telemetry/hcpt/{organization_id}/metrics) into hcp2otel's immutable
// snapshot store and bounded telemetry catalogue.
//
// Reads use transport.NativeMetricsClient (AuthScopeNativeMetrics, GET-only)
// exclusively and never create or list metrics tokens. Native metric families
// are strictly allowlisted, extra/forbidden labels are dropped, unknown enum
// values clamp to "unknown", duplicate series are deterministically
// deduplicated without double counting, stale samples older than MaxSampleAge
// are dropped while preserving source sample age, and overlapping families
// defer to healthy API collector partitions under the default PreferAPI
// precedence policy.
package nativemetrics

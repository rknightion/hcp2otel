package promexporter

import "github.com/rknightion/hcp2otel/internal/config"

// ExportMode identifies the active metric export topology configured for hcp2otel.
type ExportMode string

const (
	// ExportModeOTLP exports metrics and events exclusively via OTLP push.
	ExportModeOTLP ExportMode = "otlp"
	// ExportModePrometheus serves metrics exclusively via the Prometheus pull
	// listener and disables event-only inputs.
	ExportModePrometheus ExportMode = "prometheus"
	// ExportModeDual runs OTLP push and Prometheus pull simultaneously over the
	// same shared snapshot store.
	ExportModeDual ExportMode = "dual"
	// ExportModeNone indicates neither OTLP nor Prometheus outputs are active.
	ExportModeNone ExportMode = "none"
)

// FeatureGates describes which export sinks and collection inputs are active
// for a validated configuration. Service wiring consumes this so
// Prometheus-only mode disables event-only inputs while keeping metric
// collectors active.
type FeatureGates struct {
	Mode                    ExportMode
	PrometheusEnabled       bool
	OTLPMetricsEnabled      bool
	OTLPLogsEnabled         bool
	OTLPTracesEnabled       bool
	AuditStreamEnabled      bool
	MetricCollectorsEnabled bool
}

// ResolveExportMode classifies the active export topology from cfg.
func ResolveExportMode(cfg config.Config) ExportMode {
	prom := cfg.Prometheus.Enabled
	otlp := cfg.OTLP.IsEnabled() && (cfg.OTLP.MetricsEnabled() || cfg.OTLP.LogsEnabled() || cfg.OTLP.TracesEnabled())

	switch {
	case prom && otlp:
		return ExportModeDual
	case prom:
		return ExportModePrometheus
	case otlp:
		return ExportModeOTLP
	default:
		return ExportModeNone
	}
}

// FeaturesForConfig computes the enabled export sinks and input capabilities
// for cfg. When Prometheus is enabled without OTLP (metrics-only mode),
// OTLPLogsEnabled, OTLPTracesEnabled, and AuditStreamEnabled are false while
// MetricCollectorsEnabled remains true.
func FeaturesForConfig(cfg config.Config) FeatureGates {
	otlpMetrics := cfg.OTLP.MetricsEnabled()
	otlpLogs := cfg.OTLP.LogsEnabled()
	otlpTraces := cfg.OTLP.TracesEnabled()

	auditEnabled := false
	if otlpLogs {
		for _, org := range cfg.Terraform.Organizations {
			if org.Audit.Enabled {
				auditEnabled = true
				break
			}
		}
	}

	return FeatureGates{
		Mode:                    ResolveExportMode(cfg),
		PrometheusEnabled:       cfg.Prometheus.Enabled,
		OTLPMetricsEnabled:      otlpMetrics,
		OTLPLogsEnabled:         otlpLogs,
		OTLPTracesEnabled:       otlpTraces,
		AuditStreamEnabled:      auditEnabled,
		MetricCollectorsEnabled: cfg.Prometheus.Enabled || otlpMetrics,
	}
}

// EventInputsEnabled reports whether event-only pipelines (OTLP logs, OTLP
// traces, and audit trail polling) are enabled. In Prometheus-only mode, this
// returns false while metric collectors still populate the shared snapshot store.
func EventInputsEnabled(cfg config.Config) bool {
	return cfg.OTLP.LogsEnabled() || cfg.OTLP.TracesEnabled()
}

// AuditInputEnabled reports whether the audit trail input for org is active.
// Audit events require an enabled OTLP log sink and are disabled in
// Prometheus-only mode.
func AuditInputEnabled(cfg config.Config, org config.OrganizationConfig) bool {
	return cfg.OTLP.LogsEnabled() && org.Audit.Enabled
}

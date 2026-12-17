package config

import (
	"fmt"
	"regexp"
	"time"
)

const (
	// DefaultSnapshotInterval is the refresh period for unchanged snapshot logs.
	DefaultSnapshotInterval = time.Hour
	// DefaultModulePairLimit bounds distinct module and version pairs per organisation.
	DefaultModulePairLimit = 500
)

// SignalsConfig selects the metrics and logs to export for each dataset.
type SignalsConfig struct {
	Names            DatasetSignals    `yaml:"names,omitempty" json:"names,omitempty" jsonschema_description:"Include workspace and project names on info gauges and log records."`
	WorkspaceDetail  DatasetSignals    `yaml:"workspace_detail,omitempty" json:"workspace_detail,omitempty" jsonschema_description:"Export workspace detail metrics and snapshot logs."`
	AssessmentDetail DatasetSignals    `yaml:"assessment_detail,omitempty" json:"assessment_detail,omitempty" jsonschema_description:"Export assessment resource counts and health detail."`
	ModuleUsage      ModuleUsageConfig `yaml:"module_usage,omitempty" json:"module_usage,omitempty" jsonschema_description:"Export module usage by version from Explorer."`
	SnapshotInterval Duration          `yaml:"snapshot_interval,omitempty" json:"snapshot_interval,omitempty" jsonschema_description:"Refresh unchanged workspace and module snapshot logs on the first scan after this interval (default 1h)."`
}

// SnapshotEvery returns the full snapshot interval, including the default.
func (s SignalsConfig) SnapshotEvery() time.Duration {
	if s.SnapshotInterval == 0 {
		return DefaultSnapshotInterval
	}
	return s.SnapshotInterval.Std()
}

// DatasetSignals controls the two outputs independently of collector scheduling.
type DatasetSignals struct {
	Metrics *bool `yaml:"metrics,omitempty" json:"metrics,omitempty" jsonschema_description:"Export metrics for this dataset (default true)."`
	Logs    *bool `yaml:"logs,omitempty" json:"logs,omitempty" jsonschema_description:"Export logs for this dataset when OTLP logs are enabled (default true)."`
}

// MetricsEnabled reports whether this dataset contributes to metrics.
func (d DatasetSignals) MetricsEnabled() bool { return d.Metrics == nil || *d.Metrics }

// LogsEnabled reports whether this dataset contributes to enabled OTLP logs.
func (d DatasetSignals) LogsEnabled() bool { return d.Logs == nil || *d.Logs }

// ModuleUsageConfig filters both outputs and limits metric cardinality only.
type ModuleUsageConfig struct {
	Metrics *bool    `yaml:"metrics,omitempty" json:"metrics,omitempty" jsonschema_description:"Export module usage metrics (default true)."`
	Logs    *bool    `yaml:"logs,omitempty" json:"logs,omitempty" jsonschema_description:"Export module usage records when OTLP logs are enabled (default true)."`
	Include []string `yaml:"include,omitempty" json:"include,omitempty" jsonschema_description:"Keep module coordinates matching any of these Go regular expressions. An empty list includes all."`
	Exclude []string `yaml:"exclude,omitempty" json:"exclude,omitempty" jsonschema_description:"Omit module coordinates matching any of these Go regular expressions, even if included."`
	Limit   *int     `yaml:"limit,omitempty" json:"limit,omitempty" jsonschema:"minimum=0" jsonschema_description:"Maximum module and version pairs before metric overflow into other (default 500). Logs are uncapped."`
}

// MetricsEnabled reports whether to export module usage metrics.
func (m ModuleUsageConfig) MetricsEnabled() bool { return m.Metrics == nil || *m.Metrics }

// LogsEnabled reports whether to export module usage records to enabled OTLP logs.
func (m ModuleUsageConfig) LogsEnabled() bool { return m.Logs == nil || *m.Logs }

// PairLimit returns the module and version pair cap. Zero keeps only the overflow bucket.
func (m ModuleUsageConfig) PairLimit() int {
	if m.Limit == nil {
		return DefaultModulePairLimit
	}
	return *m.Limit
}

// Matches reports whether the module coordinate passes both filters.
// Exclusions always take precedence.
func (m ModuleUsageConfig) Matches(module string) bool {
	matchesAny := func(patterns []string) bool {
		for _, pattern := range patterns {
			if matched, _ := regexp.MatchString(pattern, module); matched {
				return true
			}
		}
		return false
	}
	return (len(m.Include) == 0 || matchesAny(m.Include)) && !matchesAny(m.Exclude)
}

func (s *SignalsConfig) applyDefaults() {
	for _, output := range []**bool{
		&s.Names.Metrics, &s.Names.Logs, &s.WorkspaceDetail.Metrics, &s.WorkspaceDetail.Logs,
		&s.AssessmentDetail.Metrics, &s.AssessmentDetail.Logs, &s.ModuleUsage.Metrics, &s.ModuleUsage.Logs,
	} {
		if *output == nil {
			*output = boolPtr(true)
		}
	}
	if s.ModuleUsage.Limit == nil {
		s.ModuleUsage.Limit = intPtr(DefaultModulePairLimit)
	}
	if s.SnapshotInterval == 0 {
		s.SnapshotInterval = Duration(DefaultSnapshotInterval)
	}
}

func (s SignalsConfig) validate(prefix string) error {
	if s.SnapshotEvery() <= 0 {
		return fmt.Errorf("%s.snapshot_interval must be positive", prefix)
	}
	if s.ModuleUsage.PairLimit() < 0 {
		return fmt.Errorf("%s.module_usage.limit must be non-negative", prefix)
	}
	for key, patterns := range map[string][]string{"include": s.ModuleUsage.Include, "exclude": s.ModuleUsage.Exclude} {
		for i, pattern := range patterns {
			if _, err := regexp.Compile(pattern); err != nil {
				return fmt.Errorf("%s.module_usage.%s[%d] must be a valid regular expression", prefix, key, i)
			}
		}
	}
	return nil
}

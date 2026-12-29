// Package config loads, validates, and documents hcp2otel configuration.
package config

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/invopop/jsonschema"
	"go.yaml.in/yaml/v4"
)

const (
	// DefaultTerraformAPIURL is the default HCP Terraform API origin.
	DefaultTerraformAPIURL = "https://app.terraform.io"
	// DefaultNativeMetricsAPIURL is the default HCP native metrics API origin.
	DefaultNativeMetricsAPIURL = "https://api.cloud.hashicorp.com"
	// DefaultPrincipal is the shared rate-limit bucket used when an organisation omits principal.
	DefaultPrincipal = "_default"

	// DefaultOTLPProtocol is the default OTLP transport protocol.
	DefaultOTLPProtocol = "http/protobuf"
	// DefaultOTLPCompression is the default OTLP payload compression.
	DefaultOTLPCompression = "none"
	// DefaultOTLPTimeout is the default OTLP batch export timeout.
	DefaultOTLPTimeout = 10 * time.Second

	// DefaultPrometheusListen is the default Prometheus scrape listener address.
	DefaultPrometheusListen = "127.0.0.1:9464"
	// DefaultPrometheusPath is the default Prometheus metrics HTTP path.
	DefaultPrometheusPath = "/metrics"
	// DefaultAdminListen is the default admin HTTP listener address.
	DefaultAdminListen = "127.0.0.1:8080"
	// DefaultWebhookListen is the default webhook ingress HTTP listener address.
	DefaultWebhookListen = "127.0.0.1:8081"

	// DefaultWorkspaceLimit is the default per-organisation workspace cardinality cap.
	DefaultWorkspaceLimit = 1000
	// DefaultRequestsPerSecond is the default shared API request rate per principal.
	DefaultRequestsPerSecond = 10.0
	// DefaultOrganizationRunsPerMinute is the default organisation runs list rate limit.
	DefaultOrganizationRunsPerMinute = 20
	// DefaultWorkers is the default number of scheduler worker goroutines.
	DefaultWorkers = 4

	// DefaultInventoryInterval is the default interval for inventory scans.
	DefaultInventoryInterval = 5 * time.Minute
	// DefaultRunsInterval is the default interval for run polling.
	DefaultRunsInterval = 1 * time.Minute
	// DefaultRunsInitialLookback is the default initial history window for runs.
	DefaultRunsInitialLookback = 1 * time.Hour
	// DefaultRunsOverlap is the default overlap window when advancing the run high-water mark.
	DefaultRunsOverlap = 5 * time.Minute
	// DefaultAssessmentsInterval is the default interval for assessment scans.
	DefaultAssessmentsInterval = 15 * time.Minute
	// DefaultAgentsInterval is the default interval for agent pool and agent scans.
	DefaultAgentsInterval = 2 * time.Minute
	// DefaultTokensInterval is the default interval for team token expiry scans.
	DefaultTokensInterval = 1 * time.Hour
	// DefaultPoliciesInterval is the default interval for policy and run-task scans.
	DefaultPoliciesInterval = 5 * time.Minute
	// DefaultCostEstimatesInterval is the default interval for cost estimate detail polls.
	DefaultCostEstimatesInterval = 1 * time.Minute
	// DefaultRunDetailsInterval is the default interval for run detail (plan/apply/config-version) polls.
	DefaultRunDetailsInterval = 1 * time.Minute
	// DefaultStacksInterval is the default interval for Stacks scans.
	DefaultStacksInterval = 30 * time.Minute
	// DefaultRegistryInterval is the default interval for private registry and dependency scans.
	DefaultRegistryInterval = 30 * time.Minute
	// DefaultGovernanceInterval is the default interval for workspace governance scans.
	DefaultGovernanceInterval = 30 * time.Minute
	// DefaultStateInterval is the default interval for workspace state metadata scans.
	DefaultStateInterval = 30 * time.Minute
	// DefaultSubscriptionsInterval is the default interval for subscription and feature-set scans.
	DefaultSubscriptionsInterval = 1 * time.Hour
	// DefaultVCSInterval is the default interval for VCS event, OAuth client, and GitHub App health scans.
	DefaultVCSInterval = 15 * time.Minute
	// DefaultAuditInterval is the default interval for audit trail polling.
	DefaultAuditInterval = 1 * time.Minute
	// DefaultAuditInitialLookback is the default initial history window for audit events.
	DefaultAuditInitialLookback = 1 * time.Hour
	// DefaultAuditOverlap is the default overlap window for audit deduplication.
	DefaultAuditOverlap = 5 * time.Minute
	// DefaultNativeMetricsInterval is the default interval for HCP native metrics scrapes.
	DefaultNativeMetricsInterval = 1 * time.Minute

	// DefaultLogLevel is the default minimum daemon log level.
	DefaultLogLevel = "info"
	// DefaultLogFormat is the default format of daemon logs on stderr.
	DefaultLogFormat = "text"

	// DefaultCheckpointDirectory is the default local state directory.
	DefaultCheckpointDirectory = "/var/lib/hcp2otel"
	// DefaultMaxOutboxBytes is the default byte limit for the durable log outbox.
	DefaultMaxOutboxBytes int64 = 64 << 20
)

const redactedText = "[REDACTED]"

// Secret holds a resolved credential and prevents accidental disclosure in
// formatted output, logs, errors, JSON, or YAML.
type Secret struct {
	value string
}

// NewSecret constructs a Secret from a raw credential string.
func NewSecret(value string) Secret {
	return Secret{value: value}
}

// Value returns the raw credential string. Callers must keep it out of logs,
// telemetry, and error messages.
func (s Secret) Value() string {
	return s.value
}

// IsSet reports whether the Secret holds a non-empty value.
func (s Secret) IsSet() bool {
	return strings.TrimSpace(s.value) != ""
}

// String returns a redacted placeholder.
func (s Secret) String() string {
	return redactedText
}

// GoString returns a redacted placeholder for %#v formatting.
func (s Secret) GoString() string {
	return "Secret(" + redactedText + ")"
}

// Format implements fmt.Formatter so all verbs redact the secret value.
func (s Secret) Format(f fmt.State, _ rune) {
	_, _ = f.Write([]byte(redactedText))
}

// MarshalText implements encoding.TextMarshaler with redaction.
func (s Secret) MarshalText() ([]byte, error) {
	return []byte(redactedText), nil
}

// MarshalJSON implements json.Marshaler with redaction.
func (s Secret) MarshalJSON() ([]byte, error) {
	return json.Marshal(redactedText)
}

// MarshalYAML implements yaml.Marshaler with redaction.
func (s Secret) MarshalYAML() (any, error) {
	return redactedText, nil
}

// UnmarshalYAML decodes a scalar string into a redacted Secret.
func (s *Secret) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind != yaml.ScalarNode || node.Tag != "!!str" {
		return fmt.Errorf("secret header value must be a string")
	}
	*s = NewSecret(node.Value)
	return nil
}

// JSONSchema returns the JSON Schema definition for Secret header values.
func (Secret) JSONSchema() *jsonschema.Schema {
	return &jsonschema.Schema{Type: "string"}
}

// Duration is a time.Duration encoded as a Go duration string (for example "5m").
type Duration time.Duration

// Std returns the underlying time.Duration.
func (d Duration) Std() time.Duration {
	return time.Duration(d)
}

// String formats the duration as a Go duration string.
func (d Duration) String() string {
	return time.Duration(d).String()
}

// UnmarshalYAML decodes a Go duration string from YAML.
func (d *Duration) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind != yaml.ScalarNode {
		return fmt.Errorf("duration must be a string")
	}
	if node.Tag == "!!null" || strings.TrimSpace(node.Value) == "" {
		return fmt.Errorf("duration must be a non-empty string")
	}
	if node.Tag != "!!str" {
		return fmt.Errorf("duration must be a quoted or unquoted duration string (e.g. \"5m\"), got %s", node.Tag)
	}
	parsed, err := time.ParseDuration(node.Value)
	if err != nil {
		return fmt.Errorf("invalid duration %q: %w", node.Value, err)
	}
	*d = Duration(parsed)
	return nil
}

// MarshalYAML encodes the duration as a Go duration string.
func (d Duration) MarshalYAML() (any, error) {
	return time.Duration(d).String(), nil
}

// UnmarshalJSON decodes a Go duration string from JSON.
func (d *Duration) UnmarshalJSON(data []byte) error {
	var raw string
	if err := json.Unmarshal(data, &raw); err != nil {
		return fmt.Errorf("duration must be a JSON string: %w", err)
	}
	if strings.TrimSpace(raw) == "" {
		return fmt.Errorf("duration must be non-empty")
	}
	parsed, err := time.ParseDuration(raw)
	if err != nil {
		return fmt.Errorf("invalid duration %q: %w", raw, err)
	}
	*d = Duration(parsed)
	return nil
}

// MarshalJSON encodes the duration as a JSON string.
func (d Duration) MarshalJSON() ([]byte, error) {
	return json.Marshal(time.Duration(d).String())
}

// JSONSchema returns the JSON Schema definition for Duration.
func (Duration) JSONSchema() *jsonschema.Schema {
	return &jsonschema.Schema{
		Type:        "string",
		Description: "Go duration string such as \"30s\", \"5m\", or \"1h\".",
		Pattern:     `^-?([0-9]+(\.[0-9]+)?(ns|us|µs|ms|s|m|h))+$`,
	}
}

// Config is the top-level validated configuration for hcp2otel.
type Config struct {
	Terraform   TerraformConfig   `yaml:"terraform" json:"terraform" jsonschema_description:"HCP Terraform / Enterprise source configuration."`
	OTLP        OTLPConfig        `yaml:"otlp,omitempty" json:"otlp,omitempty" jsonschema_description:"OpenTelemetry OTLP export configuration."`
	Prometheus  PrometheusConfig  `yaml:"prometheus,omitempty" json:"prometheus,omitempty" jsonschema_description:"Prometheus pull endpoint configuration."`
	Cardinality CardinalityConfig `yaml:"cardinality,omitempty" json:"cardinality,omitempty" jsonschema_description:"Metric series cardinality controls."`
	Scheduler   SchedulerConfig   `yaml:"scheduler,omitempty" json:"scheduler,omitempty" jsonschema_description:"Polling budget, worker, and interval settings."`
	Checkpoint  CheckpointConfig  `yaml:"checkpoint,omitempty" json:"checkpoint,omitempty" jsonschema_description:"Local transactional checkpoint and outbox storage settings."`
	Admin       AdminConfig       `yaml:"admin,omitempty" json:"admin,omitempty" jsonschema_description:"Private admin, health, and status listener settings."`
	Webhook     WebhookConfig     `yaml:"webhook,omitempty" json:"webhook,omitempty" jsonschema_description:"Webhook ingress listener settings."`
	Log         LogConfig         `yaml:"log,omitempty" json:"log,omitempty" jsonschema_description:"Daemon diagnostics on stderr, separate from exported Terraform events."`
}

// LogConfig controls the daemon's stderr logger.
type LogConfig struct {
	Level  *string `yaml:"level,omitempty" json:"level,omitempty" jsonschema:"enum=debug,enum=info,enum=warn,enum=error,default=info" jsonschema_description:"Minimum daemon log level (default info)."`
	Format *string `yaml:"format,omitempty" json:"format,omitempty" jsonschema:"enum=text,enum=json,default=text" jsonschema_description:"Daemon log format (default text)."`
}

// Summary returns a redacted single-line description of the loaded configuration.
func (c Config) Summary() string {
	names := make([]string, 0, len(c.Terraform.Organizations))
	for _, org := range c.Terraform.Organizations {
		names = append(names, org.EffectiveName())
	}
	var exports []string
	if c.OTLP.IsEnabled() {
		exports = append(exports, fmt.Sprintf("otlp(%s)", c.OTLP.Protocol))
	}
	if c.Prometheus.Enabled {
		exports = append(exports, fmt.Sprintf("prometheus(%s)", c.Prometheus.Listen))
	}
	return fmt.Sprintf("%d organization(s) [%s], export: %s",
		len(c.Terraform.Organizations),
		strings.Join(names, ", "),
		strings.Join(exports, "+"),
	)
}

// TerraformConfig holds shared and per-organisation Terraform source settings.
type TerraformConfig struct {
	APIURL        string               `yaml:"api_url,omitempty" json:"api_url,omitempty" jsonschema:"format=uri" jsonschema_description:"Default Terraform API origin URL (defaults to https://app.terraform.io)."`
	Organizations []OrganizationConfig `yaml:"organizations" json:"organizations" jsonschema:"minItems=1" jsonschema_description:"Target HCP Terraform or Terraform Enterprise organisations."`
}

// OrganizationConfig defines one monitored Terraform organisation and its credentials.
type OrganizationConfig struct {
	Name          string                          `yaml:"name" json:"name" jsonschema:"minLength=1" jsonschema_description:"HCP Terraform organisation name."`
	ID            string                          `yaml:"id,omitempty" json:"id,omitempty" jsonschema_description:"Optional immutable organisation ID (required when native_metrics is enabled)."`
	Alias         string                          `yaml:"alias,omitempty" json:"alias,omitempty" jsonschema_description:"Optional unique display/routing alias for this organisation."`
	Principal     string                          `yaml:"principal,omitempty" json:"principal,omitempty" jsonschema_description:"Rate-limit principal bucket name; omitted values share one default bucket."`
	APIURL        string                          `yaml:"api_url,omitempty" json:"api_url,omitempty" jsonschema:"format=uri" jsonschema_description:"Optional Terraform API origin override for this organisation."`
	TokenEnv      string                          `yaml:"token_env,omitempty" json:"token_env,omitempty" jsonschema_description:"Environment variable holding the Terraform API bearer token."`
	TokenFile     string                          `yaml:"token_file,omitempty" json:"token_file,omitempty" jsonschema_description:"File path holding the Terraform API bearer token."`
	Token         Secret                          `yaml:"-" json:"-"`
	Collectors    OrganizationCollectorsConfig    `yaml:"collectors,omitempty" json:"collectors,omitempty" jsonschema_description:"Per-organisation collector opt-ins."`
	Signals       SignalsConfig                   `yaml:"signals,omitempty" json:"signals,omitempty" jsonschema_description:"Per-organisation dataset outputs. Metrics and logs default to enabled where the corresponding output is configured."`
	Audit         OrganizationAuditConfig         `yaml:"audit,omitempty" json:"audit,omitempty" jsonschema_description:"Optional organisation audit trail configuration."`
	NativeMetrics OrganizationNativeMetricsConfig `yaml:"native_metrics,omitempty" json:"native_metrics,omitempty" jsonschema_description:"Optional HCP native metrics feed configuration."`
	Webhook       OrganizationWebhookConfig       `yaml:"webhook,omitempty" json:"webhook,omitempty" jsonschema_description:"Optional Terraform notification webhook verification settings."`
}

// EffectiveName returns Alias when set, otherwise Name.
func (o OrganizationConfig) EffectiveName() string {
	if o.Alias != "" {
		return o.Alias
	}
	return o.Name
}

// EffectivePrincipal returns Principal when set, otherwise DefaultPrincipal.
func (o OrganizationConfig) EffectivePrincipal() string {
	if o.Principal != "" {
		return o.Principal
	}
	return DefaultPrincipal
}

// EffectiveAPIURL returns the resolved Terraform API origin for this organisation.
func (o OrganizationConfig) EffectiveAPIURL() string {
	if o.APIURL != "" {
		return o.APIURL
	}
	return DefaultTerraformAPIURL
}

// OrganizationCollectorsConfig controls which collectors and optional dimensions run for an organisation.
type OrganizationCollectorsConfig struct {
	Inventory           *bool `yaml:"inventory,omitempty" json:"inventory,omitempty" jsonschema_description:"Collect organisations, projects, and workspaces (default true)."`
	Runs                *bool `yaml:"runs,omitempty" json:"runs,omitempty" jsonschema_description:"Collect organisation runs (default true)."`
	Assessments         *bool `yaml:"assessments,omitempty" json:"assessments,omitempty" jsonschema_description:"Collect workspace assessment and drift results (default true)."`
	Agents              *bool `yaml:"agents,omitempty" json:"agents,omitempty" jsonschema_description:"Collect agent pools and agents (default true)."`
	Policies            bool  `yaml:"policies,omitempty" json:"policies,omitempty" jsonschema_description:"Opt in to organisation policy sets, run policy checks/evaluations, policy-set outcomes, and run-task stages/results/outcomes (default false)."`
	CostEstimates       bool  `yaml:"cost_estimates,omitempty" json:"cost_estimates,omitempty" jsonschema_description:"Opt in to run cost estimate coverage reads (default false)."`
	CostFinancialDetail bool  `yaml:"cost_financial_detail,omitempty" json:"cost_financial_detail,omitempty" jsonschema_description:"Opt in to monetary cost estimate amounts (prior, proposed, delta) when cost_estimates is enabled (default false)."`
	RunDetails          bool  `yaml:"run_details,omitempty" json:"run_details,omitempty" jsonschema_description:"Opt in to per-run plan, apply, and configuration-version detail metadata reads (default false)."`
	Tokens              bool  `yaml:"tokens,omitempty" json:"tokens,omitempty" jsonschema_description:"Opt in to team, membership, grant, and team token expiry reads (default false)."`
	TokenTTLPolicies    bool  `yaml:"token_ttl_policies,omitempty" json:"token_ttl_policies,omitempty" jsonschema_description:"Opt in to organisation maximum token TTL policy reads when tokens is enabled (default false)."`
	OrganizationToken   bool  `yaml:"organization_token,omitempty" json:"organization_token,omitempty" jsonschema_description:"Opt in to organisation authentication token expiry reads when tokens is enabled (default false)."`
	ProjectTeamAccess   bool  `yaml:"project_team_access,omitempty" json:"project_team_access,omitempty" jsonschema_description:"Opt in to team access counts by level for each project (one read per project, at most 100) when tokens is enabled (default false)."`
	AgentTokens         bool  `yaml:"agent_tokens,omitempty" json:"agent_tokens,omitempty" jsonschema_description:"Opt in to agent pool authentication token expiry reads when tokens is enabled (default false)."`
	Stacks              bool  `yaml:"stacks,omitempty" json:"stacks,omitempty" jsonschema_description:"Opt in to HCP Terraform Stacks, configurations, deployment groups, runs, and steps metadata reads (default false)."`
	StackDeployments    bool  `yaml:"stack_deployments,omitempty" json:"stack_deployments,omitempty" jsonschema_description:"Opt in to direct stack deployment and pending operator approval reads when stacks is enabled (default false)."`
	Registry            bool  `yaml:"registry,omitempty" json:"registry,omitempty" jsonschema_description:"Opt in to registry totals and dependency adoption (default false). Module usage is controlled separately by signals.module_usage."`
	Governance          bool  `yaml:"governance,omitempty" json:"governance,omitempty" jsonschema_description:"Opt in to workspace governance settings, run triggers, and variable-set attachment metadata reads (default false)."`
	RecoverableItems    bool  `yaml:"recoverable_items,omitempty" json:"recoverable_items,omitempty" jsonschema_description:"Opt in to soft-deleted recoverable items reads when governance is enabled (default false)."`
	WorkspaceTransfers  bool  `yaml:"workspace_transfers,omitempty" json:"workspace_transfers,omitempty" jsonschema_description:"Opt in to cross-organisation workspace transfer status reads when governance is enabled (default false)."`
	HYOK                bool  `yaml:"hyok,omitempty" json:"hyok,omitempty" jsonschema_description:"Opt in to HYOK KMS configuration and customer key version health reads when governance is enabled (default false)."`
	State               bool  `yaml:"state,omitempty" json:"state,omitempty" jsonschema_description:"Opt in to workspace current state version metadata reads (default false)."`
	Subscriptions       bool  `yaml:"subscriptions,omitempty" json:"subscriptions,omitempty" jsonschema_description:"Opt in to organisation subscription ceilings, expiry, and feature-set entitlement reads (default false)."`
	VCS                 bool  `yaml:"vcs,omitempty" json:"vcs,omitempty" jsonschema_description:"Opt in to organisation VCS events, OAuth clients, and GitHub App installation health reads (default false)."`
	ActorIDs            bool  `yaml:"actor_ids,omitempty" json:"actor_ids,omitempty" jsonschema_description:"Opt in to actor IDs on exported log events (default false)."`
}

// InventoryEnabled reports whether inventory collection is enabled.
func (c OrganizationCollectorsConfig) InventoryEnabled() bool {
	return c.Inventory == nil || *c.Inventory
}

// RunsEnabled reports whether run collection is enabled.
func (c OrganizationCollectorsConfig) RunsEnabled() bool {
	return c.Runs == nil || *c.Runs
}

// AssessmentsEnabled reports whether assessment collection is enabled.
func (c OrganizationCollectorsConfig) AssessmentsEnabled() bool {
	return c.Assessments == nil || *c.Assessments
}

// AgentsEnabled reports whether agent collection is enabled.
func (c OrganizationCollectorsConfig) AgentsEnabled() bool {
	return c.Agents == nil || *c.Agents
}

// OrganizationAuditConfig holds per-organisation audit trail polling settings.
type OrganizationAuditConfig struct {
	Enabled         bool      `yaml:"enabled,omitempty" json:"enabled,omitempty" jsonschema_description:"Enable audit trail polling (requires an enabled OTLP log sink)."`
	APIURL          string    `yaml:"api_url,omitempty" json:"api_url,omitempty" jsonschema:"format=uri" jsonschema_description:"Optional audit API origin override; defaults to the organisation Terraform API origin."`
	TokenEnv        string    `yaml:"token_env,omitempty" json:"token_env,omitempty" jsonschema_description:"Environment variable holding the dedicated audit trail token."`
	TokenFile       string    `yaml:"token_file,omitempty" json:"token_file,omitempty" jsonschema_description:"File path holding the dedicated audit trail token."`
	Token           Secret    `yaml:"-" json:"-"`
	Interval        Duration  `yaml:"interval,omitempty" json:"interval,omitempty" jsonschema_description:"Audit trail polling interval (default 1m)."`
	InitialLookback Duration  `yaml:"initial_lookback,omitempty" json:"initial_lookback,omitempty" jsonschema_description:"Initial audit trail lookback window (default 1h)."`
	Overlap         *Duration `yaml:"overlap,omitempty" json:"overlap,omitempty" jsonschema_description:"Audit trail overlap window for deduplication (default 5m)."`
}

// OverlapDuration returns the resolved audit overlap window.
func (a OrganizationAuditConfig) OverlapDuration() time.Duration {
	if a.Overlap == nil {
		return DefaultAuditOverlap
	}
	return a.Overlap.Std()
}

// OrganizationNativeMetricsConfig holds per-organisation HCP native metrics settings.
type OrganizationNativeMetricsConfig struct {
	Enabled   bool     `yaml:"enabled,omitempty" json:"enabled,omitempty" jsonschema_description:"Enable scraping the HCP native metrics feed (requires organization id)."`
	APIURL    string   `yaml:"api_url,omitempty" json:"api_url,omitempty" jsonschema:"format=uri" jsonschema_description:"Native metrics API origin (defaults to https://api.cloud.hashicorp.com)."`
	TokenEnv  string   `yaml:"token_env,omitempty" json:"token_env,omitempty" jsonschema_description:"Environment variable holding the native metrics bearer token."`
	TokenFile string   `yaml:"token_file,omitempty" json:"token_file,omitempty" jsonschema_description:"File path holding the native metrics bearer token."`
	Token     Secret   `yaml:"-" json:"-"`
	Interval  Duration `yaml:"interval,omitempty" json:"interval,omitempty" jsonschema_description:"Native metrics polling interval (default 1m)."`
}

// OrganizationWebhookConfig holds per-organisation notification webhook verification settings.
type OrganizationWebhookConfig struct {
	Enabled    bool   `yaml:"enabled,omitempty" json:"enabled,omitempty" jsonschema_description:"Enable Terraform notification webhook verification for this organisation."`
	Path       string `yaml:"path,omitempty" json:"path,omitempty" jsonschema_description:"HTTP path on the webhook listener (defaults to /webhooks/terraform/<org>)."`
	SecretEnv  string `yaml:"secret_env,omitempty" json:"secret_env,omitempty" jsonschema_description:"Environment variable holding the HMAC-SHA512 webhook shared secret."`
	SecretFile string `yaml:"secret_file,omitempty" json:"secret_file,omitempty" jsonschema_description:"File path holding the HMAC-SHA512 webhook shared secret."`
	Secret     Secret `yaml:"-" json:"-"`
}

// OTLPConfig holds OpenTelemetry OTLP exporter configuration.
// Standard OTEL_EXPORTER_OTLP_* environment variables are honoured with
// explicit YAML fields taking precedence.
type OTLPConfig struct {
	Enabled            *bool             `yaml:"enabled,omitempty" json:"enabled,omitempty" jsonschema_description:"Enable OTLP export (default true)."`
	Endpoint           string            `yaml:"endpoint,omitempty" json:"endpoint,omitempty" jsonschema_description:"Base OTLP collector endpoint (for example https://collector.example:4318)."`
	Protocol           string            `yaml:"protocol,omitempty" json:"protocol,omitempty" jsonschema:"enum=http/protobuf,enum=http,enum=grpc" jsonschema_description:"OTLP transport protocol (default http/protobuf). http is an alias for http/protobuf."`
	Headers            map[string]Secret `yaml:"headers,omitempty" json:"headers,omitempty" jsonschema_description:"Additional OTLP request headers (override OTEL_EXPORTER_OTLP_HEADERS)."`
	ResourceAttributes map[string]string `yaml:"resource_attributes,omitempty" json:"resource_attributes,omitempty" jsonschema_description:"Static resource attributes added to OTLP metrics, logs and traces (override OTEL_RESOURCE_ATTRIBUTES). service.name, service.version and service.instance.id are reserved."`
	Timeout            Duration          `yaml:"timeout,omitempty" json:"timeout,omitempty" jsonschema_description:"Per-batch OTLP export timeout (default 10s)."`
	Compression        string            `yaml:"compression,omitempty" json:"compression,omitempty" jsonschema:"enum=none,enum=gzip" jsonschema_description:"OTLP payload compression (default none)."`
	TLS                OTLPTLSConfig     `yaml:"tls,omitempty" json:"tls,omitempty" jsonschema_description:"OTLP client TLS settings."`
	Metrics            OTLPSignalConfig  `yaml:"metrics,omitempty" json:"metrics,omitempty" jsonschema_description:"Per-signal overrides for OTLP metrics."`
	Logs               OTLPSignalConfig  `yaml:"logs,omitempty" json:"logs,omitempty" jsonschema_description:"Per-signal overrides for OTLP logs."`
	Traces             OTLPSignalConfig  `yaml:"traces,omitempty" json:"traces,omitempty" jsonschema_description:"Per-signal overrides for OTLP traces."`
	Resolved           OTLPResolved      `yaml:"-" json:"-"`
}

// OTLPResolved holds the effective, redacted OTLP signal configurations.
type OTLPResolved struct {
	Metrics ResolvedOTLPSignal
	Logs    ResolvedOTLPSignal
	Traces  ResolvedOTLPSignal
}

// IsEnabled reports whether OTLP export is enabled.
func (o OTLPConfig) IsEnabled() bool {
	return o.Enabled == nil || *o.Enabled
}

// MetricsEnabled reports whether OTLP metrics export is active.
func (o OTLPConfig) MetricsEnabled() bool {
	if !o.IsEnabled() {
		return false
	}
	return o.Metrics.Enabled == nil || *o.Metrics.Enabled
}

// LogsEnabled reports whether OTLP logs export is active.
func (o OTLPConfig) LogsEnabled() bool {
	if !o.IsEnabled() {
		return false
	}
	return o.Logs.Enabled == nil || *o.Logs.Enabled
}

// TracesEnabled reports whether OTLP traces export is active.
func (o OTLPConfig) TracesEnabled() bool {
	if !o.IsEnabled() {
		return false
	}
	return o.Traces.Enabled == nil || *o.Traces.Enabled
}

// ResolvedMetrics returns the resolved OTLP metrics signal configuration,
// combining YAML settings with OTEL_EXPORTER_OTLP* environment variables.
func (o OTLPConfig) ResolvedMetrics() ResolvedOTLPSignal {
	return o.Resolved.Metrics
}

// ResolvedLogs returns the resolved OTLP logs signal configuration.
func (o OTLPConfig) ResolvedLogs() ResolvedOTLPSignal {
	return o.Resolved.Logs
}

// ResolvedTraces returns the resolved OTLP traces signal configuration.
func (o OTLPConfig) ResolvedTraces() ResolvedOTLPSignal {
	return o.Resolved.Traces
}

// OTLPSignalConfig holds per-signal OTLP overrides.
type OTLPSignalConfig struct {
	Enabled  *bool             `yaml:"enabled,omitempty" json:"enabled,omitempty" jsonschema_description:"Enable this OTLP signal when OTLP export is enabled (default true)."`
	Endpoint string            `yaml:"endpoint,omitempty" json:"endpoint,omitempty" jsonschema_description:"Signal-specific OTLP endpoint overriding otlp.endpoint and OTEL_EXPORTER_OTLP_*_ENDPOINT."`
	Headers  map[string]Secret `yaml:"headers,omitempty" json:"headers,omitempty" jsonschema_description:"Signal-specific OTLP headers overriding otlp.headers and environment headers."`
	TLS      OTLPTLSConfig     `yaml:"tls,omitempty" json:"tls,omitempty" jsonschema_description:"Signal-specific OTLP TLS overrides."`
}

// OTLPTLSConfig holds client TLS settings for OTLP exporters.
type OTLPTLSConfig struct {
	Insecure *bool  `yaml:"insecure,omitempty" json:"insecure,omitempty" jsonschema_description:"Disable transport TLS (for http or insecure gRPC endpoints)."`
	CAFile   string `yaml:"ca_file,omitempty" json:"ca_file,omitempty" jsonschema_description:"PEM CA bundle file path for verifying the collector certificate."`
	CertFile string `yaml:"cert_file,omitempty" json:"cert_file,omitempty" jsonschema_description:"PEM client certificate file path for mTLS."`
	KeyFile  string `yaml:"key_file,omitempty" json:"key_file,omitempty" jsonschema_description:"PEM client private key file path for mTLS."`
}

// ResolvedOTLPSignal is the effective, redacted configuration for a single OTLP signal.
type ResolvedOTLPSignal struct {
	Enabled                bool
	Endpoint               string
	EndpointSignalSpecific bool `yaml:"-" json:"-"`
	Protocol               string
	Headers                map[string]Secret
	Timeout                time.Duration
	Compression            string
	Insecure               bool
	CAFile                 string
	CertFile               string
	KeyFile                string
}

// PrometheusConfig configures the Prometheus pull scrape endpoint.
type PrometheusConfig struct {
	Enabled bool   `yaml:"enabled,omitempty" json:"enabled,omitempty" jsonschema_description:"Enable Prometheus /metrics scrape listener (default false)."`
	Listen  string `yaml:"listen,omitempty" json:"listen,omitempty" jsonschema_description:"Host:port for the Prometheus scrape listener (default 127.0.0.1:9464)."`
	Path    string `yaml:"path,omitempty" json:"path,omitempty" jsonschema_description:"HTTP path serving Prometheus metrics (default /metrics)."`
}

// CardinalityConfig bounds per-workspace metric series per organisation.
type CardinalityConfig struct {
	WorkspaceLimit *int `yaml:"workspace_limit,omitempty" json:"workspace_limit,omitempty" jsonschema:"minimum=0" jsonschema_description:"Maximum workspace IDs admitted to workspace-scoped metrics per organisation (default 1000, configurable down to 0)."`
}

// Limit returns the resolved workspace cardinality limit.
func (c CardinalityConfig) Limit() int {
	if c.WorkspaceLimit == nil {
		return DefaultWorkspaceLimit
	}
	return *c.WorkspaceLimit
}

// SchedulerConfig controls polling budgets, concurrency, and intervals.
type SchedulerConfig struct {
	RequestsPerSecond         float64   `yaml:"requests_per_second,omitempty" json:"requests_per_second,omitempty" jsonschema:"exclusiveMinimum=0" jsonschema_description:"Rolling request rate limit per principal (default 10)."`
	OrganizationRunsPerMinute int       `yaml:"organization_runs_per_minute,omitempty" json:"organization_runs_per_minute,omitempty" jsonschema:"minimum=1" jsonschema_description:"Organisation runs list rate limit per minute (default 20)."`
	Workers                   int       `yaml:"workers,omitempty" json:"workers,omitempty" jsonschema:"minimum=1" jsonschema_description:"Number of scheduler worker goroutines (default 4)."`
	InventoryInterval         Duration  `yaml:"inventory_interval,omitempty" json:"inventory_interval,omitempty" jsonschema_description:"Inventory collection interval (default 5m)."`
	RunsInterval              Duration  `yaml:"runs_interval,omitempty" json:"runs_interval,omitempty" jsonschema_description:"Run collection interval (default 1m)."`
	RunsInitialLookback       Duration  `yaml:"runs_initial_lookback,omitempty" json:"runs_initial_lookback,omitempty" jsonschema_description:"Initial run history lookback window (default 1h)."`
	RunsOverlap               *Duration `yaml:"runs_overlap,omitempty" json:"runs_overlap,omitempty" jsonschema_description:"Run polling overlap window (default 5m)."`
	AssessmentsInterval       Duration  `yaml:"assessments_interval,omitempty" json:"assessments_interval,omitempty" jsonschema_description:"Assessment collection interval (default 15m)."`
	AgentsInterval            Duration  `yaml:"agents_interval,omitempty" json:"agents_interval,omitempty" jsonschema_description:"Agent pool and agent collection interval (default 2m)."`
	TokensInterval            Duration  `yaml:"tokens_interval,omitempty" json:"tokens_interval,omitempty" jsonschema_description:"Team token expiry collection interval (default 1h)."`
	PoliciesInterval          Duration  `yaml:"policies_interval,omitempty" json:"policies_interval,omitempty" jsonschema_description:"Policy sets and run policy/task detail collection interval (default 5m)."`
	CostEstimatesInterval     Duration  `yaml:"cost_estimates_interval,omitempty" json:"cost_estimates_interval,omitempty" jsonschema_description:"Cost estimate detail collection interval (default 1m)."`
	RunDetailsInterval        Duration  `yaml:"run_details_interval,omitempty" json:"run_details_interval,omitempty" jsonschema_description:"Run detail (plan, apply, configuration version) collection interval (default 1m)."`
	StacksInterval            Duration  `yaml:"stacks_interval,omitempty" json:"stacks_interval,omitempty" jsonschema_description:"Stacks metadata collection interval (default 30m)."`
	RegistryInterval          Duration  `yaml:"registry_interval,omitempty" json:"registry_interval,omitempty" jsonschema_description:"Private registry and dependency adoption collection interval (default 30m)."`
	GovernanceInterval        Duration  `yaml:"governance_interval,omitempty" json:"governance_interval,omitempty" jsonschema_description:"Workspace governance collection interval (default 30m)."`
	StateInterval             Duration  `yaml:"state_interval,omitempty" json:"state_interval,omitempty" jsonschema_description:"Workspace state metadata collection interval (default 30m)."`
	SubscriptionsInterval     Duration  `yaml:"subscriptions_interval,omitempty" json:"subscriptions_interval,omitempty" jsonschema_description:"Organisation subscription and feature-set collection interval (default 1h)."`
	VCSInterval               Duration  `yaml:"vcs_interval,omitempty" json:"vcs_interval,omitempty" jsonschema_description:"Organisation VCS integration health collection interval (default 15m)."`
}

// RunsOverlapDuration returns the resolved run polling overlap window.
func (s SchedulerConfig) RunsOverlapDuration() time.Duration {
	if s.RunsOverlap == nil {
		return DefaultRunsOverlap
	}
	return s.RunsOverlap.Std()
}

// CheckpointConfig controls local transactional checkpoint and outbox storage.
type CheckpointConfig struct {
	Directory      string `yaml:"directory,omitempty" json:"directory,omitempty" jsonschema:"minLength=1" jsonschema_description:"Local directory for the transactional checkpoint and outbox database (default /var/lib/hcp2otel)."`
	MaxOutboxBytes int64  `yaml:"max_outbox_bytes,omitempty" json:"max_outbox_bytes,omitempty" jsonschema:"minimum=1" jsonschema_description:"Maximum pending outbox size in bytes before pausing affected log streams (default 67108864)."`
}

// AdminConfig controls the private admin, liveness, readiness, and status listener.
type AdminConfig struct {
	Listen     string `yaml:"listen,omitempty" json:"listen,omitempty" jsonschema_description:"Host:port for the private admin and health listener (default 127.0.0.1:8080)."`
	StatusPage *bool  `yaml:"status_page,omitempty" json:"status_page,omitempty" jsonschema_description:"Enable the read-only HTML admin status page on the admin listener (default true)."`
}

// StatusPageEnabled reports whether the read-only HTML admin status page is enabled.
func (a AdminConfig) StatusPageEnabled() bool {
	return a.StatusPage == nil || *a.StatusPage
}

// WebhookConfig controls the webhook ingress listener kept separate from admin/scrape listeners.
type WebhookConfig struct {
	Listen string `yaml:"listen,omitempty" json:"listen,omitempty" jsonschema_description:"Host:port for the webhook ingress listener when any organisation enables webhooks (default 127.0.0.1:8081)."`
}

// AnyWebhookEnabled reports whether at least one organisation enables webhook ingestion.
func (c Config) AnyWebhookEnabled() bool {
	for _, org := range c.Terraform.Organizations {
		if org.Webhook.Enabled {
			return true
		}
	}
	return false
}

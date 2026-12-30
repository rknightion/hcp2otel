package config

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"go.yaml.in/yaml/v4"
)

// LoadOptions customises environment and file lookups when loading configuration.
type LoadOptions struct {
	LookupEnv func(string) (string, bool)
	ReadFile  func(string) ([]byte, error)
}

func (o LoadOptions) withDefaults() LoadOptions {
	if o.LookupEnv == nil {
		o.LookupEnv = os.LookupEnv
	}
	if o.ReadFile == nil {
		o.ReadFile = os.ReadFile
	}
	return o
}

// Load reads, resolves, defaults, and validates configuration from a YAML file.
func Load(path string) (Config, error) {
	return LoadWithOptions(path, LoadOptions{})
}

// LoadWithOptions reads configuration from path using custom env/file hooks.
func LoadWithOptions(path string, opts LoadOptions) (Config, error) {
	opts = opts.withDefaults()
	if strings.TrimSpace(path) == "" {
		return Config{}, errors.New("config path is required")
	}
	data, err := opts.ReadFile(path)
	if err != nil {
		return Config{}, fmt.Errorf("read config %q: %w", path, err)
	}
	return LoadBytes(data, opts)
}

// LoadBytes strictly parses YAML bytes, resolves environment options and secrets,
// applies defaults, and validates the resulting configuration.
func LoadBytes(data []byte, opts LoadOptions) (Config, error) {
	opts = opts.withDefaults()

	loader, err := yaml.NewLoader(
		bytes.NewReader(data),
		yaml.WithKnownFields(),
		yaml.WithUniqueKeys(),
	)
	if err != nil {
		return Config{}, fmt.Errorf("create YAML loader: %w", err)
	}

	var cfg Config
	if err := loader.Load(&cfg); err != nil {
		if errors.Is(err, io.EOF) {
			return Config{}, errors.New("config YAML is empty")
		}
		return Config{}, fmt.Errorf("parse config YAML: %w", err)
	}

	var extra any
	if err := loader.Load(&extra); !errors.Is(err, io.EOF) {
		if err != nil {
			return Config{}, fmt.Errorf("parse config YAML: %w", err)
		}
		return Config{}, errors.New("config YAML must contain a single document")
	}

	if err := cfg.resolveEnvAndSecrets(opts); err != nil {
		return Config{}, err
	}
	cfg.ApplyDefaults()
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// ApplyDefaults populates omitted configuration fields with design defaults.
func (c *Config) ApplyDefaults() {
	if c.Terraform.APIURL == "" {
		c.Terraform.APIURL = DefaultTerraformAPIURL
	} else {
		c.Terraform.APIURL = strings.TrimRight(c.Terraform.APIURL, "/")
	}

	for i := range c.Terraform.Organizations {
		org := &c.Terraform.Organizations[i]
		if org.APIURL == "" {
			org.APIURL = c.Terraform.APIURL
		} else {
			org.APIURL = strings.TrimRight(org.APIURL, "/")
		}
		if org.Collectors.Inventory == nil {
			org.Collectors.Inventory = boolPtr(true)
		}
		if org.Collectors.Runs == nil {
			org.Collectors.Runs = boolPtr(true)
		}
		if org.Collectors.Assessments == nil {
			org.Collectors.Assessments = boolPtr(true)
		}
		if org.Collectors.Agents == nil {
			org.Collectors.Agents = boolPtr(true)
		}
		org.Signals.applyDefaults()

		if org.Audit.APIURL == "" {
			org.Audit.APIURL = org.APIURL
		} else {
			org.Audit.APIURL = strings.TrimRight(org.Audit.APIURL, "/")
		}
		if org.Audit.Interval == 0 {
			org.Audit.Interval = Duration(DefaultAuditInterval)
		}
		if org.Audit.InitialLookback == 0 {
			org.Audit.InitialLookback = Duration(DefaultAuditInitialLookback)
		}
		if org.Audit.Overlap == nil {
			org.Audit.Overlap = durationPtr(DefaultAuditOverlap)
		}

		if org.NativeMetrics.APIURL == "" {
			org.NativeMetrics.APIURL = DefaultNativeMetricsAPIURL
		} else {
			org.NativeMetrics.APIURL = strings.TrimRight(org.NativeMetrics.APIURL, "/")
		}
		if org.NativeMetrics.Interval == 0 {
			org.NativeMetrics.Interval = Duration(DefaultNativeMetricsInterval)
		}

		if org.Webhook.Path == "" && org.EffectiveName() != "" {
			org.Webhook.Path = "/webhooks/terraform/" + org.EffectiveName()
		}
	}

	if c.OTLP.Enabled == nil {
		c.OTLP.Enabled = boolPtr(true)
	}
	if c.OTLP.Protocol == "" {
		c.OTLP.Protocol = DefaultOTLPProtocol
	}
	if c.OTLP.Compression == "" {
		c.OTLP.Compression = DefaultOTLPCompression
	}
	if c.OTLP.Timeout == 0 {
		c.OTLP.Timeout = Duration(DefaultOTLPTimeout)
	}
	if !c.OTLP.IsEnabled() {
		// Prometheus alone disables OTLP signals including logs and spans.
		c.OTLP.Metrics.Enabled = boolPtr(false)
		c.OTLP.Logs.Enabled = boolPtr(false)
		c.OTLP.Traces.Enabled = boolPtr(false)
	} else {
		if c.OTLP.Metrics.Enabled == nil {
			c.OTLP.Metrics.Enabled = boolPtr(true)
		}
		if c.OTLP.Logs.Enabled == nil {
			c.OTLP.Logs.Enabled = boolPtr(true)
		}
		if c.OTLP.Traces.Enabled == nil {
			c.OTLP.Traces.Enabled = boolPtr(true)
		}
	}

	if c.Prometheus.Listen == "" {
		c.Prometheus.Listen = DefaultPrometheusListen
	}
	if c.Prometheus.Path == "" {
		c.Prometheus.Path = DefaultPrometheusPath
	}

	if c.Cardinality.WorkspaceLimit == nil {
		c.Cardinality.WorkspaceLimit = intPtr(DefaultWorkspaceLimit)
	}

	if c.Scheduler.RequestsPerSecond == 0 {
		c.Scheduler.RequestsPerSecond = DefaultRequestsPerSecond
	}
	if c.Scheduler.OrganizationRunsPerMinute == 0 {
		c.Scheduler.OrganizationRunsPerMinute = DefaultOrganizationRunsPerMinute
	}
	if c.Scheduler.Workers == 0 {
		c.Scheduler.Workers = DefaultWorkers
	}
	if c.Scheduler.InventoryInterval == 0 {
		c.Scheduler.InventoryInterval = Duration(DefaultInventoryInterval)
	}
	if c.Scheduler.RunsInterval == 0 {
		c.Scheduler.RunsInterval = Duration(DefaultRunsInterval)
	}
	if c.Scheduler.RunsInitialLookback == 0 {
		c.Scheduler.RunsInitialLookback = Duration(DefaultRunsInitialLookback)
	}
	if c.Scheduler.RunsOverlap == nil {
		c.Scheduler.RunsOverlap = durationPtr(DefaultRunsOverlap)
	}
	if c.Scheduler.AssessmentsInterval == 0 {
		c.Scheduler.AssessmentsInterval = Duration(DefaultAssessmentsInterval)
	}
	if c.Scheduler.AgentsInterval == 0 {
		c.Scheduler.AgentsInterval = Duration(DefaultAgentsInterval)
	}
	if c.Scheduler.TokensInterval == 0 {
		c.Scheduler.TokensInterval = Duration(DefaultTokensInterval)
	}
	if c.Scheduler.PoliciesInterval == 0 {
		c.Scheduler.PoliciesInterval = Duration(DefaultPoliciesInterval)
	}
	if c.Scheduler.CostEstimatesInterval == 0 {
		c.Scheduler.CostEstimatesInterval = Duration(DefaultCostEstimatesInterval)
	}
	if c.Scheduler.RunDetailsInterval == 0 {
		c.Scheduler.RunDetailsInterval = Duration(DefaultRunDetailsInterval)
	}
	if c.Scheduler.StacksInterval == 0 {
		c.Scheduler.StacksInterval = Duration(DefaultStacksInterval)
	}
	if c.Scheduler.RegistryInterval == 0 {
		c.Scheduler.RegistryInterval = Duration(DefaultRegistryInterval)
	}
	if c.Scheduler.GovernanceInterval == 0 {
		c.Scheduler.GovernanceInterval = Duration(DefaultGovernanceInterval)
	}
	if c.Scheduler.StateInterval == 0 {
		c.Scheduler.StateInterval = Duration(DefaultStateInterval)
	}
	if c.Scheduler.SubscriptionsInterval == 0 {
		c.Scheduler.SubscriptionsInterval = Duration(DefaultSubscriptionsInterval)
	}
	if c.Scheduler.VCSInterval == 0 {
		c.Scheduler.VCSInterval = Duration(DefaultVCSInterval)
	}

	if c.Checkpoint.Directory == "" {
		c.Checkpoint.Directory = DefaultCheckpointDirectory
	}
	if c.Checkpoint.MaxOutboxBytes == 0 {
		c.Checkpoint.MaxOutboxBytes = DefaultMaxOutboxBytes
	}

	if c.Admin.Listen == "" {
		c.Admin.Listen = DefaultAdminListen
	}
	if c.Admin.StatusPage == nil {
		c.Admin.StatusPage = boolPtr(true)
	}
	if c.Webhook.Listen == "" {
		c.Webhook.Listen = DefaultWebhookListen
	}
	if c.Log.Level == nil {
		c.Log.Level = new(DefaultLogLevel)
	}
	if c.Log.Format == nil {
		c.Log.Format = new(DefaultLogFormat)
	}
}

func (c *Config) resolveEnvAndSecrets(opts LoadOptions) error {
	for i := range c.Terraform.Organizations {
		org := &c.Terraform.Organizations[i]
		prefix := fmt.Sprintf("terraform.organizations[%d]", i)

		tok, err := resolveSecret(prefix+".token", org.TokenEnv, org.TokenFile, true, opts)
		if err != nil {
			return err
		}
		org.Token = tok

		auditTok, err := resolveSecret(prefix+".audit.token", org.Audit.TokenEnv, org.Audit.TokenFile, org.Audit.Enabled, opts)
		if err != nil {
			return err
		}
		org.Audit.Token = auditTok

		nmTok, err := resolveSecret(prefix+".native_metrics.token", org.NativeMetrics.TokenEnv, org.NativeMetrics.TokenFile, org.NativeMetrics.Enabled, opts)
		if err != nil {
			return err
		}
		org.NativeMetrics.Token = nmTok

		whSec, err := resolveSecret(prefix+".webhook.secret", org.Webhook.SecretEnv, org.Webhook.SecretFile, org.Webhook.Enabled, opts)
		if err != nil {
			return err
		}
		org.Webhook.Secret = whSec
	}

	return c.resolveOTLPEnv(opts)
}

func resolveSecret(field, envName, filePath string, required bool, opts LoadOptions) (Secret, error) {
	envName = strings.TrimSpace(envName)
	filePath = strings.TrimSpace(filePath)

	envSuffix := "token_env"
	fileSuffix := "token_file"
	if strings.HasSuffix(field, ".secret") {
		envSuffix = "secret_env"
		fileSuffix = "secret_file"
	}

	if envName != "" && filePath != "" {
		return Secret{}, fmt.Errorf("%s: specify either %s or %s, never both", field, envSuffix, fileSuffix)
	}
	if envName == "" && filePath == "" {
		if required {
			return Secret{}, fmt.Errorf("%s: one of %s or %s is required", field, envSuffix, fileSuffix)
		}
		return Secret{}, nil
	}
	if !required {
		return Secret{}, nil
	}

	if envName != "" {
		val, ok := opts.LookupEnv(envName)
		if !ok || strings.TrimSpace(val) == "" {
			return Secret{}, fmt.Errorf("%s: environment variable %q is unset or empty", field, envName)
		}
		return NewSecret(val), nil
	}

	raw, err := opts.ReadFile(filePath)
	if err != nil {
		return Secret{}, fmt.Errorf("%s: read secret file %q: %w", field, filePath, err)
	}
	val := strings.TrimRight(string(raw), "\r\n")
	if strings.TrimSpace(val) == "" {
		return Secret{}, fmt.Errorf("%s: secret file %q is empty", field, filePath)
	}
	return NewSecret(val), nil
}

func (c *Config) resolveOTLPEnv(opts LoadOptions) error {
	// Protocol: explicit YAML > OTEL_EXPORTER_OTLP_PROTOCOL > default.
	if c.OTLP.Protocol == "" {
		if v, ok := lookupNonEmpty(opts.LookupEnv, "OTEL_EXPORTER_OTLP_PROTOCOL"); ok {
			c.OTLP.Protocol = v
		}
	}

	// Keep the original base endpoint so a signal environment endpoint can
	// outrank the base environment endpoint, but not the base YAML endpoint.
	base := c.OTLP.baseSignalSettings()
	var baseEnv OTLPSignalConfig
	baseEnv.Endpoint, _ = lookupNonEmpty(opts.LookupEnv, "OTEL_EXPORTER_OTLP_ENDPOINT")
	c.OTLP.Endpoint = cmp.Or(base.Endpoint, baseEnv.Endpoint)

	// Compression: explicit YAML > OTEL_EXPORTER_OTLP_COMPRESSION > default.
	if c.OTLP.Compression == "" {
		if v, ok := lookupNonEmpty(opts.LookupEnv, "OTEL_EXPORTER_OTLP_COMPRESSION"); ok {
			c.OTLP.Compression = strings.ToLower(v)
		}
	} else {
		c.OTLP.Compression = strings.ToLower(c.OTLP.Compression)
	}

	// Timeout: explicit YAML > OTEL_EXPORTER_OTLP_TIMEOUT (milliseconds) > default.
	if c.OTLP.Timeout == 0 {
		if v, ok := lookupNonEmpty(opts.LookupEnv, "OTEL_EXPORTER_OTLP_TIMEOUT"); ok {
			ms, err := strconv.Atoi(v)
			if err != nil || ms <= 0 {
				return fmt.Errorf("otlp.timeout: invalid OTEL_EXPORTER_OTLP_TIMEOUT %q (expected positive integer milliseconds)", v)
			}
			c.OTLP.Timeout = Duration(time.Duration(ms) * time.Millisecond)
		}
	}

	if err := c.resolveResourceAttributes(opts); err != nil {
		return err
	}

	const envPrefix = "OTEL_EXPORTER_OTLP"
	var err error
	baseEnv.Headers, err = parseOTLPHeadersEnv(opts.LookupEnv, envPrefix+"_HEADERS")
	if err != nil {
		return err
	}
	base.Headers, err = normalizeYAMLHeaders("otlp.headers", base.Headers)
	if err != nil {
		return err
	}
	baseEnv.TLS, err = loadOTLPTLSEnv(opts.LookupEnv, envPrefix)
	if err != nil {
		return err
	}

	for _, signal := range c.OTLP.signals() {
		prefix := envPrefix + "_" + strings.ToUpper(signal.name)
		sig := signal.settings
		var sigEnv OTLPSignalConfig
		sigEnv.Endpoint, _ = lookupNonEmpty(opts.LookupEnv, prefix+"_ENDPOINT")
		sigEnv.Headers, err = parseOTLPHeadersEnv(opts.LookupEnv, prefix+"_HEADERS")
		if err != nil {
			return err
		}
		sig.Headers, err = normalizeYAMLHeaders("otlp."+signal.name+".headers", sig.Headers)
		if err != nil {
			return err
		}
		sigEnv.TLS, err = loadOTLPTLSEnv(opts.LookupEnv, prefix)
		if err != nil {
			return err
		}
		resolved := c.OTLP.resolveSignal(signal.enabled, base, sig, baseEnv, sigEnv)
		// Loaded settings omit empty headers; programmatic settings keep a writable map.
		if len(resolved.Headers) == 0 {
			resolved.Headers = nil
		}
		*signal.resolved = resolved
	}
	return nil
}

type otlpSignal struct {
	name     string
	enabled  bool
	settings OTLPSignalConfig
	resolved *ResolvedOTLPSignal
}

func (o *OTLPConfig) signals() [3]otlpSignal {
	return [3]otlpSignal{
		{"metrics", o.MetricsEnabled(), o.Metrics, &o.Resolved.Metrics},
		{"logs", o.LogsEnabled(), o.Logs, &o.Resolved.Logs},
		{"traces", o.TracesEnabled(), o.Traces, &o.Resolved.Traces},
	}
}

func (o *OTLPConfig) baseSignalSettings() OTLPSignalConfig {
	return OTLPSignalConfig{Endpoint: o.Endpoint, Headers: o.Headers, TLS: o.TLS}
}

// ResolveProgrammaticSignals fills enabled signals with configured endpoints
// without reading the environment, normalising headers or replacing pre-resolved signals.
func (o *OTLPConfig) ResolveProgrammaticSignals() {
	base := o.baseSignalSettings()
	for _, signal := range o.signals() {
		if signal.resolved.Endpoint != "" || !signal.enabled || (signal.settings.Endpoint == "" && base.Endpoint == "") {
			continue
		}
		*signal.resolved = o.resolveSignal(signal.enabled, base, signal.settings, OTLPSignalConfig{}, OTLPSignalConfig{})
	}
}

func (o *OTLPConfig) resolveSignal(enabled bool, base, sig, baseEnv, sigEnv OTLPSignalConfig) ResolvedOTLPSignal {
	// Explicit settings win over environment values; within each source,
	// signal-specific values win over the base.
	headers := make(map[string]Secret)
	for _, src := range []map[string]Secret{baseEnv.Headers, sigEnv.Headers, base.Headers, sig.Headers} {
		maps.Copy(headers, src)
	}
	insecure := cmp.Or(sig.TLS.Insecure, base.TLS.Insecure, sigEnv.TLS.Insecure, baseEnv.TLS.Insecure)
	return ResolvedOTLPSignal{
		Enabled:                enabled,
		Endpoint:               cmp.Or(sig.Endpoint, base.Endpoint, sigEnv.Endpoint, baseEnv.Endpoint),
		EndpointSignalSpecific: sig.Endpoint != "" || (base.Endpoint == "" && sigEnv.Endpoint != ""),
		Protocol:               cmp.Or(o.Protocol, DefaultOTLPProtocol),
		Headers:                headers,
		Timeout:                cmp.Or(o.Timeout.Std(), DefaultOTLPTimeout),
		Compression:            cmp.Or(o.Compression, DefaultOTLPCompression),
		Insecure:               insecure != nil && *insecure,
		CAFile:                 cmp.Or(sig.TLS.CAFile, base.TLS.CAFile, sigEnv.TLS.CAFile, baseEnv.TLS.CAFile),
		CertFile:               cmp.Or(sig.TLS.CertFile, base.TLS.CertFile, sigEnv.TLS.CertFile, baseEnv.TLS.CertFile),
		KeyFile:                cmp.Or(sig.TLS.KeyFile, base.TLS.KeyFile, sigEnv.TLS.KeyFile, baseEnv.TLS.KeyFile),
	}
}

// Validate checks all configuration invariants, uniqueness rules, listeners,
// and export mode constraints without making any network calls.
func (c Config) Validate() error {
	if c.Log.Level != nil {
		switch *c.Log.Level {
		case "debug", "info", "warn", "error":
		default:
			return errors.New("log.level must be debug, info, warn, or error")
		}
	}
	if c.Log.Format != nil {
		switch *c.Log.Format {
		case "text", "json":
		default:
			return errors.New("log.format must be text or json")
		}
	}
	if err := validateOriginURL("terraform.api_url", c.Terraform.APIURL); err != nil {
		return err
	}
	if len(c.Terraform.Organizations) == 0 {
		return errors.New("terraform.organizations must contain at least one organization")
	}

	seenNames := make(map[string]int, len(c.Terraform.Organizations))
	seenAliases := make(map[string]int, len(c.Terraform.Organizations))
	seenIDs := make(map[string]int, len(c.Terraform.Organizations))
	seenWebhookPaths := make(map[string]int, len(c.Terraform.Organizations))

	for i, org := range c.Terraform.Organizations {
		prefix := fmt.Sprintf("terraform.organizations[%d]", i)

		if err := validateIdentifier(prefix+".name", org.Name, true); err != nil {
			return err
		}
		if prev, dup := seenNames[org.Name]; dup {
			return fmt.Errorf("%s.name: duplicate organization name %q (already defined at index %d)", prefix, org.Name, prev)
		}
		seenNames[org.Name] = i

		if org.Alias != "" {
			if err := validateIdentifier(prefix+".alias", org.Alias, false); err != nil {
				return err
			}
			if prev, dup := seenAliases[org.Alias]; dup {
				return fmt.Errorf("%s.alias: duplicate organization alias %q (already defined at index %d)", prefix, org.Alias, prev)
			}
			seenAliases[org.Alias] = i
		}

		if org.ID != "" {
			if err := validateIdentifier(prefix+".id", org.ID, false); err != nil {
				return err
			}
			if prev, dup := seenIDs[org.ID]; dup {
				return fmt.Errorf("%s.id: duplicate organization id %q (already defined at index %d)", prefix, org.ID, prev)
			}
			seenIDs[org.ID] = i
		}

		if err := validateOriginURL(prefix+".api_url", org.EffectiveAPIURL()); err != nil {
			return err
		}
		if !org.Token.IsSet() {
			return fmt.Errorf("%s.token: resolved token is empty", prefix)
		}

		// Collector sub-flag dependency checks.
		if err := validateCollectorFlags(prefix+".collectors", org.Collectors); err != nil {
			return err
		}
		if err := org.Signals.validate(prefix + ".signals"); err != nil {
			return err
		}

		// Audit checks.
		if err := validateOriginURL(prefix+".audit.api_url", org.Audit.APIURL); err != nil {
			return err
		}
		if org.Audit.Interval.Std() <= 0 {
			return fmt.Errorf("%s.audit.interval must be positive", prefix)
		}
		if org.Audit.InitialLookback.Std() <= 0 {
			return fmt.Errorf("%s.audit.initial_lookback must be positive", prefix)
		}
		if org.Audit.OverlapDuration() < 0 {
			return fmt.Errorf("%s.audit.overlap must be non-negative", prefix)
		}
		if org.Audit.Enabled {
			if !c.OTLP.LogsEnabled() {
				return fmt.Errorf("%s.audit.enabled: audit logging requires an enabled OTLP log sink", prefix)
			}
			if !org.Audit.Token.IsSet() {
				return fmt.Errorf("%s.audit.token: resolved token is empty", prefix)
			}
		}

		// Native metrics checks.
		if err := validateOriginURL(prefix+".native_metrics.api_url", org.NativeMetrics.APIURL); err != nil {
			return err
		}
		if org.NativeMetrics.Interval.Std() <= 0 {
			return fmt.Errorf("%s.native_metrics.interval must be positive", prefix)
		}
		if org.NativeMetrics.Enabled {
			if org.ID == "" {
				return fmt.Errorf("%s.id is required when native_metrics is enabled", prefix)
			}
			if !org.NativeMetrics.Token.IsSet() {
				return fmt.Errorf("%s.native_metrics.token: resolved token is empty", prefix)
			}
		}

		// Webhook checks.
		if org.Webhook.Path != "" {
			if !strings.HasPrefix(org.Webhook.Path, "/") || strings.ContainsAny(org.Webhook.Path, " \t\r\n?#") {
				return fmt.Errorf("%s.webhook.path %q must be a clean HTTP path starting with '/'", prefix, org.Webhook.Path)
			}
		}
		if org.Webhook.Enabled {
			if org.Webhook.Path == "" {
				return fmt.Errorf("%s.webhook.path must be non-empty when webhook is enabled", prefix)
			}
			if prev, dup := seenWebhookPaths[org.Webhook.Path]; dup {
				return fmt.Errorf("%s.webhook.path: duplicate webhook path %q (already used at index %d)", prefix, org.Webhook.Path, prev)
			}
			seenWebhookPaths[org.Webhook.Path] = i
			if !org.Webhook.Secret.IsSet() {
				return fmt.Errorf("%s.webhook.secret: resolved secret is empty", prefix)
			}
		}
	}

	// Ensure aliases cannot collide with another organisation's name.
	for i, org := range c.Terraform.Organizations {
		if org.Alias == "" {
			continue
		}
		if owner, exists := seenNames[org.Alias]; exists && owner != i {
			return fmt.Errorf("terraform.organizations[%d].alias %q collides with organization name at index %d", i, org.Alias, owner)
		}
	}

	// Export mode and OTLP checks.
	if !c.OTLP.MetricsEnabled() && !c.Prometheus.Enabled {
		return errors.New("at least one metric output must be enabled (otlp or prometheus)")
	}

	if c.OTLP.IsEnabled() {
		switch c.OTLP.Protocol {
		case "http/protobuf", "http", "grpc":
		default:
			return fmt.Errorf("otlp.protocol %q must be \"http/protobuf\", \"http\" (alias), or \"grpc\"", c.OTLP.Protocol)
		}
		switch c.OTLP.Compression {
		case "none", "gzip":
		default:
			return fmt.Errorf("otlp.compression %q must be \"none\" or \"gzip\"", c.OTLP.Compression)
		}
		if c.OTLP.Timeout.Std() <= 0 {
			return errors.New("otlp.timeout must be positive")
		}
		if err := validateResourceAttributes(c.OTLP.ResourceAttributes); err != nil {
			return err
		}
		for _, signal := range c.OTLP.signals() {
			if err := validateSignal("otlp."+signal.name, c.OTLP.Protocol, signal.enabled, *signal.resolved); err != nil {
				return err
			}
		}
	}

	// Prometheus checks.
	if err := validateListenAddr("prometheus.listen", c.Prometheus.Listen, true); err != nil {
		return err
	}
	if !strings.HasPrefix(c.Prometheus.Path, "/") || strings.ContainsAny(c.Prometheus.Path, " \t\r\n?#") {
		return fmt.Errorf("prometheus.path %q must start with '/' and contain no whitespace or query characters", c.Prometheus.Path)
	}

	// Cardinality checks.
	if c.Cardinality.Limit() < 0 {
		return fmt.Errorf("cardinality.workspace_limit (%d) must be >= 0", c.Cardinality.Limit())
	}

	// Scheduler checks.
	if math.IsNaN(c.Scheduler.RequestsPerSecond) || math.IsInf(c.Scheduler.RequestsPerSecond, 0) || c.Scheduler.RequestsPerSecond <= 0 {
		return fmt.Errorf("scheduler.requests_per_second (%v) must be a positive finite number", c.Scheduler.RequestsPerSecond)
	}
	if c.Scheduler.OrganizationRunsPerMinute <= 0 {
		return fmt.Errorf("scheduler.organization_runs_per_minute (%d) must be > 0", c.Scheduler.OrganizationRunsPerMinute)
	}
	if c.Scheduler.Workers <= 0 {
		return fmt.Errorf("scheduler.workers (%d) must be > 0", c.Scheduler.Workers)
	}
	if c.Scheduler.InventoryInterval.Std() <= 0 {
		return errors.New("scheduler.inventory_interval must be positive")
	}
	if c.Scheduler.RunsInterval.Std() <= 0 {
		return errors.New("scheduler.runs_interval must be positive")
	}
	if c.Scheduler.RunsInitialLookback.Std() <= 0 {
		return errors.New("scheduler.runs_initial_lookback must be positive")
	}
	if c.Scheduler.RunsOverlapDuration() < 0 {
		return errors.New("scheduler.runs_overlap must be non-negative")
	}
	if c.Scheduler.AssessmentsInterval.Std() <= 0 {
		return errors.New("scheduler.assessments_interval must be positive")
	}
	if c.Scheduler.AgentsInterval.Std() <= 0 {
		return errors.New("scheduler.agents_interval must be positive")
	}
	if c.Scheduler.TokensInterval.Std() <= 0 {
		return errors.New("scheduler.tokens_interval must be positive")
	}
	if c.Scheduler.PoliciesInterval.Std() <= 0 {
		return errors.New("scheduler.policies_interval must be positive")
	}
	if c.Scheduler.CostEstimatesInterval.Std() <= 0 {
		return errors.New("scheduler.cost_estimates_interval must be positive")
	}
	if c.Scheduler.RunDetailsInterval.Std() <= 0 {
		return errors.New("scheduler.run_details_interval must be positive")
	}
	if c.Scheduler.StacksInterval.Std() <= 0 {
		return errors.New("scheduler.stacks_interval must be positive")
	}
	if c.Scheduler.RegistryInterval.Std() <= 0 {
		return errors.New("scheduler.registry_interval must be positive")
	}
	if c.Scheduler.GovernanceInterval.Std() <= 0 {
		return errors.New("scheduler.governance_interval must be positive")
	}
	if c.Scheduler.StateInterval.Std() <= 0 {
		return errors.New("scheduler.state_interval must be positive")
	}
	if c.Scheduler.SubscriptionsInterval.Std() <= 0 {
		return errors.New("scheduler.subscriptions_interval must be positive")
	}
	if c.Scheduler.VCSInterval.Std() <= 0 {
		return errors.New("scheduler.vcs_interval must be positive")
	}

	// Checkpoint checks.
	if strings.TrimSpace(c.Checkpoint.Directory) == "" {
		return errors.New("checkpoint.directory must be non-empty")
	}
	if c.Checkpoint.MaxOutboxBytes <= 0 {
		return fmt.Errorf("checkpoint.max_outbox_bytes (%d) must be > 0", c.Checkpoint.MaxOutboxBytes)
	}

	// Listener checks and conflict detection.
	if err := validateListenAddr("admin.listen", c.Admin.Listen, false); err != nil {
		return err
	}
	if err := validateListenAddr("webhook.listen", c.Webhook.Listen, true); err != nil {
		return err
	}

	type listener struct {
		name string
		addr string
	}
	active := []listener{
		{name: "admin.listen", addr: c.Admin.Listen},
	}
	if c.Prometheus.Enabled {
		active = append(active, listener{name: "prometheus.listen", addr: c.Prometheus.Listen})
	}
	if c.AnyWebhookEnabled() {
		active = append(active, listener{name: "webhook.listen", addr: c.Webhook.Listen})
	}
	for i := 0; i < len(active); i++ {
		for j := i + 1; j < len(active); j++ {
			if listenersConflict(active[i].addr, active[j].addr) {
				return fmt.Errorf("listener conflict between %s (%q) and %s (%q)",
					active[i].name, active[i].addr, active[j].name, active[j].addr)
			}
		}
	}

	return nil
}

func validateCollectorFlags(prefix string, col OrganizationCollectorsConfig) error {
	if col.CostFinancialDetail && !col.CostEstimates {
		return fmt.Errorf("%s.cost_financial_detail requires %s.cost_estimates to be enabled", prefix, prefix)
	}
	if col.TokenTTLPolicies && !col.Tokens {
		return fmt.Errorf("%s.token_ttl_policies requires %s.tokens to be enabled", prefix, prefix)
	}
	if col.OrganizationToken && !col.Tokens {
		return fmt.Errorf("%s.organization_token requires %s.tokens to be enabled", prefix, prefix)
	}
	if col.AgentTokens && !col.Tokens {
		return fmt.Errorf("%s.agent_tokens requires %s.tokens to be enabled", prefix, prefix)
	}
	if col.ProjectTeamAccess && !col.Tokens {
		return fmt.Errorf("%s.project_team_access requires %s.tokens to be enabled", prefix, prefix)
	}
	if col.StackDeployments && !col.Stacks {
		return fmt.Errorf("%s.stack_deployments requires %s.stacks to be enabled", prefix, prefix)
	}
	if col.RecoverableItems && !col.Governance {
		return fmt.Errorf("%s.recoverable_items requires %s.governance to be enabled", prefix, prefix)
	}
	if col.WorkspaceTransfers && !col.Governance {
		return fmt.Errorf("%s.workspace_transfers requires %s.governance to be enabled", prefix, prefix)
	}
	if col.HYOK && !col.Governance {
		return fmt.Errorf("%s.hyok requires %s.governance to be enabled", prefix, prefix)
	}
	return nil
}

func validateSignal(field, protocol string, enabled bool, resolved ResolvedOTLPSignal) error {
	if !enabled {
		return nil
	}
	if strings.TrimSpace(resolved.Endpoint) == "" {
		return fmt.Errorf("%s: OTLP endpoint is required when enabled (set otlp.endpoint or OTEL_EXPORTER_OTLP_ENDPOINT)", field)
	}
	if err := validateOTLPEndpoint(field+".endpoint", protocol, resolved.Endpoint); err != nil {
		return err
	}
	if (resolved.CertFile == "") != (resolved.KeyFile == "") {
		return fmt.Errorf("%s.tls: client cert_file and key_file must both be set together", field)
	}
	return nil
}

func validateIdentifier(field, value string, required bool) error {
	if value == "" {
		if required {
			return fmt.Errorf("%s is required", field)
		}
		return nil
	}
	if strings.TrimSpace(value) != value || strings.ContainsAny(value, " \t\r\n/?#") {
		return fmt.Errorf("%s %q must not contain whitespace or URL separator characters", field, value)
	}
	return nil
}

func validateOriginURL(field, raw string) error {
	if strings.TrimSpace(raw) == "" {
		return fmt.Errorf("%s is required", field)
	}
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("%s: invalid URL %q: %w", field, raw, err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return fmt.Errorf("%s %q must use http or https scheme", field, raw)
	}
	if u.Host == "" || u.Hostname() == "" {
		return fmt.Errorf("%s %q must include a host", field, raw)
	}
	if u.User != nil {
		return fmt.Errorf("%s must not embed credentials in URL", field)
	}
	if u.RawQuery != "" || u.Fragment != "" {
		return fmt.Errorf("%s %q must be an origin without query or fragment", field, raw)
	}
	if u.Path != "" && u.Path != "/" {
		return fmt.Errorf("%s %q must be an origin URL without a path", field, raw)
	}
	if portStr := u.Port(); portStr != "" {
		if _, err := parsePort(portStr); err != nil {
			return fmt.Errorf("%s %q has invalid port: %w", field, raw, err)
		}
	}
	return nil
}

func validateOTLPEndpoint(field, protocol, raw string) error {
	if protocol == "grpc" && !strings.Contains(raw, "://") {
		return validateListenAddr(field, raw, false)
	}
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("%s: invalid URL %q: %w", field, raw, err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return fmt.Errorf("%s %q must use http or https scheme", field, raw)
	}
	if u.Host == "" || u.Hostname() == "" {
		return fmt.Errorf("%s %q must include a host", field, raw)
	}
	if u.User != nil {
		return fmt.Errorf("%s must not embed credentials in URL", field)
	}
	if u.RawQuery != "" || u.Fragment != "" {
		return fmt.Errorf("%s %q must not include query parameters or fragments", field, raw)
	}
	if portStr := u.Port(); portStr != "" {
		if _, err := parsePort(portStr); err != nil {
			return fmt.Errorf("%s %q has invalid port: %w", field, raw, err)
		}
	}
	return nil
}

func validateListenAddr(field, addr string, requireHost bool) error {
	if strings.TrimSpace(addr) == "" {
		return fmt.Errorf("%s is required", field)
	}
	port, err := splitListenPort(addr, requireHost)
	if err != nil {
		return fmt.Errorf("%s %q must be a host:port address: %w", field, addr, err)
	}
	if _, err := parsePort(port); err != nil {
		return fmt.Errorf("%s %q: %w", field, addr, err)
	}
	return nil
}

// ValidateServerListenAddr requires a host and port for the Prometheus and webhook
// servers. The listener interprets the port, so programmatic callers can use port 0.
func ValidateServerListenAddr(addr string) error {
	port, err := splitListenPort(addr, true)
	if err != nil {
		return err
	}
	if port == "" {
		return errors.New("port is required")
	}
	return nil
}

func splitListenPort(addr string, requireHost bool) (string, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return "", err
	}
	if requireHost && strings.TrimSpace(host) == "" {
		return "", errors.New("host is required")
	}
	return port, nil
}

func parsePort(raw string) (int, error) {
	port, err := strconv.Atoi(raw)
	if err != nil || port < 1 || port > 65535 {
		return 0, fmt.Errorf("invalid port %q (must be 1-65535)", raw)
	}
	return port, nil
}

func listenersConflict(a, b string) bool {
	ha, pa, errA := net.SplitHostPort(a)
	hb, pb, errB := net.SplitHostPort(b)
	if errA != nil || errB != nil {
		return a == b
	}
	if pa != pb {
		portA, errA := parsePort(pa)
		portB, errB := parsePort(pb)
		if errA != nil || errB != nil || portA != portB {
			return false
		}
	}
	na := normalizeListenHost(ha)
	nb := normalizeListenHost(hb)
	return na == nb || na == "" || nb == ""
}

func normalizeListenHost(host string) string {
	h := strings.ToLower(strings.TrimSpace(host))
	switch h {
	case "", "0.0.0.0", "::", "[::]":
		return ""
	case "localhost":
		return "127.0.0.1"
	default:
		if ip := net.ParseIP(h); ip != nil {
			return ip.String()
		}
		return h
	}
}

func parseOTLPHeadersEnv(lookup func(string) (string, bool), key string) (map[string]Secret, error) {
	raw, ok := lookupNonEmpty(lookup, key)
	if !ok {
		return nil, nil
	}
	out := make(map[string]Secret)
	for _, pair := range strings.Split(raw, ",") {
		pair = strings.TrimSpace(pair)
		if pair == "" {
			continue
		}
		k, v, found := strings.Cut(pair, "=")
		if !found {
			return nil, fmt.Errorf("%s: invalid header entry (expected key=value pairs)", key)
		}
		k = strings.TrimSpace(k)
		v = strings.TrimSpace(v)
		if uk, err := url.PathUnescape(k); err == nil {
			k = uk
		}
		if uv, err := url.PathUnescape(v); err == nil {
			v = uv
		}
		k = strings.ToLower(strings.TrimSpace(k))
		if k == "" {
			return nil, fmt.Errorf("%s: header key must not be empty", key)
		}
		out[k] = NewSecret(v)
	}
	return out, nil
}

func normalizeYAMLHeaders(field string, raw map[string]Secret) (map[string]Secret, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	out := make(map[string]Secret, len(raw))
	for k, v := range raw {
		norm := strings.ToLower(strings.TrimSpace(k))
		if norm == "" {
			return nil, fmt.Errorf("%s: header key must not be empty", field)
		}
		if _, dup := out[norm]; dup {
			return nil, fmt.Errorf("%s: duplicate header name %q (headers are case-insensitive)", field, norm)
		}
		out[norm] = v
	}
	return out, nil
}

func loadOTLPTLSEnv(lookup func(string) (string, bool), prefix string) (OTLPTLSConfig, error) {
	var tls OTLPTLSConfig
	key := prefix + "_INSECURE"
	if raw, ok := lookupNonEmpty(lookup, key); ok {
		parsed, err := strconv.ParseBool(raw)
		if err != nil {
			return tls, fmt.Errorf("%s: invalid boolean %q", key, raw)
		}
		tls.Insecure = &parsed
	}
	tls.CAFile, _ = lookupNonEmpty(lookup, prefix+"_CERTIFICATE")
	tls.CertFile, _ = lookupNonEmpty(lookup, prefix+"_CLIENT_CERTIFICATE")
	tls.KeyFile, _ = lookupNonEmpty(lookup, prefix+"_CLIENT_KEY")
	return tls, nil
}

func lookupNonEmpty(lookup func(string) (string, bool), key string) (string, bool) {
	v, ok := lookup(key)
	if !ok {
		return "", false
	}
	v = strings.TrimSpace(v)
	if v == "" {
		return "", false
	}
	return v, true
}

func boolPtr(v bool) *bool                  { return &v }
func intPtr(v int) *int                     { return &v }
func durationPtr(v time.Duration) *Duration { d := Duration(v); return &d }

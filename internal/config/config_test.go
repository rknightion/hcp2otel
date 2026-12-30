package config_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/config"
	jsv6 "github.com/santhosh-tekuri/jsonschema/v6"
	"go.yaml.in/yaml/v4"
)

func baseOpts(env map[string]string, files map[string]string) config.LoadOptions {
	return config.LoadOptions{
		LookupEnv: func(k string) (string, bool) {
			v, ok := env[k]
			return v, ok
		},
		ReadFile: func(p string) ([]byte, error) {
			v, ok := files[p]
			if !ok {
				return nil, os.ErrNotExist
			}
			return []byte(v), nil
		},
	}
}

func TestLoadBytes_MultiOrgDefaultsAndSecrets(t *testing.T) {
	const (
		canaryTok1   = "CANARY_TF_TOKEN_FILE_987"
		canaryTok2   = "CANARY_TF_TOKEN_ENV_654"
		canaryAudit  = "CANARY_AUDIT_TOKEN_321"
		canaryNative = "CANARY_NATIVE_TOKEN_111"
		canaryHook   = "CANARY_WEBHOOK_SECRET_222"
	)

	yamlCfg := `
terraform:
  organizations:
    - name: example
      principal: shared-reader
      token_file: /run/secrets/terraform
      audit:
        enabled: true
        token_env: AUDIT_TOKEN
    - name: sandbox
      alias: sandbox-eu
      id: org-synthetic002
      api_url: https://tfe.example.invalid
      token_env: SANDBOX_TOKEN
      collectors:
        assessments: false
        policies: true
        cost_estimates: true
        tokens: true
        actor_ids: true
      signals:
        names: {metrics: false}
        workspace_detail: {logs: false}
        assessment_detail: {metrics: false, logs: false}
        snapshot_interval: 45m
        module_usage:
          metrics: false
          limit: 0
          include: ['^example/', '^sandbox/']
          exclude: ['/retired/']
      native_metrics:
        enabled: true
        token_file: /run/secrets/native
      webhook:
        enabled: true
        secret_env: WEBHOOK_SECRET
otlp:
  endpoint: https://collector.example:4318
`

	opts := baseOpts(
		map[string]string{
			"SANDBOX_TOKEN":  canaryTok2,
			"AUDIT_TOKEN":    canaryAudit,
			"WEBHOOK_SECRET": canaryHook,
		},
		map[string]string{
			"/run/secrets/terraform": canaryTok1 + "\n",
			"/run/secrets/native":    canaryNative + "\r\n",
		},
	)

	cfg, err := config.LoadBytes([]byte(yamlCfg), opts)
	if err != nil {
		t.Fatalf("LoadBytes failed: %v", err)
	}

	if len(cfg.Terraform.Organizations) != 2 {
		t.Fatalf("got %d orgs, want 2", len(cfg.Terraform.Organizations))
	}

	org0 := cfg.Terraform.Organizations[0]
	if org0.EffectiveAPIURL() != config.DefaultTerraformAPIURL {
		t.Errorf("org0 api_url = %q, want %q", org0.EffectiveAPIURL(), config.DefaultTerraformAPIURL)
	}
	if org0.Token.Value() != canaryTok1 {
		t.Errorf("org0 token mismatch (trailing newline should be trimmed)")
	}
	if org0.Audit.Token.Value() != canaryAudit {
		t.Errorf("org0 audit token mismatch")
	}
	if org0.Audit.APIURL != config.DefaultTerraformAPIURL {
		t.Errorf("org0 audit api_url = %q, want %q", org0.Audit.APIURL, config.DefaultTerraformAPIURL)
	}
	if !org0.Collectors.InventoryEnabled() || !org0.Collectors.RunsEnabled() || !org0.Collectors.AssessmentsEnabled() || !org0.Collectors.AgentsEnabled() {
		t.Errorf("org0 default collectors should be enabled")
	}
	defaults := org0.Signals
	if !defaults.Names.MetricsEnabled() || !defaults.Names.LogsEnabled() ||
		!defaults.AssessmentDetail.MetricsEnabled() || !defaults.AssessmentDetail.LogsEnabled() ||
		!defaults.WorkspaceDetail.MetricsEnabled() || !defaults.WorkspaceDetail.LogsEnabled() ||
		!defaults.ModuleUsage.MetricsEnabled() || !defaults.ModuleUsage.LogsEnabled() ||
		defaults.ModuleUsage.PairLimit() != 500 || !defaults.ModuleUsage.Matches("any/module/cloud") ||
		defaults.SnapshotEvery() != time.Hour {
		t.Error("expected both outputs for all datasets, all modules with 500 pairs and hourly snapshots")
	}

	org1 := cfg.Terraform.Organizations[1]
	if org1.EffectiveName() != "sandbox-eu" {
		t.Errorf("org1 effective name = %q, want sandbox-eu", org1.EffectiveName())
	}
	if org1.EffectivePrincipal() != config.DefaultPrincipal {
		t.Errorf("org1 principal = %q, want %q", org1.EffectivePrincipal(), config.DefaultPrincipal)
	}
	if org1.Collectors.AssessmentsEnabled() {
		t.Errorf("org1 assessments should be false when explicitly disabled")
	}
	s := org1.Signals
	if s.Names.MetricsEnabled() || !s.Names.LogsEnabled() || !s.WorkspaceDetail.MetricsEnabled() || s.WorkspaceDetail.LogsEnabled() ||
		s.AssessmentDetail.MetricsEnabled() || s.AssessmentDetail.LogsEnabled() || s.ModuleUsage.MetricsEnabled() ||
		!s.ModuleUsage.LogsEnabled() || s.ModuleUsage.PairLimit() != 0 || s.SnapshotEvery() != 45*time.Minute {
		t.Error("per-organisation output overrides or explicit zero module limit lost")
	}
	if !s.ModuleUsage.Matches("example/network/cloud") || !s.ModuleUsage.Matches("sandbox/network/cloud") ||
		s.ModuleUsage.Matches("example/retired/cloud") || s.ModuleUsage.Matches("third/network/cloud") {
		t.Error("expected either include pattern to select a module unless excluded")
	}
	if !org1.Collectors.Policies || !org1.Collectors.CostEstimates || !org1.Collectors.Tokens || !org1.Collectors.ActorIDs {
		t.Errorf("org1 opt-in collectors expected true")
	}
	if org1.NativeMetrics.Token.Value() != canaryNative {
		t.Errorf("org1 native metrics token mismatch")
	}
	if org1.Webhook.Secret.Value() != canaryHook {
		t.Errorf("org1 webhook secret mismatch")
	}
	if org1.Webhook.Path != "/webhooks/terraform/sandbox-eu" {
		t.Errorf("org1 webhook path = %q, want /webhooks/terraform/sandbox-eu", org1.Webhook.Path)
	}

	// Defaults check.
	if cfg.Log.Level == nil || *cfg.Log.Level != "info" || cfg.Log.Format == nil || *cfg.Log.Format != "text" {
		t.Error("daemon logs should default to info level and text format")
	}
	if !cfg.OTLP.IsEnabled() || !cfg.OTLP.MetricsEnabled() || !cfg.OTLP.LogsEnabled() || !cfg.OTLP.TracesEnabled() {
		t.Errorf("OTLP and all signals should default to enabled")
	}
	if cfg.Cardinality.Limit() != 1000 {
		t.Errorf("workspace_limit = %d, want 1000", cfg.Cardinality.Limit())
	}
	if cfg.Scheduler.Workers != 4 || cfg.Scheduler.RequestsPerSecond != 10 || cfg.Scheduler.OrganizationRunsPerMinute != 20 {
		t.Errorf("unexpected scheduler defaults: %+v", cfg.Scheduler)
	}
	if cfg.Checkpoint.Directory != config.DefaultCheckpointDirectory {
		t.Errorf("checkpoint.directory = %q, want %q", cfg.Checkpoint.Directory, config.DefaultCheckpointDirectory)
	}

	// Ensure secrets are redacted across all serialization and formatting surfaces.
	canaries := []string{canaryTok1, canaryTok2, canaryAudit, canaryNative, canaryHook}
	jsonBytes, err := json.Marshal(cfg)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	yamlBytes, err := yaml.Dump(cfg)
	if err != nil {
		t.Fatalf("yaml.Dump: %v", err)
	}
	surfaces := []string{
		fmt.Sprintf("%v", cfg),
		fmt.Sprintf("%+v", cfg),
		fmt.Sprintf("%#v", cfg),
		fmt.Sprintf("%s", org0.Token),
		cfg.Summary(),
		string(jsonBytes),
		string(yamlBytes),
	}
	for _, s := range surfaces {
		for _, c := range canaries {
			if strings.Contains(s, c) {
				t.Fatalf("secret canary %q leaked in output: %s", c, s)
			}
		}
	}
}

func TestSecret_RedactionMethods(t *testing.T) {
	const canary = "CANARY_DIRECT_SECRET_001"
	s := config.NewSecret(canary)

	if !s.IsSet() {
		t.Fatalf("expected IsSet() == true")
	}
	if s.Value() != canary {
		t.Fatalf("Value() mismatch")
	}

	jb, _ := json.Marshal(s)
	yb, _ := yaml.Dump(s)
	tb, _ := s.MarshalText()
	checks := []string{
		s.String(),
		s.GoString(),
		fmt.Sprintf("%s", s),
		fmt.Sprintf("%v", s),
		fmt.Sprintf("%+v", s),
		fmt.Sprintf("%#v", s),
		string(jb),
		string(yb),
		string(tb),
	}
	for _, out := range checks {
		if strings.Contains(out, canary) {
			t.Fatalf("canary leaked via Secret formatting/marshaling: %q", out)
		}
		if !strings.Contains(out, "[REDACTED]") {
			t.Fatalf("expected [REDACTED] in %q", out)
		}
	}
}

func TestLoadBytes_ExportModesAndCardinalityZero(t *testing.T) {
	baseEnv := map[string]string{"TOK": "CANARY_EXPORT_TOK"}
	opts := baseOpts(baseEnv, nil)

	t.Run("otlp_only", func(t *testing.T) {
		y := `
terraform:
  organizations:
    - name: example
      token_env: TOK
otlp:
  enabled: true
  endpoint: https://collector.example:4318
prometheus:
  enabled: false
cardinality:
  workspace_limit: 0
`
		cfg, err := config.LoadBytes([]byte(y), opts)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !cfg.OTLP.MetricsEnabled() || !cfg.OTLP.LogsEnabled() || !cfg.OTLP.TracesEnabled() {
			t.Errorf("expected OTLP signals enabled")
		}
		if cfg.Prometheus.Enabled {
			t.Errorf("expected prometheus disabled")
		}
		if cfg.Cardinality.Limit() != 0 {
			t.Errorf("workspace_limit = %d, want 0 (explicit 0 must not be overwritten)", cfg.Cardinality.Limit())
		}
	})

	t.Run("prometheus_only_disables_otlp_logs_and_spans", func(t *testing.T) {
		y := `
terraform:
  organizations:
    - name: example
      token_env: TOK
otlp:
  enabled: false
prometheus:
  enabled: true
`
		cfg, err := config.LoadBytes([]byte(y), opts)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.OTLP.IsEnabled() || cfg.OTLP.MetricsEnabled() || cfg.OTLP.LogsEnabled() || cfg.OTLP.TracesEnabled() {
			t.Errorf("prometheus alone must disable OTLP metrics, logs, and traces")
		}
		if cfg.OTLP.ResolvedLogs().Enabled || cfg.OTLP.ResolvedTraces().Enabled || cfg.OTLP.ResolvedMetrics().Enabled {
			t.Errorf("resolved OTLP signals must all be disabled in prometheus-only mode")
		}
	})

	t.Run("dual_otlp_and_prometheus", func(t *testing.T) {
		y := `
terraform:
  organizations:
    - name: example
      token_env: TOK
otlp:
  enabled: true
  endpoint: collector.example:4317
  protocol: grpc
prometheus:
  enabled: true
  listen: 127.0.0.1:9465
`
		cfg, err := config.LoadBytes([]byte(y), opts)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !cfg.OTLP.MetricsEnabled() || !cfg.Prometheus.Enabled {
			t.Errorf("expected both OTLP and Prometheus enabled")
		}
	})
}

func TestLoadBytes_OTLPEnvPrecedence(t *testing.T) {
	const headerCanary = "Bearer CANARY_OTLP_HEADER_SECRET"
	env := map[string]string{
		"TOK":                                   "tok",
		"OTEL_EXPORTER_OTLP_ENDPOINT":           "https://env-base.example:4318",
		"OTEL_EXPORTER_OTLP_METRICS_ENDPOINT":   "https://env-metrics.example:4318/v1/metrics",
		"OTEL_EXPORTER_OTLP_PROTOCOL":           "grpc",
		"OTEL_EXPORTER_OTLP_HEADERS":            "Authorization=" + headerCanary + ",X-Env=base,X-API-Key=abc+def%2Bghi,X-Plus+Name=val+ue",
		"OTEL_EXPORTER_OTLP_METRICS_HEADERS":    "X-Env=metrics,X-Sig=env",
		"OTEL_EXPORTER_OTLP_TIMEOUT":            "15000",
		"OTEL_EXPORTER_OTLP_COMPRESSION":        "gzip",
		"OTEL_EXPORTER_OTLP_INSECURE":           "true",
		"OTEL_EXPORTER_OTLP_CERTIFICATE":        "/etc/ssl/env-ca.pem",
		"OTEL_EXPORTER_OTLP_LOGS_CERTIFICATE":   "/etc/ssl/env-logs-ca.pem",
		"OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE": "/etc/ssl/env-cert.pem",
		"OTEL_EXPORTER_OTLP_CLIENT_KEY":         "/etc/ssl/env-key.pem",
	}

	t.Run("env_options_applied_when_yaml_omitted", func(t *testing.T) {
		y := `
terraform:
  organizations:
    - name: example
      token_env: TOK
`
		cfg, err := config.LoadBytes([]byte(y), baseOpts(env, nil))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		m := cfg.OTLP.ResolvedMetrics()
		if m.Endpoint != "https://env-metrics.example:4318/v1/metrics" {
			t.Errorf("metrics endpoint = %q", m.Endpoint)
		}
		if !m.EndpointSignalSpecific {
			t.Errorf("expected metrics EndpointSignalSpecific=true when OTEL_EXPORTER_OTLP_METRICS_ENDPOINT is set")
		}
		if m.Protocol != "grpc" || m.Compression != "gzip" || m.Timeout != 15*time.Second || !m.Insecure {
			t.Errorf("unexpected metrics env settings: %+v", m)
		}
		if m.Headers["authorization"].Value() != headerCanary || m.Headers["x-env"].Value() != "metrics" {
			t.Errorf("unexpected metrics headers: %v", m.Headers)
		}
		if got := m.Headers["x-api-key"].Value(); got != "abc+def+ghi" {
			t.Errorf("x-api-key = %q, want %q (literal plus signs must be preserved)", got, "abc+def+ghi")
		}
		if got := m.Headers["x-plus+name"].Value(); got != "val+ue" {
			t.Errorf("x-plus+name = %q, want %q", got, "val+ue")
		}
		l := cfg.OTLP.ResolvedLogs()
		if l.Endpoint != "https://env-base.example:4318" || l.CAFile != "/etc/ssl/env-logs-ca.pem" {
			t.Errorf("unexpected logs env settings: %+v", l)
		}
		if l.EndpointSignalSpecific {
			t.Errorf("expected logs EndpointSignalSpecific=false when inherited from OTEL_EXPORTER_OTLP_ENDPOINT")
		}
		if strings.Contains(fmt.Sprintf("%+v", cfg), headerCanary) {
			t.Fatalf("OTLP header canary leaked in %%+v")
		}
	})

	t.Run("explicit_yaml_overrides_env", func(t *testing.T) {
		y := `
terraform:
  organizations:
    - name: example
      token_env: TOK
otlp:
  endpoint: https://yaml-base.example:4318
  protocol: http/protobuf
  timeout: 5s
  compression: none
  headers:
    X-Env: yaml-base
    authorization: yaml-auth-new
    X-Api-Key: yaml-base-key
  tls:
    insecure: false
    ca_file: /etc/ssl/yaml-ca.pem
  metrics:
    endpoint: https://yaml-metrics.example:4318/v1/metrics
    headers:
      X-Sig: yaml-signal
      x-api-key: yaml-signal-key
`
		cfg, err := config.LoadBytes([]byte(y), baseOpts(env, nil))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		m := cfg.OTLP.ResolvedMetrics()
		if m.Endpoint != "https://yaml-metrics.example:4318/v1/metrics" {
			t.Errorf("metrics endpoint = %q", m.Endpoint)
		}
		if !m.EndpointSignalSpecific {
			t.Errorf("expected metrics EndpointSignalSpecific=true when otlp.metrics.endpoint is set")
		}
		if m.Protocol != "http/protobuf" || m.Compression != "none" || m.Timeout != 5*time.Second || m.Insecure {
			t.Errorf("YAML did not override env: %+v", m)
		}
		if m.CAFile != "/etc/ssl/yaml-ca.pem" {
			t.Errorf("CAFile = %q, want /etc/ssl/yaml-ca.pem", m.CAFile)
		}
		if m.Headers["x-env"].Value() != "yaml-base" || m.Headers["x-sig"].Value() != "yaml-signal" {
			t.Errorf("YAML headers did not override env")
		}
		if got := m.Headers["authorization"].Value(); got != "yaml-auth-new" {
			t.Errorf("authorization = %q, want yaml-auth-new", got)
		}
		if _, exists := m.Headers["Authorization"]; exists {
			t.Errorf("non-normalized Authorization key should not exist alongside authorization")
		}
		if got := m.Headers["x-api-key"].Value(); got != "yaml-signal-key" {
			t.Errorf("x-api-key = %q, want yaml-signal-key", got)
		}
		if _, exists := m.Headers["X-Api-Key"]; exists {
			t.Errorf("non-normalized X-Api-Key key should not exist alongside x-api-key")
		}
		if _, exists := m.Headers["X-API-Key"]; exists {
			t.Errorf("non-normalized X-API-Key key should not exist alongside x-api-key")
		}
		if cfg.OTLP.ResolvedLogs().Endpoint != "https://yaml-base.example:4318" {
			t.Errorf("logs endpoint = %q, want yaml-base", cfg.OTLP.ResolvedLogs().Endpoint)
		}
		if cfg.OTLP.ResolvedLogs().EndpointSignalSpecific {
			t.Errorf("expected logs EndpointSignalSpecific=false when inherited from yaml otlp.endpoint")
		}
	})

	t.Run("duplicate_case_insensitive_yaml_headers_rejected", func(t *testing.T) {
		y := `
terraform:
  organizations:
    - name: example
      token_env: TOK
otlp:
  endpoint: https://yaml-base.example:4318
  headers:
    Authorization: Bearer one
    authorization: Bearer two
`
		_, err := config.LoadBytes([]byte(y), baseOpts(env, nil))
		if err == nil {
			t.Fatalf("expected error for case-insensitive duplicate header keys")
		}
		if !strings.Contains(err.Error(), "duplicate header name") {
			t.Fatalf("unexpected error: %v", err)
		}
		if strings.Contains(err.Error(), "Bearer one") || strings.Contains(err.Error(), "Bearer two") {
			t.Fatalf("header secret value leaked in error: %v", err)
		}
	})
}

func TestLoadBytes_ValidationErrorsAndNoSecretLeak(t *testing.T) {
	const canary = "CANARY_SECRET_MUST_NOT_LEAK_42"
	env := map[string]string{
		"VALID_TOK":                  canary,
		"EMPTY_TOK":                  "   \t\n ",
		"OTEL_EXPORTER_OTLP_HEADERS": "Authorization=Bearer " + canary,
	}
	files := map[string]string{
		"/run/secrets/valid": canary,
		"/run/secrets/empty": "  \n\r\n",
	}
	opts := baseOpts(env, files)

	cases := []struct {
		name    string
		yaml    string
		wantErr string
	}{
		{
			name:    "empty_yaml",
			yaml:    "",
			wantErr: "empty",
		},
		{
			name: "multi_document_yaml",
			yaml: `
terraform:
  organizations:
    - name: example
      token_env: VALID_TOK
otlp:
  endpoint: https://collector.example:4318
---
terraform:
  organizations:
    - name: two
      token_env: VALID_TOK
`,
			wantErr: "single document",
		},
		{
			name: "unknown_top_level_field",
			yaml: `
terraform:
  organizations:
    - name: example
      token_env: VALID_TOK
otlp:
  endpoint: https://collector.example:4318
unknown_root: true
`,
			wantErr: "unknown_root",
		},
		{
			name: "unknown_org_field",
			yaml: `
terraform:
  organizations:
    - name: example
      token_env: VALID_TOK
      extra_field: 123
otlp:
  endpoint: https://collector.example:4318
`,
			wantErr: "extra_field",
		},
		{
			name: "duplicate_yaml_key",
			yaml: `
terraform:
  organizations:
    - name: example
      token_env: VALID_TOK
otlp:
  endpoint: https://collector.example:4318
  endpoint: https://collector2.example:4318
`,
			wantErr: "already defined",
		},
		{
			name: "no_organizations",
			yaml: `
terraform:
  organizations: []
otlp:
  endpoint: https://collector.example:4318
`,
			wantErr: "at least one organization",
		},
		{
			name: "both_token_env_and_file",
			yaml: `
terraform:
  organizations:
    - name: example
      token_env: VALID_TOK
      token_file: /run/secrets/valid
otlp:
  endpoint: https://collector.example:4318
`,
			wantErr: "never both",
		},
		{
			name: "missing_token_ref",
			yaml: `
terraform:
  organizations:
    - name: example
otlp:
  endpoint: https://collector.example:4318
`,
			wantErr: "required",
		},
		{
			name: "unset_token_env",
			yaml: `
terraform:
  organizations:
    - name: example
      token_env: MISSING_TOK
otlp:
  endpoint: https://collector.example:4318
`,
			wantErr: "MISSING_TOK",
		},
		{
			name: "empty_token_env",
			yaml: `
terraform:
  organizations:
    - name: example
      token_env: EMPTY_TOK
otlp:
  endpoint: https://collector.example:4318
`,
			wantErr: "EMPTY_TOK",
		},
		{
			name: "missing_token_file",
			yaml: `
terraform:
  organizations:
    - name: example
      token_file: /run/secrets/does-not-exist
otlp:
  endpoint: https://collector.example:4318
`,
			wantErr: "/run/secrets/does-not-exist",
		},
		{
			name: "empty_token_file",
			yaml: `
terraform:
  organizations:
    - name: example
      token_file: /run/secrets/empty
otlp:
  endpoint: https://collector.example:4318
`,
			wantErr: "/run/secrets/empty",
		},
		{
			name: "duplicate_org_name",
			yaml: `
terraform:
  organizations:
    - name: example
      token_env: VALID_TOK
    - name: example
      token_file: /run/secrets/valid
otlp:
  endpoint: https://collector.example:4318
`,
			wantErr: "duplicate organization name",
		},
		{
			name: "duplicate_org_alias",
			yaml: `
terraform:
  organizations:
    - name: org-a
      alias: shared
      token_env: VALID_TOK
    - name: org-b
      alias: shared
      token_file: /run/secrets/valid
otlp:
  endpoint: https://collector.example:4318
`,
			wantErr: "duplicate organization alias",
		},
		{
			name: "alias_collides_with_other_org_name",
			yaml: `
terraform:
  organizations:
    - name: org-a
      token_env: VALID_TOK
    - name: org-b
      alias: org-a
      token_file: /run/secrets/valid
otlp:
  endpoint: https://collector.example:4318
`,
			wantErr: "collides with organization name",
		},
		{
			name: "duplicate_org_id",
			yaml: `
terraform:
  organizations:
    - name: org-a
      id: org-111
      token_env: VALID_TOK
    - name: org-b
      id: org-111
      token_file: /run/secrets/valid
otlp:
  endpoint: https://collector.example:4318
`,
			wantErr: "duplicate organization id",
		},
		{
			name: "neither_otlp_nor_prometheus",
			yaml: `
terraform:
  organizations:
    - name: example
      token_env: VALID_TOK
otlp:
  enabled: false
prometheus:
  enabled: false
`,
			wantErr: "at least one metric output",
		},
		{
			name: "prometheus_only_with_audit_enabled",
			yaml: `
terraform:
  organizations:
    - name: example
      token_env: VALID_TOK
      audit:
        enabled: true
        token_file: /run/secrets/valid
otlp:
  enabled: false
prometheus:
  enabled: true
`,
			wantErr: "audit logging requires an enabled OTLP log sink",
		},
		{
			name: "otlp_enabled_without_endpoint",
			yaml: `
terraform:
  organizations:
    - name: example
      token_env: VALID_TOK
otlp:
  enabled: true
`,
			wantErr: "OTLP endpoint is required",
		},
		{
			name: "invalid_duration",
			yaml: `
terraform:
  organizations:
    - name: example
      token_env: VALID_TOK
otlp:
  endpoint: https://collector.example:4318
scheduler:
  inventory_interval: not-a-duration
`,
			wantErr: "invalid duration",
		},
		{
			name: "invalid_origin_url_with_credentials",
			yaml: fmt.Sprintf(`
terraform:
  api_url: https://%s:%s@%s
  organizations:
    - name: example
      token_env: VALID_TOK
otlp:
  endpoint: https://collector.example:4318
`, "synthetic-actor", "placeholder", "app.terraform.io"),
			wantErr: "must not embed credentials",
		},
		{
			name: "negative_runs_overlap",
			yaml: `
terraform:
  organizations:
    - name: example
      token_env: VALID_TOK
otlp:
  endpoint: https://collector.example:4318
scheduler:
  runs_overlap: -1s
`,
			wantErr: "scheduler.runs_overlap must be non-negative",
		},
		{
			name: "negative_audit_overlap",
			yaml: `
terraform:
  organizations:
    - name: example
      token_env: VALID_TOK
      audit:
        enabled: true
        token_env: VALID_TOK
        overlap: -1s
otlp:
  endpoint: https://collector.example:4318
`,
			wantErr: "audit.overlap must be non-negative",
		},
		{
			name: "conflicting_prometheus_and_admin_listeners",
			yaml: `
terraform:
  organizations:
    - name: example
      token_env: VALID_TOK
otlp:
  enabled: false
prometheus:
  enabled: true
  listen: 127.0.0.1:8080
admin:
  listen: 127.0.0.1:8080
`,
			wantErr: "listener conflict",
		},
		{
			name: "conflicting_wildcard_webhook_and_admin_listeners",
			yaml: `
terraform:
  organizations:
    - name: example
      token_env: VALID_TOK
      webhook:
        enabled: true
        secret_env: VALID_TOK
otlp:
  endpoint: https://collector.example:4318
admin:
  listen: 127.0.0.1:8080
webhook:
  listen: 0.0.0.0:8080
`,
			wantErr: "listener conflict",
		},
		{
			name: "negative_workspace_limit",
			yaml: `
terraform:
  organizations:
    - name: example
      token_env: VALID_TOK
otlp:
  endpoint: https://collector.example:4318
cardinality:
  workspace_limit: -1
`,
			wantErr: "workspace_limit",
		},
		{
			name: "zero_requests_per_second",
			yaml: `
terraform:
  organizations:
    - name: example
      token_env: VALID_TOK
otlp:
  endpoint: https://collector.example:4318
scheduler:
  requests_per_second: -5
`,
			wantErr: "requests_per_second",
		},
		{
			name: "native_metrics_requires_org_id",
			yaml: `
terraform:
  organizations:
    - name: example
      token_env: VALID_TOK
      native_metrics:
        enabled: true
        token_file: /run/secrets/valid
otlp:
  endpoint: https://collector.example:4318
`,
			wantErr: "id is required when native_metrics is enabled",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := config.LoadBytes([]byte(tc.yaml), opts)
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error = %q, want substring %q", err.Error(), tc.wantErr)
			}
			if strings.Contains(err.Error(), canary) {
				t.Fatalf("secret canary %q leaked in error message: %v", canary, err)
			}
		})
	}
}

func TestListenAddresses(t *testing.T) {
	const doc = `
terraform:
  organizations:
    - name: example
      token_env: TOKEN
      webhook: {enabled: true, secret_env: WEBHOOK_SECRET}
otlp: {endpoint: "https://collector.example:4318"}
`
	opts := baseOpts(map[string]string{"TOKEN": "synthetic-token", "WEBHOOK_SECRET": "synthetic-secret"}, nil)
	for _, tc := range []struct {
		name, listener, addr string
		wantErr              bool
	}{
		{"prometheus_missing_host", "prometheus", ":9464", true},
		{"webhook_missing_host", "webhook", ":8081", true},
		{"prometheus_port_zero", "prometheus", "127.0.0.1:0", true},
		{"webhook_port_zero", "webhook", "127.0.0.1:0", true},
		{"webhook_port_too_high", "webhook", "127.0.0.1:65536", true},
		{"webhook_explicit_wildcard", "webhook", "0.0.0.0:65535", false},
		{"admin_wildcard_shorthand", "admin", ":8080", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := fmt.Appendf([]byte(doc), "%s:\n  listen: %q\n", tc.listener, tc.addr)
			_, err := config.LoadBytes(data, opts)
			if tc.wantErr {
				if field := tc.listener + ".listen"; err == nil || !strings.Contains(err.Error(), field) {
					t.Fatalf("got %v, want error for %s", err, field)
				}
			} else if err != nil {
				t.Fatalf("load config: %v", err)
			}
		})
	}
}

func TestListenPortConflicts(t *testing.T) {
	const doc = `
terraform:
  organizations:
    - name: example
      token_env: TOKEN
otlp: {enabled: false}
prometheus:
  enabled: true
  listen: %q
admin:
  listen: "127.0.0.1:8080"
`
	opts := baseOpts(map[string]string{"TOKEN": "synthetic-token"}, nil)
	for _, tc := range []struct {
		name, addr   string
		wantConflict bool
	}{
		{"same_numeric_port", "127.0.0.1:08080", true},
		{"different_numeric_port", "127.0.0.1:08082", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := config.LoadBytes(fmt.Appendf(nil, doc, tc.addr), opts)
			if tc.wantConflict {
				if err == nil || !strings.Contains(err.Error(), "listener conflict") {
					t.Fatalf("got %v, want listener conflict", err)
				}
			} else if err != nil {
				t.Fatalf("load config: %v", err)
			}
		})
	}
}

func TestLoadBytes_SignalValidation(t *testing.T) {
	const doc = `
terraform:
  organizations:
    - name: example
      token_env: TOKEN
      signals: %s
otlp: {enabled: false}
prometheus: {enabled: true}
`
	opts := baseOpts(map[string]string{"TOKEN": "synthetic"}, nil)
	for _, tc := range []struct{ signals, wantErr string }{
		{"{names: {logs: true}, module_usage: {logs: true, metrics: false}}", ""},
		{"{names: {log: false}}", "field log"},
		{"{workspace_detail: {metrics: false, metrics: true}}", "metrics"},
		{"{snapshot_interval: -1m}", "signals.snapshot_interval"},
		{"{module_usage: {limit: -1}}", "signals.module_usage.limit"},
		{"{module_usage: {include: ['[']}}", "signals.module_usage.include[0]"},
		{"{module_usage: {exclude: ['^ok/', '(']}}", "signals.module_usage.exclude[1]"},
	} {
		_, err := config.LoadBytes(fmt.Appendf(nil, doc, tc.signals), opts)
		if (tc.wantErr == "") != (err == nil) || (err != nil && !strings.Contains(err.Error(), tc.wantErr)) {
			t.Errorf("signals %s: got %v, expected error containing %q (empty for success)", tc.signals, err, tc.wantErr)
		}
	}
}

func TestGeneratedSchemaAndExampleMatchCommittedFiles(t *testing.T) {
	schemaBytes, err := config.GenerateSchema()
	if err != nil {
		t.Fatalf("GenerateSchema: %v", err)
	}
	exampleBytes, err := config.GenerateExampleYAML()
	if err != nil {
		t.Fatalf("GenerateExampleYAML: %v", err)
	}

	// Verify determinism across repeated calls.
	schemaBytes2, err := config.GenerateSchema()
	if err != nil || !bytes.Equal(schemaBytes, schemaBytes2) {
		t.Fatalf("GenerateSchema is not deterministic")
	}

	committedSchema, err := os.ReadFile(filepath.Join("..", "..", "docs", "config.schema.json"))
	if err != nil {
		t.Fatalf("read docs/config.schema.json: %v", err)
	}
	if !bytes.Equal(schemaBytes, committedSchema) {
		t.Fatalf("docs/config.schema.json is out of date; run `go run ./cmd/genconfig`")
	}

	committedExample, err := os.ReadFile(filepath.Join("..", "..", "docs", "config.example.yaml"))
	if err != nil {
		t.Fatalf("read docs/config.example.yaml: %v", err)
	}
	if !bytes.Equal(exampleBytes, committedExample) {
		t.Fatalf("docs/config.example.yaml is out of date; run `go run ./cmd/genconfig`")
	}

	// Validate example YAML loads strictly via LoadBytes.
	opts := baseOpts(
		map[string]string{"SANDBOX_TOKEN": "synthetic-sandbox-token"},
		map[string]string{"/run/secrets/terraform": "synthetic-example-token\n"},
	)
	if _, err := config.LoadBytes(committedExample, opts); err != nil {
		t.Fatalf("committed example YAML failed LoadBytes: %v", err)
	}

	// Validate example YAML against the committed JSON Schema.
	var rawInstance any
	if err := yaml.Load(committedExample, &rawInstance); err != nil {
		t.Fatalf("yaml.Load example into generic value: %v", err)
	}
	schemaDoc, err := jsv6.UnmarshalJSON(bytes.NewReader(committedSchema))
	if err != nil {
		t.Fatalf("UnmarshalJSON schema: %v", err)
	}
	compiler := jsv6.NewCompiler()
	const schemaURL = "https://github.com/rknightion/hcp2otel/docs/config.schema.json"
	if err := compiler.AddResource(schemaURL, schemaDoc); err != nil {
		t.Fatalf("AddResource schema: %v", err)
	}
	compiled, err := compiler.Compile(schemaURL)
	if err != nil {
		t.Fatalf("Compile schema: %v", err)
	}
	if err := compiled.Validate(rawInstance); err != nil {
		t.Fatalf("committed example YAML does not conform to committed JSON Schema: %v", err)
	}
}

func TestLoad_RealTempFile(t *testing.T) {
	dir := t.TempDir()
	secFile := filepath.Join(dir, "tf.token")
	if err := os.WriteFile(secFile, []byte("CANARY_TEMPFILE_TOKEN\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfgFile := filepath.Join(dir, "config.yaml")
	content := fmt.Sprintf(`
terraform:
  organizations:
    - name: example
      token_file: %q
otlp:
  endpoint: https://collector.example:4318
`, secFile)
	if err := os.WriteFile(cfgFile, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(cfgFile)
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}
	if cfg.Terraform.Organizations[0].Token.Value() != "CANARY_TEMPFILE_TOKEN" {
		t.Fatalf("unexpected token value")
	}
	if _, err := config.Load(""); err == nil {
		t.Fatalf("expected error for empty config path")
	}
	if _, err := config.Load(filepath.Join(dir, "missing.yaml")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected ErrNotExist for missing file, got %v", err)
	}
}

func TestLoadBytes_ZeroOverlapPreserved(t *testing.T) {
	opts := baseOpts(map[string]string{
		"TOK":   "tok-val",
		"AUDIT": "audit-val",
	}, nil)

	y := `
terraform:
  organizations:
    - name: example
      token_env: TOK
      audit:
        enabled: true
        token_env: AUDIT
        overlap: 0s
    - name: omitted
      token_env: TOK
      audit:
        enabled: true
        token_env: AUDIT
otlp:
  endpoint: https://collector.example:4318
scheduler:
  runs_overlap: 0s
`
	cfg, err := config.LoadBytes([]byte(y), opts)
	if err != nil {
		t.Fatalf("LoadBytes failed: %v", err)
	}

	if got := cfg.Scheduler.RunsOverlapDuration(); got != 0 {
		t.Errorf("scheduler.runs_overlap = %v, want 0s", got)
	}
	if cfg.Scheduler.RunsOverlap == nil || cfg.Scheduler.RunsOverlap.Std() != 0 {
		t.Errorf("scheduler.RunsOverlap = %v, want non-nil 0s", cfg.Scheduler.RunsOverlap)
	}

	if got := cfg.Terraform.Organizations[0].Audit.OverlapDuration(); got != 0 {
		t.Errorf("org[0].audit.overlap = %v, want 0s", got)
	}
	if cfg.Terraform.Organizations[0].Audit.Overlap == nil || cfg.Terraform.Organizations[0].Audit.Overlap.Std() != 0 {
		t.Errorf("org[0].Audit.Overlap = %v, want non-nil 0s", cfg.Terraform.Organizations[0].Audit.Overlap)
	}

	if got := cfg.Terraform.Organizations[1].Audit.OverlapDuration(); got != config.DefaultAuditOverlap {
		t.Errorf("org[1].audit.overlap = %v, want default %v", got, config.DefaultAuditOverlap)
	}
}

func TestLoadBytes_AdminStatusPageFlag(t *testing.T) {
	opts := baseOpts(map[string]string{"TOK": "tok-val"}, nil)

	t.Run("defaults_to_enabled", func(t *testing.T) {
		y := `
terraform:
  organizations:
    - name: example
      token_env: TOK
otlp:
  endpoint: https://collector.example:4318
`
		cfg, err := config.LoadBytes([]byte(y), opts)
		if err != nil {
			t.Fatalf("LoadBytes failed: %v", err)
		}
		if cfg.Admin.Listen != config.DefaultAdminListen {
			t.Errorf("admin.listen = %q, want %q", cfg.Admin.Listen, config.DefaultAdminListen)
		}
		if !cfg.Admin.StatusPageEnabled() {
			t.Errorf("expected admin.StatusPageEnabled() == true by default")
		}
	})

	t.Run("explicit_false_preserved", func(t *testing.T) {
		y := `
terraform:
  organizations:
    - name: example
      token_env: TOK
otlp:
  endpoint: https://collector.example:4318
admin:
  listen: 127.0.0.1:8090
  status_page: false
`
		cfg, err := config.LoadBytes([]byte(y), opts)
		if err != nil {
			t.Fatalf("LoadBytes failed: %v", err)
		}
		if cfg.Admin.Listen != "127.0.0.1:8090" {
			t.Errorf("admin.listen = %q, want 127.0.0.1:8090", cfg.Admin.Listen)
		}
		if cfg.Admin.StatusPageEnabled() {
			t.Errorf("expected admin.StatusPageEnabled() == false")
		}
	})
}

func TestLoadBytes_OptionalCollectorFlagsAndIntervals(t *testing.T) {
	opts := baseOpts(map[string]string{"TOK": "tok-val"}, nil)

	t.Run("all_opt_in_collectors_and_subflags_enabled", func(t *testing.T) {
		y := `
terraform:
  organizations:
    - name: full-org
      token_env: TOK
      collectors:
        policies: true
        cost_estimates: true
        cost_financial_detail: true
        run_details: true
        tokens: true
        token_ttl_policies: true
        organization_token: true
        agent_tokens: true
        project_team_access: true
        stacks: true
        stack_deployments: true
        registry: true
        governance: true
        recoverable_items: true
        workspace_transfers: true
        hyok: true
        state: true
        subscriptions: true
        vcs: true
    - name: minimal-org
      token_env: TOK
otlp:
  endpoint: https://collector.example:4318
scheduler:
  policies_interval: 2m
  cost_estimates_interval: 30s
  run_details_interval: 45s
  stacks_interval: 10m
  registry_interval: 20m
  governance_interval: 15m
  state_interval: 12m
  subscriptions_interval: 30m
  vcs_interval: 5m
`
		cfg, err := config.LoadBytes([]byte(y), opts)
		if err != nil {
			t.Fatalf("LoadBytes failed: %v", err)
		}

		c0 := cfg.Terraform.Organizations[0].Collectors
		if !c0.Policies || !c0.CostEstimates || !c0.CostFinancialDetail || !c0.RunDetails ||
			!c0.Tokens || !c0.TokenTTLPolicies || !c0.OrganizationToken || !c0.AgentTokens || !c0.ProjectTeamAccess ||
			!c0.Stacks || !c0.StackDeployments || !c0.Registry || !c0.Governance ||
			!c0.RecoverableItems || !c0.WorkspaceTransfers || !c0.HYOK ||
			!c0.State || !c0.Subscriptions || !c0.VCS {
			t.Fatalf("expected all opt-in collectors and sub-flags enabled on full-org: %+v", c0)
		}

		c1 := cfg.Terraform.Organizations[1].Collectors
		if c1.Policies || c1.CostEstimates || c1.CostFinancialDetail || c1.RunDetails ||
			c1.Tokens || c1.TokenTTLPolicies || c1.OrganizationToken || c1.AgentTokens || c1.ProjectTeamAccess ||
			c1.Stacks || c1.StackDeployments || c1.Registry || c1.Governance ||
			c1.RecoverableItems || c1.WorkspaceTransfers || c1.HYOK ||
			c1.State || c1.Subscriptions || c1.VCS {
			t.Fatalf("expected all opt-in collectors to default false on minimal-org: %+v", c1)
		}

		if cfg.Scheduler.PoliciesInterval.Std() != 2*time.Minute ||
			cfg.Scheduler.CostEstimatesInterval.Std() != 30*time.Second ||
			cfg.Scheduler.RunDetailsInterval.Std() != 45*time.Second ||
			cfg.Scheduler.StacksInterval.Std() != 10*time.Minute ||
			cfg.Scheduler.RegistryInterval.Std() != 20*time.Minute ||
			cfg.Scheduler.GovernanceInterval.Std() != 15*time.Minute ||
			cfg.Scheduler.StateInterval.Std() != 12*time.Minute ||
			cfg.Scheduler.SubscriptionsInterval.Std() != 30*time.Minute ||
			cfg.Scheduler.VCSInterval.Std() != 5*time.Minute {
			t.Fatalf("unexpected scheduler interval overrides: %+v", cfg.Scheduler)
		}
	})

	subFlagCases := []struct {
		name      string
		fieldYAML string
		wantErr   string
	}{
		{"cost_financial_detail_without_cost_estimates", "cost_financial_detail: true", "cost_financial_detail requires"},
		{"token_ttl_policies_without_tokens", "token_ttl_policies: true", "token_ttl_policies requires"},
		{"organization_token_without_tokens", "organization_token: true", "organization_token requires"},
		{"agent_tokens_without_tokens", "agent_tokens: true", "agent_tokens requires"},
		{"project_team_access_without_tokens", "project_team_access: true", "project_team_access requires"},
		{"stack_deployments_without_stacks", "stack_deployments: true", "stack_deployments requires"},
		{"recoverable_items_without_governance", "recoverable_items: true", "recoverable_items requires"},
		{"workspace_transfers_without_governance", "workspace_transfers: true", "workspace_transfers requires"},
		{"hyok_without_governance", "hyok: true", "hyok requires"},
	}
	for _, tc := range subFlagCases {
		t.Run(tc.name, func(t *testing.T) {
			y := fmt.Sprintf(`
terraform:
  organizations:
    - name: bad-org
      token_env: TOK
      collectors:
        %s
otlp:
  endpoint: https://collector.example:4318
`, tc.fieldYAML)
			_, err := config.LoadBytes([]byte(y), opts)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("LoadBytes(%s) err = %v, want substring %q", tc.name, err, tc.wantErr)
			}
		})
	}
}

package deploy_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/config"
	jsv6 "github.com/santhosh-tekuri/jsonschema/v6"
	"go.yaml.in/yaml/v4"
)

type chartMetadata struct {
	APIVersion string `yaml:"apiVersion"`
	Type       string `yaml:"type"`
	Name       string `yaml:"name"`
	Version    string `yaml:"version"`
	AppVersion string `yaml:"appVersion"`
}

func chartDir(t *testing.T) string {
	t.Helper()
	return filepath.Join(repoRoot(t), "charts", "hcp2otel")
}

func requireHelm(t *testing.T) string {
	t.Helper()
	helmBin, err := exec.LookPath("helm")
	if err != nil {
		if os.Getenv("CHECK_HELM_SCHEMAS") == "1" {
			t.Fatalf("helm CLI required for helm-check: %v", err)
		}
		t.Skip("helm CLI not installed on PATH")
	}
	return helmBin
}

func runHelm(t *testing.T, helmBin string, args ...string) (string, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, helmBin, args...)
	cmd.Stdin = strings.NewReader("")
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func TestHelmChartMetadataAndSchema(t *testing.T) {
	cdir := chartDir(t)

	rawChart, err := os.ReadFile(filepath.Join(cdir, "Chart.yaml"))
	if err != nil {
		t.Fatalf("read Chart.yaml: %v", err)
	}
	var meta chartMetadata
	if err := yaml.Unmarshal(rawChart, &meta); err != nil {
		t.Fatalf("parse Chart.yaml: %v", err)
	}
	if meta.APIVersion != "v2" {
		t.Errorf("Chart.yaml apiVersion = %q, want v2", meta.APIVersion)
	}
	if meta.Type != "application" {
		t.Errorf("Chart.yaml type = %q, want application", meta.Type)
	}
	if meta.Name != "hcp2otel" {
		t.Errorf("Chart.yaml name = %q, want hcp2otel", meta.Name)
	}
	wantVersion := loadManifestVersion(t, repoRoot(t))
	if meta.Version != wantVersion {
		t.Errorf("Chart.yaml version = %q, want %q", meta.Version, wantVersion)
	}
	if meta.AppVersion != wantVersion {
		t.Errorf("Chart.yaml appVersion = %q, want %q", meta.AppVersion, wantVersion)
	}

	schemaPath := filepath.Join(cdir, "values.schema.json")
	compiler := jsv6.NewCompiler()
	schema, err := compiler.Compile(schemaPath)
	if err != nil {
		t.Fatalf("compile values.schema.json: %v", err)
	}

	baseValues := loadYAMLMap(t, filepath.Join(cdir, "values.yaml"))
	if err := schema.Validate(baseValues); err != nil {
		t.Fatalf("values.yaml failed values.schema.json validation: %v", err)
	}

	examples := []string{
		"examples/values-default.yaml",
		"examples/values-dual.yaml",
		"examples/values-metrics-only.yaml",
	}
	for _, rel := range examples {
		overlay := loadYAMLMap(t, filepath.Join(cdir, rel))
		merged := mergeMaps(baseValues, overlay)
		if err := schema.Validate(merged); err != nil {
			t.Errorf("%s failed values.schema.json validation: %v", rel, err)
		}
	}

	// Verify schema rejects dangerous overrides directly even without Helm CLI.
	badReplica := cloneMap(baseValues)
	badReplica["replicaCount"] = 2
	if err := schema.Validate(badReplica); err == nil {
		t.Errorf("values.schema.json must reject replicaCount=2")
	}

	badStrategy := cloneMap(baseValues)
	badStrategy["strategy"] = map[string]any{"type": "RollingUpdate"}
	if err := schema.Validate(badStrategy); err == nil {
		t.Errorf("values.schema.json must reject strategy.type=RollingUpdate")
	}

	badHPA := cloneMap(baseValues)
	badHPA["autoscaling"] = map[string]any{"enabled": true}
	if err := schema.Validate(badHPA); err == nil {
		t.Errorf("values.schema.json must reject autoscaling")
	}

	badTokenEnv := cloneMap(baseValues)
	tf := cloneMap(badTokenEnv["terraform"].(map[string]any))
	tf["organizations"] = []any{
		map[string]any{"name": "example", "token_file": "/run/secrets/example", "token_env": "INLINE_ENV_TOKEN"},
	}
	badTokenEnv["terraform"] = tf
	if err := schema.Validate(badTokenEnv); err == nil {
		t.Errorf("values.schema.json must reject token_env")
	}

	for key, override := range map[string]any{
		"names":            map[string]any{"log": false},
		"workspace_detail": map[string]any{"metrics": "true"},
		"module_usage":     map[string]any{"limit": -1},
	} {
		invalid := cloneMap(baseValues)
		invalid["terraform"] = map[string]any{"organizations": []any{map[string]any{
			"name": "example", "token_file": "/run/secrets/example",
			"signals": map[string]any{key: override},
		}}}
		if err := schema.Validate(invalid); err == nil {
			t.Errorf("values.schema.json must reject invalid signals.%s", key)
		}
	}
}

func TestHelmApplicationConfigSchema(t *testing.T) {
	// Generate from the current Go types so drift is detected even before docs are regenerated.
	data, err := config.GenerateSchema()
	if err != nil {
		t.Fatal(err)
	}
	doc, err := jsv6.UnmarshalJSON(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	compiler := jsv6.NewCompiler()
	const appURL = "https://example.invalid/config.schema.json"
	if err := compiler.AddResource(appURL, doc); err != nil {
		t.Fatal(err)
	}
	app, err := compiler.Compile(appURL)
	if err != nil {
		t.Fatalf("compile application config schema: %v", err)
	}
	chart, err := compiler.Compile(filepath.Join(chartDir(t), "values.schema.json"))
	if err != nil {
		t.Fatalf("compile chart values schema: %v", err)
	}
	assertHelmConfigFields(t, "", app, chart)
}

func assertHelmConfigFields(t *testing.T, path string, app, chart *jsv6.Schema) {
	t.Helper()
	// Helm uses mounted Secret files or otlp.headersExistingSecret instead.
	forbidden := map[string]bool{
		"terraform.organizations[].token_env":                true,
		"terraform.organizations[].audit.token_env":          true,
		"terraform.organizations[].native_metrics.token_env": true,
		"terraform.organizations[].webhook.secret_env":       true,
		"otlp.headers":         true,
		"otlp.metrics.headers": true,
		"otlp.logs.headers":    true,
		"otlp.traces.headers":  true,
	}
	for app.Ref != nil {
		app = app.Ref
	}
	for chart.Ref != nil {
		chart = chart.Ref
	}
	if len(app.Properties) > 0 && chart.AdditionalProperties != false {
		t.Errorf("%q: Helm values schema must reject unknown properties", path)
	}
	for _, key := range slices.Sorted(maps.Keys(app.Properties)) {
		field := key
		if path != "" {
			field = path + "." + key
		}
		value := chart.Properties[key]
		switch {
		case forbidden[field]:
			if value != nil {
				t.Errorf("%s: secret field must not be in the Helm values schema", field)
			}
		case value == nil:
			t.Errorf("%s: application config field missing from Helm values schema", field)
		default:
			assertHelmConfigFields(t, field, app.Properties[key], value)
		}
	}
	if app.Items2020 != nil {
		items, ok := chart.Items.(*jsv6.Schema) // Helm uses draft-07.
		if !ok {
			t.Errorf("%s: application config array missing an item schema in Helm values", path)
			return
		}
		assertHelmConfigFields(t, path+"[]", app.Items2020, items)
	}
}

func TestHelmApplicationConfigRenders(t *testing.T) {
	helmBin := requireHelm(t)
	const tokenFile = "/run/secrets/hcp2otel/terraform_example_token"
	const overrides = `
terraform:
  organizations:
    - name: example
      token_file: /run/secrets/hcp2otel/terraform_example_token
      collectors:
        cost_estimates: true
        cost_financial_detail: true
        run_details: true
        tokens: true
        token_ttl_policies: true
        organization_token: true
        project_team_access: true
        agent_tokens: true
        stacks: true
        stack_deployments: true
        governance: true
        recoverable_items: true
        workspace_transfers: true
        hyok: true
        state: true
        subscriptions: true
        vcs: true
scheduler:
  policies_interval: 11m
  cost_estimates_interval: 12m
  run_details_interval: 13m
  stacks_interval: 14m
  governance_interval: 15m
  state_interval: 16m
  subscriptions_interval: 17m
  vcs_interval: 18m
admin:
  status_page: false
log:
  level: debug
  format: json
`
	for name, values := range map[string]string{"configured": overrides, "empty-log": "log: {}", "absent-log": "{}"} {
		t.Run(name, func(t *testing.T) {
			valuesPath := filepath.Join(t.TempDir(), "values.yaml")
			if err := os.WriteFile(valuesPath, []byte(values), 0o600); err != nil {
				t.Fatal(err)
			}
			rendered, err := runHelm(t, helmBin, "template", "hcp2otel", chartDir(t), "-f", valuesPath, "--show-only", "templates/configmap.yaml")
			if err != nil {
				t.Fatalf("helm template: %v\n%s", err, rendered)
			}
			docs := parseYAMLDocs(t, rendered)
			if len(docs) != 1 || docs[0]["kind"] != "ConfigMap" {
				t.Fatalf("expected one ConfigMap, got %v", docs)
			}
			raw := []byte(nestedString(docs[0], "data", "config.yaml"))
			if _, err := config.LoadBytes(raw, config.LoadOptions{
				LookupEnv: func(string) (string, bool) { return "", false },
				ReadFile: func(path string) ([]byte, error) {
					if path != tokenFile {
						return nil, os.ErrNotExist
					}
					return []byte("synthetic-token"), nil
				},
			}); err != nil {
				t.Fatalf("load rendered config: %v", err)
			}
			var got map[string]any
			if err := yaml.Unmarshal(raw, &got); err != nil {
				t.Fatal(err)
			}
			if name != "configured" {
				if _, present := got["log"]; present {
					t.Errorf("expected no log block, got %v", got["log"])
				}
				return
			}
			want := loadYAMLMap(t, valuesPath)
			for _, section := range []string{"scheduler", "admin", "log"} {
				for key, expected := range want[section].(map[string]any) {
					if actual := nestedValue(got, section, key); actual != expected {
						t.Errorf("rendered %s.%s = %v, want %v", section, key, actual, expected)
					}
				}
			}
			if actual, expected := nestedSlice(got, "terraform", "organizations"), nestedSlice(want, "terraform", "organizations"); !reflect.DeepEqual(actual, expected) {
				t.Errorf("rendered organizations = %v, want %v", actual, expected)
			}
		})
	}
}

func TestHelmLintProfiles(t *testing.T) {
	helmBin := requireHelm(t)
	cdir := chartDir(t)

	cases := []struct {
		name   string
		values string
	}{
		{name: "default"},
		{name: "examples/values-default", values: filepath.Join(cdir, "examples", "values-default.yaml")},
		{name: "examples/values-dual", values: filepath.Join(cdir, "examples", "values-dual.yaml")},
		{name: "examples/values-metrics-only", values: filepath.Join(cdir, "examples", "values-metrics-only.yaml")},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			args := []string{"lint", "--strict", cdir}
			if tc.values != "" {
				args = append(args, "-f", tc.values)
			}
			out, err := runHelm(t, helmBin, args...)
			if err != nil {
				t.Fatalf("helm %v failed: %v\n%s", args, err, out)
			}
		})
	}
}

func TestHelmTemplateProfilesAndPolicies(t *testing.T) {
	helmBin := requireHelm(t)
	cdir := chartDir(t)
	// Validate at the floor declared by Chart.yaml, not only on newer clusters.
	const kubernetesVersion = "1.26.0"
	var kubeconformBin string
	var schemaCacheDir string
	if os.Getenv("CHECK_HELM_SCHEMAS") == "1" {
		var err error
		kubeconformBin, err = exec.LookPath("kubeconform")
		if err != nil {
			t.Fatalf("kubeconform CLI required for helm-check: %v", err)
		}
		schemaCacheDir = t.TempDir()
	}

	type profileCase struct {
		name                 string
		valuesFile           string
		extraArgs            []string
		wantOTLP             bool
		wantPrometheus       bool
		wantServiceMonitor   bool
		wantWebhookService   bool
		wantWebhookIngress   bool
		wantNetworkPolicy    bool
		wantCreatedPVC       bool
		wantPVCClaimName     string
		wantOrgCount         int
		expectedSecretMounts map[string]string
	}

	cases := []profileCase{
		{
			name:               "default",
			wantOTLP:           true,
			wantPrometheus:     false,
			wantServiceMonitor: false,
			wantWebhookService: false,
			wantWebhookIngress: false,
			wantCreatedPVC:     true,
			wantPVCClaimName:   "hcp2otel-data",
			wantOrgCount:       1,
			expectedSecretMounts: map[string]string{
				"/run/secrets/hcp2otel/terraform_example_token": "synthetic-example-token",
			},
		},
		{
			name:               "values-default",
			valuesFile:         filepath.Join(cdir, "examples", "values-default.yaml"),
			wantOTLP:           true,
			wantPrometheus:     false,
			wantServiceMonitor: false,
			wantWebhookService: false,
			wantWebhookIngress: false,
			wantCreatedPVC:     true,
			wantPVCClaimName:   "hcp2otel-data",
			wantOrgCount:       1,
			expectedSecretMounts: map[string]string{
				"/run/secrets/hcp2otel/terraform_example_token": "synthetic-example-token",
			},
		},
		{
			name:               "values-dual",
			valuesFile:         filepath.Join(cdir, "examples", "values-dual.yaml"),
			extraArgs:          []string{"--set", "scheduler.registry_interval=50m"},
			wantOTLP:           true,
			wantPrometheus:     true,
			wantServiceMonitor: true,
			wantWebhookService: false,
			wantWebhookIngress: false,
			wantCreatedPVC:     true,
			wantPVCClaimName:   "hcp2otel-data",
			wantOrgCount:       2,
			expectedSecretMounts: map[string]string{
				"/run/secrets/hcp2otel/terraform_example_token": "synthetic-example-token",
				"/run/secrets/hcp2otel/terraform_sandbox_token": "synthetic-sandbox-token",
			},
		},
		{
			name:               "values-metrics-only",
			valuesFile:         filepath.Join(cdir, "examples", "values-metrics-only.yaml"),
			wantOTLP:           false,
			wantPrometheus:     true,
			wantServiceMonitor: true,
			wantWebhookService: false,
			wantWebhookIngress: false,
			wantCreatedPVC:     true,
			wantPVCClaimName:   "hcp2otel-data",
			wantOrgCount:       1,
			expectedSecretMounts: map[string]string{
				"/run/secrets/hcp2otel/terraform_example_token": "synthetic-example-token",
			},
		},
		{
			name:       "webhook-ingress-enabled",
			valuesFile: filepath.Join(cdir, "examples", "values-default.yaml"),
			extraArgs: []string{
				"--set", "webhook.enabled=true",
				"--set", "webhook.ingress.enabled=true",
				"--set", "networkPolicy.enabled=true",
				"--set", "persistence.existingClaim=prebound-hcp2otel-pvc",
			},
			wantOTLP:           true,
			wantPrometheus:     false,
			wantServiceMonitor: false,
			wantWebhookService: true,
			wantWebhookIngress: true,
			wantNetworkPolicy:  true,
			wantCreatedPVC:     false,
			wantPVCClaimName:   "prebound-hcp2otel-pvc",
			wantOrgCount:       1,
			expectedSecretMounts: map[string]string{
				"/run/secrets/hcp2otel/terraform_example_token": "synthetic-example-token",
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			args := []string{"template", "hcp2otel", cdir, "--kube-version", kubernetesVersion}
			if tc.valuesFile != "" {
				args = append(args, "-f", tc.valuesFile)
			}
			args = append(args, tc.extraArgs...)

			rendered, err := runHelm(t, helmBin, args...)
			if err != nil {
				t.Fatalf("helm %v failed: %v\n%s", args, err, rendered)
			}

			if kubeconformBin != "" {
				validateKubernetesSchemas(t, kubeconformBin, kubernetesVersion, schemaCacheDir, rendered)
			}

			// Guard against any literal Secret resource or inline secret patterns.
			for _, forbidden := range []string{"token_env:", "secret_env:", "Authorization:", "Bearer "} {
				if strings.Contains(rendered, forbidden) {
					t.Errorf("rendered manifests contain forbidden secret reference %q", forbidden)
				}
			}

			docs := parseYAMLDocs(t, rendered)
			if len(docs) == 0 {
				t.Fatalf("rendered zero YAML documents")
			}

			var (
				deploymentDoc     map[string]any
				configMapDoc      map[string]any
				pvcDoc            map[string]any
				serviceAccountDoc map[string]any
				primarySvcDoc     map[string]any
				webhookSvcDoc     map[string]any
				serviceMonitorDoc map[string]any
				ingressDoc        map[string]any
				networkPolicyDoc  map[string]any
			)

			for _, doc := range docs {
				kind, _ := doc["kind"].(string)
				name := nestedString(doc, "metadata", "name")
				if kind == "Secret" {
					t.Fatalf("chart must never render kind: Secret (found %q)", name)
				}
				switch kind {
				case "Deployment":
					deploymentDoc = doc
				case "ConfigMap":
					configMapDoc = doc
				case "PersistentVolumeClaim":
					pvcDoc = doc
				case "ServiceAccount":
					serviceAccountDoc = doc
				case "Service":
					if strings.HasSuffix(name, "-webhook") {
						webhookSvcDoc = doc
					} else {
						primarySvcDoc = doc
					}
				case "ServiceMonitor":
					serviceMonitorDoc = doc
				case "Ingress":
					ingressDoc = doc
				case "NetworkPolicy":
					networkPolicyDoc = doc
				}
			}

			if deploymentDoc == nil || configMapDoc == nil || serviceAccountDoc == nil || primarySvcDoc == nil {
				t.Fatalf("missing core manifests (Deployment=%v ConfigMap=%v ServiceAccount=%v Service=%v)",
					deploymentDoc != nil, configMapDoc != nil, serviceAccountDoc != nil, primarySvcDoc != nil)
			}

			// ServiceAccount checks.
			if auto, ok := serviceAccountDoc["automountServiceAccountToken"].(bool); !ok || auto {
				t.Errorf("ServiceAccount.automountServiceAccountToken = %v, want false", serviceAccountDoc["automountServiceAccountToken"])
			}

			// PVC checks.
			if tc.wantCreatedPVC {
				if pvcDoc == nil {
					t.Fatalf("expected PersistentVolumeClaim to be rendered")
				}
				if gotName := nestedString(pvcDoc, "metadata", "name"); gotName != tc.wantPVCClaimName {
					t.Errorf("PVC name = %q, want %q", gotName, tc.wantPVCClaimName)
				}
				modes := nestedSlice(pvcDoc, "spec", "accessModes")
				if len(modes) != 1 || modes[0] != "ReadWriteOnce" {
					t.Errorf("PVC accessModes = %v, want [ReadWriteOnce]", modes)
				}
			} else if pvcDoc != nil {
				t.Errorf("unexpected PersistentVolumeClaim when persistence.existingClaim is set")
			}

			// Deployment single-writer, rollout strategy, securityContext, probes, mounts.
			assertDeploymentHardened(t, deploymentDoc, tc.wantPVCClaimName)

			// ConfigMap config.yaml validation against internal/config.
			rawCfg := nestedString(configMapDoc, "data", "config.yaml")
			if strings.TrimSpace(rawCfg) == "" {
				t.Fatalf("ConfigMap missing data.config.yaml")
			}
			cfg, err := config.LoadBytes([]byte(rawCfg), config.LoadOptions{
				LookupEnv: func(string) (string, bool) { return "", false },
				ReadFile: func(path string) ([]byte, error) {
					if tok, ok := tc.expectedSecretMounts[path]; ok {
						return []byte(tok + "\n"), nil
					}
					return nil, os.ErrNotExist
				},
			})
			if err != nil {
				t.Fatalf("rendered ConfigMap config.yaml failed internal/config validation: %v\n%s", err, rawCfg)
			}
			if cfg.OTLP.IsEnabled() != tc.wantOTLP {
				t.Errorf("config otlp.enabled = %v, want %v", cfg.OTLP.IsEnabled(), tc.wantOTLP)
			}
			if cfg.Prometheus.Enabled != tc.wantPrometheus {
				t.Errorf("config prometheus.enabled = %v, want %v", cfg.Prometheus.Enabled, tc.wantPrometheus)
			}
			if cfg.Checkpoint.Directory != "/var/lib/hcp2otel" {
				t.Errorf("config checkpoint.directory = %q, want /var/lib/hcp2otel", cfg.Checkpoint.Directory)
			}
			if len(cfg.Terraform.Organizations) != tc.wantOrgCount {
				t.Fatalf("config organizations = %d, want %d", len(cfg.Terraform.Organizations), tc.wantOrgCount)
			}
			if tc.name == "values-dual" {
				s := cfg.Terraform.Organizations[1].Signals
				if !cfg.Terraform.Organizations[0].Signals.Names.MetricsEnabled() ||
					s.Names.MetricsEnabled() || !s.Names.LogsEnabled() || s.WorkspaceDetail.LogsEnabled() ||
					s.AssessmentDetail.MetricsEnabled() || s.SnapshotEvery() != 2*time.Hour ||
					s.ModuleUsage.PairLimit() != 25 || !s.ModuleUsage.Matches("example/network/cloud") ||
					s.ModuleUsage.Matches("example/retired/cloud") || s.ModuleUsage.Matches("other/network/cloud") ||
					cfg.Scheduler.RegistryInterval.Std() != 50*time.Minute {
					t.Error("rendered dual profile lost per-organisation dataset filters or scan intervals")
				}
			}

			// Primary admin/metrics Service checks.
			if svcType := nestedString(primarySvcDoc, "spec", "type"); svcType != "ClusterIP" {
				t.Errorf("primary Service.spec.type = %q, want ClusterIP", svcType)
			}
			assertServicePorts(t, primarySvcDoc, tc.wantPrometheus)

			// ServiceMonitor checks.
			if tc.wantServiceMonitor {
				if serviceMonitorDoc == nil {
					t.Fatalf("expected ServiceMonitor to be rendered")
				}
				assertServiceMonitor(t, serviceMonitorDoc, primarySvcDoc)
			} else if serviceMonitorDoc != nil {
				t.Errorf("unexpected ServiceMonitor rendered when disabled")
			}

			// Webhook Service & Ingress isolation checks.
			if tc.wantWebhookService {
				if webhookSvcDoc == nil {
					t.Fatalf("expected isolated webhook Service to be rendered")
				}
				assertWebhookServiceIsolated(t, webhookSvcDoc)
			} else if webhookSvcDoc != nil {
				t.Errorf("unexpected webhook Service rendered when disabled")
			}

			if tc.wantWebhookIngress {
				if ingressDoc == nil {
					t.Fatalf("expected webhook Ingress to be rendered")
				}
				assertWebhookIngressIsolated(t, ingressDoc, nestedString(webhookSvcDoc, "metadata", "name"))
			} else if ingressDoc != nil {
				t.Errorf("unexpected Ingress rendered when webhook.ingress.enabled=false")
			}

			if tc.wantNetworkPolicy != (networkPolicyDoc != nil) {
				t.Errorf("NetworkPolicy present = %v, want %v", networkPolicyDoc != nil, tc.wantNetworkPolicy)
			}
			if networkPolicyDoc != nil {
				assertNetworkPolicyDefaultIngressRestricted(t, networkPolicyDoc)
			}
		})
	}
}

func validateKubernetesSchemas(t *testing.T, kubeconformBin, version, cacheDir, rendered string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	// Check built-in resources and the Prometheus Operator's ServiceMonitor.
	// Missing schemas are errors; use fixed revisions of both catalogues and
	// share one cache across profile subtests to avoid redundant downloads.
	cmd := exec.CommandContext(ctx, kubeconformBin, "-strict", "-summary", "-kubernetes-version", version,
		"-cache", cacheDir,
		"-schema-location", "https://raw.githubusercontent.com/yannh/kubernetes-json-schema/4564bb4fa32d83bfdf0c90a6ce1287365c23b5d7/{{.NormalizedKubernetesVersion}}-standalone{{.StrictSuffix}}/{{.ResourceKind}}{{.KindSuffix}}.json",
		"-schema-location", "https://raw.githubusercontent.com/datreeio/CRDs-catalog/27233a506de0085e71c7f9702597806a7f95eb24/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json",
		"-",
	)
	cmd.Stdin = strings.NewReader(rendered)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("kubeconform failed: %v\n%s", err, out)
	}
}

func TestHelmOTLPHeadersExistingSecret(t *testing.T) {
	helmBin := requireHelm(t)
	cdir := chartDir(t)

	rendered, err := runHelm(t, helmBin, "template", "hcp2otel", cdir,
		"--set", "otlp.headersExistingSecret.name=hcp2otel-otlp-headers",
		"--set", "otlp.headersExistingSecret.metricsKey=METRICS_HEADERS",
	)
	if err != nil {
		t.Fatalf("helm template with otlp.headersExistingSecret failed: %v\n%s", err, rendered)
	}

	docs := parseYAMLDocs(t, rendered)
	var dep, cm map[string]any
	for _, doc := range docs {
		switch doc["kind"] {
		case "Secret":
			t.Fatalf("chart must never render kind: Secret")
		case "Deployment":
			dep = doc
		case "ConfigMap":
			cm = doc
		}
	}
	if dep == nil || cm == nil {
		t.Fatalf("missing Deployment or ConfigMap")
	}

	rawCfg := nestedString(cm, "data", "config.yaml")
	if strings.Contains(rawCfg, "headers:") {
		t.Errorf("ConfigMap config.yaml must not contain inline headers:\n%s", rawCfg)
	}

	containers := nestedSlice(dep, "spec", "template", "spec", "containers")
	if len(containers) != 1 {
		t.Fatalf("Deployment containers = %d, want 1", len(containers))
	}
	c, _ := containers[0].(map[string]any)
	envList := nestedSlice(c, "env")
	if len(envList) != 2 {
		t.Fatalf("container env count = %d, want 2 (OTEL_EXPORTER_OTLP_HEADERS, OTEL_EXPORTER_OTLP_METRICS_HEADERS)", len(envList))
	}

	gotEnv := make(map[string]string)
	for _, rawE := range envList {
		e, _ := rawE.(map[string]any)
		name, _ := e["name"].(string)
		if e["value"] != nil {
			t.Errorf("env %q must not embed literal value; must use valueFrom.secretKeyRef", name)
		}
		secName := nestedString(e, "valueFrom", "secretKeyRef", "name")
		secKey := nestedString(e, "valueFrom", "secretKeyRef", "key")
		if secName != "hcp2otel-otlp-headers" || secKey == "" {
			t.Errorf("env %q secretKeyRef = (%q, %q), want secretName=hcp2otel-otlp-headers and non-empty key", name, secName, secKey)
		}
		gotEnv[name] = secKey
	}
	if gotEnv["OTEL_EXPORTER_OTLP_HEADERS"] != "OTEL_EXPORTER_OTLP_HEADERS" {
		t.Errorf("OTEL_EXPORTER_OTLP_HEADERS key = %q, want OTEL_EXPORTER_OTLP_HEADERS", gotEnv["OTEL_EXPORTER_OTLP_HEADERS"])
	}
	if gotEnv["OTEL_EXPORTER_OTLP_METRICS_HEADERS"] != "METRICS_HEADERS" {
		t.Errorf("OTEL_EXPORTER_OTLP_METRICS_HEADERS key = %q, want METRICS_HEADERS", gotEnv["OTEL_EXPORTER_OTLP_METRICS_HEADERS"])
	}
}

func TestHelmOTLPResourceAttributesLoadInExporter(t *testing.T) {
	rendered, err := runHelm(t, requireHelm(t), "template", "hcp2otel", chartDir(t),
		"--set-string", `otlp.resource_attributes.team=synthetic-team`,
		"--set-string", `otlp.resource_attributes.service\.namespace=true`,
	)
	if err != nil {
		t.Fatalf("helm template: %v\n%s", err, rendered)
	}
	for _, doc := range parseYAMLDocs(t, rendered) {
		if doc["kind"] != "ConfigMap" {
			continue
		}
		cfg, err := config.LoadBytes([]byte(nestedString(doc, "data", "config.yaml")), config.LoadOptions{
			LookupEnv: func(string) (string, bool) { return "", false },
			ReadFile:  func(string) ([]byte, error) { return []byte("synthetic-token"), nil },
		})
		if err != nil {
			t.Fatalf("load rendered config: %v", err)
		}
		want := map[string]string{"team": "synthetic-team", "service.namespace": "true"}
		if !maps.Equal(cfg.OTLP.ResourceAttributes, want) {
			t.Errorf("resource attributes = %v, want %v", cfg.OTLP.ResourceAttributes, want)
		}
		return
	}
	t.Fatal("chart rendered no ConfigMap")
}

func TestHelmLongFullnameWebhookServiceSeparation(t *testing.T) {
	helmBin := requireHelm(t)
	cdir := chartDir(t)

	for _, override := range []string{
		strings.Repeat("a", 63),
		strings.Repeat("b", 62),
	} {
		t.Run("len_"+string(rune('0'+len(override)/10))+string(rune('0'+len(override)%10)), func(t *testing.T) {
			rendered, err := runHelm(t, helmBin, "template", "hcp2otel", cdir,
				"--set", "fullnameOverride="+override,
				"--set", "webhook.enabled=true",
				"--set", "webhook.ingress.enabled=true",
			)
			if err != nil {
				t.Fatalf("helm template failed: %v\n%s", err, rendered)
			}

			docs := parseYAMLDocs(t, rendered)
			var svcNames []string
			var primarySvc, webhookSvc, ingressDoc map[string]any
			for _, doc := range docs {
				switch doc["kind"] {
				case "Service":
					name := nestedString(doc, "metadata", "name")
					svcNames = append(svcNames, name)
					if nestedString(doc, "metadata", "labels", "app.kubernetes.io/component") == "webhook" {
						webhookSvc = doc
					} else {
						primarySvc = doc
					}
				case "Ingress":
					ingressDoc = doc
				}
			}
			if primarySvc == nil || webhookSvc == nil || ingressDoc == nil {
				t.Fatalf("missing Service or Ingress (services=%v, ingress=%v)", svcNames, ingressDoc != nil)
			}
			primaryName := nestedString(primarySvc, "metadata", "name")
			webhookName := nestedString(webhookSvc, "metadata", "name")
			if primaryName == webhookName {
				t.Fatalf("primary Service and webhook Service collided on %q", primaryName)
			}
			if len(primaryName) > 63 || len(webhookName) > 63 {
				t.Fatalf("Service names must be <= 63 chars (primary=%d, webhook=%d)", len(primaryName), len(webhookName))
			}
			if !strings.HasSuffix(webhookName, "-webhook") {
				t.Errorf("webhook Service name %q should retain -webhook suffix", webhookName)
			}
			assertWebhookIngressIsolated(t, ingressDoc, webhookName)
		})
	}
}

func TestHelmNegativeValidations(t *testing.T) {
	helmBin := requireHelm(t)
	cdir := chartDir(t)

	negatives := []struct {
		name string
		args []string
	}{
		{
			name: "replicaCount_2",
			args: []string{"--set", "replicaCount=2"},
		},
		{
			name: "replicaCount_0",
			args: []string{"--set", "replicaCount=0"},
		},
		{
			name: "strategy_RollingUpdate",
			args: []string{"--set", "strategy.type=RollingUpdate"},
		},
		{
			name: "serviceMonitor_without_prometheus",
			args: []string{"--set", "serviceMonitor.enabled=true", "--set", "prometheus.enabled=false"},
		},
		{
			name: "webhook_ingress_without_webhook",
			args: []string{"--set", "webhook.ingress.enabled=true", "--set", "webhook.enabled=false"},
		},
		{
			name: "pvc_ReadWriteMany",
			args: []string{"--set", "persistence.accessModes[0]=ReadWriteMany"},
		},
		{
			name: "inline_token_env",
			args: []string{"--set", "terraform.organizations[0].token_env=INLINE_TOKEN"},
		},
		{
			name: "inline_otlp_headers",
			args: []string{"--set", "otlp.headers.authorization=BearerSecret"},
		},
		{
			name: "autoscaling_enabled",
			args: []string{"--set", "autoscaling.enabled=true"},
		},
		{
			name: "terminationGracePeriodSeconds_too_low",
			args: []string{"--set", "terminationGracePeriodSeconds=10"},
		},
	}

	for _, tc := range negatives {
		t.Run(tc.name, func(t *testing.T) {
			schemaArgs := append([]string{"template", "hcp2otel", cdir}, tc.args...)
			if out, err := runHelm(t, helmBin, schemaArgs...); err == nil {
				t.Fatalf("helm template with schema validation unexpectedly succeeded for %s:\n%s", tc.name, out)
			}

			tplArgs := append([]string{"template", "--skip-schema-validation", "hcp2otel", cdir}, tc.args...)
			if out, err := runHelm(t, helmBin, tplArgs...); err == nil {
				t.Fatalf("helm template with --skip-schema-validation unexpectedly succeeded for %s:\n%s", tc.name, out)
			}
		})
	}
}

func assertDeploymentHardened(t *testing.T, dep map[string]any, wantPVC string) {
	t.Helper()
	if rep, ok := asInt(nestedValue(dep, "spec", "replicas")); !ok || rep != 1 {
		t.Errorf("Deployment.spec.replicas = %v, want 1", nestedValue(dep, "spec", "replicas"))
	}
	if strategyType := nestedString(dep, "spec", "strategy", "type"); strategyType != "Recreate" {
		t.Errorf("Deployment.spec.strategy.type = %q, want Recreate", strategyType)
	}
	if chk := nestedString(dep, "spec", "template", "metadata", "annotations", "checksum/config"); chk == "" {
		t.Errorf("Deployment pod template missing checksum/config annotation")
	}

	podSpec, ok := nestedValue(dep, "spec", "template", "spec").(map[string]any)
	if !ok {
		t.Fatalf("Deployment missing spec.template.spec")
	}
	if auto, ok := podSpec["automountServiceAccountToken"].(bool); !ok || auto {
		t.Errorf("pod automountServiceAccountToken = %v, want false", podSpec["automountServiceAccountToken"])
	}
	if tgp, ok := asInt(podSpec["terminationGracePeriodSeconds"]); !ok || tgp < 30 {
		t.Errorf("terminationGracePeriodSeconds = %v, want >= 30", podSpec["terminationGracePeriodSeconds"])
	}

	// Pod securityContext checks.
	if b, ok := nestedValue(podSpec, "securityContext", "runAsNonRoot").(bool); !ok || !b {
		t.Errorf("pod securityContext.runAsNonRoot = %v, want true", nestedValue(podSpec, "securityContext", "runAsNonRoot"))
	}
	if uid, ok := asInt(nestedValue(podSpec, "securityContext", "runAsUser")); !ok || uid != 65532 {
		t.Errorf("pod securityContext.runAsUser = %v, want 65532", nestedValue(podSpec, "securityContext", "runAsUser"))
	}
	if gid, ok := asInt(nestedValue(podSpec, "securityContext", "runAsGroup")); !ok || gid != 65532 {
		t.Errorf("pod securityContext.runAsGroup = %v, want 65532", nestedValue(podSpec, "securityContext", "runAsGroup"))
	}
	if fg, ok := asInt(nestedValue(podSpec, "securityContext", "fsGroup")); !ok || fg != 65532 {
		t.Errorf("pod securityContext.fsGroup = %v, want 65532", nestedValue(podSpec, "securityContext", "fsGroup"))
	}
	if sc := nestedString(podSpec, "securityContext", "seccompProfile", "type"); sc != "RuntimeDefault" {
		t.Errorf("pod securityContext.seccompProfile.type = %q, want RuntimeDefault", sc)
	}

	containers := nestedSlice(dep, "spec", "template", "spec", "containers")
	if len(containers) != 1 {
		t.Fatalf("Deployment containers = %d, want 1", len(containers))
	}
	c, ok := containers[0].(map[string]any)
	if !ok {
		t.Fatalf("container[0] is not a map")
	}
	if c["env"] != nil {
		t.Errorf("container env must be empty (no inline secrets), got %v", c["env"])
	}
	args := nestedSlice(c, "args")
	if len(args) != 2 || args[0] != "--config" || args[1] != "/etc/hcp2otel/config.yaml" {
		t.Errorf("container args = %v, want [--config /etc/hcp2otel/config.yaml]", args)
	}

	// Container securityContext checks.
	if b, ok := nestedValue(c, "securityContext", "readOnlyRootFilesystem").(bool); !ok || !b {
		t.Errorf("container readOnlyRootFilesystem = %v, want true", nestedValue(c, "securityContext", "readOnlyRootFilesystem"))
	}
	if b, ok := nestedValue(c, "securityContext", "runAsNonRoot").(bool); !ok || !b {
		t.Errorf("container runAsNonRoot = %v, want true", nestedValue(c, "securityContext", "runAsNonRoot"))
	}
	if uid, ok := asInt(nestedValue(c, "securityContext", "runAsUser")); !ok || uid != 65532 {
		t.Errorf("container runAsUser = %v, want 65532", nestedValue(c, "securityContext", "runAsUser"))
	}
	if b, ok := nestedValue(c, "securityContext", "allowPrivilegeEscalation").(bool); !ok || b {
		t.Errorf("container allowPrivilegeEscalation = %v, want false", nestedValue(c, "securityContext", "allowPrivilegeEscalation"))
	}
	if sc := nestedString(c, "securityContext", "seccompProfile", "type"); sc != "RuntimeDefault" {
		t.Errorf("container seccompProfile.type = %q, want RuntimeDefault", sc)
	}
	drops := nestedSlice(c, "securityContext", "capabilities", "drop")
	if len(drops) == 0 || drops[0] != "ALL" {
		t.Errorf("container capabilities.drop = %v, want [ALL]", drops)
	}

	// Probes.
	if lp := nestedString(c, "livenessProbe", "httpGet", "path"); lp != "/healthz" {
		t.Errorf("livenessProbe path = %q, want /healthz", lp)
	}
	if lpPort := nestedString(c, "livenessProbe", "httpGet", "port"); lpPort != "admin" {
		t.Errorf("livenessProbe port = %q, want admin", lpPort)
	}
	if rp := nestedString(c, "readinessProbe", "httpGet", "path"); rp != "/readyz" {
		t.Errorf("readinessProbe path = %q, want /readyz", rp)
	}
	if rpPort := nestedString(c, "readinessProbe", "httpGet", "port"); rpPort != "admin" {
		t.Errorf("readinessProbe port = %q, want admin", rpPort)
	}

	// Volume mounts and volumes.
	volumesByName := make(map[string]map[string]any)
	for _, rawV := range nestedSlice(podSpec, "volumes") {
		vm, ok := rawV.(map[string]any)
		if !ok {
			continue
		}
		if name, ok := vm["name"].(string); ok {
			volumesByName[name] = vm
		}
	}

	var hasData, hasConfig, hasTmp, hasSecret bool
	for _, rawM := range nestedSlice(c, "volumeMounts") {
		m, ok := rawM.(map[string]any)
		if !ok {
			continue
		}
		name, _ := m["name"].(string)
		mp, _ := m["mountPath"].(string)
		ro, _ := m["readOnly"].(bool)
		vol := volumesByName[name]
		if vol == nil {
			t.Errorf("volumeMount %q references missing volume", name)
			continue
		}

		switch mp {
		case "/var/lib/hcp2otel":
			hasData = true
			if ro {
				t.Errorf("/var/lib/hcp2otel must be writable (readOnly=false)")
			}
			if claim := nestedString(vol, "persistentVolumeClaim", "claimName"); claim != wantPVC {
				t.Errorf("data PVC claimName = %q, want %q", claim, wantPVC)
			}
		case "/etc/hcp2otel":
			hasConfig = true
			if !ro {
				t.Errorf("/etc/hcp2otel must be mounted readOnly")
			}
			if nestedValue(vol, "configMap") == nil {
				t.Errorf("/etc/hcp2otel must be backed by ConfigMap")
			}
		case "/tmp":
			hasTmp = true
			if ro {
				t.Errorf("/tmp must be writable")
			}
			if nestedValue(vol, "emptyDir") == nil {
				t.Errorf("/tmp must be backed by emptyDir")
			}
		default:
			if strings.HasPrefix(mp, "/run/secrets/") {
				hasSecret = true
				if !ro {
					t.Errorf("secret mount %q must be readOnly", mp)
				}
				if nestedValue(vol, "secret") == nil {
					t.Errorf("secret mount %q must be backed by secret volume", mp)
				}
				mode, ok := asInt(nestedValue(vol, "secret", "defaultMode"))
				if !ok || mode != 256 {
					t.Errorf("secret volume %q defaultMode = %v, want 256 (0400)", name, nestedValue(vol, "secret", "defaultMode"))
				}
			}
		}
	}
	if !hasData || !hasConfig || !hasTmp || !hasSecret {
		t.Errorf("missing expected mounts (data=%v config=%v tmp=%v secret=%v)", hasData, hasConfig, hasTmp, hasSecret)
	}
}

func assertNetworkPolicyDefaultIngressRestricted(t *testing.T, np map[string]any) {
	t.Helper()
	ingressRules := nestedSlice(np, "spec", "ingress")
	if len(ingressRules) == 0 {
		t.Fatalf("NetworkPolicy spec.ingress is empty")
	}
	for i, rawRule := range ingressRules {
		rule, _ := rawRule.(map[string]any)
		fromList := nestedSlice(rule, "from")
		if len(fromList) == 0 {
			t.Fatalf("NetworkPolicy spec.ingress[%d] omits 'from' (would allow all namespaces/sources)", i)
		}
		if i == 0 {
			peer, _ := fromList[0].(map[string]any)
			podSel, ok := peer["podSelector"].(map[string]any)
			if !ok || len(podSel) != 0 {
				t.Errorf("NetworkPolicy default admin ingress from[0] = %v, want empty podSelector (same-namespace only)", fromList[0])
			}
		}
	}
}

func assertServicePorts(t *testing.T, svc map[string]any, wantMetrics bool) {
	t.Helper()
	ports := nestedSlice(svc, "spec", "ports")
	seen := make(map[string]bool)
	for _, rawP := range ports {
		p, ok := rawP.(map[string]any)
		if !ok {
			continue
		}
		name, _ := p["name"].(string)
		seen[name] = true
		if name == "webhook" {
			t.Errorf("admin/metrics Service must not expose webhook port")
		}
	}
	if !seen["admin"] {
		t.Errorf("primary Service missing admin port")
	}
	if seen["metrics"] != wantMetrics {
		t.Errorf("primary Service metrics port present = %v, want %v", seen["metrics"], wantMetrics)
	}
}

func assertServiceMonitor(t *testing.T, sm, svc map[string]any) {
	t.Helper()
	if api := sm["apiVersion"]; api != "monitoring.coreos.com/v1" {
		t.Errorf("ServiceMonitor apiVersion = %v, want monitoring.coreos.com/v1", api)
	}
	svcLabels, _ := nestedValue(svc, "metadata", "labels").(map[string]any)
	selLabels, _ := nestedValue(sm, "spec", "selector", "matchLabels").(map[string]any)
	if len(selLabels) == 0 {
		t.Fatalf("ServiceMonitor spec.selector.matchLabels is empty")
	}
	for k, v := range selLabels {
		if svcLabels[k] != v {
			t.Errorf("ServiceMonitor selector label %s=%v does not match Service label %v", k, v, svcLabels[k])
		}
	}
	endpoints := nestedSlice(sm, "spec", "endpoints")
	if len(endpoints) != 1 {
		t.Fatalf("ServiceMonitor endpoints = %d, want 1", len(endpoints))
	}
	ep, _ := endpoints[0].(map[string]any)
	if ep["port"] != "metrics" {
		t.Errorf("ServiceMonitor endpoint port = %v, want metrics", ep["port"])
	}
	if ep["path"] != "/metrics" {
		t.Errorf("ServiceMonitor endpoint path = %v, want /metrics", ep["path"])
	}
}

func assertWebhookServiceIsolated(t *testing.T, svc map[string]any) {
	t.Helper()
	if svcType := nestedString(svc, "spec", "type"); svcType != "ClusterIP" {
		t.Errorf("webhook Service.spec.type = %q, want ClusterIP", svcType)
	}
	ports := nestedSlice(svc, "spec", "ports")
	if len(ports) != 1 {
		t.Fatalf("webhook Service ports = %d, want 1", len(ports))
	}
	p, _ := ports[0].(map[string]any)
	if p["name"] != "webhook" {
		t.Errorf("webhook Service port name = %v, want webhook", p["name"])
	}
}

func assertWebhookIngressIsolated(t *testing.T, ing map[string]any, webhookSvcName string) {
	t.Helper()
	if api := ing["apiVersion"]; api != "networking.k8s.io/v1" {
		t.Errorf("Ingress apiVersion = %v, want networking.k8s.io/v1", api)
	}
	rules := nestedSlice(ing, "spec", "rules")
	if len(rules) == 0 {
		t.Fatalf("Ingress has no rules")
	}
	for _, rawR := range rules {
		r, _ := rawR.(map[string]any)
		paths := nestedSlice(r, "http", "paths")
		if len(paths) == 0 {
			t.Fatalf("Ingress rule has no paths")
		}
		for _, rawP := range paths {
			p, _ := rawP.(map[string]any)
			svcName := nestedString(p, "backend", "service", "name")
			portName := nestedString(p, "backend", "service", "port", "name")
			if svcName != webhookSvcName {
				t.Errorf("Ingress backend service = %q, want ONLY %q", svcName, webhookSvcName)
			}
			if portName != "webhook" {
				t.Errorf("Ingress backend port name = %q, want ONLY webhook", portName)
			}
			if portNum, ok := asInt(nestedValue(p, "backend", "service", "port", "number")); ok && (portNum == 8080 || portNum == 9464) {
				t.Errorf("Ingress must never expose admin (8080) or metrics (9464) port, got %d", portNum)
			}
		}
	}
}

func parseYAMLDocs(t *testing.T, raw string) []map[string]any {
	t.Helper()
	loader, err := yaml.NewLoader(bytes.NewBufferString(raw))
	if err != nil {
		t.Fatalf("create YAML loader: %v", err)
	}
	var docs []map[string]any
	for {
		var doc map[string]any
		err := loader.Load(&doc)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("decode YAML document: %v\n%s", err, raw)
		}
		if len(doc) == 0 {
			continue
		}
		docs = append(docs, doc)
	}
	return docs
}

func loadYAMLMap(t *testing.T, path string) map[string]any {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var out map[string]any
	if err := yaml.Unmarshal(data, &out); err != nil {
		t.Fatalf("unmarshal %s: %v", path, err)
	}
	return out
}

func mergeMaps(dst, src map[string]any) map[string]any {
	out := cloneMap(dst)
	for k, v := range src {
		if srcMap, ok := v.(map[string]any); ok {
			if dstMap, ok := out[k].(map[string]any); ok {
				out[k] = mergeMaps(dstMap, srcMap)
				continue
			}
		}
		out[k] = v
	}
	return out
}

func cloneMap(in map[string]any) map[string]any {
	out := make(map[string]any, len(in))
	for k, v := range in {
		if m, ok := v.(map[string]any); ok {
			out[k] = cloneMap(m)
		} else {
			out[k] = v
		}
	}
	return out
}

func nestedValue(root map[string]any, keys ...string) any {
	var cur any = root
	for _, k := range keys {
		m, ok := cur.(map[string]any)
		if !ok {
			return nil
		}
		cur = m[k]
	}
	return cur
}

func nestedString(root map[string]any, keys ...string) string {
	s, _ := nestedValue(root, keys...).(string)
	return s
}

func nestedSlice(root map[string]any, keys ...string) []any {
	s, _ := nestedValue(root, keys...).([]any)
	return s
}

func asInt(v any) (int, bool) {
	switch n := v.(type) {
	case int:
		return n, true
	case int64:
		return int(n), true
	case uint64:
		return int(n), true
	case float64:
		return int(n), true
	default:
		return 0, false
	}
}

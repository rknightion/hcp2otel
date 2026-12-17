package deploy_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	jsv6 "github.com/santhosh-tekuri/jsonschema/v6"
	"go.yaml.in/yaml/v4"

	"github.com/rknightion/hcp2otel/internal/config"
)

func docsRepoRoot(t *testing.T) string {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	dir := wd
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatalf("could not locate go.mod starting from %s", wd)
		}
		dir = parent
	}
}

func docsReserveLoopbackAddr(t *testing.T) string {
	t.Helper()
	ln, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve loopback port: %v", err)
	}
	addr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatalf("close reserved listener: %v", err)
	}
	return addr
}

func docsCompileSchema(t *testing.T, root string) *jsv6.Schema {
	t.Helper()
	schemaBytes, err := os.ReadFile(filepath.Join(root, "docs", "config.schema.json"))
	if err != nil {
		t.Fatalf("read docs/config.schema.json: %v", err)
	}
	schemaDoc, err := jsv6.UnmarshalJSON(bytes.NewReader(schemaBytes))
	if err != nil {
		t.Fatalf("unmarshal docs/config.schema.json: %v", err)
	}
	compiler := jsv6.NewCompiler()
	const schemaURL = "https://github.com/rknightion/hcp2otel/docs/config.schema.json"
	if err := compiler.AddResource(schemaURL, schemaDoc); err != nil {
		t.Fatalf("add schema resource: %v", err)
	}
	compiled, err := compiler.Compile(schemaURL)
	if err != nil {
		t.Fatalf("compile docs/config.schema.json: %v", err)
	}
	return compiled
}

func TestDocs_ExampleConfigsValidateAgainstSchemaAndLoader(t *testing.T) {
	root := docsRepoRoot(t)
	compiledSchema := docsCompileSchema(t, root)

	expectedProfiles := []string{
		filepath.Join("examples", "configs", "otlp-minimal.yaml"),
		filepath.Join("examples", "configs", "prometheus-only.yaml"),
		filepath.Join("examples", "configs", "dual-production.yaml"),
	}
	matches, err := filepath.Glob(filepath.Join(root, "examples", "configs", "*.yaml"))
	if err != nil {
		t.Fatalf("glob examples/configs/*.yaml: %v", err)
	}
	if len(matches) < len(expectedProfiles) {
		t.Fatalf("expected at least %d configs in examples/configs, got %d", len(expectedProfiles), len(matches))
	}

	var configFiles []string
	for _, m := range matches {
		rel, relErr := filepath.Rel(root, m)
		if relErr != nil {
			t.Fatalf("rel path %q: %v", m, relErr)
		}
		configFiles = append(configFiles, rel)
	}
	for _, want := range expectedProfiles {
		if !slices.Contains(configFiles, want) {
			t.Errorf("missing expected example config %q", want)
		}
	}
	configFiles = append(configFiles,
		filepath.Join("examples", "demo", "config.yaml"),
		filepath.Join("docs", "config.example.yaml"),
	)
	slices.Sort(configFiles)

	syntheticSecrets := map[string]string{
		"/run/secrets/terraform":                        "example-synthetic-token-placeholder\n",
		"/run/secrets/terraform_example_token":          "example-synthetic-token-placeholder\n",
		"/run/secrets/terraform_sandbox_token":          "example-synthetic-token-placeholder\n",
		"/run/secrets/terraform_example_audit_token":    "example-synthetic-token-placeholder\n",
		"/run/secrets/terraform_example_webhook_secret": "example-synthetic-webhook-secret-placeholder\n",
		"/run/secrets/terraform_sandbox_webhook_secret": "example-synthetic-webhook-secret-placeholder\n",
		"examples/demo/tokens/example-org.token":        "example-synthetic-token-placeholder\n",
		"examples/demo/tokens/sandbox-org.token":        "example-synthetic-token-placeholder\n",
		"examples/demo/tokens/example-audit.token":      "example-synthetic-token-placeholder\n",
		"examples/demo/tokens/example-webhook.secret":   "example-synthetic-webhook-secret-placeholder\n",
	}
	syntheticEnv := map[string]string{
		"SANDBOX_TOKEN": "example-synthetic-token-placeholder",
	}

	for _, relPath := range configFiles {
		t.Run(filepath.ToSlash(relPath), func(t *testing.T) {
			absPath := filepath.Join(root, relPath)
			raw, readErr := os.ReadFile(absPath)
			if readErr != nil {
				t.Fatalf("read %s: %v", relPath, readErr)
			}

			var rawInstance any
			if err := yaml.Load(raw, &rawInstance); err != nil {
				t.Fatalf("yaml.Load %s: %v", relPath, err)
			}
			if err := compiledSchema.Validate(rawInstance); err != nil {
				t.Fatalf("%s failed JSON Schema validation: %v", relPath, err)
			}

			opts := config.LoadOptions{
				LookupEnv: func(k string) (string, bool) {
					v, ok := syntheticEnv[k]
					return v, ok
				},
				ReadFile: func(p string) ([]byte, error) {
					if p == absPath {
						return raw, nil
					}
					if v, ok := syntheticSecrets[p]; ok {
						return []byte(v), nil
					}
					if !filepath.IsAbs(p) {
						if data, diskErr := os.ReadFile(filepath.Join(root, p)); diskErr == nil {
							return data, nil
						}
					}
					return nil, os.ErrNotExist
				},
			}
			cfg, loadErr := config.LoadWithOptions(absPath, opts)
			if loadErr != nil {
				t.Fatalf("%s failed config.LoadWithOptions: %v", relPath, loadErr)
			}
			if cfg.Summary() == "" {
				t.Errorf("%s produced empty config summary", relPath)
			}
		})
	}
}

func TestDocs_RelativeMarkdownLinksResolve(t *testing.T) {
	root := docsRepoRoot(t)
	docsFiles := []string{
		"README.md",
		filepath.Join("docs", "operator-guide.md"),
		filepath.Join("docs", "quickstart.md"),
		filepath.Join("examples", "demo", "README.md"),
	}

	linkRe := regexp.MustCompile(`!?\[[^\]]*\]\(([^)]+)\)`)
	for _, relDoc := range docsFiles {
		t.Run(filepath.ToSlash(relDoc), func(t *testing.T) {
			absDoc := filepath.Join(root, relDoc)
			raw, err := os.ReadFile(absDoc)
			if err != nil {
				t.Fatalf("read %s: %v", relDoc, err)
			}

			cleaned := docsStripFencedCodeBlocks(string(raw))
			matches := linkRe.FindAllStringSubmatch(cleaned, -1)
			if len(matches) == 0 {
				t.Fatalf("%s contains no markdown links", relDoc)
			}

			docDir := filepath.Dir(absDoc)
			for _, m := range matches {
				target := strings.TrimSpace(m[1])
				if target == "" ||
					strings.HasPrefix(target, "#") ||
					strings.HasPrefix(target, "http://") ||
					strings.HasPrefix(target, "https://") ||
					strings.HasPrefix(target, "mailto:") {
					continue
				}
				if idx := strings.IndexByte(target, '#'); idx >= 0 {
					target = target[:idx]
				}
				if target == "" {
					continue
				}
				resolved := filepath.Clean(filepath.Join(docDir, target))
				relToRoot, relErr := filepath.Rel(root, resolved)
				if relErr != nil || strings.HasPrefix(relToRoot, "..") {
					t.Errorf("%s: link %q escapes repository root (%s)", relDoc, m[1], resolved)
					continue
				}
				info, statErr := os.Stat(resolved)
				if statErr != nil {
					t.Errorf("%s: broken relative link %q -> %s: %v", relDoc, m[1], relToRoot, statErr)
					continue
				}
				if info.IsDir() {
					t.Errorf("%s: relative link %q resolves to a directory (%s), want file", relDoc, m[1], relToRoot)
				}
			}
		})
	}
}

func docsStripFencedCodeBlocks(md string) string {
	var out strings.Builder
	inFence := false
	for _, line := range strings.Split(md, "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "```") {
			inFence = !inFence
			continue
		}
		if !inFence {
			out.WriteString(line)
			out.WriteByte('\n')
		}
	}
	return out.String()
}

func TestDocs_OperatorGuideCoversAllCollectors(t *testing.T) {
	root := docsRepoRoot(t)
	guideBytes, err := os.ReadFile(filepath.Join(root, "docs", "operator-guide.md"))
	if err != nil {
		t.Fatalf("read docs/operator-guide.md: %v", err)
	}
	guide := string(guideBytes)

	requiredCollectors := []struct {
		name         string
		signalMarker string
		yamlSwitch   string
	}{
		{name: "inventory", signalMarker: "hcp.terraform.workspace.count", yamlSwitch: "Shipped YAML"},
		{name: "runs", signalMarker: "hcp.terraform.run.completed", yamlSwitch: "Shipped YAML"},
		{name: "assessments", signalMarker: "hcp.terraform.assessment.count", yamlSwitch: "Shipped YAML"},
		{name: "agents", signalMarker: "hcp.terraform.agent.count", yamlSwitch: "Shipped YAML"},
		{name: "access", signalMarker: "hcp.terraform.token.count", yamlSwitch: "collectors.tokens"},
		{name: "audit", signalMarker: "hcp.terraform.audit.action", yamlSwitch: "audit.enabled"},
		{name: "nativemetrics", signalMarker: "hcp.terraform.native.", yamlSwitch: "native_metrics.enabled"},
		{name: "stacks", signalMarker: "hcp.terraform.stack.count", yamlSwitch: "collectors.stacks"},
		{name: "module_usage", signalMarker: "hcp.terraform.module.workspace.count", yamlSwitch: "signals.module_usage"},
		{name: "registry", signalMarker: "hcp.terraform.registry.count", yamlSwitch: "collectors.registry"},
		{name: "governance", signalMarker: "hcp.terraform.governance.", yamlSwitch: "collectors.governance"},
		{name: "state", signalMarker: "hcp.terraform.state.serial", yamlSwitch: "collectors.state"},
		{name: "rundetail", signalMarker: "hcp.terraform.plan.", yamlSwitch: "collectors.run_details"},
		{name: "policy", signalMarker: "hcp.terraform.policy.count", yamlSwitch: "collectors.policies"},
		{name: "cost", signalMarker: "hcp.terraform.cost.estimate.count", yamlSwitch: "collectors.cost_estimates"},
		{name: "subscription", signalMarker: "hcp.terraform.subscription.ceiling", yamlSwitch: "collectors.subscriptions"},
		{name: "vcs", signalMarker: "hcp.terraform.vcs.event.count", yamlSwitch: "collectors.vcs"},
		{name: "webhooks", signalMarker: "hcp2otel.webhook.delivery.count", yamlSwitch: "webhook.enabled"},
	}

	rows := docsParseMarkdownTableRows(guide)
	for _, col := range requiredCollectors {
		var matchedRow []string
		for _, row := range rows {
			if len(row) >= 7 && strings.Contains(row[0], "`"+col.name+"`") {
				matchedRow = row
				break
			}
		}
		if matchedRow == nil {
			t.Errorf("docs/operator-guide.md collector matrix missing row for %q", col.name)
			continue
		}
		if !strings.Contains(matchedRow[1], "Shipped YAML") || !strings.Contains(matchedRow[1], col.yamlSwitch) {
			t.Errorf("collector %q activation column %q must document shipped YAML switch %q", col.name, matchedRow[1], col.yamlSwitch)
		}
		if strings.Contains(matchedRow[1], "Library-only") {
			t.Errorf("collector %q activation column %q must not still claim Library-only status", col.name, matchedRow[1])
		}
		if !strings.Contains(matchedRow[3], col.signalMarker) {
			t.Errorf("collector %q emitted signals column %q missing expected marker %q", col.name, matchedRow[3], col.signalMarker)
		}
		if !strings.Contains(matchedRow[6], "Offline synthetic verified") || !strings.Contains(matchedRow[6], "#35") {
			t.Errorf("collector %q proof status column %q must note offline synthetic verification and pending #35", col.name, matchedRow[6])
		}
	}

	for _, requiredSection := range []string{
		"ClassInventory",
		"ClassEvent",
		"ClassStandard",
		"ClassDetail",
		"workspace_limit",
		"429",
		"Retry-After",
		"bbolt",
		"Recreate",
		"SIGTERM",
		"#35",
		"collectors.policies",
		"collectors.cost_estimates",
		"collectors.run_details",
		"collectors.stacks",
		"collectors.registry",
		"collectors.governance",
		"collectors.state",
		"collectors.subscriptions",
		"collectors.vcs",
		"app.WithOptionalCollectors",
		"runs.ChangeObserver",
	} {
		if !strings.Contains(guide, requiredSection) {
			t.Errorf("docs/operator-guide.md missing required operational detail %q", requiredSection)
		}
	}
	if strings.Contains(guide, "not yet wired into `internal/app/service.go` or `cmd/hcp2otel`") {
		t.Errorf("docs/operator-guide.md still contains stale unwired collector caveat")
	}

	dualRaw, err := os.ReadFile(filepath.Join(root, "examples", "configs", "dual-production.yaml"))
	if err != nil {
		t.Fatalf("read examples/configs/dual-production.yaml: %v", err)
	}
	var dualCfg config.Config
	if err := yaml.Load(dualRaw, &dualCfg); err != nil {
		t.Fatalf("parse examples/configs/dual-production.yaml: %v", err)
	}
	if len(dualCfg.Terraform.Organizations) < 2 {
		t.Fatalf("expected at least 2 orgs in dual-production.yaml, got %d", len(dualCfg.Terraform.Organizations))
	}
	primary := dualCfg.Terraform.Organizations[0].Collectors
	if !primary.Policies || !primary.CostEstimates || !primary.RunDetails || !primary.Tokens ||
		!primary.Stacks || !primary.Registry || !primary.Governance || !primary.State ||
		!primary.Subscriptions || !primary.VCS {
		t.Errorf("examples/configs/dual-production.yaml org[0] should demonstrate opt-in YAML collector switches: %+v", primary)
	}
	if primary.CostFinancialDetail {
		t.Errorf("examples/configs/dual-production.yaml org[0] should keep cost_financial_detail false by default")
	}
	secondary := dualCfg.Terraform.Organizations[1].Collectors
	if secondary.Policies || secondary.CostEstimates || secondary.RunDetails ||
		secondary.Stacks || secondary.Registry || secondary.Governance || secondary.State ||
		secondary.Subscriptions || secondary.VCS {
		t.Errorf("examples/configs/dual-production.yaml org[1] should remain minimal to demonstrate per-org opt-in isolation: %+v", secondary)
	}
}

func docsParseMarkdownTableRows(md string) [][]string {
	var rows [][]string
	for _, line := range strings.Split(md, "\n") {
		trimmed := strings.TrimSpace(line)
		if !strings.HasPrefix(trimmed, "|") || !strings.HasSuffix(trimmed, "|") {
			continue
		}
		parts := strings.Split(strings.Trim(trimmed, "|"), "|")
		for i := range parts {
			parts[i] = strings.TrimSpace(parts[i])
		}
		rows = append(rows, parts)
	}
	return rows
}

func TestDocs_IssueTemplatesValidAndRemindRedaction(t *testing.T) {
	root := docsRepoRoot(t)
	templateDir := filepath.Join(root, ".github", "ISSUE_TEMPLATE")
	matches, err := filepath.Glob(filepath.Join(templateDir, "*.yml"))
	if err != nil {
		t.Fatalf("glob issue templates: %v", err)
	}
	if len(matches) < 4 {
		t.Fatalf("expected config.yml and 3 issue form templates in .github/ISSUE_TEMPLATE, got %d", len(matches))
	}

	expectedFiles := []string{"config.yml", "bug_report.yml", "feature_request.yml", "api_compatibility.yml"}
	foundNames := make([]string, 0, len(matches))
	for _, path := range matches {
		base := filepath.Base(path)
		foundNames = append(foundNames, base)

		raw, readErr := os.ReadFile(path)
		if readErr != nil {
			t.Fatalf("read %s: %v", base, readErr)
		}
		if base == "config.yml" {
			var cfg struct {
				BlankIssuesEnabled *bool `yaml:"blank_issues_enabled"`
				ContactLinks       []struct {
					Name  string `yaml:"name"`
					URL   string `yaml:"url"`
					About string `yaml:"about"`
				} `yaml:"contact_links"`
			}
			if err := yaml.Load(raw, &cfg); err != nil {
				t.Fatalf("parse %s: %v", base, err)
			}
			if cfg.BlankIssuesEnabled == nil {
				t.Errorf("%s missing blank_issues_enabled", base)
			}
			if len(cfg.ContactLinks) == 0 {
				t.Errorf("%s should define contact_links", base)
			}
			continue
		}

		var form struct {
			Name        string   `yaml:"name"`
			Description string   `yaml:"description"`
			Labels      []string `yaml:"labels"`
			Body        []any    `yaml:"body"`
		}
		if err := yaml.Load(raw, &form); err != nil {
			t.Fatalf("parse %s: %v", base, err)
		}
		if strings.TrimSpace(form.Name) == "" {
			t.Errorf("%s missing non-empty name", base)
		}
		if strings.TrimSpace(form.Description) == "" {
			t.Errorf("%s missing non-empty description", base)
		}
		if len(form.Body) == 0 {
			t.Errorf("%s missing non-empty body", base)
		}
		lowerRaw := strings.ToLower(string(raw))
		if !strings.Contains(lowerRaw, "redact") || !strings.Contains(lowerRaw, "token") {
			t.Errorf("%s missing privacy-redaction reminder for tokens/secrets", base)
		}
	}

	for _, want := range expectedFiles {
		if !slices.Contains(foundNames, want) {
			t.Errorf("missing expected issue template %q", want)
		}
	}
}

func TestDocs_CleanCheckoutOfflineQuickStartSmoke(t *testing.T) {
	root := docsRepoRoot(t)
	tmpDir := t.TempDir()
	binPath := filepath.Join(tmpDir, "hcp2otel")

	buildCtx, buildCancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer buildCancel()
	buildCmd := exec.CommandContext(buildCtx, "go", "build", "-trimpath", "-o", binPath, "./cmd/hcp2otel")
	buildCmd.Dir = root
	if out, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("go build ./cmd/hcp2otel failed: %v\n%s", err, string(out))
	}

	// 1. Validate examples/demo/config.yaml directly from repo root.
	checkDemoCtx, checkDemoCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer checkDemoCancel()
	checkDemo := exec.CommandContext(checkDemoCtx, binPath, "--check-config", "--config", filepath.Join("examples", "demo", "config.yaml"))
	checkDemo.Dir = root
	if out, err := checkDemo.CombinedOutput(); err != nil {
		t.Fatalf("--check-config examples/demo/config.yaml failed: %v\n%s", err, string(out))
	}

	// 2. Validate every examples/configs/*.yaml using synthetic temp secret files.
	tokFile := filepath.Join(tmpDir, "synthetic.token")
	if err := os.WriteFile(tokFile, []byte("example-synthetic-token-placeholder\n"), 0o600); err != nil {
		t.Fatalf("write temp synthetic token: %v", err)
	}
	exampleConfigs, err := filepath.Glob(filepath.Join(root, "examples", "configs", "*.yaml"))
	if err != nil {
		t.Fatalf("glob examples/configs/*.yaml: %v", err)
	}
	for _, srcCfg := range exampleConfigs {
		raw, readErr := os.ReadFile(srcCfg)
		if readErr != nil {
			t.Fatalf("read %s: %v", srcCfg, readErr)
		}
		replaced := docsRewriteSecretPaths(string(raw), tokFile)
		dstCfg := filepath.Join(tmpDir, filepath.Base(srcCfg))
		if err := os.WriteFile(dstCfg, []byte(replaced), 0o600); err != nil {
			t.Fatalf("write temp config %s: %v", dstCfg, err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		cmd := exec.CommandContext(ctx, binPath, "--check-config", "--config", dstCfg)
		out, runErr := cmd.CombinedOutput()
		cancel()
		if runErr != nil {
			t.Fatalf("--check-config %s failed: %v\n%s", filepath.Base(srcCfg), runErr, string(out))
		}
		if !strings.Contains(string(out), "configuration valid:") {
			t.Errorf("--check-config %s unexpected output: %q", filepath.Base(srcCfg), string(out))
		}
	}

	// 3. Run --demo for 3s with zero credentials and verify /healthz, /readyz, /admin, and /metrics.
	adminAddr := docsReserveLoopbackAddr(t)
	promAddr := docsReserveLoopbackAddr(t)

	demoCtx, demoCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer demoCancel()
	var stdout, stderr bytes.Buffer
	demoCmd := exec.CommandContext(demoCtx, binPath,
		"--demo",
		"--demo-duration", "3s",
		"--demo-admin-listen", adminAddr,
		"--demo-prometheus-listen", promAddr,
	)
	demoCmd.Dir = tmpDir
	demoCmd.Stdout = &stdout
	demoCmd.Stderr = &stderr
	if err := demoCmd.Start(); err != nil {
		t.Fatalf("start --demo: %v", err)
	}

	httpClient := &http.Client{Timeout: 1 * time.Second}
	deadline := time.Now().Add(2500 * time.Millisecond)
	var readyOK, healthOK, adminOK, metricsOK bool
	var lastMetricsBody string

	for time.Now().Before(deadline) {
		if !healthOK {
			if code, body, getErr := docsHTTPGet(httpClient, "http://"+adminAddr+"/healthz"); getErr == nil && code == http.StatusOK && strings.Contains(body, `"status":"ok"`) {
				healthOK = true
			}
		}
		if !readyOK {
			if code, body, getErr := docsHTTPGet(httpClient, "http://"+adminAddr+"/readyz"); getErr == nil && code == http.StatusOK && strings.Contains(body, `"ready":true`) {
				readyOK = true
			}
		}
		if !adminOK {
			if code, body, getErr := docsHTTPGet(httpClient, "http://"+adminAddr+"/admin"); getErr == nil && code == http.StatusOK && strings.Contains(body, "hcp2otel") {
				adminOK = true
			}
		}
		if !metricsOK {
			if code, body, getErr := docsHTTPGet(httpClient, "http://"+promAddr+"/metrics"); getErr == nil && code == http.StatusOK {
				lastMetricsBody = body
				if strings.Contains(body, "hcp_terraform_workspace_count") && strings.Contains(body, "hcp2otel_collection_status") {
					metricsOK = true
				}
			}
		}
		if healthOK && readyOK && adminOK && metricsOK {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	waitErr := demoCmd.Wait()
	if waitErr != nil {
		t.Fatalf("--demo exited with error: %v\nstdout:\n%s\nstderr:\n%s", waitErr, stdout.String(), stderr.String())
	}
	if !healthOK || !readyOK || !adminOK || !metricsOK {
		t.Fatalf("demo endpoints did not all succeed before exit (healthz=%v readyz=%v admin=%v metrics=%v)\nmetrics sample:\n%s\nstdout:\n%s\nstderr:\n%s",
			healthOK, readyOK, adminOK, metricsOK, lastMetricsBody, stdout.String(), stderr.String())
	}
	if !strings.Contains(stdout.String(), "demo summary: otlp received") {
		t.Errorf("expected demo OTLP summary in stdout, got:\n%s", stdout.String())
	}
}

func docsRewriteSecretPaths(rawYAML, replacementPath string) string {
	var out strings.Builder
	for _, line := range strings.Split(rawYAML, "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "token_file:") {
			indent := line[:len(line)-len(strings.TrimLeft(line, " \t"))]
			out.WriteString(indent + "token_file: " + replacementPath + "\n")
			continue
		}
		if strings.HasPrefix(trimmed, "secret_file:") {
			indent := line[:len(line)-len(strings.TrimLeft(line, " \t"))]
			out.WriteString(indent + "secret_file: " + replacementPath + "\n")
			continue
		}
		out.WriteString(line + "\n")
	}
	return strings.TrimSuffix(out.String(), "\n")
}

func docsHTTPGet(client *http.Client, targetURL string) (int, string, error) {
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, targetURL, nil)
	if err != nil {
		return 0, "", err
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer func() { _ = resp.Body.Close() }()
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if readErr != nil && !errors.Is(readErr, io.EOF) {
		return resp.StatusCode, "", readErr
	}
	return resp.StatusCode, string(body), nil
}

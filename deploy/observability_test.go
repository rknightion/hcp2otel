package deploy_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
	collectorlogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	collectormetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	collectortracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logpb "go.opentelemetry.io/proto/otlp/logs/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	"go.yaml.in/yaml/v4"
	"google.golang.org/protobuf/proto"

	"github.com/rknightion/hcp2otel/internal/app"
	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/promexporter"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/agents"
	"github.com/rknightion/hcp2otel/internal/terraform/audit"
	"github.com/rknightion/hcp2otel/internal/terraform/cost"
	"github.com/rknightion/hcp2otel/internal/terraform/fixture"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
	"github.com/rknightion/hcp2otel/internal/terraform/policy"
	"github.com/rknightion/hcp2otel/internal/terraform/rundetail"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

type promCatalogueEntry struct {
	Inst       telemetry.Instrument
	SeriesName string
	FamilyName string
	Labels     map[string]struct{}
	Scopes     map[telemetry.Scope]struct{}
}

func fullPrometheusCatalogue(t *testing.T) (map[string]promCatalogueEntry, map[string]promCatalogueEntry) {
	t.Helper()
	var extras []telemetry.Instrument
	extras = append(extras, policy.ExtraInstruments()...)
	extras = append(extras, rundetail.ExtraInstruments()...)
	extras = append(extras, cost.ExtraInstruments()...)
	extras = append(extras, audit.ExtraInstruments()...)

	cat, err := app.BuildCatalogue(extras...)
	if err != nil {
		t.Fatalf("BuildCatalogue with all collector extras: %v", err)
	}

	seriesEntries := make(map[string]promCatalogueEntry)
	familyEntries := make(map[string]promCatalogueEntry)
	for _, inst := range cat.Instruments() {
		tr, ok := cat.Prometheus(inst.Name)
		if !ok {
			t.Fatalf("missing prometheus translation for %q", inst.Name)
		}
		labels := make(map[string]struct{}, len(tr.LabelMap)+1)
		for _, promLbl := range tr.LabelMap {
			labels[promLbl] = struct{}{}
		}
		if inst.Kind == telemetry.KindHistogram {
			labels["le"] = struct{}{}
		}
		scopes := make(map[telemetry.Scope]struct{}, len(inst.AllowedScopes))
		for _, sc := range inst.AllowedScopes {
			scopes[sc] = struct{}{}
		}
		familyEntries[tr.FamilyName] = promCatalogueEntry{
			Inst:       inst,
			SeriesName: tr.FamilyName,
			FamilyName: tr.FamilyName,
			Labels:     labels,
			Scopes:     scopes,
		}
		for _, series := range tr.SeriesNames {
			seriesEntries[series] = promCatalogueEntry{
				Inst:       inst,
				SeriesName: series,
				FamilyName: tr.FamilyName,
				Labels:     labels,
				Scopes:     scopes,
			}
		}
	}

	targetInfo := promCatalogueEntry{
		SeriesName: promexporter.TargetInfoMetricName,
		FamilyName: promexporter.TargetInfoMetricName,
		Labels: map[string]struct{}{
			"service_name":        {},
			"service_version":     {},
			"service_instance_id": {},
		},
		Scopes: map[telemetry.Scope]struct{}{telemetry.ScopeGlobal: {}},
	}
	seriesEntries[promexporter.TargetInfoMetricName] = targetInfo
	familyEntries[promexporter.TargetInfoMetricName] = targetInfo
	return seriesEntries, familyEntries
}

var (
	metricCallRe = regexp.MustCompile(`\b(hcp(?:2otel|_terraform)_[a-z0-9_]+)\s*(?:\{([^}]*)\})?`)
	labelMatchRe = regexp.MustCompile(`([a-zA-Z_][a-zA-Z0-9_]*)\s*(=~|!~|=|!=)\s*"([^"]*)"`)
)

func validatePromQLAgainstCatalogue(t *testing.T, contextName, expr string, entries map[string]promCatalogueEntry) []string {
	t.Helper()
	if strings.TrimSpace(expr) == "" {
		t.Errorf("%s: empty PromQL expression", contextName)
		return nil
	}
	if !balancedDelimiters(expr) {
		t.Errorf("%s: unbalanced parentheses/braces/brackets in PromQL: %s", contextName, expr)
	}

	matches := metricCallRe.FindAllStringSubmatch(expr, -1)
	if len(matches) == 0 && !isNumericLiteral(expr) {
		t.Errorf("%s: PromQL references no hcp2otel/hcp_terraform metric: %s", contextName, expr)
		return nil
	}

	var referenced []string
	for _, m := range matches {
		metricName := m[1]
		labelBlock := m[2]
		referenced = append(referenced, metricName)

		entry, ok := entries[metricName]
		if !ok {
			t.Errorf("%s: unknown or unemitted Prometheus metric %q in expr: %s", contextName, metricName, expr)
			continue
		}

		if metricName == promexporter.TargetInfoMetricName {
			continue
		}

		sawScope := false
		for _, lm := range labelMatchRe.FindAllStringSubmatch(labelBlock, -1) {
			lblKey, op, lblVal := lm[1], lm[2], lm[3]
			if _, valid := entry.Labels[lblKey]; !valid {
				t.Errorf("%s: metric %q does not emit label %q (expr: %s)", contextName, metricName, lblKey, expr)
			}
			if lblKey == "scope" {
				sawScope = true
				validateScopeMatcher(t, contextName, metricName, entry, op, lblVal)
			}
		}
		if !sawScope {
			t.Errorf("%s: metric %q must filter explicitly on `scope` to avoid double-counting rollups (expr: %s)", contextName, metricName, expr)
		}
	}
	return referenced
}

func validateScopeMatcher(t *testing.T, contextName, metricName string, entry promCatalogueEntry, op, val string) {
	t.Helper()
	if val == "$scope" {
		for _, want := range []telemetry.Scope{telemetry.ScopeOrganization, telemetry.ScopeProject, telemetry.ScopeWorkspace} {
			if _, ok := entry.Scopes[want]; !ok {
				t.Errorf("%s: metric %q uses scope=\"$scope\" but only allows scopes %v", contextName, metricName, entry.Inst.AllowedScopes)
				return
			}
		}
		return
	}
	if op == "=" {
		if _, ok := entry.Scopes[telemetry.Scope(val)]; !ok {
			t.Errorf("%s: metric %q filters scope=%q which is not in allowed scopes %v", contextName, metricName, val, entry.Inst.AllowedScopes)
		}
	}
}

func balancedDelimiters(s string) bool {
	var stack []rune
	inQuote := false
	escaped := false
	for _, r := range s {
		if inQuote {
			if escaped {
				escaped = false
				continue
			}
			if r == '\\' {
				escaped = true
				continue
			}
			if r == '"' {
				inQuote = false
			}
			continue
		}
		switch r {
		case '"':
			inQuote = true
		case '(', '{', '[':
			stack = append(stack, r)
		case ')', '}', ']':
			if len(stack) == 0 {
				return false
			}
			top := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			if (r == ')' && top != '(') || (r == '}' && top != '{') || (r == ']' && top != '[') {
				return false
			}
		}
	}
	return !inQuote && len(stack) == 0
}

func isNumericLiteral(s string) bool {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return false
	}
	dots := 0
	for i := 0; i < len(trimmed); i++ {
		c := trimmed[i]
		if c == '.' {
			dots++
			if dots > 1 {
				return false
			}
			continue
		}
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}

func TestObservability_GrafanaProvisioningAndDashboards(t *testing.T) {
	entries, _ := fullPrometheusCatalogue(t)

	// 1. Validate provisioning YAML files.
	dashProvRaw, err := os.ReadFile(filepath.Join("grafana", "provisioning", "dashboards", "dashboards.yaml"))
	if err != nil {
		t.Fatalf("read dashboards.yaml: %v", err)
	}
	var dashProv struct {
		APIVersion int `yaml:"apiVersion"`
		Providers  []struct {
			Name    string         `yaml:"name"`
			Type    string         `yaml:"type"`
			Options map[string]any `yaml:"options"`
			Folder  string         `yaml:"folder"`
		} `yaml:"providers"`
	}
	if err := yaml.Unmarshal(dashProvRaw, &dashProv); err != nil {
		t.Fatalf("parse dashboards.yaml: %v", err)
	}
	if dashProv.APIVersion != 1 || len(dashProv.Providers) == 0 {
		t.Fatalf("dashboards.yaml invalid: %+v", dashProv)
	}
	if dashProv.Providers[0].Type != "file" {
		t.Fatalf("dashboards.yaml provider type = %q, want file", dashProv.Providers[0].Type)
	}

	dsProvRaw, err := os.ReadFile(filepath.Join("grafana", "provisioning", "datasources", "datasources.yaml"))
	if err != nil {
		t.Fatalf("read datasources.yaml: %v", err)
	}
	var dsProv struct {
		APIVersion  int `yaml:"apiVersion"`
		Datasources []struct {
			Name string `yaml:"name"`
			Type string `yaml:"type"`
			UID  string `yaml:"uid"`
			URL  string `yaml:"url"`
		} `yaml:"datasources"`
	}
	if err := yaml.Unmarshal(dsProvRaw, &dsProv); err != nil {
		t.Fatalf("parse datasources.yaml: %v", err)
	}
	if dsProv.APIVersion != 1 {
		t.Fatalf("datasources.yaml apiVersion = %d, want 1", dsProv.APIVersion)
	}
	dsTypes := make(map[string]bool)
	for _, ds := range dsProv.Datasources {
		dsTypes[ds.Type] = true
		if ds.UID == "" || ds.URL == "" {
			t.Errorf("datasource %q missing uid or url", ds.Name)
		}
	}
	if !dsTypes["prometheus"] || !dsTypes["loki"] {
		t.Fatalf("datasources.yaml must provision both prometheus and loki, got %v", dsTypes)
	}

	// 2. Validate all 7 dashboards.
	expectedDashboards := []struct {
		file          string
		uid           string
		requireLogs   bool
		logFilterHint string
		requireAdmin  bool
	}{
		{file: "hcp2otel-overview.json", uid: "hcp2otel-overview", requireLogs: true, logFilterHint: "hcp_organization_id", requireAdmin: true},
		{file: "hcp2otel-runs.json", uid: "hcp2otel-runs", requireLogs: true, logFilterHint: "run_transition"},
		{file: "hcp2otel-drift.json", uid: "hcp2otel-drift", requireLogs: true, logFilterHint: "drift_detected"},
		{file: "hcp2otel-governance.json", uid: "hcp2otel-governance", requireLogs: true, logFilterHint: "policy"},
		{file: "hcp2otel-capacity.json", uid: "hcp2otel-capacity"},
		{file: "hcp2otel-expiry.json", uid: "hcp2otel-expiry"},
		{file: "hcp2otel-exporter-health.json", uid: "hcp2otel-exporter-health", requireAdmin: true},
	}

	type dashboardDoc struct {
		UID   string `json:"uid"`
		Title string `json:"title"`
		Links []struct {
			Title string `json:"title"`
			URL   string `json:"url"`
		} `json:"links"`
		Templating struct {
			List []struct {
				Name    string `json:"name"`
				Type    string `json:"type"`
				Current struct {
					Value any `json:"value"`
				} `json:"current"`
			} `json:"list"`
		} `json:"templating"`
		Panels []struct {
			ID         int    `json:"id"`
			Title      string `json:"title"`
			Type       string `json:"type"`
			Datasource *struct {
				Type string `json:"type"`
				UID  string `json:"uid"`
			} `json:"datasource"`
			GridPos struct {
				X int `json:"x"`
				Y int `json:"y"`
				W int `json:"w"`
				H int `json:"h"`
			} `json:"gridPos"`
			Targets []struct {
				RefID string `json:"refId"`
				Expr  string `json:"expr"`
			} `json:"targets"`
			Options struct {
				Content string `json:"content"`
			} `json:"options"`
			FieldConfig struct {
				Defaults struct {
					NoValue string `json:"noValue"`
				} `json:"defaults"`
			} `json:"fieldConfig"`
		} `json:"panels"`
	}

	for _, spec := range expectedDashboards {
		path := filepath.Join("grafana", "dashboards", spec.file)
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}

		// Ensure no private or non-loopback URLs/secrets exist.
		rawStr := string(raw)
		for _, forbidden := range []string{"app.terraform.io", "api.cloud.hashicorp.com", "Bearer ", "x-api-key"} {
			if strings.Contains(rawStr, forbidden) {
				t.Errorf("%s contains forbidden string %q", spec.file, forbidden)
			}
		}

		var doc dashboardDoc
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatalf("unmarshal %s: %v", spec.file, err)
		}
		if doc.UID != spec.uid || strings.TrimSpace(doc.Title) == "" || len(doc.Panels) == 0 {
			t.Fatalf("%s invalid metadata: uid=%q title=%q panels=%d", spec.file, doc.UID, doc.Title, len(doc.Panels))
		}

		vars := make(map[string]any)
		for _, v := range doc.Templating.List {
			vars[v.Name] = v.Current.Value
		}
		for _, reqVar := range []string{"datasource", "logs_datasource", "organization", "scope"} {
			if _, ok := vars[reqVar]; !ok {
				t.Errorf("%s missing template variable %q", spec.file, reqVar)
			}
		}
		if vars["scope"] != "organization" {
			t.Errorf("%s template variable scope default = %v, want %q", spec.file, vars["scope"], "organization")
		}

		hasLogsPanel := false
		hasAdminRef := false
		for _, lnk := range doc.Links {
			if strings.Contains(lnk.URL, "/admin") {
				hasAdminRef = true
			}
		}
		seenPanelIDs := make(map[int]bool)
		for _, p := range doc.Panels {
			if p.ID <= 0 || seenPanelIDs[p.ID] {
				t.Errorf("%s invalid or duplicate panel id %d", spec.file, p.ID)
			}
			seenPanelIDs[p.ID] = true
			if p.GridPos.X+p.GridPos.W > 24 || p.GridPos.W <= 0 || p.GridPos.H <= 0 {
				t.Errorf("%s panel %q invalid gridPos %+v", spec.file, p.Title, p.GridPos)
			}
			if strings.Contains(p.Options.Content, "/admin") {
				hasAdminRef = true
			}

			switch p.Type {
			case "row", "text":
				continue
			case "logs":
				hasLogsPanel = true
				if p.Datasource == nil || p.Datasource.UID != "${logs_datasource}" {
					t.Errorf("%s logs panel %q must bind datasource ${logs_datasource}", spec.file, p.Title)
				}
				if len(p.Targets) == 0 {
					t.Errorf("%s logs panel %q has no targets", spec.file, p.Title)
					continue
				}
				if got := vars["logs_selector"]; got != `service_name="hcp2otel"` {
					t.Errorf("%s logs_selector default = %v, want service_name=\"hcp2otel\"", spec.file, got)
				}
				for _, tgt := range p.Targets {
					if !strings.HasPrefix(tgt.Expr, "{${logs_selector:raw}}") {
						t.Errorf("%s logs panel %q must select streams with $logs_selector: %s", spec.file, p.Title, tgt.Expr)
					}
					if !strings.Contains(tgt.Expr, "hcp_organization_id") {
						t.Errorf("%s logs panel %q must filter by hcp_organization_id: %s", spec.file, p.Title, tgt.Expr)
					}
					if spec.logFilterHint != "" && !strings.Contains(tgt.Expr, spec.logFilterHint) {
						t.Errorf("%s logs panel %q missing expected log filter %q: %s", spec.file, p.Title, spec.logFilterHint, tgt.Expr)
					}
				}
			default:
				if p.Datasource == nil || p.Datasource.UID != "${datasource}" {
					t.Errorf("%s panel %q must bind datasource ${datasource}", spec.file, p.Title)
				}
				if len(p.Targets) == 0 {
					t.Errorf("%s panel %q has no PromQL targets", spec.file, p.Title)
				}
				for _, tgt := range p.Targets {
					validatePromQLAgainstCatalogue(t, spec.file+" / "+p.Title+" ("+tgt.RefID+")", tgt.Expr, entries)
					if strings.Contains(tgt.Expr, "hcp_terraform_") && strings.Contains(tgt.Expr, "vector(0)") {
						t.Errorf("%s panel %q must not fabricate 0 with vector(0) on domain metric %q; preserve No data when disabled/denied", spec.file, p.Title, tgt.Expr)
					}
				}
				if p.Type == "stat" && p.FieldConfig.Defaults.NoValue == "" {
					t.Errorf("%s stat panel %q must configure fieldConfig.defaults.noValue", spec.file, p.Title)
				}
			}
		}

		if spec.requireLogs && !hasLogsPanel {
			t.Errorf("%s must include at least one Loki/logs drill-down panel", spec.file)
		}
		if spec.requireAdmin && !hasAdminRef {
			t.Errorf("%s must include an /admin operational status reference/link", spec.file)
		}
	}
}

func TestObservability_PrometheusAlertRules(t *testing.T) {
	entries, _ := fullPrometheusCatalogue(t)

	rulesPath := filepath.Join("alerts", "hcp2otel-rules.yaml")
	raw, err := os.ReadFile(rulesPath)
	if err != nil {
		t.Fatalf("read %s: %v", rulesPath, err)
	}

	var ruleFile struct {
		Groups []struct {
			Name  string `yaml:"name"`
			Rules []struct {
				Record      string            `yaml:"record"`
				Alert       string            `yaml:"alert"`
				Expr        string            `yaml:"expr"`
				For         string            `yaml:"for"`
				Labels      map[string]string `yaml:"labels"`
				Annotations map[string]string `yaml:"annotations"`
			} `yaml:"rules"`
		} `yaml:"groups"`
	}
	if err := yaml.Unmarshal(raw, &ruleFile); err != nil {
		t.Fatalf("parse %s: %v", rulesPath, err)
	}

	requiredAlerts := map[string]bool{
		"Hcp2OtelCollectorUnhealthy":             false,
		"Hcp2OtelCollectorPartialCoverage":       false,
		"Hcp2OtelCollectorCapabilityUnavailable": false,
		"Hcp2OtelCollectionStale":                false,
		"Hcp2OtelExportDrops":                    false,
		"Hcp2OtelExportFailing":                  false,
		"Hcp2OtelOrganizationReadFailing":        false,
		"Hcp2OtelRunFailureRateHigh":             false,
		"Hcp2OtelRunErrorsBurst":                 false,
		"Hcp2OtelRunStuck":                       false,
		"Hcp2OtelAgentPoolSaturated":             false,
		"Hcp2OtelAgentPoolNoOnlineAgents":        false,
		"Hcp2OtelRunsQueuedHigh":                 false,
		"Hcp2OtelAssessmentsStale":               false,
		"Hcp2OtelAssessmentFailuresRising":       false,
		"Hcp2OtelWorkspaceDriftDetected":         false,
		"Hcp2OtelTokensExpiringSoon":             false,
		"Hcp2OtelTokensExpired":                  false,
	}
	domainAlerts := map[string]bool{
		"Hcp2OtelRunFailureRateHigh":       true,
		"Hcp2OtelRunErrorsBurst":           true,
		"Hcp2OtelRunStuck":                 true,
		"Hcp2OtelAgentPoolSaturated":       true,
		"Hcp2OtelAgentPoolNoOnlineAgents":  true,
		"Hcp2OtelRunsQueuedHigh":           true,
		"Hcp2OtelAssessmentsStale":         true,
		"Hcp2OtelAssessmentFailuresRising": true,
		"Hcp2OtelWorkspaceDriftDetected":   true,
		"Hcp2OtelTokensExpiringSoon":       true,
		"Hcp2OtelTokensExpired":            true,
	}

	alertCount := 0
	capacityAlertCount := 0
	for _, g := range ruleFile.Groups {
		for _, r := range g.Rules {
			name := r.Alert
			if name == "" {
				name = r.Record
			}
			validatePromQLAgainstCatalogue(t, g.Name+"/"+name, r.Expr, entries)

			if r.Alert != "" {
				alertCount++
				if g.Name == "hcp2otel.alerts.capacity" {
					capacityAlertCount++
				}
				if _, ok := requiredAlerts[r.Alert]; ok {
					requiredAlerts[r.Alert] = true
				}
				if r.Labels["severity"] == "" || r.Annotations["summary"] == "" || r.Annotations["description"] == "" {
					t.Errorf("alert %s missing severity label or summary/description annotations", r.Alert)
				}
				if domainAlerts[r.Alert] {
					if !strings.Contains(r.Expr, "hcp2otel_collection_status") || !strings.Contains(r.Expr, "hcp2otel_collection_age_seconds") {
						t.Errorf("domain alert %s must include collector status + age freshness guards", r.Alert)
					}
				}
				if r.Alert == "Hcp2OtelRunFailureRateHigh" && !strings.Contains(r.Expr, "hcp_terraform_run_completed_total") {
					t.Errorf("Hcp2OtelRunFailureRateHigh missing run sample guard")
				}
			}
		}
	}

	if alertCount != len(requiredAlerts) {
		t.Errorf("alert rule count = %d, want %d", alertCount, len(requiredAlerts))
	}
	if capacityAlertCount != 3 {
		t.Errorf("hcp2otel.alerts.capacity rule count = %d, want 3", capacityAlertCount)
	}
	for alertName, seen := range requiredAlerts {
		if !seen {
			t.Errorf("missing required alert %q in %s", alertName, rulesPath)
		}
	}

	// Verify promtool check rules & promtool test rules. Locally a missing promtool is only
	// logged; CI installs a pinned promtool, so there a missing one fails rather than hides the
	// alert tests.
	promtoolPath, lookErr := exec.LookPath("promtool")
	if lookErr != nil && os.Getenv("CI") != "" {
		t.Fatalf("promtool not on PATH while CI is set: %v", lookErr)
	}
	if lookErr != nil {
		t.Logf("promtool not on PATH; skipping promtool rule checks: %v", lookErr)
	} else {
		checkCmd := exec.Command(promtoolPath, "check", "rules", rulesPath)
		if out, err := checkCmd.CombinedOutput(); err != nil {
			t.Fatalf("promtool check rules failed: %v\n%s", err, string(out))
		}
		testPath := filepath.Join("alerts", "hcp2otel-rules-test.yaml")
		testCmd := exec.Command(promtoolPath, "test", "rules", testPath)
		if out, err := testCmd.CombinedOutput(); err != nil {
			t.Fatalf("promtool test rules failed: %v\n%s", err, string(out))
		}
	}
}

type obsInventoryProvider struct {
	mu    sync.Mutex
	snaps map[string]inventory.OrgInventory
}

func (p *obsInventoryProvider) Snapshot(orgName string) (inventory.OrgInventory, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	inv, ok := p.snaps[orgName]
	if !ok {
		return inventory.OrgInventory{}, false
	}
	return inv.Clone(), true
}

func TestObservability_AgentPoolZeroOnlinePrometheusContract(t *testing.T) {
	// Verify the offline promtool fixture suite defines assertions for the zero-online alert.
	rulesTestRaw, err := os.ReadFile(filepath.Join("alerts", "hcp2otel-rules-test.yaml"))
	if err != nil {
		t.Fatalf("read alerts/hcp2otel-rules-test.yaml: %v", err)
	}
	var rulesTestDoc struct {
		Tests []struct {
			AlertRuleTest []struct {
				AlertName string `yaml:"alertname"`
			} `yaml:"alert_rule_test"`
		} `yaml:"tests"`
	}
	if err := yaml.Unmarshal(rulesTestRaw, &rulesTestDoc); err != nil {
		t.Fatalf("parse alerts/hcp2otel-rules-test.yaml: %v", err)
	}
	sawNoOnlineTest := false
	for _, tc := range rulesTestDoc.Tests {
		for _, art := range tc.AlertRuleTest {
			if art.AlertName == "Hcp2OtelAgentPoolNoOnlineAgents" {
				sawNoOnlineTest = true
			}
		}
	}
	if !sawNoOnlineTest {
		t.Fatal("alerts/hcp2otel-rules-test.yaml missing alert_rule_test for Hcp2OtelAgentPoolNoOnlineAgents")
	}

	baseNow := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(baseNow)
	lastPing := baseNow.Add(-30 * time.Second).Format(time.RFC3339)

	var deniedPool atomicBool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.api+json")
		switch r.URL.Path {
		case "/api/v2/organizations/org-cap/agent-pools":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": []map[string]any{
					{"id": "apool-busy", "type": "agent-pools", "attributes": map[string]any{"name": "busy"}},
					{"id": "apool-empty", "type": "agent-pools", "attributes": map[string]any{"name": "empty"}},
					{"id": "apool-idle0", "type": "agent-pools", "attributes": map[string]any{"name": "idle0"}},
					{"id": "apool-denied", "type": "agent-pools", "attributes": map[string]any{"name": "denied"}},
				},
			})
		case "/api/v2/agent-pools/apool-busy/agents":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": []map[string]any{
					{
						"id":   "agent-busy-1",
						"type": "agents",
						"attributes": map[string]any{
							"name":         "busy-1",
							"status":       "busy",
							"last-ping-at": lastPing,
						},
					},
				},
			})
		case "/api/v2/agent-pools/apool-empty/agents", "/api/v2/agent-pools/apool-idle0/agents":
			_ = json.NewEncoder(w).Encode(map[string]any{"data": []any{}})
		case "/api/v2/agent-pools/apool-denied/agents":
			if deniedPool.get() {
				w.WriteHeader(http.StatusForbidden)
				_ = json.NewEncoder(w).Encode(map[string]any{"errors": []map[string]any{{"status": "403"}}})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"data": []any{}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cat, err := telemetry.DefaultCatalogue().WithExtra(agents.ExtraInstruments()...)
	if err != nil {
		t.Fatalf("WithExtra(agents): %v", err)
	}
	store, err := snapshot.NewStore(
		snapshot.WithCatalogue(cat),
		snapshot.WithClock(clk.Now),
	)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	inv := &obsInventoryProvider{
		snaps: map[string]inventory.OrgInventory{
			"org-cap": {
				OrganizationName: "org-cap",
				OrganizationID:   "org-cap-01",
				CollectedAt:      baseNow,
				Workspaces: map[string]inventory.WorkspaceRecord{
					"ws-busy":   {ID: "ws-busy", ExecutionMode: "agent", AgentPoolID: "apool-busy", CurrentRunStatus: "queued"},
					"ws-empty":  {ID: "ws-empty", ExecutionMode: "agent", AgentPoolID: "apool-empty", CurrentRunStatus: "queued"},
					"ws-idle0":  {ID: "ws-idle0", ExecutionMode: "agent", AgentPoolID: "apool-idle0", CurrentRunStatus: "applied"},
					"ws-denied": {ID: "ws-denied", ExecutionMode: "agent", AgentPoolID: "apool-denied", CurrentRunStatus: "queued"},
				},
			},
		},
	}

	coll, err := agents.NewCollector(agents.Config{
		Writer:    store,
		Catalogue: cat,
		Inventory: inv,
		Clock:     clk.Now,
	})
	if err != nil {
		t.Fatalf("agents.NewCollector: %v", err)
	}

	promColl, err := promexporter.NewCollector(store)
	if err != nil {
		t.Fatalf("promexporter.NewCollector: %v", err)
	}
	reg := prometheus.NewRegistry()
	if err := reg.Register(promColl); err != nil {
		t.Fatalf("prometheus Register: %v", err)
	}

	org := config.OrganizationConfig{Name: "org-cap", ID: "org-cap-01", APIURL: srv.URL}
	client, err := transport.NewClient(transport.ClientConfig{
		Origin:       srv.URL,
		Organization: org.EffectiveName(),
		Principal:    "obs-test",
		AuthScope:    transport.AuthScopeAPI,
		Token:        config.NewSecret("synthetic-obs-token"),
		Clock:        clk,
		Sleep:        clk.Sleep,
		Retry:        transport.RetryPolicy{MaxAttempts: 1, DisableRetryOn429: true},
	})
	if err != nil {
		t.Fatalf("transport.NewClient: %v", err)
	}

	gatherMap := func(t *testing.T) map[string]*dto.MetricFamily {
		t.Helper()
		mfs, err := reg.Gather()
		if err != nil {
			t.Fatalf("reg.Gather: %v", err)
		}
		out := make(map[string]*dto.MetricFamily, len(mfs))
		for _, mf := range mfs {
			out[mf.GetName()] = mf
		}
		return out
	}

	// Phase 1: healthy online busy agent + readable-empty + no-demand.
	if _, err := coll.Collect(context.Background(), org, client); err != nil {
		t.Fatalf("Collect phase 1: %v", err)
	}
	fams := gatherMap(t)
	assertPromPoolMetric(t, fams, "hcp_terraform_agent_pool_saturation_ratio", "org-cap-01", "apool-busy", 2.0)
	assertPromPoolMetricAbsent(t, fams, "hcp_terraform_agent_pool_saturation_ratio", "org-cap-01", "apool-empty")
	assertPromPoolMetric(t, fams, "hcp_terraform_agent_pool_queued_runs", "org-cap-01", "apool-empty", 1.0)
	assertPromPoolMetric(t, fams, "hcp_terraform_agent_pool_offline", "org-cap-01", "apool-empty", 0.0)
	if got := sumPromAgentCountsForPool(t, fams, "org-cap-01", "apool-empty"); got != 0 {
		t.Fatalf("apool-empty agent_count sum = %v, want 0", got)
	}
	assertPromPoolMetric(t, fams, "hcp_terraform_agent_pool_queued_runs", "org-cap-01", "apool-idle0", 0.0)

	// Phase 2: advance clock 6m so busy agent's last-ping-at goes stale while queued run remains.
	clk.Advance(6 * time.Minute)
	inv.mu.Lock()
	snap := inv.snaps["org-cap"]
	snap.CollectedAt = clk.Now()
	inv.snaps["org-cap"] = snap
	inv.mu.Unlock()
	if _, err := coll.Collect(context.Background(), org, client); err != nil {
		t.Fatalf("Collect phase 2: %v", err)
	}
	fams = gatherMap(t)
	assertPromPoolMetricAbsent(t, fams, "hcp_terraform_agent_pool_saturation_ratio", "org-cap-01", "apool-busy")
	assertPromPoolMetric(t, fams, "hcp_terraform_agent_pool_offline", "org-cap-01", "apool-busy", 1.0)
	assertPromPoolMetric(t, fams, "hcp_terraform_agent_pool_queued_runs", "org-cap-01", "apool-busy", 1.0)
	if got := sumPromAgentCountsForPool(t, fams, "org-cap-01", "apool-busy"); got != 1 {
		t.Fatalf("apool-busy stale agent_count sum = %v, want 1 (still in busy status bucket)", got)
	}

	// Phase 3: denied pool emits queued_runs=1 but omits agent_count, offline, and saturation, and marks partial coverage.
	deniedPool.set(true)
	if _, err := coll.Collect(context.Background(), org, client); err != nil {
		t.Fatalf("Collect phase 3: %v", err)
	}
	fams = gatherMap(t)
	assertPromPoolMetric(t, fams, "hcp_terraform_agent_pool_queued_runs", "org-cap-01", "apool-denied", 1.0)
	assertPromPoolMetricAbsent(t, fams, "hcp_terraform_agent_pool_offline", "org-cap-01", "apool-denied")
	assertPromPoolMetricAbsent(t, fams, "hcp_terraform_agent_pool_saturation_ratio", "org-cap-01", "apool-denied")
	if got := countPromPoolSeries(fams, "hcp_terraform_agent_count", "org-cap-01", "apool-denied"); got != 0 {
		t.Fatalf("apool-denied agent_count series = %d, want 0", got)
	}
	assertPromCollectionCoverage(t, fams, "org-cap-01", "agents", "partial", 1.0)
	assertPromCollectionCoverage(t, fams, "org-cap-01", "agents", "healthy", 0.0)
}

type atomicBool struct {
	mu sync.Mutex
	v  bool
}

func (b *atomicBool) set(v bool) {
	b.mu.Lock()
	b.v = v
	b.mu.Unlock()
}

func (b *atomicBool) get() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.v
}

func assertPromPoolMetric(t *testing.T, fams map[string]*dto.MetricFamily, family, orgID, pool string, want float64) {
	t.Helper()
	mf, ok := fams[family]
	if !ok {
		t.Fatalf("missing family %s", family)
	}
	for _, m := range mf.GetMetric() {
		if obsPromLabel(m, "scope") == "organization" && obsPromLabel(m, "hcp_organization_id") == orgID && obsPromLabel(m, "pool") == pool {
			got := m.GetGauge().GetValue()
			if got != want {
				t.Fatalf("%s{org=%s,pool=%s} = %v, want %v", family, orgID, pool, got, want)
			}
			return
		}
	}
	t.Fatalf("missing %s{org=%s,pool=%s}", family, orgID, pool)
}

func assertPromPoolMetricAbsent(t *testing.T, fams map[string]*dto.MetricFamily, family, orgID, pool string) {
	t.Helper()
	mf, ok := fams[family]
	if !ok {
		return
	}
	for _, m := range mf.GetMetric() {
		if obsPromLabel(m, "scope") == "organization" && obsPromLabel(m, "hcp_organization_id") == orgID && obsPromLabel(m, "pool") == pool {
			t.Fatalf("expected %s{org=%s,pool=%s} to be absent, got %v", family, orgID, pool, m.GetGauge().GetValue())
		}
	}
}

func sumPromAgentCountsForPool(t *testing.T, fams map[string]*dto.MetricFamily, orgID, pool string) float64 {
	t.Helper()
	mf, ok := fams["hcp_terraform_agent_count"]
	if !ok {
		t.Fatalf("missing hcp_terraform_agent_count")
	}
	var total float64
	count := 0
	for _, m := range mf.GetMetric() {
		if obsPromLabel(m, "scope") == "organization" && obsPromLabel(m, "hcp_organization_id") == orgID && obsPromLabel(m, "pool") == pool {
			total += m.GetGauge().GetValue()
			count++
		}
	}
	if count != len(telemetry.AgentStatuses) {
		t.Fatalf("hcp_terraform_agent_count{org=%s,pool=%s} emitted %d status series, want %d", orgID, pool, count, len(telemetry.AgentStatuses))
	}
	return total
}

func countPromPoolSeries(fams map[string]*dto.MetricFamily, family, orgID, pool string) int {
	mf, ok := fams[family]
	if !ok {
		return 0
	}
	count := 0
	for _, m := range mf.GetMetric() {
		if obsPromLabel(m, "scope") == "organization" && obsPromLabel(m, "hcp_organization_id") == orgID && obsPromLabel(m, "pool") == pool {
			count++
		}
	}
	return count
}

func assertPromCollectionCoverage(t *testing.T, fams map[string]*dto.MetricFamily, orgID, collector, coverage string, want float64) {
	t.Helper()
	mf, ok := fams["hcp2otel_collection_status"]
	if !ok {
		t.Fatalf("missing hcp2otel_collection_status")
	}
	for _, m := range mf.GetMetric() {
		if obsPromLabel(m, "scope") == "organization" &&
			obsPromLabel(m, "hcp_organization_id") == orgID &&
			obsPromLabel(m, "collector") == collector &&
			obsPromLabel(m, "coverage") == coverage {
			got := m.GetGauge().GetValue()
			if got != want {
				t.Fatalf("hcp2otel_collection_status{org=%s,collector=%s,coverage=%s} = %v, want %v", orgID, collector, coverage, got, want)
			}
			return
		}
	}
	t.Fatalf("missing hcp2otel_collection_status{org=%s,collector=%s,coverage=%s}", orgID, collector, coverage)
}

func TestObservability_DualExportPathAgreement(t *testing.T) {
	_, families := fullPrometheusCatalogue(t)

	const (
		tokExample = "CANARY_OBS_EXAMPLE_111"
		tokSandbox = "CANARY_OBS_SANDBOX_222"
	)

	_, ts, err := fixture.StartTestServer(fixture.Options{
		RequireAuth: true,
		ValidTokens: []string{tokExample, tokSandbox},
	})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	t.Cleanup(ts.Close)

	otlpRecv := newLocalOTLPReceiver(t)
	insecure := true
	otlpEnabled := true
	cfg := config.Config{
		Terraform: config.TerraformConfig{
			APIURL: ts.URL,
			Organizations: []config.OrganizationConfig{
				{
					Name:      "example-org",
					ID:        "org-example-01",
					Principal: "shared-reader",
					Token:     config.NewSecret(tokExample),
					Collectors: config.OrganizationCollectorsConfig{
						Tokens: true,
					},
				},
				{
					Name:      "sandbox-org",
					ID:        "org-sandbox-02",
					Principal: "shared-reader",
					Token:     config.NewSecret(tokSandbox),
				},
			},
		},
		OTLP: config.OTLPConfig{
			Enabled:  &otlpEnabled,
			Endpoint: otlpRecv.URL(),
			Protocol: "http/protobuf",
			Timeout:  config.Duration(3 * time.Second),
			TLS:      config.OTLPTLSConfig{Insecure: &insecure},
		},
		Prometheus: config.PrometheusConfig{
			Enabled: true,
			Listen:  config.DefaultPrometheusListen,
			Path:    config.DefaultPrometheusPath,
		},
		Scheduler: config.SchedulerConfig{
			RequestsPerSecond:         50,
			OrganizationRunsPerMinute: 120,
			Workers:                   4,
			InventoryInterval:         config.Duration(2 * time.Second),
			RunsInterval:              config.Duration(2 * time.Second),
			RunsInitialLookback:       config.Duration(10 * 365 * 24 * time.Hour),
			AssessmentsInterval:       config.Duration(2 * time.Second),
			AgentsInterval:            config.Duration(2 * time.Second),
			TokensInterval:            config.Duration(2 * time.Second),
		},
		Checkpoint: config.CheckpointConfig{Directory: t.TempDir()},
		Admin:      config.AdminConfig{Listen: config.DefaultAdminListen},
	}

	svc, err := app.New(cfg,
		app.WithVersion("0.1.0-obs-test"),
		app.WithAdminListen("127.0.0.1:0"),
		app.WithPrometheusListen("127.0.0.1:0"),
		app.WithSchedulerInitialJitter(scheduler.NoJitter),
		app.WithOTLPMetricsInterval(150*time.Millisecond),
		app.WithOutboxDrainInterval(100*time.Millisecond),
		app.WithOptionalCollectors(app.OptionalCollectors{
			Governance:         true,
			GovernanceInterval: 2 * time.Second,
		}),
	)
	if err != nil {
		t.Fatalf("app.New: %v", err)
	}
	if err := svc.Start(context.Background()); err != nil {
		t.Fatalf("svc.Start: %v", err)
	}
	defer func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := svc.Shutdown(shutCtx); err != nil {
			t.Errorf("svc.Shutdown: %v", err)
		}
	}()

	coreChecks := []struct {
		otlpName string
		promName string
		orgID    string
	}{
		{telemetry.MetricWorkspaceCount, "hcp_terraform_workspace_count", "org-example-01"},
		{telemetry.MetricResourceCount, "hcp_terraform_resource_count", "org-example-01"},
		{telemetry.MetricResourceAllCount, "hcp_terraform_resource_all_count", "org-example-01"},
		{telemetry.MetricRunActive, "hcp_terraform_run_active", "org-example-01"},
		{telemetry.MetricRunCompleted, "hcp_terraform_run_completed_total", "org-example-01"},
		{telemetry.MetricAssessmentCount, "hcp_terraform_assessment_count", "org-example-01"},
		{telemetry.MetricAgentCount, "hcp_terraform_agent_count", "org-example-01"},
		{telemetry.MetricTokenCount, "hcp_terraform_token_count", "org-example-01"},
		{telemetry.MetricCollectionStatus, "hcp2otel_collection_status", "org-example-01"},
	}

	// Wait for default collectors + tokens + governance + run transition logs to
	// publish to both Prometheus and OTLP before asserting dual-path agreement.
	deadline := time.Now().Add(8 * time.Second)
	ready := false
	for time.Now().Before(deadline) {
		fams := scrapePrometheus(t, svc.PrometheusURL())
		latest := otlpRecv.latestMetrics()
		_, hasGov := fams["hcp_terraform_governance_execution_count"]
		otlpDur, okDurO := sumOTLPHistogramCountOrgScope(latest, telemetry.MetricRunDuration, "org-example-01")
		promDur, okDurP := sumPromHistogramCountOrgScope(fams, "hcp_terraform_run_duration_seconds", "org-example-01")
		allCoreReady := true
		for _, tc := range coreChecks {
			if _, okO := sumOTLPMetricOrgScope(latest, tc.otlpName, tc.orgID); !okO {
				allCoreReady = false
				break
			}
			if _, okP := sumPromOrgScope(fams, tc.promName, tc.orgID); !okP {
				allCoreReady = false
				break
			}
		}
		if hasGov && okDurO && okDurP && otlpDur > 0 && promDur > 0 && allCoreReady && hasRunTransition(otlpRecv.allLogs()) {
			ready = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !ready {
		t.Fatalf("timed out waiting for dual-export Prometheus and OTLP metrics and logs")
	}

	promFams := scrapePrometheus(t, svc.PrometheusURL())
	otlpLatest := otlpRecv.latestMetrics()

	// Every Prometheus family emitted at /metrics must exist in our verified dashboard/alert catalogue.
	for famName := range promFams {
		if _, ok := families[famName]; !ok {
			t.Errorf("emitted Prometheus metric family %q missing from validated observability catalogue", famName)
		}
	}

	// Verify run duration histogram sample count agrees across OTLP and Prometheus.
	otlpDurCount, okDurO := sumOTLPHistogramCountOrgScope(otlpLatest, telemetry.MetricRunDuration, "org-example-01")
	promDurCount, okDurP := sumPromHistogramCountOrgScope(promFams, "hcp_terraform_run_duration_seconds", "org-example-01")
	if !okDurO || !okDurP || otlpDurCount == 0 || otlpDurCount != promDurCount {
		t.Errorf("run duration histogram count mismatch: otlp=(%d,%v) prom=(%d,%v)", otlpDurCount, okDurO, promDurCount, okDurP)
	}

	// Verify core dashboard families match exactly across Prometheus pull and OTLP push.
	for _, tc := range coreChecks {
		gotOTLP, okO := sumOTLPMetricOrgScope(otlpLatest, tc.otlpName, tc.orgID)
		gotProm, okP := sumPromOrgScope(promFams, tc.promName, tc.orgID)
		if !okO {
			t.Errorf("OTLP export missing %s for %s", tc.otlpName, tc.orgID)
		}
		if !okP {
			t.Errorf("Prometheus scrape missing %s for %s", tc.promName, tc.orgID)
		}
		if okO && okP && gotOTLP != gotProm {
			t.Errorf("dual-mode mismatch for %s / %s[%s]: otlp=%v prom=%v", tc.otlpName, tc.promName, tc.orgID, gotOTLP, gotProm)
		}
	}

	// Verify structured OTLP logs carry the exact attributes queried by Loki drill-down panels.
	logs := otlpRecv.allLogs()
	if len(logs) == 0 {
		t.Fatal("expected structured OTLP log records")
	}
	if !hasRunTransition(logs) {
		t.Error("expected at least one OTLP log with event_name=hcp.terraform.run.transition, hcp.organization.id, and action=run_transition")
	}
}

func hasRunTransition(logs []*logpb.LogRecord) bool {
	for _, lr := range logs {
		if lr.GetEventName() == "hcp.terraform.run.transition" && obsOTLPAttr(lr.Attributes, "hcp.organization.id") != "" && obsOTLPAttr(lr.Attributes, "action") == "run_transition" {
			return true
		}
	}
	return false
}

// --- Local OTLP receiver & Prometheus scrape helpers ---

type localOTLPReceiver struct {
	server         *httptest.Server
	mu             sync.Mutex
	metricRequests []*collectormetricspb.ExportMetricsServiceRequest
	logRequests    []*collectorlogspb.ExportLogsServiceRequest
}

func newLocalOTLPReceiver(t *testing.T) *localOTLPReceiver {
	t.Helper()
	r := &localOTLPReceiver{}
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/metrics", r.handleMetrics)
	mux.HandleFunc("/v1/logs", r.handleLogs)
	mux.HandleFunc("/v1/traces", r.handleTraces)
	r.server = httptest.NewServer(mux)
	t.Cleanup(r.server.Close)
	return r
}

func (r *localOTLPReceiver) URL() string { return r.server.URL }

func (r *localOTLPReceiver) readBody(req *http.Request) ([]byte, error) {
	var rd io.Reader = req.Body
	if strings.EqualFold(req.Header.Get("Content-Encoding"), "gzip") {
		gz, err := gzip.NewReader(req.Body)
		if err != nil {
			return nil, err
		}
		defer func() { _ = gz.Close() }()
		rd = gz
	}
	return io.ReadAll(rd)
}

func (r *localOTLPReceiver) handleMetrics(w http.ResponseWriter, req *http.Request) {
	body, err := r.readBody(req)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	var pb collectormetricspb.ExportMetricsServiceRequest
	if err := proto.Unmarshal(body, &pb); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	r.mu.Lock()
	r.metricRequests = append(r.metricRequests, &pb)
	r.mu.Unlock()
	raw, _ := proto.Marshal(&collectormetricspb.ExportMetricsServiceResponse{})
	w.Header().Set("Content-Type", "application/x-protobuf")
	_, _ = w.Write(raw)
}

func (r *localOTLPReceiver) handleLogs(w http.ResponseWriter, req *http.Request) {
	body, err := r.readBody(req)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	var pb collectorlogspb.ExportLogsServiceRequest
	if err := proto.Unmarshal(body, &pb); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	r.mu.Lock()
	r.logRequests = append(r.logRequests, &pb)
	r.mu.Unlock()
	raw, _ := proto.Marshal(&collectorlogspb.ExportLogsServiceResponse{})
	w.Header().Set("Content-Type", "application/x-protobuf")
	_, _ = w.Write(raw)
}

func (r *localOTLPReceiver) handleTraces(w http.ResponseWriter, req *http.Request) {
	_, _ = io.Copy(io.Discard, req.Body)
	raw, _ := proto.Marshal(&collectortracepb.ExportTraceServiceResponse{})
	w.Header().Set("Content-Type", "application/x-protobuf")
	_, _ = w.Write(raw)
}

func (r *localOTLPReceiver) latestMetrics() *collectormetricspb.ExportMetricsServiceRequest {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.metricRequests) == 0 {
		return nil
	}
	return r.metricRequests[len(r.metricRequests)-1]
}

func (r *localOTLPReceiver) allLogs() []*logpb.LogRecord {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []*logpb.LogRecord
	for _, req := range r.logRequests {
		for _, rl := range req.ResourceLogs {
			for _, sl := range rl.ScopeLogs {
				out = append(out, sl.LogRecords...)
			}
		}
	}
	return out
}

func scrapePrometheus(t *testing.T, url string) map[string]*dto.MetricFamily {
	t.Helper()
	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Get(url) //nolint:gosec // loopback test listener
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read %s: %v", url, err)
	}
	parser := expfmt.NewTextParser(model.LegacyValidation)
	fams, err := parser.TextToMetricFamilies(bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("parse prometheus exposition: %v", err)
	}
	return fams
}

func sumOTLPMetricOrgScope(req *collectormetricspb.ExportMetricsServiceRequest, metricName, orgID string) (float64, bool) {
	if req == nil {
		return 0, false
	}
	var total float64
	found := false
	for _, rm := range req.ResourceMetrics {
		for _, sm := range rm.ScopeMetrics {
			for _, m := range sm.Metrics {
				if m.GetName() != metricName {
					continue
				}
				var dps []*metricspb.NumberDataPoint
				switch data := m.Data.(type) {
				case *metricspb.Metric_Gauge:
					dps = data.Gauge.GetDataPoints()
				case *metricspb.Metric_Sum:
					dps = data.Sum.GetDataPoints()
				}
				for _, dp := range dps {
					if obsOTLPAttr(dp.Attributes, telemetry.AttrScope) != string(telemetry.ScopeOrganization) {
						continue
					}
					if obsOTLPAttr(dp.Attributes, telemetry.AttrOrganizationID) != orgID {
						continue
					}
					found = true
					switch v := dp.Value.(type) {
					case *metricspb.NumberDataPoint_AsDouble:
						total += v.AsDouble
					case *metricspb.NumberDataPoint_AsInt:
						total += float64(v.AsInt)
					}
				}
			}
		}
	}
	return total, found
}

func sumPromOrgScope(fams map[string]*dto.MetricFamily, familyName, orgID string) (float64, bool) {
	mf, ok := fams[familyName]
	if !ok {
		return 0, false
	}
	var total float64
	found := false
	for _, m := range mf.GetMetric() {
		if obsPromLabel(m, "scope") != string(telemetry.ScopeOrganization) {
			continue
		}
		if obsPromLabel(m, "hcp_organization_id") != orgID {
			continue
		}
		found = true
		switch mf.GetType() {
		case dto.MetricType_GAUGE:
			total += m.GetGauge().GetValue()
		case dto.MetricType_COUNTER:
			total += m.GetCounter().GetValue()
		}
	}
	return total, found
}

func obsOTLPAttr(attrs []*commonpb.KeyValue, key string) string {
	for _, kv := range attrs {
		if kv.GetKey() == key {
			return kv.GetValue().GetStringValue()
		}
	}
	return ""
}

func sumOTLPHistogramCountOrgScope(req *collectormetricspb.ExportMetricsServiceRequest, metricName, orgID string) (uint64, bool) {
	if req == nil {
		return 0, false
	}
	var total uint64
	found := false
	for _, rm := range req.ResourceMetrics {
		for _, sm := range rm.ScopeMetrics {
			for _, m := range sm.Metrics {
				if m.GetName() != metricName {
					continue
				}
				hist, ok := m.Data.(*metricspb.Metric_Histogram)
				if !ok {
					continue
				}
				for _, dp := range hist.Histogram.GetDataPoints() {
					if obsOTLPAttr(dp.Attributes, telemetry.AttrScope) != string(telemetry.ScopeOrganization) {
						continue
					}
					if obsOTLPAttr(dp.Attributes, telemetry.AttrOrganizationID) != orgID {
						continue
					}
					found = true
					total += dp.GetCount()
				}
			}
		}
	}
	return total, found
}

func sumPromHistogramCountOrgScope(fams map[string]*dto.MetricFamily, familyName, orgID string) (uint64, bool) {
	mf, ok := fams[familyName]
	if !ok {
		return 0, false
	}
	var total uint64
	found := false
	for _, m := range mf.GetMetric() {
		if obsPromLabel(m, "scope") != string(telemetry.ScopeOrganization) {
			continue
		}
		if obsPromLabel(m, "hcp_organization_id") != orgID {
			continue
		}
		if m.GetHistogram() == nil {
			continue
		}
		found = true
		total += m.GetHistogram().GetSampleCount()
	}
	return total, found
}

func obsPromLabel(m *dto.Metric, name string) string {
	for _, lp := range m.GetLabel() {
		if lp.GetName() == name {
			return lp.GetValue()
		}
	}
	return ""
}

// TestObservability_ExporterInstancesPanelCountsBothTargetInfoSeries pins the
// Active Exporter Instances query: the Prometheus path emits hcp2otel_target_info
// while the OTLP path lands as the standard target_info series, so the panel must
// read both and dedupe by service_instance_id so a dual deployment counts once.
func TestObservability_ExporterInstancesPanelCountsBothTargetInfoSeries(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("grafana", "dashboards", "hcp2otel-exporter-health.json"))
	if err != nil {
		t.Fatalf("read dashboard: %v", err)
	}
	var doc struct {
		Panels []struct {
			Title   string `json:"title"`
			Targets []struct {
				Expr string `json:"expr"`
			} `json:"targets"`
		} `json:"panels"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("unmarshal dashboard: %v", err)
	}
	const title = "Active Exporter Instances (target_info)"
	var exprs []string
	for _, p := range doc.Panels {
		if p.Title == title {
			for _, tgt := range p.Targets {
				exprs = append(exprs, tgt.Expr)
			}
		}
	}
	if len(exprs) != 1 {
		t.Fatalf("panel %q has %d targets, want 1", title, len(exprs))
	}
	want := `count(count by (service_instance_id) (target_info{service_name="${telemetry.DefaultServiceName}"} or ${promexporter.TargetInfoMetricName}{service_name="${telemetry.DefaultServiceName}"}))`
	want = strings.NewReplacer("${telemetry.DefaultServiceName}", telemetry.DefaultServiceName, "${promexporter.TargetInfoMetricName}", promexporter.TargetInfoMetricName).Replace(want)
	if exprs[0] != want {
		t.Fatalf("panel %q expr = %s, want %s", title, exprs[0], want)
	}
}

// TestObservability_NewFamilyPanels pins one panel per newer metric family so a
// dashboard edit cannot silently drop them. Each panel must query its family;
// the generic dashboard test checks the rest of the conventions.
func TestObservability_NewFamilyPanels(t *testing.T) {
	cases := []struct {
		file, title string
		want        []string
	}{
		{"hcp2otel-overview.json", "Idle Workspaces by Age Band", []string{"hcp_terraform_workspace_idle_count", "idle_band"}},
		{"hcp2otel-overview.json", "Worst Workspaces by Run Failures", []string{"hcp_terraform_workspace_run_failures", "hcp_terraform_workspace_policy_check_failures", "hcp_terraform_workspace_kpi_runs", "hcp_terraform_workspace_plan_duration_average_seconds", "hcp_terraform_workspace_apply_duration_average_seconds", "topk("}},
		{"hcp2otel-overview.json", "Unavailable Collectors (stable capability)", []string{"hcp2otel_collection_failure", "failure_class=\"unavailable\""}},
		{"hcp2otel-runs.json", "Oldest Active Run Age by Phase", []string{"hcp_terraform_run_active_oldest_age_seconds", "phase"}},
		{"hcp2otel-runs.json", "Run Creations by Source", []string{"hcp_terraform_run_created_total", "source"}},
		{"hcp2otel-governance.json", "Workspace Setting Posture", []string{"hcp_terraform_workspace_setting_count", "setting"}},
		{"hcp2otel-governance.json", "Run Task Posture", []string{"hcp_terraform_run_task_count", "enforcement"}},
		{"hcp2otel-governance.json", "Audit Events by Resource Type", []string{"hcp_terraform_audit_event_count_total", "resource_type"}},
		{"hcp2otel-governance.json", "Audit Events by Action", []string{"hcp_terraform_audit_event_count_total", "action"}},
		{"hcp2otel-expiry.json", "Organization Memberships by Status", []string{"hcp_terraform_organization_membership_count", "status"}},
		{"hcp2otel-expiry.json", "Project Team Access by Level", []string{"hcp_terraform_project_team_access_count", "access"}},
		{"hcp2otel-exporter-health.json", "Collector Failure Class", []string{"hcp2otel_collection_failure", "failure_class"}},
		{"hcp2otel-overview.json", "Terraform Versions in Use", []string{"hcp_terraform_workspace_terraform_version_count", "terraform_version_minor", "version_constraint", "scope=\"organization\""}},
		{"hcp2otel-overview.json", "Workspaces by Workflow", []string{"hcp_terraform_workspace_workflow_count", "workflow", "vcs_provider", "scope=\"organization\""}},
	}
	for _, tc := range cases {
		raw, err := os.ReadFile(filepath.Join("grafana", "dashboards", tc.file))
		if err != nil {
			t.Fatalf("read %s: %v", tc.file, err)
		}
		var doc struct {
			Panels []struct {
				Title       string `json:"title"`
				Description string `json:"description"`
				Targets     []struct {
					Expr string `json:"expr"`
				} `json:"targets"`
			} `json:"panels"`
		}
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatalf("unmarshal %s: %v", tc.file, err)
		}
		found := false
		for _, p := range doc.Panels {
			if p.Title != tc.title {
				continue
			}
			found = true
			if strings.TrimSpace(p.Description) == "" {
				t.Errorf("%s panel %q needs a description", tc.file, tc.title)
			}
			var all strings.Builder
			for _, tgt := range p.Targets {
				all.WriteString(tgt.Expr + "\n")
			}
			for _, w := range tc.want {
				if !strings.Contains(all.String(), w) {
					t.Errorf("%s panel %q missing %q in queries: %s", tc.file, tc.title, w, all.String())
				}
			}
		}
		if !found {
			t.Errorf("%s has no panel titled %q", tc.file, tc.title)
		}
	}
}

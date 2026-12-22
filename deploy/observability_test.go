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
	metricCallRe = regexp.MustCompile(`\b((?:hcp(?:2otel|_terraform)_|io_m7kni_exporter_collector_(?:last_success|duration|errors))[a-z0-9_]*)\s*(?:\{((?:[^}"]|"(?:[^"\\]|\\.)*")*)\})?`)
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
		t.Errorf("%s: PromQL references no metric of this exporter: %s", contextName, expr)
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
	if val == "$scope" || val == "${scope}" {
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

	// A v2 dashboard stores panels separately from the layout. Check references
	// as well as queries so an orphaned panel cannot satisfy a coverage check.
	d := readDashboard(t)
	vars := make(map[string]grafanaObject[variableSpec])
	for _, v := range d.Variables {
		name := v.Spec.Name
		if _, ok := vars[name]; ok || name == "" {
			t.Errorf("duplicate or empty variable %q", name)
		}
		vars[name] = v
		if v.Kind == "QueryVariable" {
			var q grafanaQuery
			if err := json.Unmarshal(v.Spec.Query, &q); err != nil {
				t.Fatalf("variable %q query: %v", name, err)
			}
			if q.Kind != "DataQuery" || q.Group != "prometheus" || q.Datasource.Name != "${datasource}" {
				t.Errorf("variable %q must query the selected Prometheus data source", name)
			}
			validatePromQLAgainstCatalogue(t, "variable "+name, q.Spec.Query, entries)
		}
	}
	for _, name := range []string{"datasource", "logs_datasource", "logs_selector", "organization", "scope", "project", "workspace_group", "module", "pool"} {
		if _, ok := vars[name]; !ok {
			t.Errorf("missing shared variable %q", name)
		}
	}
	for name, plugin := range map[string]string{"datasource": "prometheus", "logs_datasource": "loki"} {
		if v := vars[name]; v.Kind != "DatasourceVariable" || v.Spec.PluginID != plugin {
			t.Errorf("%s must be a %s data source selector", name, plugin)
		}
	}
	if got := vars["scope"].Spec.Current.Value; got != "organization" {
		t.Errorf("scope default = %v, want organization", got)
	}
	if got := vars["logs_selector"].Spec.Current.Value; got != `service_name="hcp2otel"` {
		t.Errorf("logs_selector default = %v, want service_name=\"hcp2otel\"", got)
	}
	hasAdmin := false
	for _, link := range d.Links {
		if strings.Contains(link.URL, "/admin") {
			hasAdmin = true
		}
	}

	wantTabs := []string{"Overview", "Health and drift", "Modules and versions", "Runs", "Governance", "Capacity", "Access and expiry", "Exporter"}
	if d.Layout.Kind != "TabsLayout" || len(d.Layout.Spec.Tabs) != len(wantTabs) || d.Preload {
		t.Fatalf("expected %d lazy tabs, got %s with %d tabs and preload=%v", len(wantTabs), d.Layout.Kind, len(d.Layout.Spec.Tabs), d.Preload)
	}
	placed := make(map[string]bool)
	ids := make(map[int]bool)
	var repeated, collapsed, linked bool
	for i, tab := range d.Layout.Spec.Tabs {
		title := tab.Spec.Title
		rows := tab.Spec.Layout
		if title != wantTabs[i] || tab.Kind != "TabsLayoutTab" || rows.Kind != "RowsLayout" || len(rows.Spec.Rows) == 0 {
			t.Fatalf("tab %d: expected %q with rows, got %q (%s, %s)", i, wantTabs[i], title, tab.Kind, rows.Kind)
		}
		var logQueries, metricQueries strings.Builder
		for j, row := range rows.Spec.Rows {
			grid := row.Spec.Layout.Spec
			if row.Kind != "RowsLayoutRow" || row.Spec.Layout.Kind != "AutoGridLayout" || len(grid.Items) == 0 ||
				grid.MaxColumnCount < 1 || grid.MaxColumnCount > 10 ||
				(grid.ColumnWidthMode == "custom" && grid.ColumnWidth <= 0) ||
				(grid.RowHeightMode == "custom" && grid.RowHeight <= 0) {
				t.Errorf("%s / row %d: invalid auto grid", title, j)
			}
			if j == 0 && row.Spec.Collapse {
				t.Errorf("%s hides its first row", title)
			}
			collapsed = collapsed || row.Spec.Collapse
			if repeat := row.Spec.Repeat; repeat != nil {
				if v, ok := vars[repeat.Value]; repeat.Mode != "variable" || !ok || !v.Spec.Multi {
					t.Errorf("%s / %s: invalid repeat variable %q", title, row.Spec.Title, repeat.Value)
				}
				repeated = true
			}
			for _, item := range grid.Items {
				ref := item.Spec.Element
				el, ok := d.Elements[ref.Name]
				if !ok || placed[ref.Name] || item.Kind != "AutoGridLayoutItem" || ref.Kind != "ElementReference" || el.Kind != "Panel" {
					t.Fatalf("%s / %s: invalid or duplicate panel reference %q", title, row.Spec.Title, ref.Name)
				}
				placed[ref.Name] = true
				p := el.Spec
				if p.ID <= 0 || ids[p.ID] || strings.TrimSpace(p.Title) == "" || strings.TrimSpace(p.Description) == "" {
					t.Errorf("%s: invalid panel metadata or duplicate id %d (%q)", title, p.ID, p.Title)
				}
				ids[p.ID] = true
				rule := item.Spec.ConditionalRendering
				if rule != nil && (rule.Kind != "ConditionalRenderingGroup" || rule.Spec.Visibility != "show" || len(rule.Spec.Items) != 1 || rule.Spec.Items[0].Kind != "ConditionalRenderingData" || !rule.Spec.Items[0].Spec.Value) {
					t.Errorf("%s: expected visibility when the panel has data", p.Title)
				}
				for _, expr := range p.expressions() {
					if rule == nil && (strings.Contains(expr, "hcp_terraform_audit_event_count_total") || strings.Contains(expr, "hcp_terraform_stack_count") || strings.Contains(expr, "hcp_terraform_cost_estimate_count")) {
						t.Errorf("%s: optional panel needs a visibility rule", p.Title)
					}
					if title == "Governance" && strings.Contains(expr, "hcp2otel_collection_status") && (!strings.Contains(expr, `coverage!="healthy"`) || !strings.Contains(expr, `io_m7kni_exporter_collector_name=~"audit|stacks|cost"`)) {
						t.Errorf("%s: collector failures must remain visible", p.Title)
					}
				}
				for _, link := range p.Links {
					if title == "Overview" && strings.Contains(link.URL, "dtab=") {
						linked = true
						if !strings.Contains(link.URL, "${__all_variables}") || !strings.Contains(link.URL, "${__from}") || !strings.Contains(link.URL, "${__to}") {
							t.Errorf("%s: tab link drops filters or time range", p.Title)
						}
					}
				}
				if strings.Contains(p.VizConfig.Spec.Options.Content, "/admin") {
					hasAdmin = true
				}
				validatePanelQueries(t, p, entries, &logQueries, &metricQueries)
			}
		}
		if title == "Health and drift" {
			// A quoted PromQL string would parse a user-entered \d as a string
			// escape before label_replace could interpret it as an RE2 pattern.
			const group = "${workspace_group:raw}"
			exprs := metricQueries.String()
			if n := strings.Count(exprs, "`"+group+"`"); n < 12 || n != strings.Count(exprs, group) {
				t.Errorf("workspace grouping must preserve regex escapes in all label_replace calls, got %d raw strings", n)
			}
		}
		for _, hint := range map[string][]string{
			"Overview":             {"hcp_organization_id"},
			"Health and drift":     {"drift_detected", "health_transition"},
			"Modules and versions": {"$module", "version_status", "outdated"},
			"Runs":                 {"run_transition"},
			"Governance":           {"policy"},
		}[title] {
			if !strings.Contains(logQueries.String(), hint) {
				t.Errorf("%s missing Loki drill-down for %q", title, hint)
			}
		}
		for _, hint := range map[string][]string{
			"Overview":             {"hcp2otel_collection_status", "hcp_terraform_workspace_count"},
			"Health and drift":     {"hcp_terraform_assessment_resource_count", "drifted", "undrifted", "hcp_terraform_project_info", "assessment_failed", "failed_checks", "hcp_terraform_workspace_info", "workspace_name", "workspace_group"},
			"Modules and versions": {"hcp_terraform_module_workspace_count", "hcp_terraform_module_latest_version_info", "module_version", "hcp_terraform_resource_all_count", "hcp_terraform_resource_count"},
			"Runs":                 {"hcp_terraform_run_completed_total", "hcp_terraform_run_duration_seconds_bucket", "hcp_terraform_run_active"},
			"Governance":           {"hcp_terraform_policy_count", "hcp_terraform_run_task_count", "hcp_terraform_audit_event_count_total", "hcp_terraform_stack_count", "hcp_terraform_cost_estimate_count", "hcp2otel_collection_status"},
			"Capacity":             {"hcp_terraform_agent_count", "hcp_terraform_agent_pool_saturation_ratio", "hcp_terraform_agent_pool_queued_runs"},
			"Access and expiry":    {"hcp_terraform_token_count", "hcp_terraform_team_count", "hcp_terraform_membership_count"},
			"Exporter":             {"hcp2otel_collection_status", "hcp2otel_collection_age_seconds", "hcp2otel_export_dropped_total", "hcp2otel_request_count_total"},
		}[title] {
			if !strings.Contains(metricQueries.String(), hint) {
				t.Errorf("%s missing metric query for %q", title, hint)
			}
		}
	}
	if len(placed) != len(d.Elements) {
		t.Errorf("%d panels have no layout reference", len(d.Elements)-len(placed))
	}
	if !repeated || !collapsed || !linked {
		t.Error("expected repeat rows, collapsed detail and links from the overview")
	}
	if !hasAdmin {
		t.Error("missing /admin operational status reference")
	}
}

// Decode the v2 fields used by these checks. Grafana is responsible for
// validating the full schema, including individual visualisation options.
type grafanaObject[S any] struct {
	Kind string
	Spec S
}

type variableSpec struct {
	Name, PluginID string
	Multi          bool
	Current        struct{ Value any }
	Query          json.RawMessage
}

type grafanaQuery struct {
	Kind, Group string
	Datasource  struct{ Name string }
	Spec        struct{ Expr, Query string }
}

type panelSpec struct {
	ID                 int
	Title, Description string
	Links              []struct{ URL string }
	Data               grafanaObject[struct {
		Queries []grafanaObject[struct {
			RefID  string
			Hidden bool
			Query  grafanaQuery
		}]
	}]
	VizConfig struct {
		Kind, Group string
		Spec        struct {
			Options     struct{ Content string }
			FieldConfig struct{ Defaults struct{ NoValue string } }
		}
	}
}

func (p panelSpec) expressions() []string {
	var exprs []string
	for _, q := range p.Data.Spec.Queries {
		exprs = append(exprs, q.Spec.Query.Spec.Expr)
	}
	return exprs
}

type dashboardSpec struct {
	Title     string
	Preload   bool
	Variables []grafanaObject[variableSpec]
	Links     []struct{ URL string }
	Elements  map[string]grafanaObject[panelSpec]
	Layout    grafanaObject[layoutSpec]
}

type layoutSpec struct {
	Tabs, Rows                             []grafanaObject[layoutGroup]
	MaxColumnCount, ColumnWidth, RowHeight int
	ColumnWidthMode, RowHeightMode         string
	Items                                  []grafanaObject[struct {
		Element              struct{ Kind, Name string }
		ConditionalRendering *grafanaObject[struct {
			Visibility string
			Items      []grafanaObject[struct{ Value bool }]
		}]
	}]
}

type layoutGroup struct {
	Title    string
	Collapse bool
	Repeat   *struct{ Mode, Value string }
	Layout   grafanaObject[layoutSpec]
}

func readDashboard(t *testing.T) dashboardSpec {
	t.Helper()
	files, err := filepath.Glob(filepath.Join("grafana", "dashboards", "*.json"))
	if err != nil || len(files) != 1 || filepath.Base(files[0]) != "hcp2otel.json" {
		t.Fatalf("expected exactly one hcp2otel.json dashboard, got %v (%v)", files, err)
	}
	raw, err := os.ReadFile(files[0])
	if err != nil {
		t.Fatal(err)
	}
	for _, forbidden := range []string{"app.terraform.io", "api.cloud.hashicorp.com", "Bearer ", "x-api-key", "__inputs"} {
		if bytes.Contains(raw, []byte(forbidden)) {
			t.Errorf("dashboard contains forbidden string %q", forbidden)
		}
	}
	var d struct {
		APIVersion, Kind string
		Metadata         struct{ Name string }
		Spec             dashboardSpec
	}
	if err := json.Unmarshal(raw, &d); err != nil {
		t.Fatal(err)
	}
	if d.APIVersion != "dashboard.grafana.app/v2" || d.Kind != "Dashboard" || d.Metadata.Name != "hcp2otel" || strings.TrimSpace(d.Spec.Title) == "" || len(d.Spec.Elements) == 0 {
		t.Fatalf("invalid v2 dashboard resource: %q %q %q (%q)", d.APIVersion, d.Kind, d.Metadata.Name, d.Spec.Title)
	}
	return d.Spec
}

var logOrgFilter = regexp.MustCompile(`\bhcp_organization_id\s*=~?\s*["\x60]\$(?:organization|\{organization(?::[a-z]+)?\})["\x60]`)

func validatePanelQueries(t *testing.T, p panelSpec, entries map[string]promCatalogueEntry, logs, metrics *strings.Builder) {
	t.Helper()
	v := p.VizConfig
	if v.Kind != "VizConfig" || v.Group == "" {
		t.Errorf("%q missing visualisation", p.Title)
	}
	if v.Group == "text" && len(p.Data.Spec.Queries) == 0 {
		return
	}
	if p.Data.Kind != "QueryGroup" || len(p.Data.Spec.Queries) == 0 {
		t.Errorf("%q has no query group or targets", p.Title)
	}
	if missing := strings.TrimSpace(v.Spec.FieldConfig.Defaults.NoValue); v.Group == "stat" && (missing == "" || missing == "0") {
		t.Errorf("%q needs an explicit missing value", p.Title)
	}
	refs := map[string]bool{}
	for _, tgt := range p.Data.Spec.Queries {
		ref, q := tgt.Spec.RefID, tgt.Spec.Query
		expr := q.Spec.Expr
		contextName := p.Title + " (" + ref + ")"
		if tgt.Kind != "PanelQuery" || q.Kind != "DataQuery" || ref == "" || refs[ref] || tgt.Spec.Hidden {
			t.Errorf("%s: hidden or invalid target, or duplicate query reference", contextName)
		}
		refs[ref] = true
		if q.Group == "loki" {
			if q.Datasource.Name != "${logs_datasource}" || !strings.HasPrefix(expr, "{${logs_selector:raw}}") || !logOrgFilter.MatchString(expr) || !balancedDelimiters(expr) {
				t.Errorf("%s: invalid Loki binding, selector or organisation filter: %s", contextName, expr)
			}
			logs.WriteString(expr + "\n")
			continue
		}
		if v.Group == "logs" || q.Group != "prometheus" || q.Datasource.Name != "${datasource}" {
			t.Errorf("%s: wrong data source for %q", contextName, v.Group)
		}
		validatePromQLAgainstCatalogue(t, contextName, expr, entries)
		if strings.Contains(expr, "hcp_terraform_") && strings.Contains(strings.Join(strings.Fields(expr), ""), "vector(0)") {
			t.Errorf("%s must preserve missing data when disabled or denied: %s", contextName, expr)
		}
		metrics.WriteString(expr + "\n")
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
			obsPromLabel(m, "io_m7kni_exporter_collector_name") == collector &&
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
	doc := readDashboard(t)
	const title = "Active Exporter Instances (target_info)"
	var exprs []string
	for _, el := range doc.Elements {
		if el.Spec.Title == title {
			exprs = append(exprs, el.Spec.expressions()...)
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
		title string
		want  []string
	}{
		{"Unhealthy workspaces by name", []string{"hcp_terraform_assessment_resource_count", "assessment_failed", "failed_checks", "drifted", "undrifted", "group_left(workspace_name)", "project_name"}},
		{"Latest 20 health changes", []string{"health_transition", "previous_result", "current_result", "$project"}},
		{"Workspaces on the latest stable release", []string{"hcp_terraform_module_adoption_count", `adoption="latest"`, "$project", "$module", " / sum by"}},
		{"Workspaces behind the latest", []string{"module_usage", "outdated", "$module", "$project"}},
		{"Idle Workspaces by Age Band", []string{"hcp_terraform_workspace_idle_count", "idle_band"}},
		{"Worst Workspaces by Run Failures", []string{"hcp_terraform_workspace_run_failures", "hcp_terraform_workspace_policy_check_failures", "hcp_terraform_workspace_kpi_runs", "hcp_terraform_workspace_plan_duration_average_seconds", "hcp_terraform_workspace_apply_duration_average_seconds", "topk("}},
		{"Unavailable Collectors (stable capability)", []string{"hcp2otel_collection_failure", "failure_class=\"unavailable\""}},
		{"Oldest Active Run Age by Phase", []string{"hcp_terraform_run_active_oldest_age_seconds", "phase"}},
		{"Run Creations by Source", []string{"hcp_terraform_run_created_total", "source"}},
		{"Workspace Setting Posture", []string{"hcp_terraform_workspace_setting_count", "setting"}},
		{"Run Task Posture", []string{"hcp_terraform_run_task_count", "enforcement"}},
		{"Audit Events by Resource Type", []string{"hcp_terraform_audit_event_count_total", "resource_type"}},
		{"Audit Events by Action", []string{"hcp_terraform_audit_event_count_total", "action"}},
		{"Organization Memberships by Status", []string{"hcp_terraform_organization_membership_count", "status"}},
		{"Project Team Access by Level", []string{"hcp_terraform_project_team_access_count", "access"}},
		{"Collector Failure Class", []string{"hcp2otel_collection_failure", "failure_class"}},
		{"Last Successful Collection Timestamp", []string{"io_m7kni_exporter_collector_last_success_timestamp_seconds"}},
		{"Collection Duration (95th percentile)", []string{"io_m7kni_exporter_collector_duration_seconds_bucket"}},
		{"Collection Errors in the Last Hour", []string{"io_m7kni_exporter_collector_errors_total", "error_type"}},
		{"Terraform Versions in Use", []string{"hcp_terraform_workspace_terraform_version_count", "terraform_version_minor", "version_constraint", "scope=\"organization\""}},
		{"Workspaces by Workflow", []string{"hcp_terraform_workspace_workflow_count", "workflow", "vcs_provider", "scope=\"organization\""}},
	}
	doc := readDashboard(t)
	for _, tc := range cases {
		found := false
		for _, el := range doc.Elements {
			p := el.Spec
			if p.Title != tc.title {
				continue
			}
			found = true
			if strings.TrimSpace(p.Description) == "" {
				t.Errorf("panel %q needs a description", tc.title)
			}
			all := strings.Join(p.expressions(), "\n")
			for _, w := range tc.want {
				if !strings.Contains(all, w) {
					t.Errorf("panel %q missing %q in queries: %s", tc.title, w, all)
				}
			}
		}
		if !found {
			t.Errorf("dashboard has no panel titled %q", tc.title)
		}
	}
}

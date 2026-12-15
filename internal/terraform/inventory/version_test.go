package inventory_test

import (
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/telemetry"
)

const (
	versionMetric  = "hcp.terraform.workspace.terraform_version.count"
	workflowMetric = "hcp.terraform.workspace.workflow.count"
)

func TestWorkspaceTerraformVersionAndWorkflowCounts(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	vcs := func(provider any) map[string]any { return map[string]any{"service-provider": provider} }
	mk := func(id, project, version string, repo any) syntheticWorkspace {
		extra := map[string]any{"terraform-version": version}
		if repo != nil {
			extra["vcs-repo"] = repo
		}
		return syntheticWorkspace{ID: id, ProjectID: project, ExecutionMode: "remote", Extra: extra}
	}
	ws := []syntheticWorkspace{
		mk("ws-v1", "prj-a", "1.17.2", vcs("github")),
		mk("ws-v2", "prj-a", "1.17.1", nil),
		mk("ws-v3", "prj-b", "~> 1.15", vcs("ado_services")),
		mk("ws-v4", "prj-b", "latest", vcs("some_new_host")),
		mk("ws-v5", "prj-b", "not-a-version", nil),
		// An empty list value falls back to the Explorer row (1.9.8 in the synthetic server).
		mk("ws-v6", "prj-b", "", nil),
	}
	obs := collectKPIs(t, ws, nil, start)

	type key struct {
		scope   telemetry.Scope
		project string
		a, b    string
	}
	gather := func(metric, ka, kb string) map[key]float64 {
		got := map[key]float64{}
		for _, o := range obs {
			if o.Instrument != metric {
				continue
			}
			if o.Scope == telemetry.ScopeWorkspace {
				t.Errorf("%s emitted at workspace scope", metric)
			}
			got[key{o.Scope, o.ProjectID, attrOf(o, ka), attrOf(o, kb)}] = o.Value
		}
		return got
	}
	org, prj := telemetry.ScopeOrganization, telemetry.ScopeProject
	compare := func(metric, ka, kb string, want map[key]float64) {
		t.Helper()
		got := gather(metric, ka, kb)
		if len(got) != len(want) {
			t.Errorf("%s series = %v, want %v", metric, got, want)
		}
		for k, v := range want {
			if got[k] != v {
				t.Errorf("%s %+v = %v, want %v", metric, k, got[k], v)
			}
		}
	}
	compare(versionMetric, "terraform_version_minor", "version_constraint", map[key]float64{
		{org, "", "1.17", "exact"}:             2,
		{org, "", "1.15", "constraint"}:        1,
		{org, "", "latest", "constraint"}:      1,
		{org, "", "unknown", "unknown"}:        1,
		{org, "", "1.9", "exact"}:              1,
		{prj, "prj-a", "1.17", "exact"}:        2,
		{prj, "prj-b", "1.15", "constraint"}:   1,
		{prj, "prj-b", "latest", "constraint"}: 1,
		{prj, "prj-b", "unknown", "unknown"}:   1,
		{prj, "prj-b", "1.9", "exact"}:         1,
	})
	compare(workflowMetric, "workflow", "vcs_provider", map[key]float64{
		{org, "", "vcs", "github"}:            1,
		{org, "", "vcs", "ado_services"}:      1,
		{org, "", "vcs", "other"}:             1,
		{org, "", "api_or_cli", "none"}:       3,
		{prj, "prj-a", "vcs", "github"}:       1,
		{prj, "prj-a", "api_or_cli", "none"}:  1,
		{prj, "prj-b", "vcs", "ado_services"}: 1,
		{prj, "prj-b", "vcs", "other"}:        1,
		{prj, "prj-b", "api_or_cli", "none"}:  2,
	})
}

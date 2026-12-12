package transport

import (
	"fmt"
	"net/url"
	"strings"

	"github.com/rknightion/hcp2otel/internal/telemetry"
)

// RouteMatch describes an approved read-only Terraform endpoint matched by path.
type RouteMatch struct {
	Scope         AuthScope
	PathTemplate  string
	RouteTemplate string
}

type approvedRoute struct {
	scope         AuthScope
	pathTemplate  string
	routeTemplate string
	segments      []string
}

var approvedRoutes = compileApprovedRoutes([]struct {
	scope         AuthScope
	pathTemplate  string
	routeTemplate string
}{
	// Core JSON:API & Explorer routes (AuthScopeAPI).
	{AuthScopeAPI, "/api/v2/organizations", telemetry.ValueUnknown},
	{AuthScopeAPI, "/api/v2/organizations/{organization_name}", telemetry.ValueUnknown},
	{AuthScopeAPI, "/api/v2/organizations/{organization_name}/projects", "organizations_projects"},
	{AuthScopeAPI, "/api/v2/projects/{project_id}", telemetry.ValueUnknown},
	{AuthScopeAPI, "/api/v2/organizations/{organization_name}/workspaces", "organizations_workspaces"},
	{AuthScopeAPI, "/api/v2/organizations/{organization_name}/workspaces/{workspace_name}", "organizations_workspaces"},
	{AuthScopeAPI, "/api/v2/workspaces/{workspace_id}", "organizations_workspaces"},
	{AuthScopeAPI, "/api/v2/organizations/{organization_name}/explorer", "explorer_workspaces"},
	{AuthScopeAPI, "/api/v2/workspaces/{workspace_id}/current-assessment-result", "assessment_result"},
	{AuthScopeAPI, "/api/v2/workspaces/{workspace_id}/assessment-results", "assessment_result"},
	{AuthScopeAPI, "/api/v2/assessment-results/{id}", "assessment_result"},
	{AuthScopeAPI, "/api/v2/organizations/{organization_name}/runs", "organizations_runs"},
	{AuthScopeAPI, "/api/v2/workspaces/{workspace_id}/runs", "workspace_runs"},
	{AuthScopeAPI, "/api/v2/runs/{run_id}", "run_detail"},
	{AuthScopeAPI, "/api/v2/organizations/{organization_name}/agent-pools", "agent_pools"},
	{AuthScopeAPI, "/api/v2/agent-pools/{agent_pool_id}", "agent_pools"},
	{AuthScopeAPI, "/api/v2/agent-pools/{agent_pool_id}/agents", "agents"},
	{AuthScopeAPI, "/api/v2/agents/{agent_id}", "agents"},
	{AuthScopeAPI, "/api/v2/organizations/{organization_name}/teams", telemetry.ValueUnknown},
	{AuthScopeAPI, "/api/v2/teams/{team_id}", telemetry.ValueUnknown},
	{AuthScopeAPI, "/api/v2/organizations/{organization_name}/team-tokens", "team_tokens"},
	{AuthScopeAPI, "/api/v2/organizations/{organization_name}/metrics-tokens", telemetry.ValueUnknown},
	{AuthScopeAPI, "/api/v2/organizations/{organization_name}/policies", "policy_checks"},
	{AuthScopeAPI, "/api/v2/policies/{policy_id}", "policy_checks"},
	{AuthScopeAPI, "/api/v2/runs/{run_id}/policy-checks", "policy_checks"},
	{AuthScopeAPI, "/api/v2/policy-checks/{id}", "policy_checks"},
	{AuthScopeAPI, "/api/v2/runs/{run_id}/tf-policy-evaluations", "policy_checks"},
	{AuthScopeAPI, "/api/v2/tf-policy-evaluations/{id}", "policy_checks"},
	{AuthScopeAPI, "/api/v2/cost-estimates/{id}", "cost_estimate"},
	{AuthScopeAPI, "/api/v2/plans/{id}", telemetry.ValueUnknown},
	{AuthScopeAPI, "/api/v2/runs/{id}/plan", telemetry.ValueUnknown},
	{AuthScopeAPI, "/api/v2/applies/{id}", telemetry.ValueUnknown},
	{AuthScopeAPI, "/api/v2/configuration-versions/{configuration_version_id}", telemetry.ValueUnknown},
	{AuthScopeAPI, "/api/v2/runs/{run_id}/configuration-version", telemetry.ValueUnknown},
	{AuthScopeAPI, "/api/v2/runs/{run_id}/task-stages", telemetry.ValueUnknown},
	{AuthScopeAPI, "/api/v2/task-stages/{task_stage_id}", telemetry.ValueUnknown},
	{AuthScopeAPI, "/api/v2/workspaces/{workspace_id}/current-state-version", telemetry.ValueUnknown},
	{AuthScopeAPI, "/api/v2/state-versions/{state_version_id}", telemetry.ValueUnknown},
	{AuthScopeAPI, "/api/v2/organizations/{organization_name}/stacks", telemetry.ValueUnknown},
	{AuthScopeAPI, "/api/v2/stacks/{stack_id}", telemetry.ValueUnknown},
	{AuthScopeAPI, "/api/v2/workspaces/{workspace_id}/notification-configurations", telemetry.ValueUnknown},
	{AuthScopeAPI, "/api/v2/projects/{project_id}/notification-configurations", telemetry.ValueUnknown},

	// Audit Trail API route (AuthScopeAudit only).
	{AuthScopeAudit, "/api/v2/organization/audit-trail", "audit_trail"},

	// HCP Native Metrics route (AuthScopeNativeMetrics only).
	{AuthScopeNativeMetrics, "/telemetry/hcpt/{organization_id}/metrics", "native_metrics"},
})

func compileApprovedRoutes(defs []struct {
	scope         AuthScope
	pathTemplate  string
	routeTemplate string
}) []approvedRoute {
	out := make([]approvedRoute, 0, len(defs))
	for _, d := range defs {
		out = append(out, approvedRoute{
			scope:         d.scope,
			pathTemplate:  d.pathTemplate,
			routeTemplate: d.routeTemplate,
			segments:      splitRoutePath(d.pathTemplate),
		})
	}
	return out
}

// MatchApprovedRoute verifies that rawPath is a clean, traversal-free path
// permitted for scope and returns its canonical PathTemplate and bounded
// telemetry RouteTemplate.
func MatchApprovedRoute(scope AuthScope, rawPath string) (RouteMatch, bool) {
	if !scope.IsValid() || rawPath == "" || !strings.HasPrefix(rawPath, "/") {
		return RouteMatch{}, false
	}
	if strings.ContainsAny(rawPath, "?#\\") {
		return RouteMatch{}, false
	}
	for i := range len(rawPath) {
		if rawPath[i] < 0x20 || rawPath[i] == 0x7f {
			return RouteMatch{}, false
		}
	}
	if strings.Contains(rawPath, "//") {
		return RouteMatch{}, false
	}
	segs := splitRoutePath(rawPath)
	if len(segs) == 0 {
		return RouteMatch{}, false
	}
	for _, seg := range segs {
		if seg == "" || seg == "." || seg == ".." {
			return RouteMatch{}, false
		}
		unescaped, err := url.PathUnescape(seg)
		if err != nil || unescaped == "" || unescaped == "." || unescaped == ".." ||
			strings.ContainsAny(unescaped, "/\\?#") {
			return RouteMatch{}, false
		}
	}

	for _, rt := range approvedRoutes {
		if rt.scope != scope || len(rt.segments) != len(segs) {
			continue
		}
		matched := true
		for i := range rt.segments {
			pattern := rt.segments[i]
			if strings.HasPrefix(pattern, "{") && strings.HasSuffix(pattern, "}") {
				continue
			}
			if pattern != segs[i] {
				matched = false
				break
			}
		}
		if matched {
			return RouteMatch{
				Scope:         rt.scope,
				PathTemplate:  rt.pathTemplate,
				RouteTemplate: rt.routeTemplate,
			}, true
		}
	}
	return RouteMatch{}, false
}

// EscapePathSegment validates and URL-escapes a single Terraform path segment
// such as an organisation name, workspace ID or run ID.
func EscapePathSegment(seg string) (string, error) {
	if seg == "" || seg == "." || seg == ".." {
		return "", fmt.Errorf("invalid path segment %q", seg)
	}
	if strings.ContainsAny(seg, "/\\?#") {
		return "", fmt.Errorf("path segment %q contains forbidden separator", seg)
	}
	for i := range len(seg) {
		if seg[i] < 0x20 || seg[i] == 0x7f {
			return "", fmt.Errorf("path segment contains control character")
		}
	}
	return url.PathEscape(seg), nil
}

func splitRoutePath(p string) []string {
	trimmed := strings.Trim(p, "/")
	if trimmed == "" {
		return nil
	}
	return strings.Split(trimmed, "/")
}

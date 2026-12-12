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
	scope           AuthScope
	pathTemplate    string
	routeTemplate   string
	segments        []string
	allowedIncludes map[string]struct{}
}

// Endpoint-specific allowlists of safe metadata-only JSON:API include relations
// (normalized with underscores). Sensitive or PII-bearing relations such as
// outputs, state_version_outputs, vars, variables, variable_sets,
// ingress_attributes, oauth_token, users, organization_memberships, created_by
// and locked_by are explicitly excluded.
var (
	workspaceSafeIncludes = []string{
		"organization",
		"project",
		"current_run",
		"latest_run",
		"current_state_version",
		"current_configuration_version",
		"current_assessment_result",
		"agent_pool",
		"current_run.plan",
		"current_run.apply",
		"current_run.cost_estimate",
		"current_run.configuration_version",
		"current_run.policy_checks",
		"current_run.task_stages",
		"latest_run.plan",
		"latest_run.apply",
		"latest_run.cost_estimate",
		"latest_run.configuration_version",
		"latest_run.policy_checks",
		"latest_run.task_stages",
	}
	runSafeIncludes = []string{
		"workspace",
		"workspace.project",
		"workspace.organization",
		"plan",
		"apply",
		"cost_estimate",
		"configuration_version",
		"policy_checks",
		"task_stages",
		"tf_policy_evaluations",
	}
	projectSafeIncludes    = []string{"organization"}
	agentPoolSafeIncludes  = []string{"organization", "agents"}
	agentSafeIncludes      = []string{"agent_pool"}
	assessmentSafeIncludes = []string{"workspace"}
	runChildSafeIncludes   = []string{"run"}
	taskStageSafeIncludes  = []string{"run", "task_results", "policy_evaluations"}
)

type approvedRouteDef struct {
	scope           AuthScope
	pathTemplate    string
	routeTemplate   string
	allowedIncludes []string
}

var approvedRoutes = compileApprovedRoutes([]approvedRouteDef{
	// Core JSON:API & Explorer routes (AuthScopeAPI).
	{AuthScopeAPI, "/api/v2/organizations", telemetry.ValueUnknown, nil},
	{AuthScopeAPI, "/api/v2/organizations/{organization_name}", telemetry.ValueUnknown, nil},
	{AuthScopeAPI, "/api/v2/organizations/{organization_name}/projects", "organizations_projects", projectSafeIncludes},
	{AuthScopeAPI, "/api/v2/projects/{project_id}", telemetry.ValueUnknown, projectSafeIncludes},
	{AuthScopeAPI, "/api/v2/organizations/{organization_name}/workspaces", "organizations_workspaces", workspaceSafeIncludes},
	{AuthScopeAPI, "/api/v2/organizations/{organization_name}/workspaces/{workspace_name}", "organizations_workspaces", workspaceSafeIncludes},
	{AuthScopeAPI, "/api/v2/workspaces/{workspace_id}", "organizations_workspaces", workspaceSafeIncludes},
	{AuthScopeAPI, "/api/v2/organizations/{organization_name}/explorer", "explorer_workspaces", nil},
	{AuthScopeAPI, "/api/v2/workspaces/{workspace_id}/current-assessment-result", "assessment_result", assessmentSafeIncludes},
	{AuthScopeAPI, "/api/v2/workspaces/{workspace_id}/assessment-results", "assessment_result", assessmentSafeIncludes},
	{AuthScopeAPI, "/api/v2/assessment-results/{id}", "assessment_result", assessmentSafeIncludes},
	{AuthScopeAPI, "/api/v2/organizations/{organization_name}/runs", "organizations_runs", runSafeIncludes},
	{AuthScopeAPI, "/api/v2/workspaces/{workspace_id}/runs", "workspace_runs", runSafeIncludes},
	{AuthScopeAPI, "/api/v2/runs/{run_id}", "run_detail", runSafeIncludes},
	{AuthScopeAPI, "/api/v2/organizations/{organization_name}/agent-pools", "agent_pools", agentPoolSafeIncludes},
	{AuthScopeAPI, "/api/v2/agent-pools/{agent_pool_id}", "agent_pools", agentPoolSafeIncludes},
	{AuthScopeAPI, "/api/v2/agent-pools/{agent_pool_id}/agents", "agents", agentSafeIncludes},
	{AuthScopeAPI, "/api/v2/agents/{agent_id}", "agents", agentSafeIncludes},
	{AuthScopeAPI, "/api/v2/organizations/{organization_name}/teams", telemetry.ValueUnknown, nil},
	{AuthScopeAPI, "/api/v2/teams/{team_id}", telemetry.ValueUnknown, nil},
	{AuthScopeAPI, "/api/v2/organizations/{organization_name}/team-tokens", "team_tokens", nil},
	{AuthScopeAPI, "/api/v2/organizations/{organization_name}/metrics-tokens", telemetry.ValueUnknown, nil},
	{AuthScopeAPI, "/api/v2/organizations/{organization_name}/policies", "policy_checks", nil},
	{AuthScopeAPI, "/api/v2/organizations/{organization_name}/policy-sets", "policy_checks", nil},
	{AuthScopeAPI, "/api/v2/policies/{policy_id}", "policy_checks", nil},
	{AuthScopeAPI, "/api/v2/runs/{run_id}/policy-checks", "policy_checks", runChildSafeIncludes},
	{AuthScopeAPI, "/api/v2/policy-checks/{id}", "policy_checks", runChildSafeIncludes},
	{AuthScopeAPI, "/api/v2/runs/{run_id}/tf-policy-evaluations", "policy_checks", runChildSafeIncludes},
	{AuthScopeAPI, "/api/v2/tf-policy-evaluations/{id}", "policy_checks", runChildSafeIncludes},
	{AuthScopeAPI, "/api/v2/task-stages/{task_stage_id}/policy-evaluations", "policy_checks", nil},
	{AuthScopeAPI, "/api/v2/policy-evaluations/{policy_evaluation_id}", "policy_checks", nil},
	{AuthScopeAPI, "/api/v2/cost-estimates/{id}", "cost_estimate", nil},
	{AuthScopeAPI, "/api/v2/plans/{id}", telemetry.ValueUnknown, nil},
	{AuthScopeAPI, "/api/v2/runs/{id}/plan", telemetry.ValueUnknown, nil},
	{AuthScopeAPI, "/api/v2/applies/{id}", telemetry.ValueUnknown, nil},
	{AuthScopeAPI, "/api/v2/configuration-versions/{configuration_version_id}", telemetry.ValueUnknown, nil},
	{AuthScopeAPI, "/api/v2/runs/{run_id}/configuration-version", telemetry.ValueUnknown, nil},
	{AuthScopeAPI, "/api/v2/runs/{run_id}/task-stages", telemetry.ValueUnknown, taskStageSafeIncludes},
	{AuthScopeAPI, "/api/v2/task-stages/{task_stage_id}", telemetry.ValueUnknown, taskStageSafeIncludes},
	{AuthScopeAPI, "/api/v2/task-results/{task_result_id}", telemetry.ValueUnknown, nil},
	{AuthScopeAPI, "/api/v2/workspaces/{workspace_id}/current-state-version", telemetry.ValueUnknown, nil},
	{AuthScopeAPI, "/api/v2/state-versions/{state_version_id}", telemetry.ValueUnknown, nil},
	{AuthScopeAPI, "/api/v2/organizations/{organization_name}/stacks", telemetry.ValueUnknown, nil},
	{AuthScopeAPI, "/api/v2/stacks/{stack_id}", telemetry.ValueUnknown, nil},
	{AuthScopeAPI, "/api/v2/stacks/{stack_id}/stack-configurations", telemetry.ValueUnknown, nil},
	{AuthScopeAPI, "/api/v2/stack-configurations/{stack_configuration_id}/stack-deployment-groups", telemetry.ValueUnknown, nil},
	{AuthScopeAPI, "/api/v2/stack-deployment-groups/{stack_deployment_group_id}/stack-deployment-runs", telemetry.ValueUnknown, nil},
	{AuthScopeAPI, "/api/v2/stack-deployment-runs/{stack_deployment_run_id}/stack-deployment-steps", telemetry.ValueUnknown, nil},
	{AuthScopeAPI, "/api/v2/organizations/{organization_name}/registry-modules", telemetry.ValueUnknown, nil},
	{AuthScopeAPI, "/api/v2/organizations/{organization_name}/registry-providers", telemetry.ValueUnknown, nil},
	{AuthScopeAPI, "/api/v2/workspaces/{workspace_id}/notification-configurations", telemetry.ValueUnknown, nil},
	{AuthScopeAPI, "/api/v2/projects/{project_id}/notification-configurations", telemetry.ValueUnknown, nil},
	{AuthScopeAPI, "/api/v2/workspaces/{workspace_id}/run-triggers", telemetry.ValueUnknown, nil},
	{AuthScopeAPI, "/api/v2/organizations/{organization_name}/varsets", telemetry.ValueUnknown, nil},

	// Follow-up read-only metadata routes (#44, #45, #46, #47; AuthScopeAPI).
	{AuthScopeAPI, "/api/v2/organizations/{organization_name}/feature-sets", telemetry.ValueUnknown, nil},
	{AuthScopeAPI, "/api/v2/subscriptions/{id}", telemetry.ValueUnknown, nil},
	{AuthScopeAPI, "/api/v2/organizations/{organization_name}/vcs-events", telemetry.ValueUnknown, nil},
	{AuthScopeAPI, "/api/v2/organizations/{organization_name}/oauth-clients", telemetry.ValueUnknown, nil},
	{AuthScopeAPI, "/api/v2/organizations/{organization_name}/github-app-installations", telemetry.ValueUnknown, nil},
	{AuthScopeAPI, "/api/v2/policy-evaluations/{policy_evaluation_id}/policy-set-outcomes", "policy_checks", nil},
	{AuthScopeAPI, "/api/v2/policy-set-outcomes/{policy_set_outcome_id}", "policy_checks", nil},
	{AuthScopeAPI, "/api/v2/tf-policy-evaluations/{tf_policy_evaluation_id}/tf-policy-set-outcomes", "policy_checks", nil},
	{AuthScopeAPI, "/api/v2/tf-policy-set-outcomes/{id}", "policy_checks", nil},
	{AuthScopeAPI, "/api/v2/task-results/{task_result_id}/outcomes", telemetry.ValueUnknown, nil},
	{AuthScopeAPI, "/api/v2/organizations/{organization_name}/token-ttl-policies", "team_tokens", nil},
	{AuthScopeAPI, "/api/v2/organizations/{organization_name}/authentication-token", "team_tokens", nil},
	{AuthScopeAPI, "/api/v2/agent-pools/{agent_pool_id}/authentication-tokens", "team_tokens", nil},
	{AuthScopeAPI, "/api/v2/stacks/{stack_id}/stack-deployments", telemetry.ValueUnknown, nil},
	{AuthScopeAPI, "/api/v2/stacks/{stack_id}/stack-deployments/{deployment}/stack-deployment-runs", telemetry.ValueUnknown, nil},
	{AuthScopeAPI, "/api/v2/organizations/{organization_name}/recoverable-items", telemetry.ValueUnknown, nil},
	{AuthScopeAPI, "/api/v2/workspace-transfers", telemetry.ValueUnknown, nil},
	{AuthScopeAPI, "/api/v2/organizations/{organization_name}/hyok-configurations", telemetry.ValueUnknown, nil},
	{AuthScopeAPI, "/api/v2/hyok-configurations/{hyok_configuration_id}/hyok-customer-key-versions", telemetry.ValueUnknown, nil},

	// Audit Trail API route (AuthScopeAudit only).
	{AuthScopeAudit, "/api/v2/organization/audit-trail", "audit_trail", nil},

	// HCP Native Metrics route (AuthScopeNativeMetrics only).
	{AuthScopeNativeMetrics, "/telemetry/hcpt/{organization_id}/metrics", "native_metrics", nil},
})

func compileApprovedRoutes(defs []approvedRouteDef) []approvedRoute {
	out := make([]approvedRoute, 0, len(defs))
	for _, d := range defs {
		var inc map[string]struct{}
		if len(d.allowedIncludes) > 0 {
			inc = make(map[string]struct{}, len(d.allowedIncludes))
			for _, rel := range d.allowedIncludes {
				inc[normalizeIncludeRelation(rel)] = struct{}{}
			}
		}
		out = append(out, approvedRoute{
			scope:           d.scope,
			pathTemplate:    d.pathTemplate,
			routeTemplate:   d.routeTemplate,
			segments:        splitRoutePath(d.pathTemplate),
			allowedIncludes: inc,
		})
	}
	return out
}

// ValidateApprovedQuery rejects malformed query strings (including semicolon
// separators) and enforces endpoint-specific safe metadata allowlists on every
// include parameter (including nested dotted relations).
func ValidateApprovedQuery(scope AuthScope, pathTemplate, rawQuery string) error {
	if rawQuery == "" {
		return nil
	}
	values, err := url.ParseQuery(rawQuery)
	if err != nil {
		return fmt.Errorf("malformed query string: %w", err)
	}

	var allowed map[string]struct{}
	found := false
	for _, rt := range approvedRoutes {
		if rt.scope == scope && rt.pathTemplate == pathTemplate {
			allowed = rt.allowedIncludes
			found = true
			break
		}
	}
	if !found {
		return fmt.Errorf("unapproved route %q for auth scope %q", pathTemplate, scope)
	}

	for key, vals := range values {
		lowerKey := strings.ToLower(key)
		if lowerKey != "include" && !strings.HasPrefix(lowerKey, "include[") {
			continue
		}
		if key != "include" {
			return fmt.Errorf("non-canonical include query parameter %q rejected", key)
		}
		for _, rawVal := range vals {
			if rawVal == "" {
				return fmt.Errorf("empty include parameter rejected for %s", pathTemplate)
			}
			for part := range strings.SplitSeq(rawVal, ",") {
				if err := validateIncludeRelation(pathTemplate, part, allowed); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func validateIncludeRelation(pathTemplate, raw string, allowed map[string]struct{}) error {
	if raw == "" || strings.TrimSpace(raw) != raw {
		return fmt.Errorf("empty or padded include relation rejected for %s", pathTemplate)
	}
	for i := range len(raw) {
		c := raw[i]
		valid := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
			(c >= '0' && c <= '9') || c == '_' || c == '-' || c == '.'
		if !valid {
			return fmt.Errorf("invalid character in include relation %q", raw)
		}
	}
	for seg := range strings.SplitSeq(raw, ".") {
		if seg == "" {
			return fmt.Errorf("malformed nested include relation %q", raw)
		}
	}
	normalized := normalizeIncludeRelation(raw)
	if _, ok := allowed[normalized]; !ok {
		return fmt.Errorf("include relation %q is not approved for %s", raw, pathTemplate)
	}
	return nil
}

func normalizeIncludeRelation(rel string) string {
	return strings.ReplaceAll(strings.ToLower(rel), "-", "_")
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

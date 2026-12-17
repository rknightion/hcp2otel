package fixture

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
)

// Resource represents a JSON:API resource object served by the fixture server.
type Resource struct {
	ID            string         `json:"id"`
	Type          string         `json:"type"`
	Attributes    map[string]any `json:"attributes"`
	Relationships map[string]any `json:"relationships,omitempty"`
	Links         map[string]any `json:"links,omitempty"`
}

// AuditEvent represents one /api/v2/organization/audit-trail event entry.
type AuditEvent struct {
	ID        string         `json:"id"`
	Version   string         `json:"version"`
	Type      string         `json:"type"`
	Timestamp string         `json:"timestamp"`
	Auth      map[string]any `json:"auth"`
	Request   map[string]any `json:"request"`
	Resource  map[string]any `json:"resource"`
}

type fixtureDataset struct {
	organizations              []Resource
	projects                   []Resource
	workspaces                 []Resource
	runs                       []Resource
	assessmentResults          []Resource
	agentPools                 []Resource
	agents                     []Resource
	teams                      []Resource
	teamTokens                 []Resource
	organizationMemberships    []Resource
	runTasks                   []Resource
	metricsTokens              []Resource
	policies                   []Resource
	policyChecks               []Resource
	tfPolicyEvaluations        []Resource
	costEstimates              []Resource
	plans                      []Resource
	applies                    []Resource
	configurationVersions      []Resource
	taskStages                 []Resource
	stateVersions              []Resource
	stacks                     []Resource
	notificationConfigurations []Resource
	explorerWorkspaces         []Resource
	explorerModules            []Resource
	registryModules            []Resource
	auditEvents                []AuditEvent
	nativeMetricsText          string
	byTypeAndID                map[string]map[string]Resource
}

func loadDataset() (*fixtureDataset, error) {
	ds := &fixtureDataset{
		byTypeAndID: make(map[string]map[string]Resource),
	}

	loaders := []struct {
		path string
		dst  *[]Resource
	}{
		{"testdata/jsonapi/organizations.json", &ds.organizations},
		{"testdata/jsonapi/projects.json", &ds.projects},
		{"testdata/jsonapi/workspaces.json", &ds.workspaces},
		{"testdata/jsonapi/runs.json", &ds.runs},
		{"testdata/jsonapi/assessment_results.json", &ds.assessmentResults},
		{"testdata/jsonapi/agent_pools.json", &ds.agentPools},
		{"testdata/jsonapi/agents.json", &ds.agents},
		{"testdata/jsonapi/teams.json", &ds.teams},
		{"testdata/jsonapi/team_tokens.json", &ds.teamTokens},
		{"testdata/jsonapi/organization_memberships.json", &ds.organizationMemberships},
		{"testdata/jsonapi/run_tasks.json", &ds.runTasks},
		{"testdata/jsonapi/metrics_tokens.json", &ds.metricsTokens},
		{"testdata/jsonapi/policies.json", &ds.policies},
		{"testdata/jsonapi/policy_checks.json", &ds.policyChecks},
		{"testdata/jsonapi/tf_policy_evaluations.json", &ds.tfPolicyEvaluations},
		{"testdata/jsonapi/cost_estimates.json", &ds.costEstimates},
		{"testdata/jsonapi/plans.json", &ds.plans},
		{"testdata/jsonapi/applies.json", &ds.applies},
		{"testdata/jsonapi/configuration_versions.json", &ds.configurationVersions},
		{"testdata/jsonapi/task_stages.json", &ds.taskStages},
		{"testdata/jsonapi/state_versions.json", &ds.stateVersions},
		{"testdata/jsonapi/stacks.json", &ds.stacks},
		{"testdata/jsonapi/notification_configurations.json", &ds.notificationConfigurations},
		{"testdata/explorer/workspaces.json", &ds.explorerWorkspaces},
		{"testdata/explorer/modules.json", &ds.explorerModules},
		{"testdata/jsonapi/registry_modules.json", &ds.registryModules},
	}

	for _, l := range loaders {
		if err := loadJSONFile(l.path, l.dst); err != nil {
			return nil, err
		}
		for _, res := range *l.dst {
			if ds.byTypeAndID[res.Type] == nil {
				ds.byTypeAndID[res.Type] = make(map[string]Resource)
			}
			ds.byTypeAndID[res.Type][res.ID] = res
		}
	}

	if err := loadJSONFile("testdata/audit/audit_trail.json", &ds.auditEvents); err != nil {
		return nil, err
	}

	metricsBytes, err := testdataFS.ReadFile("testdata/metrics/native_metrics.txt")
	if err != nil {
		return nil, fmt.Errorf("read native metrics fixture: %w", err)
	}
	ds.nativeMetricsText = string(metricsBytes)

	return ds, nil
}

func loadJSONFile(path string, dst any) error {
	raw, err := testdataFS.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read %s: %w", path, err)
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		return fmt.Errorf("decode %s: %w", path, err)
	}
	return nil
}

func (ds *fixtureDataset) findByID(items []Resource, id string) (Resource, bool) {
	for _, it := range items {
		if it.ID == id {
			return it, true
		}
	}
	return Resource{}, false
}

func (ds *fixtureDataset) filterByRel(items []Resource, relName, targetID string) []Resource {
	var out []Resource
	for _, it := range items {
		if relID(it, relName) == targetID {
			out = append(out, it)
		}
	}
	return out
}

func relID(res Resource, relName string) string {
	if res.Relationships == nil {
		return ""
	}
	rel, ok := res.Relationships[relName].(map[string]any)
	if !ok {
		return ""
	}
	data, ok := rel["data"].(map[string]any)
	if !ok {
		return ""
	}
	id, _ := data["id"].(string)
	return id
}

func attrString(res Resource, key string) string {
	if res.Attributes == nil {
		return ""
	}
	v, _ := res.Attributes[key].(string)
	return v
}

func cloneResource(r Resource) Resource {
	return Resource{
		ID:            r.ID,
		Type:          r.Type,
		Attributes:    cloneMap(r.Attributes),
		Relationships: cloneMap(r.Relationships),
		Links:         cloneMap(r.Links),
	}
}

func cloneMap(in map[string]any) map[string]any {
	if in == nil {
		return nil
	}
	out := make(map[string]any, len(in))
	for k, v := range in {
		out[k] = cloneValue(v)
	}
	return out
}

func cloneValue(v any) any {
	switch tv := v.(type) {
	case map[string]any:
		return cloneMap(tv)
	case []any:
		cp := make([]any, len(tv))
		for i := range tv {
			cp[i] = cloneValue(tv[i])
		}
		return cp
	default:
		return v
	}
}

var optionalAttributesByType = map[string][]string{
	"workspaces":            {"description", "last-assessment-result-at", "locked-reason", "resource-count"},
	"runs":                  {"status-timestamps", "message", "canceled-at"},
	"assessment-results":    {"error-message", "resources-drifted", "resources-undrifted"},
	"agents":                {"ip-address", "last-ping-at"},
	"authentication-tokens": {"expired-at", "last-used-at", "description"},
	"cost-estimates":        {"prior-monthly-cost", "proposed-monthly-cost", "delta-monthly-cost", "currency"},
	"visibility-workspace":  {"current-rum-count", "current-run-applied-at", "vcs-repo-identifier", "state-version-terraform-version"},
}

var optionalRelationshipsByType = map[string][]string{
	"workspaces": {"current-assessment-result", "agent-pool", "current-state-version"},
	"runs":       {"cost-estimate", "apply", "policy-checks", "task-stages"},
}

func stripOptionalFields(items []Resource) []Resource {
	out := make([]Resource, len(items))
	for i, item := range items {
		cp := cloneResource(item)
		for _, k := range optionalAttributesByType[cp.Type] {
			delete(cp.Attributes, k)
		}
		for _, k := range optionalRelationshipsByType[cp.Type] {
			delete(cp.Relationships, k)
		}
		out[i] = cp
	}
	return out
}

// resolveIncluded collects related resources referenced by the top-level items for ?include=...
func (ds *fixtureDataset) resolveIncluded(items []Resource, includeParam string) []Resource {
	if strings.TrimSpace(includeParam) == "" || len(items) == 0 {
		return nil
	}
	wanted := make(map[string]bool)
	for part := range strings.SplitSeq(includeParam, ",") {
		p := strings.TrimSpace(part)
		if p != "" {
			wanted[p] = true
		}
	}
	seen := make(map[string]bool)
	var included []Resource
	addRef := func(ref map[string]any) {
		typ, _ := ref["type"].(string)
		id, _ := ref["id"].(string)
		if typ == "" || id == "" {
			return
		}
		key := typ + ":" + id
		if seen[key] {
			return
		}
		if byID := ds.byTypeAndID[typ]; byID != nil {
			if target, ok := byID[id]; ok {
				seen[key] = true
				included = append(included, cloneResource(target))
			}
		}
	}

	for _, item := range items {
		if item.Relationships == nil {
			continue
		}
		relNames := slices.Sorted(maps.Keys(item.Relationships))
		for _, relName := range relNames {
			if !wanted[relName] {
				continue
			}
			rel, ok := item.Relationships[relName].(map[string]any)
			if !ok {
				continue
			}
			switch d := rel["data"].(type) {
			case map[string]any:
				addRef(d)
			case []any:
				for _, elem := range d {
					if m, ok := elem.(map[string]any); ok {
						addRef(m)
					}
				}
			}
		}
	}
	return included
}

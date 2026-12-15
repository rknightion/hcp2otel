package transport

import "testing"

// The organization membership and run task reads are approved with no safe
// include relations, so include=user (member emails) is always rejected.
func TestPostureRoutesApprovedWithoutIncludes(t *testing.T) {
	for _, tc := range []struct{ path, template string }{
		{"/api/v2/organizations/{organization_name}/organization-memberships", "organization_memberships"},
		{"/api/v2/organizations/{organization_name}/tasks", "run_tasks"},
	} {
		found := false
		for _, rt := range approvedRoutes {
			if rt.scope == AuthScopeAPI && rt.pathTemplate == tc.path {
				found = true
				if rt.routeTemplate != tc.template {
					t.Errorf("%s route template = %q, want %q", tc.path, rt.routeTemplate, tc.template)
				}
			}
		}
		if !found {
			t.Fatalf("%s is not an approved route", tc.path)
		}
		if err := ValidateApprovedQuery(AuthScopeAPI, tc.path, "page%5Bsize%5D=1"); err != nil {
			t.Errorf("%s page[size]=1 rejected: %v", tc.path, err)
		}
		if err := ValidateApprovedQuery(AuthScopeAPI, tc.path, "include=user"); err == nil {
			t.Errorf("%s include=user must be rejected", tc.path)
		}
	}
}

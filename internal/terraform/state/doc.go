// Package state polls safe HCP Terraform state-version metadata and tracks
// per-workspace resource trends across scheduled collection ticks.
//
// # Safety Boundary
//
// This package reads only GET /api/v2/workspaces/{workspace_id}/current-state-version
// without any include query parameters (never include=outputs) and decodes only
// allowlisted metadata attributes (id, serial, created-at, status, size,
// resources-processed, billable-rum-count / resource-count, terraform-version).
// Download URLs (hosted-state-download-url, hosted-json-state-download-url,
// encrypted-state-download-url, sanitized-state-download-url), upload URLs,
// state payloads (state, json-state, json-state-outputs), and state outputs
// are never decoded, stored, or followed.
//
// # Explorer Managed Resource Breakdown Investigation
//
// Per reference/sources.md, reference/api-surface.md, and
// internal/terraform/fixture/testdata/api_surface_classification.json, HCP
// Terraform Explorer (/api/v2/organizations/{organization_name}/explorer?type=workspaces)
// exposes only aggregate workspace counts (current-rum-count,
// resources-drifted, resources-undrifted, and health check totals). Per-resource
// breakdowns (by resource type, address, or module) are NOT available through
// Explorer or safe state-version metadata without accessing state payloads
// (resources, modules, and providers on state-version payloads are classified
// excluded_sensitive). Accordingly, ManagedResourceBreakdownAvailable is false
// and OrgStateSnapshot.ManagedBreakdownAvailable reports false.
package state

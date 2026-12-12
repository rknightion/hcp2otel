// Package inventory collects HCP Terraform organizations, projects, and
// workspaces into telemetry observations and immutable per-organization snapshots.
//
// Downstream collectors consume the exported [Provider] interface and its
// [OrgInventory], [ProjectRecord], and [WorkspaceRecord] types via
// Provider.Snapshot(orgName) so they can join runs, assessments, policies,
// costs, and state metadata by immutable ID without repeating inventory scans.
package inventory

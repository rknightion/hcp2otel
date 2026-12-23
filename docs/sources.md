---
kind: reference
reader: contributor
---

# HCP Terraform API evidence

Checked on 12 December 2026 against the published documentation and [HashiCorp's go-tfe OpenAPI snapshot](https://github.com/hashicorp/go-tfe/blob/52de2ac93fd064ab69d9a6a2ef19c73051a254a4/v2/openapi/spec.json) (spec version `124db3db`). The initial check made no tenant calls. Paths below are GETs relative to `/api/v2`. Replace `{org}` with the organisation name.

The snapshot lists all the reads below except Explorer. It also lists `/organization/audit-trail`, `/organizations/{org}/metrics-tokens`, agent pools, agents and notification configuration. The last of these describes managing subscriptions. Use the webhook documentation for the actual delivery body. Keep the version alongside synthetic test cases. A schema alone cannot establish availability, permissions or rate limits.

## Inventory and run data

The [API guide](https://developer.hashicorp.com/terraform/cloud-docs/api-docs) gives a general limit of 30 requests per **second per user**, shared across that user's tokens. Standard lists use `page[number]` and `page[size]`, default 20, maximum 100. Follow the returned next page until exhausted. Count retries against the same budget. A 404 can also mean insufficient access.

| Read | What the API provides | Access and limits |
| --- | --- | --- |
| [Explorer](https://developer.hashicorp.com/terraform/cloud-docs/api-docs/explorer) `/organizations/{org}/explorer?type=workspaces` | Paged, eventually consistent snapshot. Current run, drift, checks and resources under management. A null `current_rum_count` means unknown. Query fields use underscores, example response keys use hyphens. | Owner, organisation token or team with read-all workspaces or read-all projects per API note. [UI guidance](https://developer.hashicorp.com/terraform/cloud-docs/workspaces/explorer) names owner or view-all workspaces. Test the latter first. No explicit edition floor found. Query timeout 60 seconds. |
| [Workspaces](https://developer.hashicorp.com/terraform/cloud-docs/api-docs/workspaces) `/organizations/{org}/workspaces` | Paged inventory of visible workspaces. Use project and current assessment relationships when present. | Workspace run read permission. A scoped user or team can give partial coverage. |
| [Runs](https://developer.hashicorp.com/terraform/cloud-docs/api-docs/run) `/organizations/{org}/runs` | Paged history. No total pages or total count. Default last year by creation date. A year filter selects a creation window. | **30 requests per minute** for this list. Test a user or team with run read rights across the target estate. Minimum organisation-wide permission needs live proof. |
| [Workspace runs](https://developer.hashicorp.com/terraform/cloud-docs/api-docs/run) `/workspaces/{id}/runs` | Paged history since workspace creation by default. Use for scoped reconciliation. | Test run read permission. No special rate stated here. |
| [Assessment results](https://developer.hashicorp.com/terraform/cloud-docs/api-docs/assessment-results) `/assessment-results/{id}` | Single result. Read success and time before interpreting drift. An unsuccessful assessment leaves drift unknown. | Standard or Premium. Workspace read for result metadata. Skip admin-only output, plan and log links. |
| [Policy checks](https://developer.hashicorp.com/terraform/cloud-docs/api-docs/policy-checks) `/runs/{id}/policy-checks` | Sentinel checks. Request pagination explicitly or the endpoint can return all checks. Other evaluation workflows need separate coverage. | Free includes limited policy support. Test run read access. A missing check gives no compliance verdict. |
| [Cost estimates](https://developer.hashicorp.com/terraform/cloud-docs/api-docs/cost-estimates) `/cost-estimates/{id}` | Single estimate linked from a run. Use top-level monthly totals only. The example omits currency, so verify the unit before aggregating. Resource details can change. | [Standard or Premium](https://developer.hashicorp.com/terraform/cloud-docs/overview), cost estimation enabled. Test run read access. |
| [Projects](https://developer.hashicorp.com/terraform/cloud-docs/api-docs/projects) `/organizations/{org}/projects` | Paged project inventory. Join by ID. | Test project visibility with a scoped user or team. Management permissions apply to writes. |
| [Teams](https://developer.hashicorp.com/terraform/cloud-docs/api-docs/teams) `/organizations/{org}/teams` | Paged team inventory. No ownership inference from membership. | Essentials, Standard or Premium for team management. Members see visible teams and their own secret teams. Full visibility requires owner rights. HCP Europe uses groups. |

Where a row says “test”, the permission is a candidate for live verification. No separate edition requirement was established for the basic workspace, run or project reads. Record actual coverage with the operator. The history windows above describe filters. No minimum retention guarantee was established for these reads.

## Resource counts and module usage

The [workspace total](https://developer.hashicorp.com/terraform/cloud-docs/workspaces#workspace-contents) includes managed resources and data sources in state. Use the workspace list's `resource-count` for this total. [Resources under management](https://developer.hashicorp.com/terraform/cloud-docs/overview#what-does-not-count-as-a-managed-resource) follow separate billing rules. Use Explorer's `current-rum-count` for that figure and leave it unknown when absent.

On 17 December 2026, read-only checks confirmed the project and workspace name fields, workspace totals, current assessment success, check and drift counts, and the [registry module list](https://developer.hashicorp.com/terraform/cloud-docs/api-docs/private-registry/modules) with version statuses. Both [Explorer](https://developer.hashicorp.com/terraform/cloud-docs/api-docs/explorer) views returned `404` with the available token. This does not establish whether a particular edition or permission caused the response.

The module fixtures follow the documented `type=modules`, numbered pages and comma-separated `workspaces` field. The reference gives a workspace example only. The module envelope, hyphenated response keys and source format are inferred. Check a successful response before relying on coverage, especially for private coordinates, submodules and workspaces that could not be joined.

## Request estimates

With 5,000 visible workspaces and 100 rows per page, one complete inventory costs 50 requests. A second inventory source doubles that. Project and team lists add one call per page each. Checking every workspace's run list would cost at least 5,000 calls before any pagination. Prefer organisation runs and keep checking known active IDs as they age out of the latest pages.

A backlog of 10,000 runs at 100 per page costs 100 calls, over three minutes at the published organisation limit even without contention. Each changed assessment and linked estimate adds one read, each selected run with checks adds at least one. Budget these separately within the shared ceiling. Measure actual page sizes, lag, overlap, retries and missing relationships before tuning intervals.

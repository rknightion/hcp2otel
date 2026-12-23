---
kind: reference
reader: contributor
---

# Terraform API surface classification

Every pinned GET operation in [the read inventory](reads.md) (248 operations at OpenAPI revision `124db3db`) plus the three documented non-OpenAPI gaps (`explorer`, `native-metrics`, `webhooks`) is classified in [`api_surface_classification.json`](https://github.com/rknightion/hcp2otel/blob/main/internal/terraform/fixture/testdata/api_surface_classification.json) and checked against `catalogue.json` by automated tests.

**Read-only boundary.** Outbound upstream requests are `GET` only (`outbound_get`). No automatic route traversal or administrative writes are permitted. The single `POST` entry in the classification is the inbound HMAC-SHA512 webhook receiver (`/webhooks/test-receiver`, `inbound_webhook`). Even a spec-listed `GET` that mutates state (`/email-recipient-statuses/unsubscribe`) is explicitly excluded.

## Classification dimensions

| Dimension | Values |
| --- | --- |
| `cloud_availability` | `hcp_terraform`, `hcp_and_tfe`, `tfe_only`, `beta_or_conditional`, `unknown_unverified` |
| `safe_fields.sensitivity` | `safe_metadata`, `mixed_redact_sensitive`, `sensitive_payload`, `credential_or_secret` |
| `privilege` | `public_unauthenticated`, `authenticated_user`, `organization_read`, `project_read`, `workspace_read`, `team_or_access_admin`, `organization_admin_or_owner`, `audit_token`, `metrics_token`, `site_admin`, `unknown_unverified` |
| `edition` | `free`, `standard`, `plus`, `enterprise`, `unknown` |
| `cost` | `low_org_page`, `medium_per_pool_or_project`, `high_per_workspace`, `on_change`, `inbound_push`, `excluded_no_poll` |
| `collector` | `inventory`, `runs`, `assessments`, `pools_agents`, `run_details`, `audit`, `native_metrics`, `access_tokens`, `stacks_and_state`, `governance`, `subscription`, `vcs`, `webhooks`, `deferred_candidate`, `excluded` |

Every `excluded` and `deferred_candidate` entry carries a mandatory non-empty `exclusion_reason`. Any surface classified as `sensitive_payload`, `credential_or_secret` or `tfe_only` is barred from active collectors.

## Coverage summary

| Disposition | Count | Scope |
| --- | --- | --- |
| Active collectors (13 streams) | 63 | `inventory` (8), `runs` (3), `assessments` (3), `pools_agents` (4), `run_details` (21), `audit` (1), `native_metrics` (1), `access_tokens` (6), `stacks_and_state` (6), `governance` (4), `subscription` (2), `vcs` (3), `webhooks` (1 inbound) |
| `deferred_candidate` | 21 | Safe or redactable uncovered signals queued as opt-in or follow-up candidates |
| `excluded` | 167 | Sensitive payloads, credentials, downloads, TFE-only/site-admin, BETA instability, state-mutating GETs, or redundant lookups |

## Explicit surface decisions

### Non-OpenAPI gaps and audit trails

* **Explorer** uses `GET /organizations/{organization_name}/explorer`. The `workspaces` view supplies inventory with Terraform versions, update time, resources under management, current run and assessment metadata. The `modules` view supplies module usage by version. The optional registry collector also reads the `providers` view. Raw source URLs, repository identifiers, tags and unfiltered dependency lists stay out of telemetry. Check [Explorer access and validation limits](operator-guide.md#module-usage-by-version) before interpreting missing data.
* **Native metrics** (`GET /telemetry/hcpt/{organization_id}/metrics`, `native_metrics`): HCP Terraform Prometheus exposition feed outside `/api/v2` (`hcp_terraform`, `metrics_token`, `standard`, `low_org_page`), allowlisting the eleven families defined in [the native metrics fixture](https://github.com/rknightion/hcp2otel/blob/main/internal/terraform/fixture/testdata/metrics/native_metrics.txt) (`terraform_tfc_agents`, `terraform_workspace_current_run_status_count`, `terraform_run_transitions_total`, `terraform_runs_completed_total`, `terraform_concurrent_remote_run_count`, `terraform_workspace_managed_resources`, `terraform_stacks_billable_resources`, `terraform_vcs_ingress_request_total`, `terraform_vcs_egress_request_total`, `terraform_team_token_age_count`, `terraform_projects`). The collector also accepts the names on HashiCorp's [Organization metrics](https://developer.hashicorp.com/terraform/cloud-docs/users-teams-organizations/organizations/metrics) page (`terraform_run_phase_transitions_total`, `terraform_run_status_total`, `terraform_concurrent_remote_runs`, `terraform_workspace_resources`, `terraform_organization_team_token_age_days`) for the same instruments, summing the per-workspace `workspace_id` series of the run counters. The per-workspace `terraform_workspace_current_run_status`, the VCS duration histograms and `terraform_vcs_webhook_exists_check_total` are not mapped. `hcp.terraform.native.families.unmatched` gauges the other `terraform_` families the scrape could not place, so an upstream rename shows as a non-zero value.
* **Webhooks** (`POST /webhooks/test-receiver`, `webhooks`): Inbound push notifications verified with `X-TFE-Notification-Signature` (`inbound_push`, `beta_or_conditional` pending tier/trigger proof in [the event notes](events.md)). Redacts `run_message`, `triggering_username`, `user_email`, `run_url` and `raw_payload`.
* **Audit trails** (`GET /organization/audit-trail`, `audit`): Present in the pinned OpenAPI spec; requires HCP Terraform `audit_token` (or org token), `standard`, `low_org_page`. Redacts `auth`, `request` (IP/user-agent) and `resource` payloads.

### Queries

* All three `queries` endpoints (`/queries/{query_id}`, `/workspaces/{workspace_id}/queries`, `/search/no-code-query/{id}`) are **`excluded`**. They track ephemeral interactive Terraform search/query runs, expose `log-read-url` and `generate-config-out`, incur `high_per_workspace` polling cost, and `/search/no-code-query/{id}` is marked BETA.

### Change requests

* `GET /workspaces/{workspace_id}/change-requests` and `GET /change-requests/{change_request_id}` are **`deferred_candidate`** (`plus`, `high_per_workspace` / `on_change`). Workspace-level `unarchived-workspace-change-requests-count` is already collected on `/workspaces`; detailed polling is deferred and must exclude free-text `message` and `subject`.
* `GET /change-requests/{change_request_id}/actions/archive` is **`excluded`** as an `/actions/` sub-resource whose `archived-at` state is already on the change request resource.

### Feature sets and subscriptions

* `GET /organizations/{organization_name}/feature-sets` and `GET /subscriptions/{id}` feed the opt-in **`subscription`** collector (`collectors.subscriptions`, `hcp_terraform`, `low_org_page`). They expose licensed ceilings (`agents-ceiling`, `runs-ceiling`, `contract-managed-resources-limit`, `rum-alert-threshold`), subscription expiry (`end-at`, `is-active`) and plan entitlements needed to compute capacity utilisation ratios.
* `GET /feature-sets` is **`excluded`** as a public catalogue of all plans rather than the monitored organisation's eligibility.

### Developer portal, private registry and no-code

* **Developer portal** (`developer-portal`, 11 endpoints): All **`excluded`** (`beta_or_conditional`). Every endpoint is marked BETA / SUBJECT TO CHANGE and embeds `input-variables`, `output-values` and README text.
* **Provider sets** (`provider-sets`, 5 endpoints): All **`excluded`** (`beta_or_conditional`) and expose raw `configuration-hcl`.
* **Out-of-the-box policies** (`ootb-policies`, 4 endpoints): **`excluded`** (global HCP policy catalogue and source downloads, not org enforcement state).
* **Private registry** has three operations in the pinned snapshot. The single-module `getRegistryModule` read remains **`deferred_candidate`**. Module name validation and test-run cleanups are **`excluded`**. The separate [registry module list](https://developer.hashicorp.com/terraform/cloud-docs/api-docs/private-registry/modules) at `GET /organizations/{organization_name}/registry-modules` supplies coordinates and version statuses to `module_usage` and the opt-in `registry` collector. Neither exports repository details.

### Access settings

* **Teams and tokens** (`teams`, `authentication-tokens`, `token-ttl-policies`): `listTeams`, `getTeam` and `listTeamTokensForAnOrganization` feed `access_tokens` (`collectors.tokens`, redacting `token`, `description`, `sso-team-id`). `listAgentTokens` (`/agent-pools/{id}/authentication-tokens`), `getOrganizationToken` and `listTokenTtlPolicies` are also active in `access_tokens` via the per-organisation opt-in flags `collectors.agent_tokens`, `collectors.organization_token`, and `collectors.token_ttl_policies`. User personal token and per-team token lookups are **`excluded`**.
* **RBAC grants and memberships** (`team-access`, `team-projects`, `organization-memberships`): `listOrganizationMemberships` is active in `access_tokens` (`collectors.tokens`): one `page[size]=1` request reads only `meta.status-counts` (`total`, `active`, `invited`), never `include=user`, and never retains the returned member. `listTeamProjects` (`/team-projects?filter[project][id]=`) is active in `access_tokens` (`collectors.tokens` plus `collectors.project_team_access`): one paginated read per inventory project, at most 100, decoding only `access`; `project-access`, `workspace-access` and the team relationship are never retained. `listTeamWorkspaces` is **`deferred_candidate`** (excluding `email`). Per-team membership lists exposing emails and single-grant lookups are **`excluded`**.
* **Run tasks** (`run-tasks`): `listOrganizationTasks` (`/organizations/{organization_name}/tasks`) is active in `access_tokens` (`collectors.tokens`), reading only `enabled` and `global-configuration` (`enabled`, `enforcement-level`); `name`, `description`, `url`, `hmac-key` and `params` are dropped at parse time. A denied or hidden read of either endpoint gives partial coverage for that read alone.
* **SSO, SAML and SCIM** (`admin-saml-settings`, `saml-idp-certificates`, `admin-scim-*`): All 10 endpoints are **`excluded`** (`tfe_only`, `site_admin`, exposing `private-key`, certificates and SCIM tokens). On HCP Terraform, org-level SSO/SAML posture (`sso-enabled`, `saml-enabled`, `sso-idp-cert-expiration`, `two-factor-conformant`, `scim-configuration-present`) is already read safely from `/organizations/{organization_name}`.
* **IP allowlists** (`ip-allowlists`, 4 endpoints): **`excluded`** (`beta_or_conditional`, `team_or_access_admin`); marked BETA and exposes network CIDR ranges.
* **OAuth, VCS, GitHub Apps and SSH keys**: `listOrganizationVcsEvents` (`/organizations/{org}/vcs-events`), `listOAuthClients` and `listOrganizationGithubAppInstallations` feed the opt-in **`vcs`** collector (`collectors.vcs`) for VCS integration health (excluding `secret`, `key`, `rsa-public-key`, URLs and free-text `message`). `oauth-tokens/*`, `ssh-keys/*`, user-scoped GitHub App / repo-tree endpoints and interactive `vcs/*` checks are **`excluded`**.
* **HYOK and OIDC** (`hyok`, 6 endpoints): Org-level HYOK config and key-version status lists feed the opt-in **`governance`** collector (`collectors.governance` + `collectors.hyok`, `hcp_terraform`, `plus`, excluding `kek-id`, `kms-options` and error text). Encrypted DEK and OIDC workload identity endpoints are **`excluded`** (`credential_or_secret`).

### Recovery and retention metadata

* **Recoverable items** (`GET /organizations/{organization_name}/recoverable-items`): Active in the opt-in **`governance`** collector (`collectors.governance` + `collectors.recoverable_items`, `low_org_page`, `plus`, `organization_admin_or_owner`). Tracks soft-deleted workspaces/projects, expiry dates (`expires-at`) and `unmanaged-resources` before permanent deletion.
* **State versions and outputs** (`state-versions`, `state-version-outputs`, `applies/{id}/errored-state`): `/workspaces/{id}/current-state-version` and `/state-versions/{id}` feed `stacks_and_state` (`collectors.state`) with safe metadata only (`serial`, `terraform-version`, `billable-rum-count`, `resources-processed`), strictly excluding `state`, `json-state`, `json-state-outputs` and all download/upload URLs. All state output endpoints, workspace-filtered state lists and `errored-state` downloads are **`excluded`** (`sensitive_payload`).
* **Workspace transfers** (`workspace-transfers`, 2 endpoints): `listWorkspaceTransfers` is active in the opt-in **`governance`** collector (`collectors.governance` + `collectors.workspace_transfers`, `low_org_page`, `plus`) for cross-org migration status; single-transfer lookup is **`excluded`**.
* **Data retention policies** (`data-retention-policy` on orgs and workspaces): **`excluded`** (`tfe_only` per OpenAPI spec; structured `parent-data-retention-policy-info` is available on workspace attributes in HCP Terraform while free-text `*-desc` strings remain excluded).

## Sensitive surfaces barred from export

The following surfaces are strictly excluded (`sensitive_payload` or `credential_or_secret`) or stripped from `allowlisted` fields per [the design](https://github.com/rknightion/hcp2otel/blob/main/DESIGN.md):

* State contents, state outputs, errored state and state download/upload URLs
* Workspace, variable-set and policy-set parameter values (`vars`, `varsets/*/vars`, `policy-set-params`)
* Plan JSON outputs, schemas, exports, assessment JSON/logs/sanitized plans and policy/task console logs
* Credentials, private keys, certificates, OAuth/VCS tokens, HMAC secrets, encrypted DEKs and presigned artifact redirects
* Free-text comments, commit messages, PR titles/bodies, user emails, IP addresses and arbitrary tags

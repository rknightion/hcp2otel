---
kind: guide
reader: operator
---

# Operator Guide

`hcp2otel` is a single-writer, strictly read-only (`GET` metadata only) exporter for HCP Terraform and Terraform Enterprise. It pushes OpenTelemetry metrics, structured log events, and optional HTTP self-traces over OTLP by default, and optionally serves Prometheus `/metrics` from the same immutable snapshot store.

Start with [the offline quick start](quickstart.md) to build and run `--demo` without credentials. Deep-dive contracts live in [the read inventory](https://github.com/rknightion/hcp2otel/blob/main/reference/reads.md), [the API surface classification](https://github.com/rknightion/hcp2otel/blob/main/reference/api-surface.md), [the metric reference](metrics.md), [the event and capacity notes](https://github.com/rknightion/hcp2otel/blob/main/reference/events.md), and [the scale and privacy proof](proof.md).

Review who can read your metrics and logs before starting the exporter. The defaults expose workspace and project names, registry coordinates and module versions. Snapshot logs cover workspaces beyond the metric limit. If names reveal customer or system details, disable both outputs under `signals.names`. Review module coordinates separately under `signals.module_usage`.

## Resource and assessment counts

- **Resource totals.** Use `hcp_terraform_resource_all_count` for the workspace total. HashiCorp [includes managed resources and data sources](https://developer.hashicorp.com/terraform/cloud-docs/workspaces#workspace-contents) in this count. The exporter reads `resource-count` from the workspace list without downloading state. Use `hcp_terraform_resource_count` only for billable resources under management (RUM). It has no fallback when Explorer is unavailable or `current-rum-count` is null. A missing RUM series means the count is unknown. Check coverage before comparing totals because a rollup sums only known values.
- **Failed assessments.** `hcp_terraform_assessment_count{result="failed_checks"}` excludes failed assessment runs. If your alert should catch both, use `result=~"assessment_failed|failed_checks"` and group by `result` to see which action to take. Investigate the assessment run first when `succeeded` is false, even if it also reports failed checks. For `failed_checks`, inspect the failing or errored checks.

## Choose which details to export

Set `signals` on each entry in `terraform.organizations`. Every `metrics` and `logs` switch defaults to `true`. Set either to `false` to keep only the other output, or both to `false` to omit that dataset. Metrics switches affect both Prometheus and OTLP metrics. Log switches have no effect when OTLP logs are off, including in Prometheus-only mode.

This example keeps IDs in place of names, sends workspace detail to logs only, exports assessment detail to metrics only and limits both module outputs to selected coordinates.

```yaml
terraform:
  organizations:
    - name: example
      token_file: /run/secrets/terraform
      signals:
        names: {metrics: false, logs: false}
        workspace_detail: {metrics: false, logs: true}
        assessment_detail: {metrics: true, logs: false}
        module_usage:
          metrics: true
          logs: true
          include: ['^platform/']
          exclude: ['^platform/experimental-']
          limit: 500
        snapshot_interval: 1h
```

| Dataset | Metrics | OTLP logs |
| --- | --- | --- |
| `names` | `hcp.terraform.workspace.info` and `hcp.terraform.project.info` | `workspace_name` and `project_name` on events with matching inventory IDs |
| `workspace_detail` | `hcp.terraform.resource.all.count` | `hcp.terraform.workspace.snapshot` for each visible workspace |
| `assessment_detail` | `hcp.terraform.assessment.resource.count` by `drift_state` | `hcp.terraform.assessment.health_transition` and assessment fields on workspace snapshots |
| `module_usage` | `hcp.terraform.module.workspace.count`, `hcp.terraform.module.adoption.count` and `hcp.terraform.module.latest_version.info` | `hcp.terraform.module.usage` per matched workspace, module and version |

These switches leave the core collectors in place. For example, disabling assessment detail preserves the assessment result counts and `hcp.terraform.assessment.drift_transition`. To stop the dedicated module usage scan, disable both outputs under `module_usage`. The separate `collectors.registry` option controls aggregate adoption and registry inventory.

### Join names to metrics

Each info gauge has value `1`. Use stable IDs for joins. For example, to show a workspace name alongside each assessment result on a single exporter, run this instant query.

```promql
hcp_terraform_assessment_count{scope="workspace"}
  * on (hcp_organization_id, hcp_workspace_id) group_left (workspace_name)
    hcp_terraform_workspace_info{scope="workspace"}
```

To add project names, join on `hcp_organization_id` and `hcp_project_id` with `group_left(project_name)` and `hcp_terraform_project_info{scope="project"}`. If your data source includes multiple exporters for the same organisation, select one first. A join omits rows without matching info, so use the original counts for totals.

Workspace info follows `cardinality.workspace_limit`. Project info covers every visible project with a usable name. Names retain spaces and Unicode characters. The exporter removes control characters, limits each name to 128 UTF-8 bytes and omits empty or unsafe names. On a rename the next successful inventory replaces the info series. Logs use the name in inventory at delivery, including when replaying queued events. Historical samples and logs still contain the previous name until your backend expires them.

### Read snapshots and health changes

An inventory or assessment scan refreshes workspace records. A module scan refreshes usage records. The exporter sends new or changed records and refreshes unchanged records on the first successful scan after `snapshot_interval`. This defaults to `1h` and does not schedule extra API calls. The latest pending scan for each dataset stays in memory, outside the durable run and audit outbox. A newer scan can replace it during a receiver outage. Restarting triggers fresh snapshots.

Query at least the refresh interval plus one collector interval and take the newest record per entity. Check collector freshness if a record is missing. Old records can remain in your query window after deletion, so check the latest inventory before acting.

Use `resource_count` and `current_rum_count` on the workspace record to compare the two counts. Check `assessment_result`, `resources_drifted` and `resources_undrifted` alongside the check counts. Missing resource or check counts are unknown. Workspace snapshots stop when inventory expires after three inventory intervals. After three assessment intervals without a successful scan, new inventory snapshots omit assessment fields until collection succeeds again. For a resource trend, select `drift_state="drifted"` or `drift_state="undrifted"` and exactly one scope. Project and organisation totals include known counts for workspaces outside metric admission.

A health transition gives `previous_result` and `current_result`, plus `assessment_id` and resource counts when available. The first known result after startup or a gap in access establishes a baseline. Pending and denied reads do not create health changes. If delivery fails, the collector keeps one scan of health transitions in memory for retry. You can miss intermediate changes during a prolonged outage or restart.

Drift events describe changes to the drift flag, with the same `previous_result` and `current_result`. A single assessment can trigger both event types, so count only one type when measuring changes.

The `Hcp2OtelAssessmentFailuresRising` alert fires if the number of failed assessments stays above its value 30 minutes earlier for 15 minutes. Both readings must have fresh, healthy collector coverage.

Keep workspace and project IDs, names and module attributes as structured metadata in Loki. Adding them to the index creates a stream for each combination.

### Module usage by version

The [Explorer modules view](https://developer.hashicorp.com/terraform/cloud-docs/api-docs/explorer) requires the owners team, a team with **Read all workspaces** or **Read all projects**, or the organisation API token. A `403` or `404` can indicate missing permission. Check `module_usage` in `/status`. Denied access removes the usage series and does not report zero.

The collector matches Explorer's workspace names to the inventory even when you turn off name export. A workspace contributes once per module version, regardless of how many times it uses it. An unmatched workspace or a count without a workspace list can contribute to the organisation total only. Missing inventory or private registry access can give partial coverage. Keep inventory enabled for project counts and workspace logs.

The `module` field holds a registry coordinate such as `platform/network/aws`. Other sources share `non_registry` to keep Git URLs and local paths private. The `module_version` field retains exact semantic versions. The latest version gauge identifies a known stable private registry release. A public module without a reference version has no latest gauge. Do not treat `unknown` as up to date.

Use `include` and `exclude` lists of Go regular expressions to filter coordinates for both outputs. An empty include list admits all. Any exclusion wins. Filters apply after reading Explorer. They reduce export volume without reducing page requests.

By default the metrics keep the 500 most used module and version pairs per organisation. Remaining usage counts sum into `module="other", module_version="other"`. A limit of `0` puts every pair in that bucket. Read `hcp2otel_cardinality_excluded{entity_type="module_version"}` for the number of omitted pairs. Neither the pair limit nor the workspace metric limit cuts the matching log records. A workspace using several versions contributes to each, so adding counts across versions can count a workspace more than once.

For the percentage on the latest stable version, use `hcp.terraform.module.adoption.count`. Divide the `adoption="latest"` count by the sum of both adoption counts for the same scope and module. Each workspace counts once. A workspace using both the latest and an older version counts towards `other`. The calculation includes all versions before applying the pair limit. Modules with no visible pair, no known latest release or incomplete usage data have no percentage.

Count distinct visible versions with the following query. If any pairs overflow, the result is a lower bound. Use module logs to inspect the omitted pairs.

```promql
count by (hcp_organization_id, module) (
  count by (hcp_organization_id, module, module_version) (
    hcp_terraform_module_workspace_count{
      scope="organization", module!~"other|non_registry", module_version!="unknown"
    }
  )
)
```

## Supported reads and collector matrix

Every collector uses read-only credentials (`GET` only; `webhooks` adds an isolated inbound `POST` hint listener) and degrades unavailable (`403`/`404`) surfaces to `denied` or `unavailable` coverage in `/status` without fabricating zero counts:

- **Active in the shipped `hcp2otel` binary via YAML**:
  - **Default on per organisation**: `inventory` (`collectors.inventory`), `runs` (`collectors.runs`), `assessments` (`collectors.assessments`), `agents` (`collectors.agents`) and `module_usage` (`signals.module_usage`).
  - **Opt-in per organisation via YAML**:
    - `access`/`tokens`: `collectors.tokens` (plus sub-flags `collectors.token_ttl_policies`, `collectors.organization_token`, `collectors.agent_tokens`, `collectors.project_team_access`).
    - `policy`: `collectors.policies` (wires organisation `/policy-sets` plus run-change `runs.ChangeObserver` for policy checks, policy evaluations, policy-set outcomes, and run-task stages/results/outcomes).
    - `cost`: `collectors.cost_estimates` (coverage counts by default; add `collectors.cost_financial_detail: true` to opt into monetary prior/proposed/delta amounts).
    - `rundetail`: `collectors.run_details` (wires per-run plan, apply, and configuration-version metadata via `runs.ChangeObserver`).
    - `stacks`: `collectors.stacks` (plus `collectors.stack_deployments` for direct stack deployments and pending approvals).
    - `registry`: `collectors.registry`.
    - `governance`: `collectors.governance` (plus sub-flags `collectors.recoverable_items`, `collectors.workspace_transfers`, `collectors.hyok`).
    - `state`: `collectors.state`.
    - `subscription`: `collectors.subscriptions`.
    - `vcs`: `collectors.vcs`.
    - `audit` (`audit.enabled`), `nativemetrics` (`native_metrics.enabled`), `webhooks` (`webhook.enabled`).
  - Embedded Go callers can also enable optional collectors programmatically across all organisations via `app.WithOptionalCollectors(app.OptionalCollectors{...})`, or attach custom `runs.ChangeObserver` / `app.WithExtraCollectors(...)` hooks.

The [offline checks](proof.md) use synthetic data. The live status in the table describes only the [initial live run](https://github.com/rknightion/hcp2otel/issues/35). A healthy collector confirms a successful scan for that token and edition. See [live verification limits](#live-verification-limits) for the remaining gaps.

| Collector | Activation & default interval | Supported read endpoints ([inventory](https://github.com/rknightion/hcp2otel/blob/main/reference/reads.md), [classification](https://github.com/rknightion/hcp2otel/blob/main/reference/api-surface.md)) | Emitted signals ([metrics](metrics.md), [events](https://github.com/rknightion/hcp2otel/blob/main/reference/events.md)) | Required edition / tier | Least-privilege token scope (read-only) | Proof status |
| --- | --- | --- | --- | --- | --- | --- |
| `inventory` | Shipped YAML default on (`5m`, `ClassInventory`) | `GET /api/v2/organizations/{organization_name}`, `/projects`, `/workspaces`, `/explorer?type=workspaces` (preferred when permitted) | Metrics: `hcp.terraform.workspace.count`, `hcp.terraform.workspace.info`, `hcp.terraform.project.info`, `hcp.terraform.resource.count`, `hcp.terraform.resource.all.count`, `hcp.terraform.workspace.idle.count`, `hcp.terraform.workspace.setting.count`, `hcp.terraform.workspace.terraform_version.count`, `hcp.terraform.workspace.workflow.count` and the admitted-workspace KPI gauges `hcp.terraform.workspace.{run_failures,policy_check_failures,plan.duration.average,apply.duration.average,kpi.runs}` (no extra requests; null KPIs are omitted). OTLP logs include `hcp.terraform.workspace.snapshot` | `Free`, `Standard`, `Plus`, `Enterprise`, `TFE` (Explorer is HCP Terraform; falls back to `/workspaces`) | `organization_read`, `project_read`, `workspace_read`; Explorer needs owner, org token, or team read-all workspaces/projects | Offline synthetic verified. Core inventory read in [#35 (live run)](#live-verification-limits). |
| `runs` | Shipped YAML default on (`1m`, `ClassEvent`) | `GET /api/v2/organizations/{organization_name}`, `/runs` (falls back to `/workspaces/{id}/runs`), `GET /api/v2/runs/{run_id}` | Metrics: `hcp.terraform.run.active`, `hcp.terraform.run.completed`, `hcp.terraform.run.duration`; OTLP Logs: `hcp.terraform.run.transition` | `Free`, `Standard`, `Plus`, `Enterprise`, `TFE` | `workspace_read` / run read across target estate (`organization_read` for org-wide list) | Offline synthetic verified. Run results compared in [#35 (live run)](#live-verification-limits). |
| `assessments` | Shipped YAML default on (`15m`, `ClassStandard`) | `GET /api/v2/workspaces/{workspace_id}/current-assessment-result`, `GET /api/v2/assessment-results/{id}` (no plan/log outputs) | Metrics: `hcp.terraform.assessment.count`, `hcp.terraform.assessment.last_success.age`, `hcp.terraform.assessment.resource.count`. OTLP logs include `hcp.terraform.assessment.drift_transition` and `hcp.terraform.assessment.health_transition` | `Standard`, `Plus`, `Enterprise` (Health Assessments enabled; degrades on `Free`) | `workspace_read` | Offline synthetic verified. Current results compared in [#35 (live run)](#live-verification-limits). |
| `agents` | Shipped YAML default on (`2m`, `ClassStandard`) | `GET /api/v2/organizations/{organization_name}`, `/agent-pools`, `GET /api/v2/agent-pools/{agent_pool_id}/agents` | Metrics: `hcp.terraform.agent.count`, `hcp.terraform.agent.pool.*` (`queued_runs`, `workspaces`, `idle_capacity`, `offline`, `last_contact_age`, `saturation`) | Plan-dependent agent allowance (`Free` limited, `Standard`, `Plus`, `Enterprise`, `TFE`) | `organization_read` / agent pool read (never uses agent registration tokens) | Offline synthetic verified. Pool data available in [#35 (live run)](#live-verification-limits). |
| `access` (`tokens`) | Shipped YAML opt-in `collectors.tokens` + sub-flags `token_ttl_policies`, `organization_token`, `agent_tokens`, `project_team_access` (`1h`, `ClassStandard`) | `GET /api/v2/organizations/{organization_name}`, `/teams`, `/team-tokens`, `/organization-memberships?page[size]=1` (status counts only), `/tasks`, plus opt-in `/token-ttl-policies`, `/authentication-token`, `/agent-pools/{id}/authentication-tokens`, `/team-projects?filter[project][id]=` (one read per inventory project, at most 100; access level only) (excludes user tokens, secrets, emails) | Metrics: `hcp.terraform.token.count`, `hcp.terraform.token.revoked.count`, `hcp.terraform.typed_token.count`, `hcp.terraform.token_ttl_policy.count`, `hcp.terraform.token_ttl.max`, `hcp.terraform.team.count`, `hcp.terraform.membership.count`, `hcp.terraform.grant.count`, `hcp.terraform.organization_membership.count`, `hcp.terraform.run_task.count`, `hcp.terraform.project.team_access.count` | `Free`, `Standard`, `Plus`, `Enterprise`, `TFE` (TTL policies on `Plus`/`Enterprise`) | Organisation token or explicit team / team-token read grant (`team_or_access_admin` / `organization_admin_or_owner`); `hcp.terraform.organization_membership.count` also needs the caller to manage users (`permissions.can-manage-users` on the organisation response), otherwise the read is skipped and coverage is partial; `hcp.terraform.project.team_access.count` needs the `inventory` collector for the project list and team access read on each project, and a denied or hidden project gives partial coverage and no organisation total | Offline synthetic verified. Partial coverage in [#35 (live run)](#live-verification-limits). |
| `audit` | Shipped YAML opt-in `audit.enabled` + OTLP logs (`1m`, `ClassEvent`) | `GET /api/v2/organization/audit-trail` (dedicated `AuthScopeAudit` client; strips `auth` secrets, `request` IPs, `resource.meta`) | Metrics: `hcp.terraform.audit.event.count` (each event counted once by `resource_type` and `action`); OTLP Logs: `hcp.terraform.audit.action` (buffered in durable `bbolt` outbox) | `Standard`, `Plus`, `Enterprise` (Audit Trails) | Dedicated read-only `audit_token` per organisation (or organisation token) | Offline synthetic verified. Event access unverified in [#35 (live run)](#live-verification-limits). |
| `nativemetrics` | Shipped YAML opt-in `native_metrics.enabled` + org `id` (`1m`, `ClassStandard`) | `GET /telemetry/hcpt/{organization_id}/metrics` (`api.cloud.hashicorp.com`; never calls `/metrics-tokens`) | Metrics: 11 allowlisted `hcp.terraform.native.*` families (agents, runs, resources, projects, stacks RUM, VCS traffic, token age) accepting both the older and the documented HashiCorp family names, plus the `hcp.terraform.native.families.unmatched` rename signal | `Standard`, `Plus`, `Enterprise` (Organisation Metrics) | Dedicated read-only `metrics_token` (HCP Metrics Service bearer token) | Offline synthetic verified. Service token unavailable in [#35 (live run)](#live-verification-limits). |
| `stacks` | Shipped YAML opt-in `collectors.stacks` + sub-flag `collectors.stack_deployments` (`30m`, `ClassDetail`) | `GET /api/v2/organizations/{organization_name}`, `/stacks`, `/stacks/{id}/stack-configurations`, `/stack-configurations/{id}/stack-deployment-groups`, `/stack-deployment-groups/{id}/stack-deployment-runs`, `/stack-deployment-runs/{id}/stack-deployment-steps`, plus opt-in `/stacks/{id}/stack-deployments` and deployment runs | Metrics: `hcp.terraform.stack.count`, `hcp.terraform.stack.deployment.count`, `hcp.terraform.stack.deployments.count`, `hcp.terraform.stack.deployment.run.count`, `hcp.terraform.stack.deployment.pending_approval.count`, `hcp.terraform.stack.failed_step.count`, `hcp.terraform.stack.deployment.latest.age`, `hcp.terraform.stack.resource.count` | `Standard`, `Plus`, `Enterprise` with Stacks enabled | `project_read` / stacks metadata read | Offline synthetic verified. Unavailable on the tested plan in [#35 (live run)](#live-verification-limits). |
| `module_usage` | Shipped YAML default on, `signals.module_usage` (`30m`, `ClassDetail`) | `GET /api/v2/organizations/{organization_name}/explorer?type=modules` and `/registry-modules` | `hcp.terraform.module.workspace.count`, `hcp.terraform.module.adoption.count`, `hcp.terraform.module.latest_version.info` and `hcp.terraform.module.usage` logs | HCP Terraform with Explorer | [Explorer access](#module-usage-by-version) and registry list read for latest versions | Offline synthetic verified. Module view unverified in [#35 (live run)](#live-verification-limits). |
| `registry` | Shipped YAML opt-in `collectors.registry` (`30m`, `ClassDetail`) | `GET /api/v2/organizations/{organization_name}`, `/registry-modules`, `/registry-providers` (joined with Explorer metadata) | Metrics: `hcp.terraform.version.count`, `hcp.terraform.registry.count`, `hcp.terraform.dependency.count`, `hcp.terraform.dependency.outdated.count` | `Free`, `Standard`, `Plus`, `Enterprise`, `TFE` | `organization_read` / private registry read | Offline synthetic verified. Partial coverage in [#35 (live run)](#live-verification-limits). |
| `governance` | Shipped YAML opt-in `collectors.governance` + sub-flags `recoverable_items`, `workspace_transfers`, `hyok` (`30m`, `ClassDetail`) | `GET /api/v2/organizations/{organization_name}`, `/workspaces`, `/workspaces/{id}/run-triggers`, `/varsets`, plus opt-in `/recoverable-items`, `/workspace-transfers`, `/hyok-configurations`, `/hyok-configurations/{id}/hyok-customer-key-versions` (blocks `/vars`, `/notification-configurations`) | Metrics: `hcp.terraform.governance.*` (`execution.count`, `retention.count`, `assessments.count`, `vcs.count`, `run_trigger.count`, `varset.attachment.count`, `notification.delivery.count`, `recoverable_item.count`, `recoverable_item.unmanaged_resource.count`, `workspace_transfer.count`, `hyok.configuration.count`, `hyok.key_version.count`, `hyok.workspaces_secured.count`) | `Free`, `Standard`, `Plus`, `Enterprise`, `TFE` (recoverable items, transfers, HYOK on `Plus`/`Enterprise`) | `workspace_read`, `organization_read` (`organization_admin_or_owner` for recoverable items / HYOK) | Offline synthetic verified. Partial coverage in [#35 (live run)](#live-verification-limits). |
| `state` | Shipped YAML opt-in `collectors.state` (`30m`, `ClassDetail`) | `GET /api/v2/workspaces/{workspace_id}/current-state-version` (metadata only; no `include=outputs`, no state downloads) | Metrics: `hcp.terraform.state.serial`, `hcp.terraform.state.age`, `hcp.terraform.state.size`, `hcp.terraform.state.resource.delta`, `hcp.terraform.state.resource.changes`, `hcp.terraform.state.serial.resets` | `Free`, `Standard`, `Plus`, `Enterprise`, `TFE` | `workspace_read` (metadata only; no state download rights required) | Offline synthetic verified. Metadata available in [#35 (live run)](#live-verification-limits). |
| `rundetail` | Shipped YAML opt-in `collectors.run_details` (`1m`, `ClassDetail` via `runs.ChangeObserver`) | `GET /api/v2/plans/{id}`, `/applies/{id}`, `/configuration-versions/{id}` (blocks `/json-output`, `/errored-state`, `/download`) | Metrics: `hcp.terraform.plan.*`, `hcp.terraform.apply.*`, `hcp.terraform.configuration_version.*`; OTLP Logs: `*.status` | `Free`, `Standard`, `Plus`, `Enterprise`, `TFE` | `workspace_read` / run read | Offline synthetic verified. Collector healthy in [#35 (live run)](#live-verification-limits). |
| `policy` | Shipped YAML opt-in `collectors.policies` (`5m`, `ClassDetail` via `runs.ChangeObserver` + org `/policy-sets`) | `GET /api/v2/organizations/{organization_name}/policy-sets`, `/runs/{id}/policy-checks`, `/policy-checks/{id}`, `/runs/{id}/tf-policy-evaluations`, `/tf-policy-evaluations/{id}`, `/tf-policy-evaluations/{id}/tf-policy-set-outcomes`, `/runs/{id}/task-stages`, `/task-stages/{id}/policy-evaluations`, `/policy-evaluations/{id}`, `/policy-evaluations/{id}/policy-set-outcomes`, `/task-results/{id}`, `/task-results/{id}/outcomes` | Metrics: `hcp.terraform.policy.count`, `hcp.terraform.policy_set.count`, `hcp.terraform.policy_set.posture.count`, `hcp.terraform.policy_evaluation.count`, `hcp.terraform.policy_set_outcome.count`, `hcp.terraform.policy_override.count`, `hcp.terraform.task_stage.count`, `hcp.terraform.task_result.count`, `hcp.terraform.task_result.outcome.count`; OTLP Logs: `hcp.terraform.policy.decision`, `hcp.terraform.task.outcome` | `Free` (limited policy support), `Standard`, `Plus`, `Enterprise`, `TFE` | `organization_read`, `workspace_read` | Offline synthetic verified. Collector healthy in [#35 (live run)](#live-verification-limits). |
| `cost` | Shipped YAML opt-in `collectors.cost_estimates` + optional `collectors.cost_financial_detail` (`1m`, `ClassDetail` via `runs.ChangeObserver`) | `GET /api/v2/cost-estimates/{id}` (monthly summary totals only; excludes per-resource pricing) | Metrics: `hcp.terraform.cost.estimate.count`; financial `hcp.terraform.cost.delta`, `.prior`, `.proposed` only when `collectors.cost_financial_detail: true` | `Standard`, `Plus`, `Enterprise` (Cost Estimation enabled) | `workspace_read` / run read | Offline synthetic verified. Collector healthy in [#35 (live run)](#live-verification-limits). |
| `subscription` | Shipped YAML opt-in `collectors.subscriptions` (`1h`, `ClassStandard`) | `GET /api/v2/organizations/{organization_name}`, `/organizations/{organization_name}/feature-sets`, `/subscriptions/{id}` | Metrics: `hcp.terraform.subscription.ceiling`, `hcp.terraform.subscription.feature.enabled`, `hcp.terraform.subscription.status`, `hcp.terraform.subscription.expiry.remaining`, `hcp.terraform.subscription.expiry.timestamp` | `Free`, `Standard`, `Plus`, `Enterprise` (HCP Terraform) | `organization_read` for feature-sets; `organization_admin_or_owner` for `/subscriptions/{id}` | Offline synthetic verified. Partial coverage in [#35 (live run)](#live-verification-limits). |
| `vcs` | Shipped YAML opt-in `collectors.vcs` (`15m`, `ClassStandard`) | `GET /api/v2/organizations/{organization_name}/vcs-events`, `/oauth-clients`, `/github-app-installations` (redacts secrets, keys, URLs, free-text messages) | Metrics: `hcp.terraform.vcs.event.count`, `hcp.terraform.oauth_client.count`, `hcp.terraform.oauth_client.affected_workspaces.count`, `hcp.terraform.github_app.installation.count` | `Free`, `Standard`, `Plus`, `Enterprise`, `TFE` | `organization_read` / OAuth client read | Offline synthetic verified. Collector healthy in [#35 (live run)](#live-verification-limits). |
| `webhooks` | Shipped YAML opt-in `webhook.enabled` per org (`POST` hint + bounded poll) | Inbound `POST /webhooks/terraform/<org>` (HMAC-SHA512 verified before JSON parse); reconciles via `runs` / `assessments` read paths | Metrics: `hcp2otel.webhook.delivery.count`, `hcp2otel.webhook.reconcile.count` (plus accelerated `runs`/`assessments` signals) | `Free` (workspace notifications), `Standard`, `Plus`, `Enterprise`, `TFE` | Dedicated per-org HMAC-SHA512 `secret_file` / `secret_env` + read-only API token (never creates webhook configs) | Offline synthetic verified. Delivery unverified in [#35 (live run)](#live-verification-limits). |

The `collectors.organization_token` opt-in reads `GET /organizations/{organization_name}/authentication-token` (present in the go-tfe generated client, `v2/api/organizations/item_authentication_token_request_builder.go`); a 404 there means either "no organisation token" or "not authorised", so the collector keeps coverage healthy and emits no organisation `hcp.terraform.typed_token.count` series for that cycle (absence means unknown, not zero).

See the [metric reference](metrics.md) for exporter self-telemetry and [collector metrics](observability.md#read-the-collector-metrics) for interpreting collection results.

## Collection cost and API rate budgets

### Scheduler classes and worker isolation

`internal/scheduler` executes collector partitions with bounded concurrency (`scheduler.workers`, default `4`) across four priority classes:

- **`ClassInventory`** (`inventory`): Bulk organisation, project, and workspace discovery. Eligible for reserved worker capacity so slow detail sweeps never starve estate discovery.
- **`ClassEvent`** (`runs`, `audit`): Time-sensitive run and audit polling. Also eligible for reserved worker capacity (1 reserved worker by default when `workers >= 2`).
- **`ClassStandard`** (`assessments`, `agents`, `access`/`tokens`, `nativemetrics`, `subscription`, `vcs`): Periodic capacity, expiry, entitlement, and health polling on general worker slots.
- **`ClassDetail`** (`rundetail`, `policy`, `cost`, `stacks`, `registry`, `module_usage`, `governance`, `state`) jobs collect additional details at the lowest priority. At most 2 consecutive reserved dispatches may preempt general slots while general jobs wait, preventing starvation.

### Sliding-window principal budgets and source isolation

All outbound HTTP requests (including pagination pages and retries) pass through `internal/terraform/schedule` and `scheduler.Budget`:

- **Principal buckets**: Organisations sharing a credential principal (`terraform.organizations[].principal`, defaulting to `_default` when omitted) share one rolling `scheduler.requests_per_second` window (default `10`, below HCP Terraform's published `30 req/s` per-user ceiling). Use distinct `principal` names only when organisations authenticate with tokens owned by distinct HCP users/service accounts.
- **`organization_runs` cap**: `GET /api/v2/organizations/{organization_name}/runs` enforces a separate per-organisation rolling ceiling (`scheduler.organization_runs_per_minute`, default `20`, below HCP Terraform's published `30 req/min` ceiling) so deep run backlogs do not exhaust the organisation's run-list quota.
- **`audit` and `native_metrics` isolation**: `audit` (`AuthScopeAudit`) and `nativemetrics` (`AuthScopeNativeMetrics`) run in isolated rate buckets with independent credentials and origins (`api.cloud.hashicorp.com` for native metrics), preventing audit bursts or native metrics scrapes from blocking core API collectors.
- **`429 Retry-After` backoff and denied suspension**: An upstream `429` pauses the shared bucket using `Retry-After` in seconds or as an HTTP date, or `X-RateLimit-Reset`. The scheduler also applies exponential backoff with jitter (`1s` initial up to `5m`, `0.25` jitter); a longer server delay takes precedence. In [the offline proof](proof.md), an injected `429 Retry-After: 1` fault paused `/runs` cleanly with zero tight-loop retries and recovered healthy polling after fault clearance. Upstream `403` / `404` responses mark coverage `denied` or `unavailable` and suspend capability rechecks for `1h`.

### Tuning guidance for 1,000 to 10,000 workspaces

In [the offline proof](proof.md), the compiled exporter sent 10,000 complete workspace snapshots totalling 5,905,638 bytes (5.63 MiB). This measures encoded OTLP log records before compression. Allow extra capacity for envelopes, other events and any inventory records sent before assessment results arrive. Names and the mix of health fields affect record size.

The [offline scale proof](proof.md) uses a synthetic upstream with a much higher request budget than the production default. Size your deployment by the number of pages and changed workspaces you expect.

- **Inventory** reads project and workspace pages. With Explorer access it also reads the workspace view. At 100 rows per page, 10,000 workspaces need 100 requests for each workspace list. Two lists every 5 minutes average about 0.67 requests per second before project reads, retries and other collectors. Names and total resource counts add no requests.
- **Assessments** can fetch details for up to 100 workspaces per scan. At the default `15m` interval an initial pass over 10,000 enabled workspaces can take 100 scans even before retries. Check for pending backfill before interpreting health totals. With a shared token, leave room for interactive calls and run polling.
- **State** reads metadata for up to 50 workspaces per organisation per scan, plus transport retries. At the default `30m` interval, a first pass over 1,000 workspaces takes at least 20 scans. Coverage stays partial while reads are deferred unless a full rotation finds every workspace inaccessible. In that case the scheduler pauses until the next capability check. State gauges for deferred workspaces are omitted until their metadata is read. Each scan resumes at the first deferred workspace and reuses processed versions with known counts when inventory confirms the same version ID. Cached state age and trends are recalculated each scan. A restart clears this cache.
- **Stacks** requests 100 items per page for its paginated lists. Each scan reads the visible stacks, configurations, deployment groups and runs. It reads step pages for non-terminal runs and for terminal runs whose counts are not cached or whose status or latest activity timestamp changed. Counts for unchanged terminal runs are kept in memory, so a restart requires their step pages again. Budget for pagination, optional direct deployment reads and retries as well.
- **Module usage** runs on `scheduler.registry_interval` (default `30m`). Budget one request per Explorer module page and one per registry module page after resolving the organisation. The local fixture needed two requests for one page of each view and one request when Explorer denied access. A scan with two Explorer pages and one registry page made three requests. A denied Explorer read ends the scan before the registry list. Enabling `collectors.registry` also schedules its own module and provider reads.
- **High run churn**: Keep `organization_runs_per_minute: 20` (or `25` max if no other automation shares the user token). If you need run changes sooner than the next poll, enable [webhook notifications](webhooks.md#what-webhooks-add-to-polling). They add one `GET /api/v2/runs/{run_id}` for each run notification and do not reduce polling.

## Cardinality and privacy model

### Bounded series and complete rollups

Every scoped metric carries `hcp.organization.id` and a mandatory `scope` label (`global`, `organization`, `project`, or `workspace`). Always filter to a single `scope` before summing.

- **Workspace admission (`cardinality.workspace_limit`)**: Defaults to `1000` visible workspace IDs per organisation (configurable down to `0` for rollup-only deployments). Admission uses deterministic `SHA-256(org_id || 0x00 || workspace_id)` ordering so restarts and multi-project estates admit a stable set. Overflow is counted in `hcp2otel.cardinality.excluded`.
- **Complete organisation and project rollups** include all visible workspaces with known values, including those outside the workspace limit. For sizing, see the [series budget](metrics.md) and [offline proof](proof.md). Workspace info costs up to one series per admitted workspace. Project info costs up to one series per visible project.
- **Bounded enums and histograms**: Categorical dimensions use catalogue values and an `unknown` fallback. The name and module gauges use the separate limits above. Histograms (`hcp.terraform.run.duration`, `hcp.terraform.plan.duration`, `hcp.terraform.apply.duration`) stay at `organization` scope. Run IDs, token IDs, actor IDs, free text, URLs, and arbitrary workspace tags never appear on metrics.

### Where detail goes

The workspace metric limit controls the number of individual workspaces in metrics. It does not restrict upstream reads or log volume. The table shows which details survive aggregation and which the exporter leaves out.

| Source | What metrics summarise or limit | What reaches the logs and why |
| --- | --- | --- |
| Inventory | Execution mode and lock state, idle bands, settings, Terraform minor version and constraint type, workflow and provider. Workspace performance gauges and names follow admission. | A workspace snapshot keeps the recognised version or constraint, latest change time, execution mode, lock, auto-apply and settings, provider, resource counts, run and policy failures, run count and average plan and apply times. Explorer can also supply the current run status. Tags, repository paths and free text stay private. |
| Assessments | One result per workspace, maximum age since success across each group and known resource counts by drift state. | A workspace snapshot keeps the latest available result and check counts for passed, failed, errored and unknown checks, plus both resource counts. Transitions explain health and drift changes without plans or diagnostic text. |
| Agents | Pool totals by status, most recent contact, online capacity, queue and saturation. Agents shared across workspaces count once. | No agent or pool snapshot. Individual agent IDs, names, creation times, heartbeats and workspace assignments would expose infrastructure and repeat frequently. |
| Registry and modules | Registry and provider counts, adoption status, outdated totals and the module pair limit. | Module usage records retain each matched workspace and version after filtering. Provider and package inventory have no event stream. URLs and raw dependency sources can contain credentials. |
| Cost | Estimate status, at most 50 fetches per scan and up to 10,000 tracked runs per organisation. Monetary totals require opt-in and a recognised currency. | No cost records. Enabling amount metrics does not grant permission to copy financial detail to logs. Resource pricing and upstream errors stay excluded. |
| Governance | Workspace execution, retention, assessments and VCS settings, run triggers by direction, variable-set attachment scope, expiry bands, transfer and key status. | Only shared inventory settings appear in workspace snapshots. No separate governance records. Individual relationships and key details can expose access structure. Variable values and notification credentials stay excluded. |
| State | Workspace admission bounds serial, age, size, change and reset metrics. | No state records. Metadata supports trend calculations. State contents, outputs, download URLs and resource addresses stay excluded. Workspace snapshots take counts from inventory. |
| VCS | Up to 10 pages per endpoint per scan. Event level and suggested action, client counts by provider and scope, affected workspace counts and app installation health. | Only the workspace provider category appears in snapshots. Client names, installation IDs, keys, URLs and upstream messages stay private. |
| Access and tokens | Expiry bands, revocations, maximum lifetimes, visibility, membership, grant and run-task counts. Project team access covers at most 100 projects per scan. | No access inventory records. Token identifiers, exact expiry dates, team membership lists and personal details would expose individual accounts. |
| Runs, run details and policy | Active phases, outcomes, duration histograms, policy and task counts. Polling and detail queues bound work per scan. | Transitions, status, decisions and task outcomes retain IDs for correlation. They omit run messages, policy source, override comments, task callbacks and console output. |
| Audit and webhooks | Audit actions by resource type, delivery and reconciliation outcomes. | Audit actions retain allowlisted IDs. Actor IDs require opt-in. Webhooks only prompt a reconciled read, so duplicate notifications do not create a second event stream. |
| Stacks and subscriptions | Deployment status, failed steps, latest age, resource totals, limits, entitlement flags and expiry. | No individual records. Branch and deployment names, diagnostics, customer and billing details stay private. |
| Native metrics | Only supported families and labels survive. The collector drops stale samples and avoids duplicating healthy API data. | No logs. Samples describe aggregate state and do not identify individual events. |

### Privacy boundaries across all five output surfaces

- **Names and coordinates** can reveal internal conventions even after sanitisation. Use [the signal settings](#choose-which-details-to-export) to limit them. Keep sensitive information out of workspace, project and module names.
- **Credentials** (`token_file` / `token_env` / `secret_file` / `secret_env`) resolve once at startup into redacted `config.Secret` values. The exporter excludes state contents, outputs, download and upload URLs, variable values, plan JSON, console logs, policy bodies, emails, IPs and raw API error details from telemetry.
- **Opt-in sensitive surfaces**:
  - `collectors.actor_ids: false` (default) omits `actor_id` from OTLP log events; opt in explicitly per organisation only if downstream log governance permits actor identifiers.
  - `cost` financial amounts (`hcp.terraform.cost.delta`, `.prior`, `.proposed`) require explicit financial-detail opt-in and ISO-4217 currency verification; otherwise only coverage status counts emit.
- **Privacy checks** use [synthetic canaries](proof.md) to detect leaks in logs, metrics, traces, admin responses and the checkpoint database.

## Configuration and validated examples

Configuration is strictly parsed and validated offline via `--check-config`. The checks reject unknown keys, dual `*_env`/`*_file` secrets, duplicate org aliases/IDs/webhook paths, and conflicting listeners. See [the JSON Schema](config.schema.json) and [the generated reference example](config.example.yaml) for the settings and defaults. Standard `OTEL_EXPORTER_OTLP_*` environment variables are honoured with explicit YAML settings taking precedence.

Before upgrading, replace hostless `prometheus.listen` and `webhook.listen` addresses such as `:9464` with an explicit host, for example `127.0.0.1:9464`. Use `0.0.0.0` only when the listener must accept connections on all IPv4 interfaces and your network controls protect it. Both settings need a host and a numeric port from `1` to `65535`, even when the listener is disabled. Otherwise configuration validation fails and the exporter does not start. `admin.listen` still accepts a hostless address.

Active listeners with the same numeric port and matching or wildcard hosts conflict, even when the port is written with leading zeroes. Give conflicting listeners different ports or non-overlapping hosts before upgrading, or validation will stop the exporter from starting.

Set `otlp.protocol` to `http` or `http/protobuf` to send OTLP over HTTP with Protobuf. Both spellings also work in `OTEL_EXPORTER_OTLP_PROTOCOL`. The default remains `http/protobuf`.

Before upgrading, point each OTLP/HTTP base or per-signal endpoint at a receiver that accepts the corresponding requests directly. OTLP/HTTP metrics, logs and traces do not follow redirects: a `3xx` response fails the export, so an endpoint that relies on a redirect stops delivering telemetry.

### Daemon diagnostics

Configure `log.level` and `log.format` in the YAML file to control lifecycle and webhook ingress diagnostics on stderr. The [configuration schema](config.schema.json) lists the accepted values and defaults. These settings do not change exported OTLP log events. Command-line errors can still be plain text when `log.format` is `json`.

You can also set these values in the [Helm chart](helm.md#application-configuration).

### Resource attributes

`otlp.resource_attributes` adds static attributes to the resource of OTLP metrics, logs and traces. `OTEL_RESOURCE_ATTRIBUTES` works too, and YAML wins for the same key. `hcp2otel` always sets `service.name`, `service.version` and `service.instance.id` itself: YAML may not set them, and the values in the variable are ignored. The attributes do not become Prometheus labels.

You need this when Loki builds its index labels from a custom list that leaves out `service.name`. Loki then refuses every log batch with `at least one label pair is required per stream`. Set one or more attributes from that list:

```yaml
otlp:
  resource_attributes:
    job: hcp2otel
    team: platform
```

Then set the [dashboard log selector](observability.md#select-log-streams) to match, for example `job="hcp2otel"`.

Ready-to-adapt synthetic profiles live under `examples/configs/`:

- [OTLP-only minimal profile](https://github.com/rknightion/hcp2otel/blob/main/examples/configs/otlp-minimal.yaml) - default production shape pushing OTLP metrics, logs, and traces with Prometheus disabled (`prometheus.enabled: false`).
- [Prometheus-only metrics profile](https://github.com/rknightion/hcp2otel/blob/main/examples/configs/prometheus-only.yaml) - pull-only mode (`otlp.enabled: false`, `prometheus.enabled: true`); disables OTLP logs and traces and rejects `audit.enabled: true`.
- [Dual production profile](https://github.com/rknightion/hcp2otel/blob/main/examples/configs/dual-production.yaml) - multi-organisation OTLP (`gzip`) + Prometheus `/metrics`, opt-in YAML collectors (`policies`, `cost_estimates`, `run_details`, `tokens`, `stacks`, `registry`, `governance`, `state`, `subscriptions`, `vcs`), dedicated `audit` token, isolated `webhook` ingress, and the private `admin` status page.

Do not ingest both OTLP metrics and Prometheus scrapes into the same metrics backend without filtering, as both expose identical observations.

## Deployment, recovery, and upgrades

### Single-writer state and non-overlapping upgrades

`hcp2otel` keeps run high-water marks, active run lists, deduplication keys, cumulative counter deltas, and durable OTLP log outbox batches in `checkpoint.db` under `checkpoint.directory` (default `/var/lib/hcp2otel`), protected by an exclusive `flock` (`checkpoint.lock`):

- **One active writer per directory**: Starting a second process against a locked directory fails fast before corrupting state. Never mount `checkpoint.db` over unlocked shared network filesystems (`ReadWriteMany` is rejected by the Helm chart).
- **Kubernetes (`Recreate`)**: Use [the Helm chart](helm.md) (`replicaCount: 1`, `strategy.type: Recreate`, `ReadWriteOnce` PVC, `terminationGracePeriodSeconds >= 30`) so the terminating pod flushes OTLP batches, persists cumulative counters, and closes `checkpoint.db` before the replacement pod mounts the volume.
- **Docker Compose and systemd (`SIGTERM`)**: Both [the Compose stack and systemd unit](deployment.md) send `SIGTERM` with a `30s` stop grace period so in-flight reads cancel, OTLP outbox drains, and cumulative counters flush cleanly. See [the offline proof](proof.md) for restart and token rotation timings.

### Crash recovery, backup, and restore

- **Crash safety and outbox durability**: Terminal run counters and audit high-water marks commit atomically with deduplication IDs in `bbolt`. If the OTLP log sink returns `503`, `checkpoint.db` buffers allowlisted log records up to `checkpoint.max_outbox_bytes` (default `64 MiB`), pauses the affected polling stream if full without losing cursors, and drains in order once healthy as shown in [the offline proof](proof.md). A permanent refusal of a whole batch, such as `400`, keeps the records too and counts in `otel.sdk.exporter.log.exported` with `error.type` `rejected`. Partial OTLP rejections park only the rejected batch for operator inspection on `/status`.
- **Abrupt crash / backup restore**: Restoring a `checkpoint.db` backup taken mid-run resumes active run reconciliation and preserves cumulative completed-run counters without double-counting already-checkpointed runs. Before restoring a backup, stop `hcp2otel`, replace `checkpoint.db` atomically (removing stale `checkpoint.lock` only after confirming no `hcp2otel` process is running), and run `--check-config` before restarting. If `checkpoint.db` is unrecoverably corrupt, restore from backup or move the corrupt file aside and restart with a clean directory (initial lookback starts `1h` back by default).

### Operations, dashboard and ingress

- [Admin, health, and status page](admin.md) - `/healthz`, `/readyz` (stays `200` with `"degraded": true` during partial upstream outages; `503` only on local fatal failures), and redacted `/status` / `/admin` operational views.
- [Grafana dashboard and Prometheus alerts](observability.md) - provision or import the HCP Terraform dashboard, choose filters and check collection freshness before acting on an alert.
- [Webhook notifications](webhooks.md) - isolated `webhook.listen` ingress, TLS proxy termination, constant-time HMAC-SHA512 verification, polling repair guarantees, and [what webhooks add to polling](webhooks.md#what-webhooks-add-to-polling).

## Known limitations and excluded surfaces

- **Single-writer architecture**: Horizontal sharding across multiple instances requires partitioning organisations across separate `hcp2otel` deployments and state directories.
- **Strict read-only and metadata-only boundary**: `hcp2otel` never performs writes (`POST`/`PATCH`/`DELETE`) to HCP Terraform and never creates notification configurations or tokens automatically. Endpoints exposing state contents/downloads/outputs, variable values, plan JSON, task/policy console logs, credentials, or beta developer-portal/provider-set payloads are permanently barred in [the API surface classification](https://github.com/rknightion/hcp2otel/blob/main/reference/api-surface.md).
- **Audit token type**: the audit trail needs an audit trail token or an organisation token. With a user token the API answers `200` with an empty list, so the `audit` collector looks healthy and exports no events.
- **Secret rotation requires restart**: Token and webhook secret files/env vars are resolved once at startup; rotate by updating the mounted secret and restarting `hcp2otel`.

### Live verification limits

[The initial live run](https://github.com/rknightion/hcp2otel/issues/35) compared selected exporter results with direct HCP Terraform API reads. Results only apply to the access and edition tested. Audit events, native metrics, stack deployments, notification delivery, unified HCP accounts and UI comparison still need separate verification.

On 17 December 2026 read-only checks returned `200` for project, workspace, current assessment and registry module reads. Both Explorer views (`modules` and `workspaces`) returned `404`. Access to the registry list alone cannot establish which versions workspaces use.

The module fixtures follow the [Explorer API reference](https://developer.hashicorp.com/terraform/cloud-docs/api-docs/explorer). It documents the module fields and comma-separated workspace list but shows a response for workspaces only. The module response envelope and hyphenated keys are inferred from that example. The exact response keys, source formats, joins and pagination still need a successful live module read. See [outstanding live checks](https://github.com/rknightion/hcp2otel/issues/150).

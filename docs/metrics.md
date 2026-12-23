---
kind: reference
reader: operator
---

<!-- Code generated from internal/telemetry. DO NOT EDIT. -->
<!-- Regenerate with: UPDATE_DOCS=1 go test ./internal/telemetry -run TestMetricReferenceUpToDate -->

# Metric Reference

This reference is generated from the `internal/telemetry` instrument catalogue.
OTLP push and Prometheus pull expose the same observations; do not ingest both copies into the same backend without filtering.

## Resource identity

| OTLP attribute | Prometheus label | Value |
| --- | --- | --- |
| `service.name` | `service_name` | Fixed `hcp2otel` |
| `service.version` | `service_version` | Build version (`dev` when unset) |
| `service.instance.id` | `service_instance_id` | Unique RFC 4122 UUID v4 per process |

## Scoping, cardinality and privacy rules

- Every scoped observation carries `hcp.organization.id` and a mandatory `scope` label (`organization`, `project`, `workspace`, or `global`). Filter to one `scope` before summing to avoid double-counting rollups.
- Workspace-scoped series admit the first 1000 visible workspace IDs per organization by default (configurable down to 0) in deterministic `SHA-256(org_id || 0x00 || workspace_id)` order. Organization and project rollups always stay complete, and overflow is reported via `hcp2otel.cardinality.excluded`.
- Histograms stay at `organization` scope and declare explicit bucket boundaries.
- Only the two inventory info gauges carry display names. They expose one current name per ID by default. Names retain spaces and Unicode, drop control characters and stop at 128 UTF-8 bytes. Disable `signals.names.metrics` if your naming scheme includes sensitive information.
- Module metrics use registry coordinates and versions. `signals.module_usage.limit` bounds their distinct pairs per organisation. Usage beyond that limit counts towards `other`.
- Keep run IDs, actor IDs, free text, URLs, arbitrary tags, token identifiers, emails, IPs and raw payloads off metrics.
- Prometheus names translate dots to underscores and append conventional unit (`_seconds`, etc.) and `_total` counter suffixes at most once. Histograms emit `_bucket`, `_sum` and `_count` series.

## Catalogue summary

| OTLP name | Prometheus family | Type | Unit | Scopes | Collector | Default | Sensitivity | Availability |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `hcp.terraform.workspace.count` | `hcp_terraform_workspace_count` | gauge | `{workspace}` | `organization`, `project`, `workspace` | `inventory` | default | low | All HCP Terraform editions (workspace read permission; Explorer preferred when permitted). |
| `hcp.terraform.workspace.info` | `hcp_terraform_workspace_info` | gauge | `{workspace}` | `workspace` | `inventory` | default | medium | Visible workspaces with a safe name when signals.names.metrics is enabled. |
| `hcp.terraform.project.info` | `hcp_terraform_project_info` | gauge | `{project}` | `project` | `inventory` | default | medium | Visible projects with a safe name when signals.names.metrics is enabled. |
| `hcp.terraform.resource.count` | `hcp_terraform_resource_count` | gauge | `{resource}` | `organization`, `project`, `workspace` | `inventory` | default | low | Requires Explorer access. Missing and null RUM counts are omitted. |
| `hcp.terraform.resource.all.count` | `hcp_terraform_resource_all_count` | gauge | `{resource}` | `organization`, `project`, `workspace` | `inventory` | default | low | Workspace read permission with signals.workspace_detail.metrics enabled. No Explorer access required. |
| `hcp.terraform.workspace.run_failures` | `hcp_terraform_workspace_run_failures` | gauge | `{run}` | `workspace` | `inventory` | default | low | All HCP Terraform editions (workspace read permission; admitted workspaces only). |
| `hcp.terraform.workspace.policy_check_failures` | `hcp_terraform_workspace_policy_check_failures` | gauge | `{check}` | `workspace` | `inventory` | default | low | All HCP Terraform editions (workspace read permission; admitted workspaces only). |
| `hcp.terraform.workspace.plan.duration.average` | `hcp_terraform_workspace_plan_duration_average_seconds` | gauge | `s` | `workspace` | `inventory` | default | low | All HCP Terraform editions (workspace read permission; admitted workspaces only). |
| `hcp.terraform.workspace.apply.duration.average` | `hcp_terraform_workspace_apply_duration_average_seconds` | gauge | `s` | `workspace` | `inventory` | default | low | All HCP Terraform editions (workspace read permission; admitted workspaces only). |
| `hcp.terraform.workspace.kpi.runs` | `hcp_terraform_workspace_kpi_runs` | gauge | `{run}` | `workspace` | `inventory` | default | low | All HCP Terraform editions (workspace read permission; admitted workspaces only). |
| `hcp.terraform.workspace.idle.count` | `hcp_terraform_workspace_idle_count` | gauge | `{workspace}` | `organization`, `project` | `inventory` | default | low | All HCP Terraform editions (workspace read permission). |
| `hcp.terraform.workspace.setting.count` | `hcp_terraform_workspace_setting_count` | gauge | `{workspace}` | `organization`, `project` | `inventory` | default | low | All HCP Terraform editions (workspace read permission). |
| `hcp.terraform.workspace.terraform_version.count` | `hcp_terraform_workspace_terraform_version_count` | gauge | `{workspace}` | `organization`, `project` | `inventory` | default | low | All HCP Terraform editions (workspace read permission). |
| `hcp.terraform.workspace.workflow.count` | `hcp_terraform_workspace_workflow_count` | gauge | `{workspace}` | `organization`, `project` | `inventory` | default | low | All HCP Terraform editions (workspace read permission). |
| `hcp.terraform.run.active` | `hcp_terraform_run_active` | gauge | `{run}` | `organization`, `project`, `workspace` | `runs` | default | low | All HCP Terraform editions (run read permission). |
| `hcp.terraform.run.completed` | `hcp_terraform_run_completed_total` | counter | `{run}` | `organization`, `project`, `workspace` | `runs` | default | low | All HCP Terraform editions (run read permission). |
| `hcp.terraform.run.duration` | `hcp_terraform_run_duration_seconds` | histogram | `s` | `organization` | `runs` | default | low | All HCP Terraform editions (computed only from ordered source timestamps; organization scope). |
| `hcp.terraform.run.active.oldest_age` | `hcp_terraform_run_active_oldest_age_seconds` | gauge | `s` | `organization`, `project` | `runs` | default | low | All HCP Terraform editions (run read permission; organization and project scope). |
| `hcp.terraform.run.created` | `hcp_terraform_run_created_total` | counter | `{run}` | `organization`, `project`, `workspace` | `runs` | default | low | All HCP Terraform editions (run read permission). |
| `hcp.terraform.assessment.count` | `hcp_terraform_assessment_count` | gauge | `{workspace}` | `organization`, `project`, `workspace` | `assessments` | default | low | Standard or Premium with health assessments enabled (workspace read permission). |
| `hcp.terraform.assessment.resource.count` | `hcp_terraform_assessment_resource_count` | gauge | `{resource}` | `organization`, `project`, `workspace` | `assessments` | default | low | Readable health assessment results with signals.assessment_detail.metrics enabled. |
| `hcp.terraform.agent.count` | `hcp_terraform_agent_count` | gauge | `{agent}` | `organization` | `agents` | default | low | Plan-dependent agent allowance (agent pool read permission). |
| `hcp.terraform.policy.count` | `hcp_terraform_policy_count` | gauge | `{check}` | `organization`, `project`, `workspace` | `policy` | opt-in | low | Free (limited), Standard or Premium (run read permission). |
| `hcp.terraform.token.count` | `hcp_terraform_token_count` | gauge | `{token}` | `organization` | `tokens` | opt-in | medium | Organization token or explicit team token read grant. |
| `hcp.terraform.cost.delta` | `hcp_terraform_cost_delta` | gauge | `{currency}` | `organization`, `project`, `workspace` | `cost` | opt-in | medium | Standard or Premium with cost estimation enabled (run read permission). |
| `io.m7kni.exporter.collector.last_success.timestamp` | `io_m7kni_exporter_collector_last_success_timestamp_seconds` | gauge | `s` | `organization` | `exporter` | always | low | Emitted once the collector has succeeded. A missing series means it never has. |
| `io.m7kni.exporter.collector.duration` | `io_m7kni_exporter_collector_duration_seconds` | histogram | `s` | `global`, `organization` | `exporter` | always | low | Always emitted by hcp2otel. The scope is global until the organisation ID is known. |
| `io.m7kni.exporter.collector.errors` | `io_m7kni_exporter_collector_errors_total` | counter | `{error}` | `global`, `organization` | `exporter` | always | low | Always emitted by hcp2otel. The scope is global until the organisation ID is known. |
| `hcp2otel.collection.status` | `hcp2otel_collection_status` | gauge | `{collector}` | `organization` | `exporter` | always | low | Always emitted by hcp2otel. |
| `hcp2otel.collection.failure` | `hcp2otel_collection_failure` | gauge | `{collector}` | `organization` | `exporter` | always | low | Always emitted by hcp2otel. |
| `http.client.request.duration` | `http_client_request_duration_seconds` | histogram | `s` | `global`, `organization` | `exporter` | always | low | One sample per attempt, retries included. The scope is global until the organisation ID is known. |
| `otel.sdk.exporter.log.exported` | `otel_sdk_exporter_log_exported_total` | counter | `{log_record}` | `global` | `exporter` | always | low | Emitted when OTLP logs are on. Records kept for another attempt count again when it finishes. |
| `otel.sdk.exporter.metric_data_point.exported` | `otel_sdk_exporter_metric_data_point_exported_total` | counter | `{data_point}` | `global` | `exporter` | always | low | Emitted when OTLP metrics are on. |
| `otel.sdk.exporter.span.exported` | `otel_sdk_exporter_span_exported_total` | counter | `{span}` | `global` | `exporter` | always | low | Emitted when self tracing is on. |
| `hcp2otel.cardinality.excluded` | `hcp2otel_cardinality_excluded` | gauge | `{entity}` | `organization` | `exporter` | always | low | Always emitted by hcp2otel. |
| `hcp.terraform.module.workspace.count` | `hcp_terraform_module_workspace_count` | gauge | `{workspace}` | `organization`, `project` | `module_usage` | default | medium | Explorer modules access. Project counts require a matching workspace in inventory. |
| `hcp.terraform.module.latest_version.info` | `hcp_terraform_module_latest_version_info` | gauge | `{module}` | `organization` | `module_usage` | default | medium | Explorer modules access and a known stable private registry version. |
| `hcp.terraform.module.adoption.count` | `hcp_terraform_module_adoption_count` | gauge | `{workspace}` | `organization`, `project` | `module_usage` | default | medium | Explorer modules access, a known private latest stable version and complete workspace and project joins. |

## Family details

### `hcp.terraform.workspace.count`

Number of visible HCP Terraform workspaces partitioned by execution mode and lock state.

- **Prometheus family**: `hcp_terraform_workspace_count` (series: `hcp_terraform_workspace_count`)
- **Type and unit**: `gauge`, unit `{workspace}`
- **Allowed scopes**: `organization`, `project`, `workspace`
- **Collector**: `inventory` (default)
- **Sensitivity**: `low`
- **Availability**: All HCP Terraform editions (workspace read permission; Explorer preferred when permitted).
- **Extra dimensions**:
  - `execution_mode` (Prometheus: `execution_mode`): Workspace execution mode. Allowed values: `remote`, `local`, `agent`, `unknown`.
  - `lock_state` (Prometheus: `lock_state`): Workspace lock state. Allowed values: `locked`, `unlocked`, `unknown`.

### `hcp.terraform.workspace.info`

One per admitted workspace with its current name. Join by organisation and workspace ID.

- **Prometheus family**: `hcp_terraform_workspace_info` (series: `hcp_terraform_workspace_info`)
- **Type and unit**: `gauge`, unit `{workspace}`
- **Allowed scopes**: `workspace`
- **Collector**: `inventory` (default)
- **Sensitivity**: `medium`
- **Availability**: Visible workspaces with a safe name when signals.names.metrics is enabled.
- **Extra dimensions**:
  - `workspace_name` (Prometheus: `workspace_name`): Current workspace name. Bounded entity (`workspace`).

### `hcp.terraform.project.info`

One per visible project with its current name. Join by organisation and project ID.

- **Prometheus family**: `hcp_terraform_project_info` (series: `hcp_terraform_project_info`)
- **Type and unit**: `gauge`, unit `{project}`
- **Allowed scopes**: `project`
- **Collector**: `inventory` (default)
- **Sensitivity**: `medium`
- **Availability**: Visible projects with a safe name when signals.names.metrics is enabled.
- **Extra dimensions**:
  - `project_name` (Prometheus: `project_name`): Current project name. Bounded entity (`project`).

### `hcp.terraform.resource.count`

Billable resources under management (RUM) from Explorer current-rum-count. This count excludes data sources. Rollups sum known values only.

- **Prometheus family**: `hcp_terraform_resource_count` (series: `hcp_terraform_resource_count`)
- **Type and unit**: `gauge`, unit `{resource}`
- **Allowed scopes**: `organization`, `project`, `workspace`
- **Collector**: `inventory` (default)
- **Sensitivity**: `low`
- **Availability**: Requires Explorer access. Missing and null RUM counts are omitted.
- **Extra dimensions**: none (structural scope and entity IDs only)

### `hcp.terraform.resource.all.count`

Total resources in workspace state from the workspaces API resource-count field, including managed resources and data sources. Rollups sum known values only.

- **Prometheus family**: `hcp_terraform_resource_all_count` (series: `hcp_terraform_resource_all_count`)
- **Type and unit**: `gauge`, unit `{resource}`
- **Allowed scopes**: `organization`, `project`, `workspace`
- **Collector**: `inventory` (default)
- **Sensitivity**: `low`
- **Availability**: Workspace read permission with signals.workspace_detail.metrics enabled. No Explorer access required.
- **Extra dimensions**: none (structural scope and entity IDs only)

### `hcp.terraform.workspace.run_failures`

Run failures in the workspace KPI window reported by the workspaces list; omitted when the upstream value is null.

- **Prometheus family**: `hcp_terraform_workspace_run_failures` (series: `hcp_terraform_workspace_run_failures`)
- **Type and unit**: `gauge`, unit `{run}`
- **Allowed scopes**: `workspace`
- **Collector**: `inventory` (default)
- **Sensitivity**: `low`
- **Availability**: All HCP Terraform editions (workspace read permission; admitted workspaces only).
- **Extra dimensions**: none (structural scope and entity IDs only)

### `hcp.terraform.workspace.policy_check_failures`

Policy check failures in the workspace KPI window reported by the workspaces list; omitted when the upstream value is null.

- **Prometheus family**: `hcp_terraform_workspace_policy_check_failures` (series: `hcp_terraform_workspace_policy_check_failures`)
- **Type and unit**: `gauge`, unit `{check}`
- **Allowed scopes**: `workspace`
- **Collector**: `inventory` (default)
- **Sensitivity**: `low`
- **Availability**: All HCP Terraform editions (workspace read permission; admitted workspaces only).
- **Extra dimensions**: none (structural scope and entity IDs only)

### `hcp.terraform.workspace.plan.duration.average`

Average plan duration in the workspace KPI window reported by the workspaces list; omitted when the upstream value is null.

- **Prometheus family**: `hcp_terraform_workspace_plan_duration_average_seconds` (series: `hcp_terraform_workspace_plan_duration_average_seconds`)
- **Type and unit**: `gauge`, unit `s`
- **Allowed scopes**: `workspace`
- **Collector**: `inventory` (default)
- **Sensitivity**: `low`
- **Availability**: All HCP Terraform editions (workspace read permission; admitted workspaces only).
- **Extra dimensions**: none (structural scope and entity IDs only)

### `hcp.terraform.workspace.apply.duration.average`

Average apply duration in the workspace KPI window reported by the workspaces list; omitted when the upstream value is null.

- **Prometheus family**: `hcp_terraform_workspace_apply_duration_average_seconds` (series: `hcp_terraform_workspace_apply_duration_average_seconds`)
- **Type and unit**: `gauge`, unit `s`
- **Allowed scopes**: `workspace`
- **Collector**: `inventory` (default)
- **Sensitivity**: `low`
- **Availability**: All HCP Terraform editions (workspace read permission; admitted workspaces only).
- **Extra dimensions**: none (structural scope and entity IDs only)

### `hcp.terraform.workspace.kpi.runs`

Number of runs the workspace KPI values are based on; omitted when the upstream value is null.

- **Prometheus family**: `hcp_terraform_workspace_kpi_runs` (series: `hcp_terraform_workspace_kpi_runs`)
- **Type and unit**: `gauge`, unit `{run}`
- **Allowed scopes**: `workspace`
- **Collector**: `inventory` (default)
- **Sensitivity**: `low`
- **Availability**: All HCP Terraform editions (workspace read permission; admitted workspaces only).
- **Extra dimensions**: none (structural scope and entity IDs only)

### `hcp.terraform.workspace.idle.count`

Number of visible workspaces by time since their latest change, measured at collection time.

- **Prometheus family**: `hcp_terraform_workspace_idle_count` (series: `hcp_terraform_workspace_idle_count`)
- **Type and unit**: `gauge`, unit `{workspace}`
- **Allowed scopes**: `organization`, `project`
- **Collector**: `inventory` (default)
- **Sensitivity**: `low`
- **Availability**: All HCP Terraform editions (workspace read permission).
- **Extra dimensions**:
  - `idle_band` (Prometheus: `idle_band`): Time since the workspace latest change; unknown when the upstream timestamp is missing. Allowed values: `0-7d`, `7-30d`, `30-90d`, `90d+`, `unknown`.

### `hcp.terraform.workspace.setting.count`

Number of visible workspaces by boolean setting and value; workspaces with an unreported setting are not counted for it.

- **Prometheus family**: `hcp_terraform_workspace_setting_count` (series: `hcp_terraform_workspace_setting_count`)
- **Type and unit**: `gauge`, unit `{workspace}`
- **Allowed scopes**: `organization`, `project`
- **Collector**: `inventory` (default)
- **Sensitivity**: `low`
- **Availability**: All HCP Terraform editions (workspace read permission).
- **Extra dimensions**:
  - `setting` (Prometheus: `setting`): Workspace setting name. Allowed values: `queue_all_runs`, `speculative_enabled`, `global_remote_state`, `project_remote_state`, `allow_destroy_plan`, `file_triggers_enabled`, `auto_apply_run_trigger`, `auto_destroy_scheduled`, `unknown`.
  - `enabled` (Prometheus: `enabled`): Whether the setting is enabled. Allowed values: `true`, `false`, `unknown`.

### `hcp.terraform.workspace.terraform_version.count`

Number of visible workspaces by Terraform MAJOR.MINOR version and whether it is pinned exactly or set by a constraint.

- **Prometheus family**: `hcp_terraform_workspace_terraform_version_count` (series: `hcp_terraform_workspace_terraform_version_count`)
- **Type and unit**: `gauge`, unit `{workspace}`
- **Allowed scopes**: `organization`, `project`
- **Collector**: `inventory` (default)
- **Sensitivity**: `low`
- **Availability**: All HCP Terraform editions (workspace read permission).
- **Extra dimensions**:
  - `terraform_version_minor` (Prometheus: `terraform_version_minor`): Terraform MAJOR.MINOR version (for a constraint, the first version in it), latest, or unknown when the setting is empty or unparseable. Allowed values: `0.11`, `0.12`, `0.13`, `0.14`, `0.15`, `1.0`, `1.1`, `1.2`, `1.3`, `1.4`, `1.5`, `1.6`, `1.7`, `1.8`, `1.9`, `1.10`, `1.11`, `1.12`, `1.13`, `1.14`, `1.15`, `1.16`, `1.17`, `1.18`, `1.19`, `1.20`, `1.21`, `1.22`, `1.23`, `1.24`, `1.25`, `1.26`, `1.27`, `1.28`, `1.29`, `1.30`, `1.31`, `1.32`, `1.33`, `1.34`, `1.35`, `1.36`, `1.37`, `1.38`, `1.39`, `1.40`, `2.0`, `2.1`, `2.2`, `2.3`, `2.4`, `2.5`, `latest`, `unknown`.
  - `version_constraint` (Prometheus: `version_constraint`): Whether the workspace pins an exact version or sets a constraint such as ~> 1.15 or latest. Allowed values: `exact`, `constraint`, `unknown`.

### `hcp.terraform.workspace.workflow.count`

Number of visible workspaces by workflow (VCS-driven or API/CLI) and VCS provider.

- **Prometheus family**: `hcp_terraform_workspace_workflow_count` (series: `hcp_terraform_workspace_workflow_count`)
- **Type and unit**: `gauge`, unit `{workspace}`
- **Allowed scopes**: `organization`, `project`
- **Collector**: `inventory` (default)
- **Sensitivity**: `low`
- **Availability**: All HCP Terraform editions (workspace read permission).
- **Extra dimensions**:
  - `workflow` (Prometheus: `workflow`): vcs when the workspace has a VCS repository, otherwise api_or_cli. Allowed values: `vcs`, `api_or_cli`, `unknown`.
  - `vcs_provider` (Prometheus: `vcs_provider`): VCS service provider, other for an unlisted provider, none without a VCS repository. Allowed values: `github`, `github_enterprise`, `github_app`, `gitlab_hosted`, `gitlab_community_edition`, `gitlab_enterprise_edition`, `bitbucket_hosted`, `bitbucket_server`, `bitbucket_data_center`, `ado_services`, `ado_server`, `other`, `none`, `unknown`.

### `hcp.terraform.run.active`

Number of currently active HCP Terraform runs by phase.

- **Prometheus family**: `hcp_terraform_run_active` (series: `hcp_terraform_run_active`)
- **Type and unit**: `gauge`, unit `{run}`
- **Allowed scopes**: `organization`, `project`, `workspace`
- **Collector**: `runs` (default)
- **Sensitivity**: `low`
- **Availability**: All HCP Terraform editions (run read permission).
- **Extra dimensions**:
  - `phase` (Prometheus: `phase`): Current active run phase. Allowed values: `pending`, `queued`, `planning`, `cost_estimating`, `policy_checking`, `awaiting_confirmation`, `applying`, `unknown`.

### `hcp.terraform.run.completed`

Cumulative count of HCP Terraform runs reaching a terminal outcome.

- **Prometheus family**: `hcp_terraform_run_completed_total` (series: `hcp_terraform_run_completed_total`)
- **Type and unit**: `counter`, unit `{run}`
- **Allowed scopes**: `organization`, `project`, `workspace`
- **Collector**: `runs` (default)
- **Sensitivity**: `low`
- **Availability**: All HCP Terraform editions (run read permission).
- **Extra dimensions**:
  - `outcome` (Prometheus: `outcome`): Terminal run outcome. Allowed values: `applied`, `planned_and_finished`, `planned_and_saved`, `errored`, `canceled`, `discarded`, `policy_soft_failed`, `unknown`.
  - `operation` (Prometheus: `operation`): Run operation type. Allowed values: `plan_apply`, `plan_only`, `refresh_only`, `destroy`, `save_plan`, `unknown`.

### `hcp.terraform.run.duration`

Distribution of HCP Terraform run phase durations computed from ordered source timestamps.

- **Prometheus family**: `hcp_terraform_run_duration_seconds` (series: `hcp_terraform_run_duration_seconds_bucket`, `hcp_terraform_run_duration_seconds_sum`, `hcp_terraform_run_duration_seconds_count`)
- **Type and unit**: `histogram`, unit `s`
- **Allowed scopes**: `organization`
- **Collector**: `runs` (default)
- **Sensitivity**: `low`
- **Availability**: All HCP Terraform editions (computed only from ordered source timestamps; organization scope).
- **Buckets (`s`)**: `1`, `5`, `10`, `30`, `60`, `120`, `300`, `600`, `1200`, `1800`, `3600` (`14` Prometheus series per label set including `+Inf`, `_sum` and `_count`)
- **Extra dimensions**:
  - `phase` (Prometheus: `phase`): Measured run phase. Allowed values: `queue`, `plan`, `apply`, `total`, `unknown`.
  - `outcome` (Prometheus: `outcome`): Terminal run outcome. Allowed values: `applied`, `planned_and_finished`, `planned_and_saved`, `errored`, `canceled`, `discarded`, `unknown`.

### `hcp.terraform.run.active.oldest_age`

Age of the oldest currently active HCP Terraform run in each phase, measured from entering its current status (creation time when the status timestamp is absent). Absent for phases with no active run.

- **Prometheus family**: `hcp_terraform_run_active_oldest_age_seconds` (series: `hcp_terraform_run_active_oldest_age_seconds`)
- **Type and unit**: `gauge`, unit `s`
- **Allowed scopes**: `organization`, `project`
- **Collector**: `runs` (default)
- **Sensitivity**: `low`
- **Availability**: All HCP Terraform editions (run read permission; organization and project scope).
- **Extra dimensions**:
  - `phase` (Prometheus: `phase`): Current active run phase. Allowed values: `pending`, `queued`, `planning`, `cost_estimating`, `policy_checking`, `awaiting_confirmation`, `applying`, `unknown`.

### `hcp.terraform.run.created`

Cumulative count of HCP Terraform runs first observed by the collector, by creation source and operation.

- **Prometheus family**: `hcp_terraform_run_created_total` (series: `hcp_terraform_run_created_total`)
- **Type and unit**: `counter`, unit `{run}`
- **Allowed scopes**: `organization`, `project`, `workspace`
- **Collector**: `runs` (default)
- **Sensitivity**: `low`
- **Availability**: All HCP Terraform editions (run read permission).
- **Extra dimensions**:
  - `source` (Prometheus: `source`): How the run was created. Allowed values: `tfe-configuration-version`, `tfe-api`, `tfe-ui`, `unknown`.
  - `operation` (Prometheus: `operation`): Run operation type. Allowed values: `plan_apply`, `plan_only`, `refresh_only`, `destroy`, `save_plan`, `unknown`.

### `hcp.terraform.assessment.count`

Number of visible HCP Terraform workspaces by health assessment result.

- **Prometheus family**: `hcp_terraform_assessment_count` (series: `hcp_terraform_assessment_count`)
- **Type and unit**: `gauge`, unit `{workspace}`
- **Allowed scopes**: `organization`, `project`, `workspace`
- **Collector**: `assessments` (default)
- **Sensitivity**: `low`
- **Availability**: Standard or Premium with health assessments enabled (workspace read permission).
- **Extra dimensions**:
  - `result` (Prometheus: `result`): assessment_failed means the assessment could not run successfully. failed_checks means the assessment ran and checks failed. disabled covers local execution or assessments switched off and not enforced by the organisation. Allowed values: `clean`, `drifted`, `assessment_failed`, `failed_checks`, `stale`, `never_assessed`, `disabled`, `unknown`.

### `hcp.terraform.assessment.resource.count`

Resources grouped by drift state from the latest assessment. Missing counts are omitted. Rollups sum known counts across all visible workspaces.

- **Prometheus family**: `hcp_terraform_assessment_resource_count` (series: `hcp_terraform_assessment_resource_count`)
- **Type and unit**: `gauge`, unit `{resource}`
- **Allowed scopes**: `organization`, `project`, `workspace`
- **Collector**: `assessments` (default)
- **Sensitivity**: `low`
- **Availability**: Readable health assessment results with signals.assessment_detail.metrics enabled.
- **Extra dimensions**:
  - `drift_state` (Prometheus: `drift_state`): Assessment resource classification. Unknown counts produce no point. Allowed values: `drifted`, `undrifted`, `unknown`.

### `hcp.terraform.agent.count`

Number of HCP Terraform agents by pool identifier and reported status.

- **Prometheus family**: `hcp_terraform_agent_count` (series: `hcp_terraform_agent_count`)
- **Type and unit**: `gauge`, unit `{agent}`
- **Allowed scopes**: `organization`
- **Collector**: `agents` (default)
- **Sensitivity**: `low`
- **Availability**: Plan-dependent agent allowance (agent pool read permission).
- **Extra dimensions**:
  - `pool` (Prometheus: `pool`): Agent pool identifier. Bounded entity (`agent_pool`).
  - `status` (Prometheus: `status`): Reported agent status. Allowed values: `idle`, `busy`, `exited`, `errored`, `unknown`.

### `hcp.terraform.policy.count`

Number of HCP Terraform policy checks by enforcement level and outcome.

- **Prometheus family**: `hcp_terraform_policy_count` (series: `hcp_terraform_policy_count`)
- **Type and unit**: `gauge`, unit `{check}`
- **Allowed scopes**: `organization`, `project`, `workspace`
- **Collector**: `policy` (opt-in)
- **Sensitivity**: `low`
- **Availability**: Free (limited), Standard or Premium (run read permission).
- **Extra dimensions**:
  - `enforcement` (Prometheus: `enforcement`): Policy enforcement level. Allowed values: `advisory`, `soft_mandatory`, `hard_mandatory`, `unknown`.
  - `result` (Prometheus: `result`): Policy evaluation result. Allowed values: `passed`, `soft_failed`, `hard_failed`, `overridden`, `errored`, `canceled`, `unknown`.

### `hcp.terraform.token.count`

Number of visible team tokens grouped by UTC expiry band without token identifiers.

- **Prometheus family**: `hcp_terraform_token_count` (series: `hcp_terraform_token_count`)
- **Type and unit**: `gauge`, unit `{token}`
- **Allowed scopes**: `organization`
- **Collector**: `tokens` (opt-in)
- **Sensitivity**: `medium`
- **Availability**: Organization token or explicit team token read grant.
- **Extra dimensions**:
  - `expiry_band` (Prometheus: `expiry_band`): UTC expiry horizon band. Allowed values: `expired`, `0-7d`, `7-30d`, `later`, `none`, `unknown`.

### `hcp.terraform.cost.delta`

Aggregate monthly cost estimate delta when cost estimation is enabled and currency is known.

- **Prometheus family**: `hcp_terraform_cost_delta` (series: `hcp_terraform_cost_delta`)
- **Type and unit**: `gauge`, unit `{currency}`
- **Allowed scopes**: `organization`, `project`, `workspace`
- **Collector**: `cost` (opt-in)
- **Sensitivity**: `medium`
- **Availability**: Standard or Premium with cost estimation enabled (run read permission).
- **Extra dimensions**:
  - `currency` (Prometheus: `currency`): ISO-4217 currency code. Allowed values: `USD`, `EUR`, `GBP`, `CAD`, `AUD`, `JPY`, `CHF`, `SEK`, `NOK`, `DKK`, `SGD`, `NZD`, `unknown`.

### `io.m7kni.exporter.collector.last_success.timestamp`

Unix time at which the collector last finished a collection without failing.

- **Prometheus family**: `io_m7kni_exporter_collector_last_success_timestamp_seconds` (series: `io_m7kni_exporter_collector_last_success_timestamp_seconds`)
- **Type and unit**: `gauge`, unit `s`
- **Allowed scopes**: `organization`
- **Collector**: `exporter` (always)
- **Sensitivity**: `low`
- **Availability**: Emitted once the collector has succeeded. A missing series means it never has.
- **Extra dimensions**:
  - `io.m7kni.exporter.collector.name` (Prometheus: `io_m7kni_exporter_collector_name`): Collector stream name. Allowed values: `inventory`, `runs`, `assessments`, `agents`, `policy`, `tokens`, `cost`, `audit`, `native_metrics`, `state`, `stacks`, `registry`, `module_usage`, `governance`, `rundetail`, `run_details`, `subscription`, `vcs`, `webhooks`, `unknown`.

### `io.m7kni.exporter.collector.duration`

Time one collection took, whether it succeeded or failed.

- **Prometheus family**: `io_m7kni_exporter_collector_duration_seconds` (series: `io_m7kni_exporter_collector_duration_seconds_bucket`, `io_m7kni_exporter_collector_duration_seconds_sum`, `io_m7kni_exporter_collector_duration_seconds_count`)
- **Type and unit**: `histogram`, unit `s`
- **Allowed scopes**: `global`, `organization`
- **Collector**: `exporter` (always)
- **Sensitivity**: `low`
- **Availability**: Always emitted by hcp2otel. The scope is global until the organisation ID is known.
- **Buckets (`s`)**: `0.1`, `0.5`, `1`, `5`, `10`, `30`, `60`, `120`, `300`, `600`, `1800` (`14` Prometheus series per label set including `+Inf`, `_sum` and `_count`)
- **Extra dimensions**:
  - `io.m7kni.exporter.collector.name` (Prometheus: `io_m7kni_exporter_collector_name`): Collector stream name. Allowed values: `inventory`, `runs`, `assessments`, `agents`, `policy`, `tokens`, `cost`, `audit`, `native_metrics`, `state`, `stacks`, `registry`, `module_usage`, `governance`, `rundetail`, `run_details`, `subscription`, `vcs`, `webhooks`, `unknown`.
  - `error.type` (Prometheus: `error_type`): Failure class of a failed collection. Absent when the collection succeeded. Allowed values: `transient`, `rate_limited`, `denied`, `canceled`, `permanent`, `unavailable`, `unknown`.

### `io.m7kni.exporter.collector.errors`

Errors a collector met, including those that did not fail the whole collection.

- **Prometheus family**: `io_m7kni_exporter_collector_errors_total` (series: `io_m7kni_exporter_collector_errors_total`)
- **Type and unit**: `counter`, unit `{error}`
- **Allowed scopes**: `global`, `organization`
- **Collector**: `exporter` (always)
- **Sensitivity**: `low`
- **Availability**: Always emitted by hcp2otel. The scope is global until the organisation ID is known.
- **Extra dimensions**:
  - `io.m7kni.exporter.collector.name` (Prometheus: `io_m7kni_exporter_collector_name`): Collector stream name. Allowed values: `inventory`, `runs`, `assessments`, `agents`, `policy`, `tokens`, `cost`, `audit`, `native_metrics`, `state`, `stacks`, `registry`, `module_usage`, `governance`, `rundetail`, `run_details`, `subscription`, `vcs`, `webhooks`, `unknown`.
  - `error.type` (Prometheus: `error_type`): Class of the error. Allowed values: `transient`, `rate_limited`, `denied`, `canceled`, `permanent`, `unavailable`, `unknown`.

### `hcp2otel.collection.status`

Collector coverage state indicator (1 for the active state, 0 otherwise).

- **Prometheus family**: `hcp2otel_collection_status` (series: `hcp2otel_collection_status`)
- **Type and unit**: `gauge`, unit `{collector}`
- **Allowed scopes**: `organization`
- **Collector**: `exporter` (always)
- **Sensitivity**: `low`
- **Availability**: Always emitted by hcp2otel.
- **Extra dimensions**:
  - `io.m7kni.exporter.collector.name` (Prometheus: `io_m7kni_exporter_collector_name`): Collector stream name. Allowed values: `inventory`, `runs`, `assessments`, `agents`, `policy`, `tokens`, `cost`, `audit`, `native_metrics`, `state`, `stacks`, `registry`, `module_usage`, `governance`, `rundetail`, `run_details`, `subscription`, `vcs`, `webhooks`, `unknown`.
  - `coverage` (Prometheus: `coverage`): Collector visibility and freshness state. Allowed values: `healthy`, `partial`, `stale`, `denied`, `unavailable`, `unknown`.

### `hcp2otel.collection.failure`

Scheduler failure class of the last collector run (1 for the active class, 0 otherwise); unavailable marks a stable capability answer such as a feature the plan does not offer.

- **Prometheus family**: `hcp2otel_collection_failure` (series: `hcp2otel_collection_failure`)
- **Type and unit**: `gauge`, unit `{collector}`
- **Allowed scopes**: `organization`
- **Collector**: `exporter` (always)
- **Sensitivity**: `low`
- **Availability**: Always emitted by hcp2otel.
- **Extra dimensions**:
  - `io.m7kni.exporter.collector.name` (Prometheus: `io_m7kni_exporter_collector_name`): Collector stream name. Allowed values: `inventory`, `runs`, `assessments`, `agents`, `policy`, `tokens`, `cost`, `audit`, `native_metrics`, `state`, `stacks`, `registry`, `module_usage`, `governance`, `rundetail`, `run_details`, `subscription`, `vcs`, `webhooks`, `unknown`.
  - `failure_class` (Prometheus: `failure_class`): Scheduler failure class of the collector's last run. Allowed values: `none`, `transient`, `rate_limited`, `denied`, `canceled`, `permanent`, `unavailable`, `unknown`.

### `http.client.request.duration`

Duration of HTTP client requests.

- **Prometheus family**: `http_client_request_duration_seconds` (series: `http_client_request_duration_seconds_bucket`, `http_client_request_duration_seconds_sum`, `http_client_request_duration_seconds_count`)
- **Type and unit**: `histogram`, unit `s`
- **Allowed scopes**: `global`, `organization`
- **Collector**: `exporter` (always)
- **Sensitivity**: `low`
- **Availability**: One sample per attempt, retries included. The scope is global until the organisation ID is known.
- **Buckets (`s`)**: `0.005`, `0.01`, `0.025`, `0.05`, `0.075`, `0.1`, `0.25`, `0.5`, `0.75`, `1`, `2.5`, `5`, `7.5`, `10` (`17` Prometheus series per label set including `+Inf`, `_sum` and `_count`)
- **Extra dimensions**:
  - `route_template` (Prometheus: `route_template`): Bounded upstream API route template (never a raw URL). Allowed values: `explorer_workspaces`, `organizations_workspaces`, `organizations_projects`, `organizations_runs`, `workspace_runs`, `run_detail`, `assessment_result`, `policy_checks`, `cost_estimate`, `agent_pools`, `agents`, `team_tokens`, `audit_trail`, `native_metrics`, `organizations`, `teams`, `plans`, `applies`, `configuration_versions`, `task_stages`, `state_versions`, `stacks`, `registry`, `notification_configurations`, `run_triggers`, `variable_sets`, `subscriptions`, `vcs`, `recoverable_items`, `workspace_transfers`, `hyok`, `organization_memberships`, `run_tasks`, `team_projects`, `unknown`.
  - `http.request.method` (Prometheus: `http_request_method`): HTTP method. Every request to HCP Terraform is a GET. Allowed values: `GET`, `unknown`.
  - `server.address` (Prometheus: `server_address`): Host of the HCP Terraform API, from api_url. Bounded entity (`api_host`).
  - `server.port` (Prometheus: `server_port`): Port of the HCP Terraform API. Bounded entity (`api_host`).
  - `http.response.status_code` (Prometheus: `http_response_status_code`): HTTP response status code. Absent when no response arrived. Allowed values: `200`, `201`, `202`, `203`, `204`, `205`, `206`, `207`, `208`, `226`, `300`, `301`, `302`, `303`, `304`, `305`, `307`, `308`, `400`, `401`, `402`, `403`, `404`, `405`, `406`, `407`, `408`, `409`, `410`, `411`, `412`, `413`, `414`, `415`, `416`, `417`, `418`, `421`, `422`, `423`, `424`, `425`, `426`, `428`, `429`, `431`, `451`, `500`, `501`, `502`, `503`, `504`, `505`, `506`, `507`, `508`, `510`, `511`, `unknown`.
  - `error.type` (Prometheus: `error_type`): Status code of an error response, or the failure class. Absent when the request succeeded. Allowed values: `400`, `401`, `402`, `403`, `404`, `405`, `406`, `407`, `408`, `409`, `410`, `411`, `412`, `413`, `414`, `415`, `416`, `417`, `418`, `421`, `422`, `423`, `424`, `425`, `426`, `428`, `429`, `431`, `451`, `500`, `501`, `502`, `503`, `504`, `505`, `506`, `507`, `508`, `510`, `511`, `transient`, `malformed`, `canceled`, `unknown`.

### `otel.sdk.exporter.log.exported`

The number of log records for which the export has finished, either successful or failed.

- **Prometheus family**: `otel_sdk_exporter_log_exported_total` (series: `otel_sdk_exporter_log_exported_total`)
- **Type and unit**: `counter`, unit `{log_record}`
- **Allowed scopes**: `global`
- **Collector**: `exporter` (always)
- **Sensitivity**: `low`
- **Availability**: Emitted when OTLP logs are on. Records kept for another attempt count again when it finishes.
- **Extra dimensions**:
  - `otel.component.type` (Prometheus: `otel_component_type`): OpenTelemetry type of the exporter. Allowed values: `otlp_http_log_exporter`, `otlp_grpc_log_exporter`, `unknown`.
  - `error.type` (Prometheus: `error_type`): Why the export failed. Absent when it succeeded. Allowed values: `timeout`, `unavailable`, `rejected`, `partial_rejection`, `queue_full`, `invalid`, `shutdown`, `unknown`.

### `otel.sdk.exporter.metric_data_point.exported`

The number of metric data points for which the export has finished, either successful or failed.

- **Prometheus family**: `otel_sdk_exporter_metric_data_point_exported_total` (series: `otel_sdk_exporter_metric_data_point_exported_total`)
- **Type and unit**: `counter`, unit `{data_point}`
- **Allowed scopes**: `global`
- **Collector**: `exporter` (always)
- **Sensitivity**: `low`
- **Availability**: Emitted when OTLP metrics are on.
- **Extra dimensions**:
  - `otel.component.type` (Prometheus: `otel_component_type`): OpenTelemetry type of the exporter. Allowed values: `otlp_http_metric_exporter`, `otlp_grpc_metric_exporter`, `unknown`.
  - `error.type` (Prometheus: `error_type`): Why the export failed. Absent when it succeeded. Allowed values: `timeout`, `unavailable`, `rejected`, `partial_rejection`, `queue_full`, `invalid`, `shutdown`, `unknown`.

### `otel.sdk.exporter.span.exported`

The number of spans for which the export has finished, either successful or failed.

- **Prometheus family**: `otel_sdk_exporter_span_exported_total` (series: `otel_sdk_exporter_span_exported_total`)
- **Type and unit**: `counter`, unit `{span}`
- **Allowed scopes**: `global`
- **Collector**: `exporter` (always)
- **Sensitivity**: `low`
- **Availability**: Emitted when self tracing is on.
- **Extra dimensions**:
  - `otel.component.type` (Prometheus: `otel_component_type`): OpenTelemetry type of the exporter. Allowed values: `otlp_http_span_exporter`, `otlp_grpc_span_exporter`, `unknown`.
  - `error.type` (Prometheus: `error_type`): Why the export failed. Absent when it succeeded. Allowed values: `timeout`, `unavailable`, `rejected`, `partial_rejection`, `queue_full`, `invalid`, `shutdown`, `unknown`.

### `hcp2otel.cardinality.excluded`

Number of visible entities omitted from entity-scoped series due to the configured cardinality limit while preserved in higher rollups.

- **Prometheus family**: `hcp2otel_cardinality_excluded` (series: `hcp2otel_cardinality_excluded`)
- **Type and unit**: `gauge`, unit `{entity}`
- **Allowed scopes**: `organization`
- **Collector**: `exporter` (always)
- **Sensitivity**: `low`
- **Availability**: Always emitted by hcp2otel.
- **Extra dimensions**:
  - `entity_type` (Prometheus: `entity_type`): Bounded entity category subject to admission. Allowed values: `workspace`, `project`, `agent_pool`, `module_version`, `unknown`.

### `hcp.terraform.module.workspace.count`

Distinct workspaces using a module version. The other bucket sums usage across excluded pairs.

- **Prometheus family**: `hcp_terraform_module_workspace_count` (series: `hcp_terraform_module_workspace_count`)
- **Type and unit**: `gauge`, unit `{workspace}`
- **Allowed scopes**: `organization`, `project`
- **Collector**: `module_usage` (default)
- **Sensitivity**: `medium`
- **Availability**: Explorer modules access. Project counts require a matching workspace in inventory.
- **Extra dimensions**:
  - `module` (Prometheus: `module`): Registry coordinate, non_registry or other. Bounded entity (`module_version`).
  - `module_version` (Prometheus: `module_version`): Exact semantic version, unknown or other. Bounded entity (`module_version`).
  - `source_type` (Prometheus: `source_type`): Module source category. Allowed values: `private`, `public`, `unknown`, `non_registry`.
  - `version_status` (Prometheus: `version_status`): Comparison with the latest known stable version. Allowed values: `current`, `outdated`, `prerelease`, `unavailable`, `unknown`.

### `hcp.terraform.module.latest_version.info`

Latest stable version of a private registry module with an admitted usage pair. The value is 1.

- **Prometheus family**: `hcp_terraform_module_latest_version_info` (series: `hcp_terraform_module_latest_version_info`)
- **Type and unit**: `gauge`, unit `{module}`
- **Allowed scopes**: `organization`
- **Collector**: `module_usage` (default)
- **Sensitivity**: `medium`
- **Availability**: Explorer modules access and a known stable private registry version.
- **Extra dimensions**:
  - `module` (Prometheus: `module`): Registry coordinate, non_registry or other. Bounded entity (`module_version`).
  - `module_version` (Prometheus: `module_version`): Exact semantic version, unknown or other. Bounded entity (`module_version`).

### `hcp.terraform.module.adoption.count`

Distinct workspaces using a private module across all versions, including versions beyond the metric limit. A workspace is latest only when every use is on the latest stable version.

- **Prometheus family**: `hcp_terraform_module_adoption_count` (series: `hcp_terraform_module_adoption_count`)
- **Type and unit**: `gauge`, unit `{workspace}`
- **Allowed scopes**: `organization`, `project`
- **Collector**: `module_usage` (default)
- **Sensitivity**: `medium`
- **Availability**: Explorer modules access, a known private latest stable version and complete workspace and project joins.
- **Extra dimensions**:
  - `module` (Prometheus: `module`): Private registry coordinate with at least one admitted module and version pair. Bounded entity (`module_version`).
  - `adoption` (Prometheus: `adoption`): Whether all uses are on the latest stable version. Allowed values: `latest`, `other`, `unknown`.

## Reference series budget

This upper bound covers the default families listed below for 1 organisation, 10 projects, 1000 admitted workspaces, 5 agent pools and 500 admitted module and version pairs plus overflow. A rename replaces the current info series. Historical series can remain in your backend until retention expires.

| OTLP name | Series / point | Global | Organization | Project | Workspace | Total |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `hcp.terraform.workspace.count` | 1 | 0 | 12 | 120 | 12000 | 12132 |
| `hcp.terraform.workspace.info` | 1 | 0 | 0 | 0 | 1000 | 1000 |
| `hcp.terraform.project.info` | 1 | 0 | 0 | 10 | 0 | 10 |
| `hcp.terraform.resource.count` | 1 | 0 | 1 | 10 | 1000 | 1011 |
| `hcp.terraform.resource.all.count` | 1 | 0 | 1 | 10 | 1000 | 1011 |
| `hcp.terraform.workspace.run_failures` | 1 | 0 | 0 | 0 | 1000 | 1000 |
| `hcp.terraform.workspace.policy_check_failures` | 1 | 0 | 0 | 0 | 1000 | 1000 |
| `hcp.terraform.workspace.plan.duration.average` | 1 | 0 | 0 | 0 | 1000 | 1000 |
| `hcp.terraform.workspace.apply.duration.average` | 1 | 0 | 0 | 0 | 1000 | 1000 |
| `hcp.terraform.workspace.kpi.runs` | 1 | 0 | 0 | 0 | 1000 | 1000 |
| `hcp.terraform.workspace.idle.count` | 1 | 0 | 5 | 50 | 0 | 55 |
| `hcp.terraform.workspace.setting.count` | 1 | 0 | 27 | 270 | 0 | 297 |
| `hcp.terraform.workspace.terraform_version.count` | 1 | 0 | 162 | 1620 | 0 | 1782 |
| `hcp.terraform.workspace.workflow.count` | 1 | 0 | 42 | 420 | 0 | 462 |
| `hcp.terraform.run.active` | 1 | 0 | 8 | 80 | 8000 | 8088 |
| `hcp.terraform.run.completed` | 1 | 0 | 48 | 480 | 48000 | 48528 |
| `hcp.terraform.run.duration` | 14 | 0 | 490 | 0 | 0 | 490 |
| `hcp.terraform.run.active.oldest_age` | 1 | 0 | 8 | 80 | 0 | 88 |
| `hcp.terraform.run.created` | 1 | 0 | 24 | 240 | 24000 | 24264 |
| `hcp.terraform.assessment.count` | 1 | 0 | 8 | 80 | 8000 | 8088 |
| `hcp.terraform.assessment.resource.count` | 1 | 0 | 3 | 30 | 3000 | 3033 |
| `hcp.terraform.agent.count` | 1 | 0 | 25 | 0 | 0 | 25 |
| `io.m7kni.exporter.collector.last_success.timestamp` | 1 | 0 | 20 | 0 | 0 | 20 |
| `io.m7kni.exporter.collector.duration` | 14 | 2240 | 2240 | 0 | 0 | 4480 |
| `io.m7kni.exporter.collector.errors` | 1 | 140 | 140 | 0 | 0 | 280 |
| `hcp2otel.collection.status` | 1 | 0 | 120 | 0 | 0 | 120 |
| `hcp2otel.collection.failure` | 1 | 0 | 160 | 0 | 0 | 160 |
| `http.client.request.duration` | 17 | 71400 | 71400 | 0 | 0 | 142800 |
| `otel.sdk.exporter.log.exported` | 1 | 27 | 0 | 0 | 0 | 27 |
| `otel.sdk.exporter.metric_data_point.exported` | 1 | 27 | 0 | 0 | 0 | 27 |
| `otel.sdk.exporter.span.exported` | 1 | 27 | 0 | 0 | 0 | 27 |
| `hcp2otel.cardinality.excluded` | 1 | 0 | 5 | 0 | 0 | 5 |
| `hcp.terraform.module.workspace.count` | 1 | 0 | 10020 | 100200 | 0 | 110220 |
| `hcp.terraform.module.latest_version.info` | 1 | 0 | 501 | 0 | 0 | 501 |
| `hcp.terraform.module.adoption.count` | 1 | 0 | 1503 | 15030 | 0 | 16533 |
| **Total** | | | | | | **390564** |

The bound for `http.client.request.duration` assumes that every route returns every registered status code. In practice each route has 17 series for each outcome it has had, and most routes only ever return `200`.

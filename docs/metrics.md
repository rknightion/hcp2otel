---
kind: reference
reader: operator
---

<!-- Code generated from the service catalogue. DO NOT EDIT. -->
<!-- Regenerate with: UPDATE_DOCS=1 go test ./internal/telemetry -run TestMetricReferenceUpToDate -->

# Metric Reference

This reference lists the metric families in the service catalogue, including opt-in families.
OTLP push and Prometheus pull expose the same observations; do not ingest both copies into the same backend without filtering.

## Resource identity

| OTLP attribute | Prometheus label | Value |
| --- | --- | --- |
| `service.name` | `service_name` | Fixed `hcp2otel` |
| `service.version` | `service_version` | Build version (`dev` when unset) |
| `service.instance.id` | `service_instance_id` | Unique RFC 4122 UUID v4 per process |

## Scoping, cardinality and privacy rules

- Each observation carries `scope` (`organization`, `project`, `workspace`, or `global`). Non-global observations also carry `hcp.organization.id`. Global observations carry no organisation, project or workspace ID. Filter to one `scope` before summing to avoid double-counting rollups.
- Workspace-scoped series admit the first 1000 visible workspace IDs per organization by default (configurable down to 0) in deterministic `SHA-256(org_id || 0x00 || workspace_id)` order. Organization and project rollups always stay complete, and overflow is reported via `hcp2otel.cardinality.excluded`.
- The family details list the allowed scopes and bucket boundaries for each histogram. Collection and HTTP request duration can use `global` scope while the organisation ID is unknown.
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
| `hcp.terraform.assessment.last_success.age` | `hcp_terraform_assessment_last_success_age_seconds` | gauge | `s` | `organization`, `project`, `workspace` | `assessments` | default | low | Standard or Premium with health assessments enabled and at least one succeeded assessment. |
| `hcp.terraform.agent.pool.queued_runs` | `hcp_terraform_agent_pool_queued_runs` | gauge | `{run}` | `organization` | `agents` | default | low | Requires agent pool read permission plus workspace run visibility (Explorer or queued-work provider). |
| `hcp.terraform.agent.pool.workspaces` | `hcp_terraform_agent_pool_workspaces` | gauge | `{workspace}` | `organization` | `agents` | default | low | Requires agent pool and workspace inventory read permissions. |
| `hcp.terraform.agent.pool.idle_capacity` | `hcp_terraform_agent_pool_idle_capacity` | gauge | `{agent}` | `organization` | `agents` | default | low | Requires readable /agent-pools/{id}/agents endpoint; omitted on 403/404. |
| `hcp.terraform.agent.pool.offline` | `hcp_terraform_agent_pool_offline` | gauge | `{agent}` | `organization` | `agents` | default | low | Requires readable /agent-pools/{id}/agents endpoint; omitted on 403/404. |
| `hcp.terraform.agent.pool.last_contact_age` | `hcp_terraform_agent_pool_last_contact_age_seconds` | gauge | `s` | `organization` | `agents` | default | low | Requires readable /agent-pools/{id}/agents endpoint and at least one non-null last-ping-at. |
| `hcp.terraform.agent.pool.saturation` | `hcp_terraform_agent_pool_saturation_ratio` | gauge | `1` | `organization` | `agents` | default | low | Requires readable pool agents, positive online capacity, and known queued work. |
| `hcp.terraform.team.count` | `hcp_terraform_team_count` | gauge | `{team}` | `organization` | `tokens` | opt-in | medium | All HCP Terraform editions with team read access (scoped tokens see only visible teams). |
| `hcp.terraform.membership.count` | `hcp_terraform_membership_count` | gauge | `{membership}` | `organization` | `tokens` | opt-in | medium | All HCP Terraform editions with team read access (omitted when upstream membership counts are unavailable). |
| `hcp.terraform.grant.count` | `hcp_terraform_grant_count` | gauge | `{grant}` | `organization` | `tokens` | opt-in | medium | All HCP Terraform editions with team read access (omitted when grant attributes are unavailable). |
| `hcp.terraform.token.revoked.count` | `hcp_terraform_token_revoked_count` | gauge | `{token}` | `organization` | `tokens` | opt-in | medium | Organization token or explicit team token read grant. |
| `hcp.terraform.typed_token.count` | `hcp_terraform_typed_token_count` | gauge | `{token}` | `organization` | `tokens` | opt-in | medium | Organization owner/admin for organization token; team/access admin and Standard+ for agent pool tokens. |
| `hcp.terraform.token_ttl_policy.count` | `hcp_terraform_token_ttl_policy_count` | gauge | `{policy}` | `organization` | `tokens` | opt-in | low | Plus or Enterprise (organization read permission). |
| `hcp.terraform.token_ttl.max` | `hcp_terraform_token_ttl_max_seconds` | gauge | `s` | `organization` | `tokens` | opt-in | low | Plus or Enterprise (organization read permission). |
| `hcp.terraform.organization_membership.count` | `hcp_terraform_organization_membership_count` | gauge | `{membership}` | `organization` | `tokens` | opt-in | low | Organization read access (omitted when the membership read is denied or hidden). |
| `hcp.terraform.run_task.count` | `hcp_terraform_run_task_count` | gauge | `{task}` | `organization` | `tokens` | opt-in | low | Standard edition and above with organization read access (omitted when the run task read is denied or hidden). |
| `hcp.terraform.project.team_access.count` | `hcp_terraform_project_team_access_count` | gauge | `{grant}` | `organization`, `project` | `tokens` | opt-in | low | Opt-in collectors.project_team_access with collectors.tokens; needs team access read on each project (a denied or hidden read gives partial coverage and no series). The organization series is published only when every project was read. |
| `hcp.terraform.native.project.count` | `hcp_terraform_native_project_count` | gauge | `{project}` | `organization` | `native_metrics` | opt-in | low | Standard or Premium with HCP native metrics bearer token. |
| `hcp.terraform.native.families.unmatched` | `hcp_terraform_native_families_unmatched` | gauge | `{family}` | `organization` | `native_metrics` | opt-in | low | Standard or Premium with HCP native metrics bearer token. |
| `hcp.terraform.native.agent.count` | `hcp_terraform_native_agent_count` | gauge | `{agent}` | `organization` | `native_metrics` | opt-in | low | Standard or Premium with HCP native metrics bearer token. |
| `hcp.terraform.native.workspace.current_run_status.count` | `hcp_terraform_native_workspace_current_run_status_count` | gauge | `{workspace}` | `organization`, `project` | `native_metrics` | opt-in | low | Standard or Premium with HCP native metrics bearer token. |
| `hcp.terraform.native.run.transitions` | `hcp_terraform_native_run_transitions_total` | counter | `{transition}` | `organization` | `native_metrics` | opt-in | low | Standard or Premium with HCP native metrics bearer token. |
| `hcp.terraform.native.run.completed` | `hcp_terraform_native_run_completed_total` | counter | `{run}` | `organization` | `native_metrics` | opt-in | low | Standard or Premium with HCP native metrics bearer token. |
| `hcp.terraform.native.run.concurrent` | `hcp_terraform_native_run_concurrent` | gauge | `{run}` | `organization`, `project` | `native_metrics` | opt-in | low | Standard or Premium with HCP native metrics bearer token. |
| `hcp.terraform.native.workspace.managed_resources` | `hcp_terraform_native_workspace_managed_resources` | gauge | `{resource}` | `organization`, `project`, `workspace` | `native_metrics` | opt-in | low | Standard or Premium with HCP native metrics bearer token. |
| `hcp.terraform.native.stacks.billable_resources` | `hcp_terraform_native_stacks_billable_resources` | gauge | `{resource}` | `organization` | `native_metrics` | opt-in | low | Standard or Premium with HCP native metrics bearer token. |
| `hcp.terraform.native.vcs.ingress.requests` | `hcp_terraform_native_vcs_ingress_requests_total` | counter | `{request}` | `organization`, `project`, `workspace` | `native_metrics` | opt-in | low | Standard or Premium with HCP native metrics bearer token. |
| `hcp.terraform.native.vcs.egress.requests` | `hcp_terraform_native_vcs_egress_requests_total` | counter | `{request}` | `organization`, `project`, `workspace` | `native_metrics` | opt-in | low | Standard or Premium with HCP native metrics bearer token. |
| `hcp.terraform.native.team_token.age.count` | `hcp_terraform_native_team_token_age_count` | gauge | `{token}` | `organization` | `native_metrics` | opt-in | medium | Standard or Premium with HCP native metrics bearer token. |
| `hcp.terraform.policy_set.count` | `hcp_terraform_policy_set_count` | gauge | `{policy_set}` | `organization` | `policy` | opt-in | low | Standard or Premium (organization read permission). |
| `hcp.terraform.policy_set.posture.count` | `hcp_terraform_policy_set_posture_count` | gauge | `{policy_set}` | `organization` | `policy` | opt-in | low | Standard or Premium (organization read permission). |
| `hcp.terraform.policy_evaluation.count` | `hcp_terraform_policy_evaluation_count_total` | counter | `{evaluation}` | `organization`, `project`, `workspace` | `policy` | opt-in | low | Standard or Premium (run read permission). |
| `hcp.terraform.policy_set_outcome.count` | `hcp_terraform_policy_set_outcome_count_total` | counter | `{outcome}` | `organization`, `project`, `workspace` | `policy` | opt-in | low | Standard or Premium (run read permission). |
| `hcp.terraform.policy_override.count` | `hcp_terraform_policy_override_count_total` | counter | `{override}` | `organization`, `project`, `workspace` | `policy` | opt-in | low | Free (limited), Standard or Premium (run read permission). |
| `hcp.terraform.task_stage.count` | `hcp_terraform_task_stage_count_total` | counter | `{stage}` | `organization`, `project`, `workspace` | `policy` | opt-in | low | Standard or Premium (run read permission). |
| `hcp.terraform.task_result.count` | `hcp_terraform_task_result_count_total` | counter | `{result}` | `organization`, `project`, `workspace` | `policy` | opt-in | low | Standard or Premium (run read permission). |
| `hcp.terraform.task_result.outcome.count` | `hcp_terraform_task_result_outcome_count_total` | counter | `{outcome}` | `organization`, `project`, `workspace` | `policy` | opt-in | low | Standard or Premium (run read permission). |
| `hcp.terraform.cost.estimate.count` | `hcp_terraform_cost_estimate_count` | gauge | `{estimate}` | `organization`, `project`, `workspace` | `cost` | opt-in | low | Standard or Premium with cost estimation enabled (run read permission). |
| `hcp.terraform.cost.prior` | `hcp_terraform_cost_prior` | gauge | `{currency}` | `organization`, `project`, `workspace` | `cost` | opt-in | medium | Standard or Premium with cost estimation enabled and financial detail opted in (run read permission). |
| `hcp.terraform.cost.proposed` | `hcp_terraform_cost_proposed` | gauge | `{currency}` | `organization`, `project`, `workspace` | `cost` | opt-in | medium | Standard or Premium with cost estimation enabled and financial detail opted in (run read permission). |
| `hcp.terraform.plan.count` | `hcp_terraform_plan_count_total` | counter | `{plan}` | `organization`, `project`, `workspace` | `run_details` | default | low | All HCP Terraform editions (workspace read permission; on-change enrichment). |
| `hcp.terraform.plan.resource_changes` | `hcp_terraform_plan_resource_changes_total` | counter | `{resource}` | `organization`, `project`, `workspace` | `run_details` | default | low | All HCP Terraform editions (workspace read permission; omitted when counts are null/absent). |
| `hcp.terraform.plan.duration` | `hcp_terraform_plan_duration_seconds` | histogram | `s` | `organization` | `run_details` | default | low | All HCP Terraform editions (computed only from ordered source timestamps; organization scope). |
| `hcp.terraform.apply.count` | `hcp_terraform_apply_count_total` | counter | `{apply}` | `organization`, `project`, `workspace` | `run_details` | default | low | All HCP Terraform editions (workspace read permission; on-change enrichment). |
| `hcp.terraform.apply.resource_changes` | `hcp_terraform_apply_resource_changes_total` | counter | `{resource}` | `organization`, `project`, `workspace` | `run_details` | default | low | All HCP Terraform editions (workspace read permission; omitted when counts are null/absent). |
| `hcp.terraform.apply.duration` | `hcp_terraform_apply_duration_seconds` | histogram | `s` | `organization` | `run_details` | default | low | All HCP Terraform editions (computed only from ordered source timestamps; organization scope). |
| `hcp.terraform.configuration_version.count` | `hcp_terraform_configuration_version_count_total` | counter | `{configuration_version}` | `organization`, `project`, `workspace` | `run_details` | default | low | All HCP Terraform editions (workspace read permission; on-change enrichment). |
| `hcp.terraform.configuration_version.upload_failures` | `hcp_terraform_configuration_version_upload_failures_total` | counter | `{failure}` | `organization`, `project`, `workspace` | `run_details` | default | low | All HCP Terraform editions (workspace read permission; on-change enrichment). |
| `hcp.terraform.stack.count` | `hcp_terraform_stack_count` | gauge | `{stack}` | `organization`, `project` | `stacks` | opt-in | low | HCP Terraform Standard or Plus/Enterprise with Stacks enabled (project read permission). |
| `hcp.terraform.stack.deployment.count` | `hcp_terraform_stack_deployment_count` | gauge | `{deployment}` | `organization`, `project` | `stacks` | opt-in | low | HCP Terraform Standard or Plus/Enterprise with Stacks enabled (project read permission). |
| `hcp.terraform.stack.failed_step.count` | `hcp_terraform_stack_failed_step_count` | gauge | `{step}` | `organization`, `project` | `stacks` | opt-in | low | HCP Terraform Standard or Plus/Enterprise with Stacks enabled (project read permission). |
| `hcp.terraform.stack.deployment.latest.age` | `hcp_terraform_stack_deployment_latest_age_seconds` | gauge | `s` | `organization`, `project` | `stacks` | opt-in | low | HCP Terraform Standard or Plus/Enterprise with Stacks enabled (omitted when no deployments exist). |
| `hcp.terraform.stack.resource.count` | `hcp_terraform_stack_resource_count` | gauge | `{resource}` | `organization`, `project` | `stacks` | opt-in | low | HCP Terraform Standard or Plus/Enterprise with Stacks enabled (null stack resource counts omitted as unknown). |
| `hcp.terraform.stack.deployments.count` | `hcp_terraform_stack_deployments_count` | gauge | `{deployment}` | `organization`, `project` | `stacks` | opt-in | low | HCP Terraform Standard or Plus/Enterprise with Stacks deployments enabled (opt-in via IncludeDeployments). |
| `hcp.terraform.stack.deployment.run.count` | `hcp_terraform_stack_deployment_run_count` | gauge | `{run}` | `organization`, `project` | `stacks` | opt-in | low | HCP Terraform Standard or Plus/Enterprise with Stacks deployments enabled (opt-in via IncludeDeployments). |
| `hcp.terraform.stack.deployment.pending_approval.count` | `hcp_terraform_stack_deployment_pending_approval_count` | gauge | `{approval}` | `organization`, `project` | `stacks` | opt-in | low | HCP Terraform Standard or Plus/Enterprise with Stacks deployments enabled (opt-in via IncludeDeployments). |
| `hcp.terraform.module.workspace.count` | `hcp_terraform_module_workspace_count` | gauge | `{workspace}` | `organization`, `project` | `module_usage` | default | medium | Explorer modules access. Project counts require a matching workspace in inventory. |
| `hcp.terraform.module.latest_version.info` | `hcp_terraform_module_latest_version_info` | gauge | `{module}` | `organization` | `module_usage` | default | medium | Explorer modules access and a known stable private registry version. |
| `hcp.terraform.module.adoption.count` | `hcp_terraform_module_adoption_count` | gauge | `{workspace}` | `organization`, `project` | `module_usage` | default | medium | Explorer modules access, a known private latest stable version and complete workspace and project joins. |
| `hcp.terraform.version.count` | `hcp_terraform_version_count` | gauge | `{workspace}` | `organization` | `registry` | opt-in | low | All HCP Terraform editions (from workspace inventory; opt-in per organization). |
| `hcp.terraform.registry.count` | `hcp_terraform_registry_count` | gauge | `{entry}` | `organization` | `registry` | opt-in | low | All HCP Terraform editions (organization registry read permission; opt-in per organization). |
| `hcp.terraform.dependency.count` | `hcp_terraform_dependency_count` | gauge | `{dependency}` | `organization` | `registry` | opt-in | low | HCP Terraform Explorer and private registry metadata (opt-in per organization). |
| `hcp.terraform.dependency.outdated.count` | `hcp_terraform_dependency_outdated_count` | gauge | `{dependency}` | `organization` | `registry` | opt-in | low | HCP Terraform Explorer and private registry metadata (opt-in per organization). |
| `hcp.terraform.governance.execution.count` | `hcp_terraform_governance_execution_count` | gauge | `{workspace}` | `organization`, `project`, `workspace` | `governance` | opt-in | low | All HCP Terraform editions (workspace read permission; opt-in per organization). |
| `hcp.terraform.governance.retention.count` | `hcp_terraform_governance_retention_count` | gauge | `{workspace}` | `organization`, `project`, `workspace` | `governance` | opt-in | low | All HCP Terraform editions (workspace metadata only; excludes TFE-only retention endpoints). |
| `hcp.terraform.governance.assessments.count` | `hcp_terraform_governance_assessments_count` | gauge | `{workspace}` | `organization`, `project`, `workspace` | `governance` | opt-in | low | All HCP Terraform editions (workspace read permission; opt-in per organization). |
| `hcp.terraform.governance.vcs.count` | `hcp_terraform_governance_vcs_count` | gauge | `{workspace}` | `organization`, `project`, `workspace` | `governance` | opt-in | low | All HCP Terraform editions (workspace metadata only; excludes OAuth tokens and repo identifiers). |
| `hcp.terraform.governance.run_trigger.count` | `hcp_terraform_governance_run_trigger_count` | gauge | `{trigger}` | `organization`, `project`, `workspace` | `governance` | opt-in | low | All HCP Terraform editions (workspace read permission; omitted on 403 without fabricating zero). |
| `hcp.terraform.governance.varset.attachment.count` | `hcp_terraform_governance_varset_attachment_count` | gauge | `{varset}` | `organization`, `project`, `workspace` | `governance` | opt-in | low | All HCP Terraform editions (varset relationship metadata only; /vars is strictly excluded). |
| `hcp.terraform.governance.notification.delivery.count` | `hcp_terraform_governance_notification_delivery_count` | gauge | `{surface}` | `organization` | `governance` | opt-in | low | Outbound /notification-configurations is excluded as credential_or_secret. |
| `hcp.terraform.governance.recoverable_item.count` | `hcp_terraform_governance_recoverable_item_count` | gauge | `{item}` | `organization` | `governance` | opt-in | low | HCP Terraform Plus/Enterprise (organization admin/owner permission; opt-in via IncludeRecoverableItems). |
| `hcp.terraform.governance.recoverable_item.unmanaged_resource.count` | `hcp_terraform_governance_recoverable_item_unmanaged_resource_count` | gauge | `{resource}` | `organization` | `governance` | opt-in | low | HCP Terraform Plus/Enterprise (organization admin/owner permission; opt-in via IncludeRecoverableItems). |
| `hcp.terraform.governance.workspace_transfer.count` | `hcp_terraform_governance_workspace_transfer_count` | gauge | `{transfer}` | `organization` | `governance` | opt-in | low | HCP Terraform Plus/Enterprise (organization admin/owner permission; opt-in via IncludeWorkspaceTransfers). |
| `hcp.terraform.governance.hyok.configuration.count` | `hcp_terraform_governance_hyok_configuration_count` | gauge | `{configuration}` | `organization` | `governance` | opt-in | low | HCP Terraform Plus/Enterprise (team/access admin permission; opt-in via IncludeHYOK). |
| `hcp.terraform.governance.hyok.key_version.count` | `hcp_terraform_governance_hyok_key_version_count` | gauge | `{key_version}` | `organization` | `governance` | opt-in | low | HCP Terraform Plus/Enterprise (team/access admin permission; opt-in via IncludeHYOK). |
| `hcp.terraform.governance.hyok.workspaces_secured.count` | `hcp_terraform_governance_hyok_workspaces_secured_count` | gauge | `{workspace}` | `organization` | `governance` | opt-in | low | HCP Terraform Plus/Enterprise (team/access admin permission; opt-in via IncludeHYOK). |
| `hcp.terraform.state.serial` | `hcp_terraform_state_serial` | gauge | `{serial}` | `workspace` | `state` | opt-in | low | All HCP Terraform editions (workspace read permission; current-state-version metadata only). |
| `hcp.terraform.state.age` | `hcp_terraform_state_age_seconds` | gauge | `s` | `workspace` | `state` | opt-in | low | All HCP Terraform editions (workspace read permission; current-state-version metadata only). |
| `hcp.terraform.state.size` | `hcp_terraform_state_size_bytes` | gauge | `By` | `organization`, `project`, `workspace` | `state` | opt-in | low | All HCP Terraform editions (workspace read permission; current-state-version metadata only). |
| `hcp.terraform.state.resource.delta` | `hcp_terraform_state_resource_delta` | gauge | `{resource}` | `organization`, `project`, `workspace` | `state` | opt-in | low | All HCP Terraform editions (omitted when resource count is null/unknown or serial resets). |
| `hcp.terraform.state.resource.changes` | `hcp_terraform_state_resource_changes_total` | counter | `{resource}` | `organization`, `project`, `workspace` | `state` | opt-in | low | All HCP Terraform editions (omitted when resource count is null/unknown or serial resets). |
| `hcp.terraform.state.serial.resets` | `hcp_terraform_state_serial_resets_total` | counter | `{reset}` | `organization`, `project`, `workspace` | `state` | opt-in | low | All HCP Terraform editions (workspace read permission; current-state-version metadata only). |
| `hcp.terraform.subscription.ceiling` | `hcp_terraform_subscription_ceiling` | gauge | `{limit}` | `organization` | `subscription` | opt-in | low | HCP Terraform feature-sets (organization read) and subscriptions (organization admin/owner); null or denied ceilings omitted without zero fabrication. |
| `hcp.terraform.subscription.feature.enabled` | `hcp_terraform_subscription_feature_enabled` | gauge | `{feature}` | `organization` | `subscription` | opt-in | low | HCP Terraform /organizations/{org}/feature-sets (organization read permission; omitted when denied or absent). |
| `hcp.terraform.subscription.status` | `hcp_terraform_subscription_status` | gauge | `{subscription}` | `organization` | `subscription` | opt-in | low | HCP Terraform /subscriptions/{id} (organization admin/owner; degrades to unavailable when unlinked or denied on 403/404). |
| `hcp.terraform.subscription.expiry.remaining` | `hcp_terraform_subscription_expiry_remaining_seconds` | gauge | `s` | `organization` | `subscription` | opt-in | low | HCP Terraform /subscriptions/{id} when end-at is present (omitted when null, unlinked, or denied). |
| `hcp.terraform.subscription.expiry.timestamp` | `hcp_terraform_subscription_expiry_timestamp_seconds` | gauge | `s` | `organization` | `subscription` | opt-in | low | HCP Terraform /subscriptions/{id} when end-at is present (omitted when null, unlinked, or denied). |
| `hcp.terraform.vcs.event.count` | `hcp_terraform_vcs_event_count` | gauge | `{event}` | `organization` | `vcs` | opt-in | low | All HCP Terraform editions (organization VCS event read permission; free-text message redacted). |
| `hcp.terraform.oauth_client.count` | `hcp_terraform_oauth_client_count` | gauge | `{client}` | `organization` | `vcs` | opt-in | low | All HCP Terraform editions (OAuth client read permission; secrets, keys, URLs, and names redacted). |
| `hcp.terraform.oauth_client.affected_workspaces.count` | `hcp_terraform_oauth_client_affected_workspaces_count` | gauge | `{workspace}` | `organization` | `vcs` | opt-in | low | All HCP Terraform editions (OAuth client read permission; omitted when affected-workspaces-count is absent or access is denied). |
| `hcp.terraform.github_app.installation.count` | `hcp_terraform_github_app_installation_count` | gauge | `{installation}` | `organization` | `vcs` | opt-in | low | All HCP Terraform editions (organization read permission; names, URLs, and installation IDs redacted). |
| `hcp2otel.webhook.delivery.count` | `hcp2otel_webhook_delivery_count_total` | counter | `{delivery}` | `global`, `organization` | `webhooks` | opt-in | low | Optional isolated webhook ingress when enabled per organization. |
| `hcp2otel.webhook.reconcile.count` | `hcp2otel_webhook_reconcile_count_total` | counter | `{reconcile}` | `organization` | `webhooks` | opt-in | low | Optional isolated webhook ingress when enabled per organization. |
| `hcp.terraform.audit.event.count` | `hcp_terraform_audit_event_count_total` | counter | `{event}` | `organization` | `audit` | opt-in | low | Organisations with audit trail access (audit trails token with can-manage-auditing). |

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

### `hcp.terraform.assessment.last_success.age`

Age in seconds since the last successful workspace health assessment (max age for project and organization scopes).

- **Prometheus family**: `hcp_terraform_assessment_last_success_age_seconds` (series: `hcp_terraform_assessment_last_success_age_seconds`)
- **Type and unit**: `gauge`, unit `s`
- **Allowed scopes**: `organization`, `project`, `workspace`
- **Collector**: `assessments` (default)
- **Sensitivity**: `low`
- **Availability**: Standard or Premium with health assessments enabled and at least one succeeded assessment.
- **Extra dimensions**: none (structural scope and entity IDs only)

### `hcp.terraform.agent.pool.queued_runs`

Number of queued or pending agent-mode workspace runs targeting an agent pool.

- **Prometheus family**: `hcp_terraform_agent_pool_queued_runs` (series: `hcp_terraform_agent_pool_queued_runs`)
- **Type and unit**: `gauge`, unit `{run}`
- **Allowed scopes**: `organization`
- **Collector**: `agents` (default)
- **Sensitivity**: `low`
- **Availability**: Requires agent pool read permission plus workspace run visibility (Explorer or queued-work provider).
- **Extra dimensions**:
  - `pool` (Prometheus: `pool`): Agent pool identifier. Bounded entity (`agent_pool`).

### `hcp.terraform.agent.pool.workspaces`

Number of visible agent-mode workspaces assigned to an agent pool.

- **Prometheus family**: `hcp_terraform_agent_pool_workspaces` (series: `hcp_terraform_agent_pool_workspaces`)
- **Type and unit**: `gauge`, unit `{workspace}`
- **Allowed scopes**: `organization`
- **Collector**: `agents` (default)
- **Sensitivity**: `low`
- **Availability**: Requires agent pool and workspace inventory read permissions.
- **Extra dimensions**:
  - `pool` (Prometheus: `pool`): Agent pool identifier. Bounded entity (`agent_pool`).

### `hcp.terraform.agent.pool.idle_capacity`

Observed online idle agents with fresh last-ping-at contact in an agent pool (distinct from unknown plan concurrency limits).

- **Prometheus family**: `hcp_terraform_agent_pool_idle_capacity` (series: `hcp_terraform_agent_pool_idle_capacity`)
- **Type and unit**: `gauge`, unit `{agent}`
- **Allowed scopes**: `organization`
- **Collector**: `agents` (default)
- **Sensitivity**: `low`
- **Availability**: Requires readable /agent-pools/{id}/agents endpoint; omitted on 403/404.
- **Extra dimensions**:
  - `pool` (Prometheus: `pool`): Agent pool identifier. Bounded entity (`agent_pool`).

### `hcp.terraform.agent.pool.offline`

Number of offline agents in an agent pool (exited, errored, unknown, or stale last-ping-at beyond the offline threshold).

- **Prometheus family**: `hcp_terraform_agent_pool_offline` (series: `hcp_terraform_agent_pool_offline`)
- **Type and unit**: `gauge`, unit `{agent}`
- **Allowed scopes**: `organization`
- **Collector**: `agents` (default)
- **Sensitivity**: `low`
- **Availability**: Requires readable /agent-pools/{id}/agents endpoint; omitted on 403/404.
- **Extra dimensions**:
  - `pool` (Prometheus: `pool`): Agent pool identifier. Bounded entity (`agent_pool`).

### `hcp.terraform.agent.pool.last_contact_age`

Seconds elapsed since the most recent agent last-ping-at contact in an agent pool.

- **Prometheus family**: `hcp_terraform_agent_pool_last_contact_age_seconds` (series: `hcp_terraform_agent_pool_last_contact_age_seconds`)
- **Type and unit**: `gauge`, unit `s`
- **Allowed scopes**: `organization`
- **Collector**: `agents` (default)
- **Sensitivity**: `low`
- **Availability**: Requires readable /agent-pools/{id}/agents endpoint and at least one non-null last-ping-at.
- **Extra dimensions**:
  - `pool` (Prometheus: `pool`): Agent pool identifier. Bounded entity (`agent_pool`).

### `hcp.terraform.agent.pool.saturation`

Pool demand ratio (online busy agents plus queued runs divided by online agents) when online agent capacity > 0.

- **Prometheus family**: `hcp_terraform_agent_pool_saturation_ratio` (series: `hcp_terraform_agent_pool_saturation_ratio`)
- **Type and unit**: `gauge`, unit `1`
- **Allowed scopes**: `organization`
- **Collector**: `agents` (default)
- **Sensitivity**: `low`
- **Availability**: Requires readable pool agents, positive online capacity, and known queued work.
- **Extra dimensions**:
  - `pool` (Prometheus: `pool`): Agent pool identifier. Bounded entity (`agent_pool`).

### `hcp.terraform.team.count`

Number of visible HCP Terraform teams partitioned by visibility and token endpoint accessibility.

- **Prometheus family**: `hcp_terraform_team_count` (series: `hcp_terraform_team_count`)
- **Type and unit**: `gauge`, unit `{team}`
- **Allowed scopes**: `organization`
- **Collector**: `tokens` (opt-in)
- **Sensitivity**: `medium`
- **Availability**: All HCP Terraform editions with team read access (scoped tokens see only visible teams).
- **Extra dimensions**:
  - `visibility` (Prometheus: `visibility`): Team visibility scope. Allowed values: `organization`, `secret`, `unknown`.
  - `token_access` (Prometheus: `token_access`): Whether the team's authentication tokens endpoint was accessible. Allowed values: `accessible`, `denied`, `unknown`.

### `hcp.terraform.membership.count`

Number of team memberships across visible HCP Terraform teams where membership counts are accessible.

- **Prometheus family**: `hcp_terraform_membership_count` (series: `hcp_terraform_membership_count`)
- **Type and unit**: `gauge`, unit `{membership}`
- **Allowed scopes**: `organization`
- **Collector**: `tokens` (opt-in)
- **Sensitivity**: `medium`
- **Availability**: All HCP Terraform editions with team read access (omitted when upstream membership counts are unavailable).
- **Extra dimensions**:
  - `member_type` (Prometheus: `member_type`): Membership account category when reported separately. Allowed values: `user`, `service_account`, `unknown`.

### `hcp.terraform.grant.count`

Number of enabled organization-level access and token-management grants across visible teams.

- **Prometheus family**: `hcp_terraform_grant_count` (series: `hcp_terraform_grant_count`)
- **Type and unit**: `gauge`, unit `{grant}`
- **Allowed scopes**: `organization`
- **Collector**: `tokens` (opt-in)
- **Sensitivity**: `medium`
- **Availability**: All HCP Terraform editions with team read access (omitted when grant attributes are unavailable).
- **Extra dimensions**:
  - `grant_type` (Prometheus: `grant_type`): Category of team access grant. Allowed values: `organization_access`, `token_management`, `unknown`.

### `hcp.terraform.token.revoked.count`

Number of revoked team authentication tokens separated from active expiry bands.

- **Prometheus family**: `hcp_terraform_token_revoked_count` (series: `hcp_terraform_token_revoked_count`)
- **Type and unit**: `gauge`, unit `{token}`
- **Allowed scopes**: `organization`
- **Collector**: `tokens` (opt-in)
- **Sensitivity**: `medium`
- **Availability**: Organization token or explicit team token read grant.
- **Extra dimensions**: none (structural scope and entity IDs only)

### `hcp.terraform.typed_token.count`

Number of visible organization and agent authentication tokens grouped by token type and UTC expiry band without token identifiers.

- **Prometheus family**: `hcp_terraform_typed_token_count` (series: `hcp_terraform_typed_token_count`)
- **Type and unit**: `gauge`, unit `{token}`
- **Allowed scopes**: `organization`
- **Collector**: `tokens` (opt-in)
- **Sensitivity**: `medium`
- **Availability**: Organization owner/admin for organization token; team/access admin and Standard+ for agent pool tokens.
- **Extra dimensions**:
  - `token_type` (Prometheus: `token_type`): Authentication token category. Allowed values: `organization`, `team`, `user`, `agent`, `audit`, `unknown`.
  - `expiry_band` (Prometheus: `expiry_band`): UTC expiry horizon band. Allowed values: `expired`, `0-7d`, `7-30d`, `later`, `none`, `unknown`.

### `hcp.terraform.token_ttl_policy.count`

Number of configured organization maximum token TTL policies by bounded token type.

- **Prometheus family**: `hcp_terraform_token_ttl_policy_count` (series: `hcp_terraform_token_ttl_policy_count`)
- **Type and unit**: `gauge`, unit `{policy}`
- **Allowed scopes**: `organization`
- **Collector**: `tokens` (opt-in)
- **Sensitivity**: `low`
- **Availability**: Plus or Enterprise (organization read permission).
- **Extra dimensions**:
  - `token_type` (Prometheus: `token_type`): Token category governed by the TTL policy. Allowed values: `organization`, `team`, `user`, `agent`, `audit`, `unknown`.

### `hcp.terraform.token_ttl.max`

Configured maximum token time-to-live in seconds by bounded token type.

- **Prometheus family**: `hcp_terraform_token_ttl_max_seconds` (series: `hcp_terraform_token_ttl_max_seconds`)
- **Type and unit**: `gauge`, unit `s`
- **Allowed scopes**: `organization`
- **Collector**: `tokens` (opt-in)
- **Sensitivity**: `low`
- **Availability**: Plus or Enterprise (organization read permission).
- **Extra dimensions**:
  - `token_type` (Prometheus: `token_type`): Token category governed by the TTL policy. Allowed values: `organization`, `team`, `user`, `agent`, `audit`, `unknown`.

### `hcp.terraform.organization_membership.count`

Number of organization memberships (seats) by membership status, read from meta.status-counts without listing members.

- **Prometheus family**: `hcp_terraform_organization_membership_count` (series: `hcp_terraform_organization_membership_count`)
- **Type and unit**: `gauge`, unit `{membership}`
- **Allowed scopes**: `organization`
- **Collector**: `tokens` (opt-in)
- **Sensitivity**: `low`
- **Availability**: Organization read access (omitted when the membership read is denied or hidden).
- **Extra dimensions**:
  - `status` (Prometheus: `status`): Organization membership status; unknown holds any remainder of the reported total. Allowed values: `active`, `invited`, `unknown`.

### `hcp.terraform.run_task.count`

Number of organization run tasks by enabled state, global configuration and global enforcement level, without task names, URLs or HMAC keys.

- **Prometheus family**: `hcp_terraform_run_task_count` (series: `hcp_terraform_run_task_count`)
- **Type and unit**: `gauge`, unit `{task}`
- **Allowed scopes**: `organization`
- **Collector**: `tokens` (opt-in)
- **Sensitivity**: `low`
- **Availability**: Standard edition and above with organization read access (omitted when the run task read is denied or hidden).
- **Extra dimensions**:
  - `enabled` (Prometheus: `enabled`): Whether the run task is enabled. Allowed values: `true`, `false`, `unknown`.
  - `global` (Prometheus: `global`): Whether the run task applies to all workspaces through a global configuration. Allowed values: `true`, `false`, `unknown`.
  - `enforcement` (Prometheus: `enforcement`): Global configuration enforcement level; none for tasks without a global configuration. Allowed values: `advisory`, `mandatory`, `none`, `unknown`.

### `hcp.terraform.project.team_access.count`

Number of team access grants on projects by access level, per project and summed across the organization, without team or project names.

- **Prometheus family**: `hcp_terraform_project_team_access_count` (series: `hcp_terraform_project_team_access_count`)
- **Type and unit**: `gauge`, unit `{grant}`
- **Allowed scopes**: `organization`, `project`
- **Collector**: `tokens` (opt-in)
- **Sensitivity**: `low`
- **Availability**: Opt-in collectors.project_team_access with collectors.tokens; needs team access read on each project (a denied or hidden read gives partial coverage and no series). The organization series is published only when every project was read.
- **Extra dimensions**:
  - `access` (Prometheus: `access`): Team access level on the project; unknown holds any value outside the documented levels. Allowed values: `read`, `write`, `maintain`, `admin`, `custom`, `unknown`.

### `hcp.terraform.native.project.count`

Native HCP Terraform metric: number of projects in the organisation.

- **Prometheus family**: `hcp_terraform_native_project_count` (series: `hcp_terraform_native_project_count`)
- **Type and unit**: `gauge`, unit `{project}`
- **Allowed scopes**: `organization`
- **Collector**: `native_metrics` (opt-in)
- **Sensitivity**: `low`
- **Availability**: Standard or Premium with HCP native metrics bearer token.
- **Extra dimensions**: none (structural scope and entity IDs only)

### `hcp.terraform.native.families.unmatched`

Number of terraform_ metric families in the last native metrics scrape that no mapping recognises. A non-zero value after a steady zero means upstream renamed or added a family.

- **Prometheus family**: `hcp_terraform_native_families_unmatched` (series: `hcp_terraform_native_families_unmatched`)
- **Type and unit**: `gauge`, unit `{family}`
- **Allowed scopes**: `organization`
- **Collector**: `native_metrics` (opt-in)
- **Sensitivity**: `low`
- **Availability**: Standard or Premium with HCP native metrics bearer token.
- **Extra dimensions**: none (structural scope and entity IDs only)

### `hcp.terraform.native.agent.count`

Native HCP Terraform metric: number of agents by pool and status (used when API agents partition is unavailable or native overlap emission is enabled).

- **Prometheus family**: `hcp_terraform_native_agent_count` (series: `hcp_terraform_native_agent_count`)
- **Type and unit**: `gauge`, unit `{agent}`
- **Allowed scopes**: `organization`
- **Collector**: `native_metrics` (opt-in)
- **Sensitivity**: `low`
- **Availability**: Standard or Premium with HCP native metrics bearer token.
- **Extra dimensions**:
  - `pool` (Prometheus: `pool`): Agent pool identifier. Bounded entity (`agent_pool`).
  - `status` (Prometheus: `status`): Reported agent status. Allowed values: `idle`, `busy`, `exited`, `errored`, `unknown`.

### `hcp.terraform.native.workspace.current_run_status.count`

Native HCP Terraform metric: number of workspaces grouped by current run status (used when API inventory partition is unavailable or native overlap emission is enabled).

- **Prometheus family**: `hcp_terraform_native_workspace_current_run_status_count` (series: `hcp_terraform_native_workspace_current_run_status_count`)
- **Type and unit**: `gauge`, unit `{workspace}`
- **Allowed scopes**: `organization`, `project`
- **Collector**: `native_metrics` (opt-in)
- **Sensitivity**: `low`
- **Availability**: Standard or Premium with HCP native metrics bearer token.
- **Extra dimensions**:
  - `status` (Prometheus: `status`): Current workspace run status. Allowed values: `pending`, `queued`, `plan_queued`, `planning`, `cost_estimating`, `policy_checking`, `awaiting_confirmation`, `confirmed`, `apply_queued`, `applying`, `applied`, `planned_and_finished`, `planned_and_saved`, `errored`, `canceled`, `discarded`, `policy_soft_failed`, `unknown`.

### `hcp.terraform.native.run.transitions`

Native HCP Terraform metric: cumulative count of run transitions into each execution phase.

- **Prometheus family**: `hcp_terraform_native_run_transitions_total` (series: `hcp_terraform_native_run_transitions_total`)
- **Type and unit**: `counter`, unit `{transition}`
- **Allowed scopes**: `organization`
- **Collector**: `native_metrics` (opt-in)
- **Sensitivity**: `low`
- **Availability**: Standard or Premium with HCP native metrics bearer token.
- **Extra dimensions**:
  - `phase` (Prometheus: `phase`): Terraform run execution phase entered. Allowed values: `pending`, `queued`, `planning`, `cost_estimating`, `policy_checking`, `awaiting_confirmation`, `applying`, `unknown`.

### `hcp.terraform.native.run.completed`

Native HCP Terraform metric: cumulative count of completed runs by final status (used when API runs partition is unavailable or native overlap emission is enabled).

- **Prometheus family**: `hcp_terraform_native_run_completed_total` (series: `hcp_terraform_native_run_completed_total`)
- **Type and unit**: `counter`, unit `{run}`
- **Allowed scopes**: `organization`
- **Collector**: `native_metrics` (opt-in)
- **Sensitivity**: `low`
- **Availability**: Standard or Premium with HCP native metrics bearer token.
- **Extra dimensions**:
  - `status` (Prometheus: `status`): Final completed run status. Allowed values: `applied`, `planned_and_finished`, `planned_and_saved`, `errored`, `canceled`, `discarded`, `policy_soft_failed`, `unknown`.

### `hcp.terraform.native.run.concurrent`

Native HCP Terraform metric: number of concurrent remote runs.

- **Prometheus family**: `hcp_terraform_native_run_concurrent` (series: `hcp_terraform_native_run_concurrent`)
- **Type and unit**: `gauge`, unit `{run}`
- **Allowed scopes**: `organization`, `project`
- **Collector**: `native_metrics` (opt-in)
- **Sensitivity**: `low`
- **Availability**: Standard or Premium with HCP native metrics bearer token.
- **Extra dimensions**: none (structural scope and entity IDs only)

### `hcp.terraform.native.workspace.managed_resources`

Native HCP Terraform metric: current number of managed resources per workspace (used when API inventory partition is unavailable or native overlap emission is enabled).

- **Prometheus family**: `hcp_terraform_native_workspace_managed_resources` (series: `hcp_terraform_native_workspace_managed_resources`)
- **Type and unit**: `gauge`, unit `{resource}`
- **Allowed scopes**: `organization`, `project`, `workspace`
- **Collector**: `native_metrics` (opt-in)
- **Sensitivity**: `low`
- **Availability**: Standard or Premium with HCP native metrics bearer token.
- **Extra dimensions**: none (structural scope and entity IDs only)

### `hcp.terraform.native.stacks.billable_resources`

Native HCP Terraform metric: number of billable resources under management across Stacks in the organisation.

- **Prometheus family**: `hcp_terraform_native_stacks_billable_resources` (series: `hcp_terraform_native_stacks_billable_resources`)
- **Type and unit**: `gauge`, unit `{resource}`
- **Allowed scopes**: `organization`
- **Collector**: `native_metrics` (opt-in)
- **Sensitivity**: `low`
- **Availability**: Standard or Premium with HCP native metrics bearer token.
- **Extra dimensions**: none (structural scope and entity IDs only)

### `hcp.terraform.native.vcs.ingress.requests`

Native HCP Terraform metric: cumulative count of webhook requests from VCS providers to HCP Terraform.

- **Prometheus family**: `hcp_terraform_native_vcs_ingress_requests_total` (series: `hcp_terraform_native_vcs_ingress_requests_total`)
- **Type and unit**: `counter`, unit `{request}`
- **Allowed scopes**: `organization`, `project`, `workspace`
- **Collector**: `native_metrics` (opt-in)
- **Sensitivity**: `low`
- **Availability**: Standard or Premium with HCP native metrics bearer token.
- **Extra dimensions**:
  - `vcs_provider` (Prometheus: `vcs_provider`): Bounded VCS provider type. Allowed values: `github`, `github_enterprise`, `gitlab`, `gitlab_hosted`, `gitlab_enterprise`, `bitbucket`, `bitbucket_server`, `azure_devops`, `azure_devops_server`, `unknown`.
  - `status_class` (Prometheus: `status_class`): Bounded HTTP response status class. Allowed values: `2xx`, `3xx`, `4xx`, `429`, `5xx`, `error`, `unknown`.

### `hcp.terraform.native.vcs.egress.requests`

Native HCP Terraform metric: cumulative count of requests from HCP Terraform to VCS providers.

- **Prometheus family**: `hcp_terraform_native_vcs_egress_requests_total` (series: `hcp_terraform_native_vcs_egress_requests_total`)
- **Type and unit**: `counter`, unit `{request}`
- **Allowed scopes**: `organization`, `project`, `workspace`
- **Collector**: `native_metrics` (opt-in)
- **Sensitivity**: `low`
- **Availability**: Standard or Premium with HCP native metrics bearer token.
- **Extra dimensions**:
  - `vcs_provider` (Prometheus: `vcs_provider`): Bounded VCS provider type. Allowed values: `github`, `github_enterprise`, `gitlab`, `gitlab_hosted`, `gitlab_enterprise`, `bitbucket`, `bitbucket_server`, `azure_devops`, `azure_devops_server`, `unknown`.
  - `status_class` (Prometheus: `status_class`): Bounded HTTP response status class. Allowed values: `2xx`, `3xx`, `4xx`, `429`, `5xx`, `error`, `unknown`.

### `hcp.terraform.native.team_token.age.count`

Native HCP Terraform metric: number of team tokens grouped by age bucket (age does not indicate token expiry).

- **Prometheus family**: `hcp_terraform_native_team_token_age_count` (series: `hcp_terraform_native_team_token_age_count`)
- **Type and unit**: `gauge`, unit `{token}`
- **Allowed scopes**: `organization`
- **Collector**: `native_metrics` (opt-in)
- **Sensitivity**: `medium`
- **Availability**: Standard or Premium with HCP native metrics bearer token.
- **Extra dimensions**:
  - `age_bucket` (Prometheus: `age_bucket`): Team token age bucket. Allowed values: `0-30d`, `30-90d`, `90d+`, `unknown`.

### `hcp.terraform.policy_set.count`

Number of HCP Terraform organization policy sets by policy kind and scope.

- **Prometheus family**: `hcp_terraform_policy_set_count` (series: `hcp_terraform_policy_set_count`)
- **Type and unit**: `gauge`, unit `{policy_set}`
- **Allowed scopes**: `organization`
- **Collector**: `policy` (opt-in)
- **Sensitivity**: `low`
- **Availability**: Standard or Premium (organization read permission).
- **Extra dimensions**:
  - `kind` (Prometheus: `kind`): Policy framework kind. Allowed values: `sentinel`, `opa`, `unknown`.
  - `policy_scope` (Prometheus: `policy_scope`): Policy set attachment scope. Allowed values: `global`, `project`, `workspace`, `stack`, `tag`, `unknown`.

### `hcp.terraform.policy_set.posture.count`

Number of HCP Terraform organization policy sets by policy kind, overridable posture, and global posture.

- **Prometheus family**: `hcp_terraform_policy_set_posture_count` (series: `hcp_terraform_policy_set_posture_count`)
- **Type and unit**: `gauge`, unit `{policy_set}`
- **Allowed scopes**: `organization`
- **Collector**: `policy` (opt-in)
- **Sensitivity**: `low`
- **Availability**: Standard or Premium (organization read permission).
- **Extra dimensions**:
  - `kind` (Prometheus: `kind`): Policy framework kind. Allowed values: `sentinel`, `opa`, `unknown`.
  - `overridable` (Prometheus: `overridable`): Whether soft-mandatory failures in the policy set can be overridden. Allowed values: `true`, `false`, `unknown`.
  - `global` (Prometheus: `global`): Whether the policy set applies globally across the organization. Allowed values: `true`, `false`, `unknown`.

### `hcp.terraform.policy_evaluation.count`

Cumulative count of HCP Terraform policy evaluations reaching a terminal outcome.

- **Prometheus family**: `hcp_terraform_policy_evaluation_count_total` (series: `hcp_terraform_policy_evaluation_count_total`)
- **Type and unit**: `counter`, unit `{evaluation}`
- **Allowed scopes**: `organization`, `project`, `workspace`
- **Collector**: `policy` (opt-in)
- **Sensitivity**: `low`
- **Availability**: Standard or Premium (run read permission).
- **Extra dimensions**:
  - `policy_kind` (Prometheus: `policy_kind`): Policy framework kind. Allowed values: `sentinel`, `opa`, `unknown`.
  - `stage` (Prometheus: `stage`): Run lifecycle stage where the evaluation executed. Allowed values: `pre_plan`, `post_plan`, `pre_apply`, `post_apply`, `unknown`.
  - `result` (Prometheus: `result`): Policy evaluation result. Allowed values: `passed`, `soft_failed`, `hard_failed`, `overridden`, `errored`, `canceled`, `unknown`.

### `hcp.terraform.policy_set_outcome.count`

Cumulative count of HCP Terraform per-policy-set outcomes by enforcement, result, and overridable posture.

- **Prometheus family**: `hcp_terraform_policy_set_outcome_count_total` (series: `hcp_terraform_policy_set_outcome_count_total`)
- **Type and unit**: `counter`, unit `{outcome}`
- **Allowed scopes**: `organization`, `project`, `workspace`
- **Collector**: `policy` (opt-in)
- **Sensitivity**: `low`
- **Availability**: Standard or Premium (run read permission).
- **Extra dimensions**:
  - `enforcement` (Prometheus: `enforcement`): Policy set outcome enforcement level. Allowed values: `advisory`, `soft_mandatory`, `hard_mandatory`, `unknown`.
  - `result` (Prometheus: `result`): Policy set outcome evaluation result. Allowed values: `passed`, `soft_failed`, `hard_failed`, `overridden`, `errored`, `canceled`, `unknown`.
  - `overridable` (Prometheus: `overridable`): Whether the policy set permits overrides. Allowed values: `true`, `false`, `unknown`.

### `hcp.terraform.policy_override.count`

Cumulative count of overridden soft-mandatory policy checks and evaluations.

- **Prometheus family**: `hcp_terraform_policy_override_count_total` (series: `hcp_terraform_policy_override_count_total`)
- **Type and unit**: `counter`, unit `{override}`
- **Allowed scopes**: `organization`, `project`, `workspace`
- **Collector**: `policy` (opt-in)
- **Sensitivity**: `low`
- **Availability**: Free (limited), Standard or Premium (run read permission).
- **Extra dimensions**:
  - `policy_kind` (Prometheus: `policy_kind`): Policy framework kind. Allowed values: `sentinel`, `opa`, `unknown`.

### `hcp.terraform.task_stage.count`

Cumulative count of HCP Terraform run task stages reaching a terminal status.

- **Prometheus family**: `hcp_terraform_task_stage_count_total` (series: `hcp_terraform_task_stage_count_total`)
- **Type and unit**: `counter`, unit `{stage}`
- **Allowed scopes**: `organization`, `project`, `workspace`
- **Collector**: `policy` (opt-in)
- **Sensitivity**: `low`
- **Availability**: Standard or Premium (run read permission).
- **Extra dimensions**:
  - `stage` (Prometheus: `stage`): Run task lifecycle stage. Allowed values: `pre_plan`, `post_plan`, `pre_apply`, `post_apply`, `unknown`.
  - `status` (Prometheus: `status`): Terminal task stage status. Allowed values: `passed`, `failed`, `errored`, `canceled`, `unreachable`, `unknown`.

### `hcp.terraform.task_result.count`

Cumulative count of HCP Terraform run task results by stage, enforcement level, and terminal status.

- **Prometheus family**: `hcp_terraform_task_result_count_total` (series: `hcp_terraform_task_result_count_total`)
- **Type and unit**: `counter`, unit `{result}`
- **Allowed scopes**: `organization`, `project`, `workspace`
- **Collector**: `policy` (opt-in)
- **Sensitivity**: `low`
- **Availability**: Standard or Premium (run read permission).
- **Extra dimensions**:
  - `stage` (Prometheus: `stage`): Run task lifecycle stage. Allowed values: `pre_plan`, `post_plan`, `pre_apply`, `post_apply`, `unknown`.
  - `enforcement` (Prometheus: `enforcement`): Run task enforcement level. Allowed values: `advisory`, `mandatory`, `unknown`.
  - `status` (Prometheus: `status`): Terminal task result status. Allowed values: `passed`, `failed`, `errored`, `canceled`, `unreachable`, `unknown`.

### `hcp.terraform.task_result.outcome.count`

Cumulative count of HCP Terraform run task result outcomes by stage, enforcement level, and status.

- **Prometheus family**: `hcp_terraform_task_result_outcome_count_total` (series: `hcp_terraform_task_result_outcome_count_total`)
- **Type and unit**: `counter`, unit `{outcome}`
- **Allowed scopes**: `organization`, `project`, `workspace`
- **Collector**: `policy` (opt-in)
- **Sensitivity**: `low`
- **Availability**: Standard or Premium (run read permission).
- **Extra dimensions**:
  - `stage` (Prometheus: `stage`): Run task lifecycle stage. Allowed values: `pre_plan`, `post_plan`, `pre_apply`, `post_apply`, `unknown`.
  - `enforcement` (Prometheus: `enforcement`): Run task enforcement level. Allowed values: `advisory`, `mandatory`, `unknown`.
  - `status` (Prometheus: `status`): Parent task result status. Allowed values: `passed`, `failed`, `errored`, `canceled`, `unreachable`, `unknown`.

### `hcp.terraform.cost.estimate.count`

Number of observed HCP Terraform run cost estimates by coverage status.

- **Prometheus family**: `hcp_terraform_cost_estimate_count` (series: `hcp_terraform_cost_estimate_count`)
- **Type and unit**: `gauge`, unit `{estimate}`
- **Allowed scopes**: `organization`, `project`, `workspace`
- **Collector**: `cost` (opt-in)
- **Sensitivity**: `low`
- **Availability**: Standard or Premium with cost estimation enabled (run read permission).
- **Extra dimensions**:
  - `status` (Prometheus: `status`): Cost estimate coverage status. Allowed values: `complete`, `partial`, `pending`, `errored`, `unavailable`, `unknown`.

### `hcp.terraform.cost.prior`

Aggregate prior monthly cost estimate across visible workspaces when financial detail is enabled.

- **Prometheus family**: `hcp_terraform_cost_prior` (series: `hcp_terraform_cost_prior`)
- **Type and unit**: `gauge`, unit `{currency}`
- **Allowed scopes**: `organization`, `project`, `workspace`
- **Collector**: `cost` (opt-in)
- **Sensitivity**: `medium`
- **Availability**: Standard or Premium with cost estimation enabled and financial detail opted in (run read permission).
- **Extra dimensions**:
  - `currency` (Prometheus: `currency`): ISO-4217 currency code. Allowed values: `USD`, `EUR`, `GBP`, `CAD`, `AUD`, `JPY`, `CHF`, `SEK`, `NOK`, `DKK`, `SGD`, `NZD`, `unknown`.

### `hcp.terraform.cost.proposed`

Aggregate proposed monthly cost estimate across visible workspaces when financial detail is enabled.

- **Prometheus family**: `hcp_terraform_cost_proposed` (series: `hcp_terraform_cost_proposed`)
- **Type and unit**: `gauge`, unit `{currency}`
- **Allowed scopes**: `organization`, `project`, `workspace`
- **Collector**: `cost` (opt-in)
- **Sensitivity**: `medium`
- **Availability**: Standard or Premium with cost estimation enabled and financial detail opted in (run read permission).
- **Extra dimensions**:
  - `currency` (Prometheus: `currency`): ISO-4217 currency code. Allowed values: `USD`, `EUR`, `GBP`, `CAD`, `AUD`, `JPY`, `CHF`, `SEK`, `NOK`, `DKK`, `SGD`, `NZD`, `unknown`.

### `hcp.terraform.plan.count`

Cumulative count of HCP Terraform plan status observations by status and change indicator.

- **Prometheus family**: `hcp_terraform_plan_count_total` (series: `hcp_terraform_plan_count_total`)
- **Type and unit**: `counter`, unit `{plan}`
- **Allowed scopes**: `organization`, `project`, `workspace`
- **Collector**: `run_details` (default)
- **Sensitivity**: `low`
- **Availability**: All HCP Terraform editions (workspace read permission; on-change enrichment).
- **Extra dimensions**:
  - `status` (Prometheus: `status`): Normalized HCP Terraform plan status. Allowed values: `pending`, `queued`, `managed_queued`, `running`, `finished`, `errored`, `canceled`, `unreachable`, `unknown`.
  - `has_changes` (Prometheus: `has_changes`): Whether the plan reported infrastructure or output changes. Allowed values: `true`, `false`, `unknown`.

### `hcp.terraform.plan.resource_changes`

Cumulative planned resource operations across terminal plans by change type.

- **Prometheus family**: `hcp_terraform_plan_resource_changes_total` (series: `hcp_terraform_plan_resource_changes_total`)
- **Type and unit**: `counter`, unit `{resource}`
- **Allowed scopes**: `organization`, `project`, `workspace`
- **Collector**: `run_details` (default)
- **Sensitivity**: `low`
- **Availability**: All HCP Terraform editions (workspace read permission; omitted when counts are null/absent).
- **Extra dimensions**:
  - `change_type` (Prometheus: `change_type`): Planned resource operation category. Allowed values: `addition`, `change`, `destruction`, `import`, `unknown`.

### `hcp.terraform.plan.duration`

Distribution of HCP Terraform plan phase durations computed strictly from ordered source timestamps.

- **Prometheus family**: `hcp_terraform_plan_duration_seconds` (series: `hcp_terraform_plan_duration_seconds_bucket`, `hcp_terraform_plan_duration_seconds_sum`, `hcp_terraform_plan_duration_seconds_count`)
- **Type and unit**: `histogram`, unit `s`
- **Allowed scopes**: `organization`
- **Collector**: `run_details` (default)
- **Sensitivity**: `low`
- **Availability**: All HCP Terraform editions (computed only from ordered source timestamps; organization scope).
- **Buckets (`s`)**: `1`, `5`, `10`, `30`, `60`, `120`, `300`, `600`, `1200`, `1800`, `3600` (`14` Prometheus series per label set including `+Inf`, `_sum` and `_count`)
- **Extra dimensions**:
  - `phase` (Prometheus: `phase`): Measured plan phase. Allowed values: `queue`, `execution`, `total`, `unknown`.
  - `status` (Prometheus: `status`): Terminal plan status. Allowed values: `finished`, `errored`, `canceled`, `unreachable`, `unknown`.

### `hcp.terraform.apply.count`

Cumulative count of HCP Terraform apply status observations by status.

- **Prometheus family**: `hcp_terraform_apply_count_total` (series: `hcp_terraform_apply_count_total`)
- **Type and unit**: `counter`, unit `{apply}`
- **Allowed scopes**: `organization`, `project`, `workspace`
- **Collector**: `run_details` (default)
- **Sensitivity**: `low`
- **Availability**: All HCP Terraform editions (workspace read permission; on-change enrichment).
- **Extra dimensions**:
  - `status` (Prometheus: `status`): Normalized HCP Terraform apply status. Allowed values: `pending`, `queued`, `managed_queued`, `running`, `finished`, `errored`, `canceled`, `unreachable`, `unknown`.

### `hcp.terraform.apply.resource_changes`

Cumulative applied resource operations across terminal applies by change type.

- **Prometheus family**: `hcp_terraform_apply_resource_changes_total` (series: `hcp_terraform_apply_resource_changes_total`)
- **Type and unit**: `counter`, unit `{resource}`
- **Allowed scopes**: `organization`, `project`, `workspace`
- **Collector**: `run_details` (default)
- **Sensitivity**: `low`
- **Availability**: All HCP Terraform editions (workspace read permission; omitted when counts are null/absent).
- **Extra dimensions**:
  - `change_type` (Prometheus: `change_type`): Applied resource operation category. Allowed values: `addition`, `change`, `destruction`, `import`, `unknown`.

### `hcp.terraform.apply.duration`

Distribution of HCP Terraform apply phase durations computed strictly from ordered source timestamps.

- **Prometheus family**: `hcp_terraform_apply_duration_seconds` (series: `hcp_terraform_apply_duration_seconds_bucket`, `hcp_terraform_apply_duration_seconds_sum`, `hcp_terraform_apply_duration_seconds_count`)
- **Type and unit**: `histogram`, unit `s`
- **Allowed scopes**: `organization`
- **Collector**: `run_details` (default)
- **Sensitivity**: `low`
- **Availability**: All HCP Terraform editions (computed only from ordered source timestamps; organization scope).
- **Buckets (`s`)**: `1`, `5`, `10`, `30`, `60`, `120`, `300`, `600`, `1200`, `1800`, `3600` (`14` Prometheus series per label set including `+Inf`, `_sum` and `_count`)
- **Extra dimensions**:
  - `phase` (Prometheus: `phase`): Measured apply phase. Allowed values: `queue`, `execution`, `total`, `unknown`.
  - `status` (Prometheus: `status`): Terminal apply status. Allowed values: `finished`, `errored`, `canceled`, `unreachable`, `unknown`.

### `hcp.terraform.configuration_version.count`

Cumulative count of HCP Terraform configuration version status observations by source and status.

- **Prometheus family**: `hcp_terraform_configuration_version_count_total` (series: `hcp_terraform_configuration_version_count_total`)
- **Type and unit**: `counter`, unit `{configuration_version}`
- **Allowed scopes**: `organization`, `project`, `workspace`
- **Collector**: `run_details` (default)
- **Sensitivity**: `low`
- **Availability**: All HCP Terraform editions (workspace read permission; on-change enrichment).
- **Extra dimensions**:
  - `source` (Prometheus: `source`): Bounded configuration version origin source. Allowed values: `tfe-api`, `tfe-ui`, `tfe-configuration-version`, `github`, `gitlab`, `bitbucket`, `ado`, `terraform`, `unknown`.
  - `status` (Prometheus: `status`): Normalized configuration version status. Allowed values: `pending`, `fetching`, `uploaded`, `archived`, `errored`, `unknown`.

### `hcp.terraform.configuration_version.upload_failures`

Cumulative count of HCP Terraform configuration version upload or fetch failures by source and bounded reason.

- **Prometheus family**: `hcp_terraform_configuration_version_upload_failures_total` (series: `hcp_terraform_configuration_version_upload_failures_total`)
- **Type and unit**: `counter`, unit `{failure}`
- **Allowed scopes**: `organization`, `project`, `workspace`
- **Collector**: `run_details` (default)
- **Sensitivity**: `low`
- **Availability**: All HCP Terraform editions (workspace read permission; on-change enrichment).
- **Extra dimensions**:
  - `source` (Prometheus: `source`): Bounded configuration version origin source. Allowed values: `tfe-api`, `tfe-ui`, `tfe-configuration-version`, `github`, `gitlab`, `bitbucket`, `ado`, `terraform`, `unknown`.
  - `failure_reason` (Prometheus: `failure_reason`): Bounded upload or fetch failure reason classification (never raw error text). Allowed values: `vcs_fetch_failed`, `upload_timeout`, `archive_invalid`, `permission_denied`, `not_found`, `storage_error`, `unknown`.

### `hcp.terraform.stack.count`

Number of visible HCP Terraform Stacks.

- **Prometheus family**: `hcp_terraform_stack_count` (series: `hcp_terraform_stack_count`)
- **Type and unit**: `gauge`, unit `{stack}`
- **Allowed scopes**: `organization`, `project`
- **Collector**: `stacks` (opt-in)
- **Sensitivity**: `low`
- **Availability**: HCP Terraform Standard or Plus/Enterprise with Stacks enabled (project read permission).
- **Extra dimensions**: none (structural scope and entity IDs only)

### `hcp.terraform.stack.deployment.count`

Number of HCP Terraform Stack deployment runs by status and outcome.

- **Prometheus family**: `hcp_terraform_stack_deployment_count` (series: `hcp_terraform_stack_deployment_count`)
- **Type and unit**: `gauge`, unit `{deployment}`
- **Allowed scopes**: `organization`, `project`
- **Collector**: `stacks` (opt-in)
- **Sensitivity**: `low`
- **Availability**: HCP Terraform Standard or Plus/Enterprise with Stacks enabled (project read permission).
- **Extra dimensions**:
  - `status` (Prometheus: `status`): Normalized Stack deployment run status. Allowed values: `pending`, `pending_operator`, `pre_deploying`, `pre_deploying_pending_operator`, `acquiring_lock`, `pending_capacity`, `deploying`, `deploying_pending_operator`, `succeeded`, `failed`, `canceled`, `abandoned`, `unknown`.
  - `outcome` (Prometheus: `outcome`): Coarse Stack deployment outcome classification. Allowed values: `succeeded`, `failed`, `canceled`, `abandoned`, `in_progress`, `unknown`.

### `hcp.terraform.stack.failed_step.count`

Number of failed HCP Terraform Stack deployment steps across visible deployment runs.

- **Prometheus family**: `hcp_terraform_stack_failed_step_count` (series: `hcp_terraform_stack_failed_step_count`)
- **Type and unit**: `gauge`, unit `{step}`
- **Allowed scopes**: `organization`, `project`
- **Collector**: `stacks` (opt-in)
- **Sensitivity**: `low`
- **Availability**: HCP Terraform Standard or Plus/Enterprise with Stacks enabled (project read permission).
- **Extra dimensions**: none (structural scope and entity IDs only)

### `hcp.terraform.stack.deployment.latest.age`

Elapsed seconds since the most recent observed HCP Terraform Stack deployment activity.

- **Prometheus family**: `hcp_terraform_stack_deployment_latest_age_seconds` (series: `hcp_terraform_stack_deployment_latest_age_seconds`)
- **Type and unit**: `gauge`, unit `s`
- **Allowed scopes**: `organization`, `project`
- **Collector**: `stacks` (opt-in)
- **Sensitivity**: `low`
- **Availability**: HCP Terraform Standard or Plus/Enterprise with Stacks enabled (omitted when no deployments exist).
- **Extra dimensions**: none (structural scope and entity IDs only)

### `hcp.terraform.stack.resource.count`

Total managed resources reported across HCP Terraform Stacks (null/unknown totals omitted).

- **Prometheus family**: `hcp_terraform_stack_resource_count` (series: `hcp_terraform_stack_resource_count`)
- **Type and unit**: `gauge`, unit `{resource}`
- **Allowed scopes**: `organization`, `project`
- **Collector**: `stacks` (opt-in)
- **Sensitivity**: `low`
- **Availability**: HCP Terraform Standard or Plus/Enterprise with Stacks enabled (null stack resource counts omitted as unknown).
- **Extra dimensions**: none (structural scope and entity IDs only)

### `hcp.terraform.stack.deployments.count`

Number of configured HCP Terraform Stack deployments.

- **Prometheus family**: `hcp_terraform_stack_deployments_count` (series: `hcp_terraform_stack_deployments_count`)
- **Type and unit**: `gauge`, unit `{deployment}`
- **Allowed scopes**: `organization`, `project`
- **Collector**: `stacks` (opt-in)
- **Sensitivity**: `low`
- **Availability**: HCP Terraform Standard or Plus/Enterprise with Stacks deployments enabled (opt-in via IncludeDeployments).
- **Extra dimensions**: none (structural scope and entity IDs only)

### `hcp.terraform.stack.deployment.run.count`

Number of HCP Terraform Stack deployment runs by bounded status enum.

- **Prometheus family**: `hcp_terraform_stack_deployment_run_count` (series: `hcp_terraform_stack_deployment_run_count`)
- **Type and unit**: `gauge`, unit `{run}`
- **Allowed scopes**: `organization`, `project`
- **Collector**: `stacks` (opt-in)
- **Sensitivity**: `low`
- **Availability**: HCP Terraform Standard or Plus/Enterprise with Stacks deployments enabled (opt-in via IncludeDeployments).
- **Extra dimensions**:
  - `status` (Prometheus: `status`): Normalized Stack deployment run status. Allowed values: `pending`, `pending_operator`, `pre_deploying`, `pre_deploying_pending_operator`, `acquiring_lock`, `pending_capacity`, `deploying`, `deploying_pending_operator`, `succeeded`, `failed`, `canceled`, `abandoned`, `unknown`.

### `hcp.terraform.stack.deployment.pending_approval.count`

Number of HCP Terraform Stack deployment runs awaiting operator approval.

- **Prometheus family**: `hcp_terraform_stack_deployment_pending_approval_count` (series: `hcp_terraform_stack_deployment_pending_approval_count`)
- **Type and unit**: `gauge`, unit `{approval}`
- **Allowed scopes**: `organization`, `project`
- **Collector**: `stacks` (opt-in)
- **Sensitivity**: `low`
- **Availability**: HCP Terraform Standard or Plus/Enterprise with Stacks deployments enabled (opt-in via IncludeDeployments).
- **Extra dimensions**: none (structural scope and entity IDs only)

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

### `hcp.terraform.version.count`

Number of visible HCP Terraform workspaces grouped by bounded Terraform version adoption status.

- **Prometheus family**: `hcp_terraform_version_count` (series: `hcp_terraform_version_count`)
- **Type and unit**: `gauge`, unit `{workspace}`
- **Allowed scopes**: `organization`
- **Collector**: `registry` (opt-in)
- **Sensitivity**: `low`
- **Availability**: All HCP Terraform editions (from workspace inventory; opt-in per organization).
- **Extra dimensions**:
  - `version_status` (Prometheus: `version_status`): Bounded Terraform version comparison status against the latest comparable stable release. Allowed values: `current`, `outdated`, `prerelease`, `unavailable`, `unknown`.

### `hcp.terraform.registry.count`

Number of modules and providers registered in the organization's Terraform registry.

- **Prometheus family**: `hcp_terraform_registry_count` (series: `hcp_terraform_registry_count`)
- **Type and unit**: `gauge`, unit `{entry}`
- **Allowed scopes**: `organization`
- **Collector**: `registry` (opt-in)
- **Sensitivity**: `low`
- **Availability**: All HCP Terraform editions (organization registry read permission; opt-in per organization).
- **Extra dimensions**:
  - `dependency_kind` (Prometheus: `dependency_kind`): Registered package kind (module or provider). Allowed values: `module`, `provider`, `unknown`.
  - `source_type` (Prometheus: `source_type`): Bounded registry source visibility (private, public, or unknown). Allowed values: `private`, `public`, `unknown`.

### `hcp.terraform.dependency.count`

Number of deduplicated workspace dependency adoptions grouped by kind, source type, and version status.

- **Prometheus family**: `hcp_terraform_dependency_count` (series: `hcp_terraform_dependency_count`)
- **Type and unit**: `gauge`, unit `{dependency}`
- **Allowed scopes**: `organization`
- **Collector**: `registry` (opt-in)
- **Sensitivity**: `low`
- **Availability**: HCP Terraform Explorer and private registry metadata (opt-in per organization).
- **Extra dimensions**:
  - `dependency_kind` (Prometheus: `dependency_kind`): Dependency kind (terraform, module, or provider). Allowed values: `terraform`, `module`, `provider`, `unknown`.
  - `source_type` (Prometheus: `source_type`): Bounded source classification (private, public, or unknown). Allowed values: `private`, `public`, `unknown`.
  - `version_status` (Prometheus: `version_status`): Bounded SemVer comparison status (current, outdated, prerelease, unavailable, or unknown). Allowed values: `current`, `outdated`, `prerelease`, `unavailable`, `unknown`.

### `hcp.terraform.dependency.outdated.count`

Number of deduplicated dependencies confirmed outdated where both current and latest comparable stable SemVer releases exist.

- **Prometheus family**: `hcp_terraform_dependency_outdated_count` (series: `hcp_terraform_dependency_outdated_count`)
- **Type and unit**: `gauge`, unit `{dependency}`
- **Allowed scopes**: `organization`
- **Collector**: `registry` (opt-in)
- **Sensitivity**: `low`
- **Availability**: HCP Terraform Explorer and private registry metadata (opt-in per organization).
- **Extra dimensions**:
  - `dependency_kind` (Prometheus: `dependency_kind`): Dependency kind (terraform, module, or provider). Allowed values: `terraform`, `module`, `provider`, `unknown`.
  - `source_type` (Prometheus: `source_type`): Bounded source classification (private, public, or unknown). Allowed values: `private`, `public`, `unknown`.

### `hcp.terraform.governance.execution.count`

Number of visible HCP Terraform workspaces by execution mode and auto-apply setting.

- **Prometheus family**: `hcp_terraform_governance_execution_count` (series: `hcp_terraform_governance_execution_count`)
- **Type and unit**: `gauge`, unit `{workspace}`
- **Allowed scopes**: `organization`, `project`, `workspace`
- **Collector**: `governance` (opt-in)
- **Sensitivity**: `low`
- **Availability**: All HCP Terraform editions (workspace read permission; opt-in per organization).
- **Extra dimensions**:
  - `execution_mode` (Prometheus: `execution_mode`): Workspace execution mode. Allowed values: `remote`, `local`, `agent`, `unknown`.
  - `auto_apply` (Prometheus: `auto_apply`): Workspace auto-apply setting. Allowed values: `enabled`, `disabled`, `unknown`.

### `hcp.terraform.governance.retention.count`

Number of visible HCP Terraform workspaces by effective data retention policy mode.

- **Prometheus family**: `hcp_terraform_governance_retention_count` (series: `hcp_terraform_governance_retention_count`)
- **Type and unit**: `gauge`, unit `{workspace}`
- **Allowed scopes**: `organization`, `project`, `workspace`
- **Collector**: `governance` (opt-in)
- **Sensitivity**: `low`
- **Availability**: All HCP Terraform editions (workspace metadata only; excludes TFE-only retention endpoints).
- **Extra dimensions**:
  - `retention_mode` (Prometheus: `retention_mode`): Workspace data retention policy mode derived from safe metadata. Allowed values: `delete_older`, `dont_delete`, `inherited`, `none`, `unknown`.

### `hcp.terraform.governance.assessments.count`

Number of visible HCP Terraform workspaces by health assessments configuration state.

- **Prometheus family**: `hcp_terraform_governance_assessments_count` (series: `hcp_terraform_governance_assessments_count`)
- **Type and unit**: `gauge`, unit `{workspace}`
- **Allowed scopes**: `organization`, `project`, `workspace`
- **Collector**: `governance` (opt-in)
- **Sensitivity**: `low`
- **Availability**: All HCP Terraform editions (workspace read permission; opt-in per organization).
- **Extra dimensions**:
  - `setting` (Prometheus: `setting`): Whether health assessments are enabled on the workspace. Allowed values: `enabled`, `disabled`, `unknown`.

### `hcp.terraform.governance.vcs.count`

Number of visible HCP Terraform workspaces by VCS repository connection health.

- **Prometheus family**: `hcp_terraform_governance_vcs_count` (series: `hcp_terraform_governance_vcs_count`)
- **Type and unit**: `gauge`, unit `{workspace}`
- **Allowed scopes**: `organization`, `project`, `workspace`
- **Collector**: `governance` (opt-in)
- **Sensitivity**: `low`
- **Availability**: All HCP Terraform editions (workspace metadata only; excludes OAuth tokens and repo identifiers).
- **Extra dimensions**:
  - `vcs_state` (Prometheus: `vcs_state`): Workspace VCS connection state without exposing repository identifiers or URLs. Allowed values: `connected`, `disconnected`, `unconfigured`, `unknown`.

### `hcp.terraform.governance.run_trigger.count`

Number of configured HCP Terraform workspace run triggers by direction.

- **Prometheus family**: `hcp_terraform_governance_run_trigger_count` (series: `hcp_terraform_governance_run_trigger_count`)
- **Type and unit**: `gauge`, unit `{trigger}`
- **Allowed scopes**: `organization`, `project`, `workspace`
- **Collector**: `governance` (opt-in)
- **Sensitivity**: `low`
- **Availability**: All HCP Terraform editions (workspace read permission; omitted on 403 without fabricating zero).
- **Extra dimensions**:
  - `direction` (Prometheus: `direction`): Run trigger direction (inbound or outbound). Allowed values: `inbound`, `outbound`, `unknown`.

### `hcp.terraform.governance.varset.attachment.count`

Number of variable set attachments per workspace scope using relationship IDs only.

- **Prometheus family**: `hcp_terraform_governance_varset_attachment_count` (series: `hcp_terraform_governance_varset_attachment_count`)
- **Type and unit**: `gauge`, unit `{varset}`
- **Allowed scopes**: `organization`, `project`, `workspace`
- **Collector**: `governance` (opt-in)
- **Sensitivity**: `low`
- **Availability**: All HCP Terraform editions (varset relationship metadata only; /vars is strictly excluded).
- **Extra dimensions**:
  - `attachment_scope` (Prometheus: `attachment_scope`): Variable set attachment scope (global, project, or workspace). Allowed values: `global`, `project`, `workspace`, `unknown`.

### `hcp.terraform.governance.notification.delivery.count`

Availability status of notification delivery metadata (explicitly excluded when endpoints expose secrets).

- **Prometheus family**: `hcp_terraform_governance_notification_delivery_count` (series: `hcp_terraform_governance_notification_delivery_count`)
- **Type and unit**: `gauge`, unit `{surface}`
- **Allowed scopes**: `organization`
- **Collector**: `governance` (opt-in)
- **Sensitivity**: `low`
- **Availability**: Outbound /notification-configurations is excluded as credential_or_secret.
- **Extra dimensions**:
  - `delivery_status` (Prometheus: `delivery_status`): Notification delivery metadata status. Allowed values: `excluded`, `unavailable`, `unknown`.

### `hcp.terraform.governance.recoverable_item.count`

Number of soft-deleted recoverable items in the organization by bounded expiry band.

- **Prometheus family**: `hcp_terraform_governance_recoverable_item_count` (series: `hcp_terraform_governance_recoverable_item_count`)
- **Type and unit**: `gauge`, unit `{item}`
- **Allowed scopes**: `organization`
- **Collector**: `governance` (opt-in)
- **Sensitivity**: `low`
- **Availability**: HCP Terraform Plus/Enterprise (organization admin/owner permission; opt-in via IncludeRecoverableItems).
- **Extra dimensions**:
  - `expiry_band` (Prometheus: `expiry_band`): Remaining retention window before permanent deletion. Allowed values: `expired`, `0-7d`, `7-30d`, `later`, `none`, `unknown`.

### `hcp.terraform.governance.recoverable_item.unmanaged_resource.count`

Total unmanaged resources across visible soft-deleted recoverable items.

- **Prometheus family**: `hcp_terraform_governance_recoverable_item_unmanaged_resource_count` (series: `hcp_terraform_governance_recoverable_item_unmanaged_resource_count`)
- **Type and unit**: `gauge`, unit `{resource}`
- **Allowed scopes**: `organization`
- **Collector**: `governance` (opt-in)
- **Sensitivity**: `low`
- **Availability**: HCP Terraform Plus/Enterprise (organization admin/owner permission; opt-in via IncludeRecoverableItems).
- **Extra dimensions**: none (structural scope and entity IDs only)

### `hcp.terraform.governance.workspace_transfer.count`

Number of workspace transfers scoped to the monitored organization by bounded status.

- **Prometheus family**: `hcp_terraform_governance_workspace_transfer_count` (series: `hcp_terraform_governance_workspace_transfer_count`)
- **Type and unit**: `gauge`, unit `{transfer}`
- **Allowed scopes**: `organization`
- **Collector**: `governance` (opt-in)
- **Sensitivity**: `low`
- **Availability**: HCP Terraform Plus/Enterprise (organization admin/owner permission; opt-in via IncludeWorkspaceTransfers).
- **Extra dimensions**:
  - `status` (Prometheus: `status`): Normalized workspace transfer status. Allowed values: `queued`, `in_progress`, `paused`, `completed`, `failed`, `canceled`, `unknown`.

### `hcp.terraform.governance.hyok.configuration.count`

Number of HYOK configurations by status and primary flag (excluding kek-id, kms-options, name, and error text).

- **Prometheus family**: `hcp_terraform_governance_hyok_configuration_count` (series: `hcp_terraform_governance_hyok_configuration_count`)
- **Type and unit**: `gauge`, unit `{configuration}`
- **Allowed scopes**: `organization`
- **Collector**: `governance` (opt-in)
- **Sensitivity**: `low`
- **Availability**: HCP Terraform Plus/Enterprise (team/access admin permission; opt-in via IncludeHYOK).
- **Extra dimensions**:
  - `status` (Prometheus: `status`): HYOK configuration validation status. Allowed values: `untested`, `available`, `testing`, `test_failed`, `errored`, `revoking`, `revoked`, `revocation_failed`, `unknown`.
  - `primary` (Prometheus: `primary`): Whether the HYOK configuration is marked primary. Allowed values: `true`, `false`, `unknown`.

### `hcp.terraform.governance.hyok.key_version.count`

Number of HYOK customer key versions across visible HYOK configurations by status.

- **Prometheus family**: `hcp_terraform_governance_hyok_key_version_count` (series: `hcp_terraform_governance_hyok_key_version_count`)
- **Type and unit**: `gauge`, unit `{key_version}`
- **Allowed scopes**: `organization`
- **Collector**: `governance` (opt-in)
- **Sensitivity**: `low`
- **Availability**: HCP Terraform Plus/Enterprise (team/access admin permission; opt-in via IncludeHYOK).
- **Extra dimensions**:
  - `status` (Prometheus: `status`): HYOK customer key version validation status. Allowed values: `untested`, `available`, `testing`, `test_failed`, `errored`, `revoking`, `revoked`, `revocation_failed`, `unknown`.

### `hcp.terraform.governance.hyok.workspaces_secured.count`

Total workspaces secured across visible HYOK customer key versions.

- **Prometheus family**: `hcp_terraform_governance_hyok_workspaces_secured_count` (series: `hcp_terraform_governance_hyok_workspaces_secured_count`)
- **Type and unit**: `gauge`, unit `{workspace}`
- **Allowed scopes**: `organization`
- **Collector**: `governance` (opt-in)
- **Sensitivity**: `low`
- **Availability**: HCP Terraform Plus/Enterprise (team/access admin permission; opt-in via IncludeHYOK).
- **Extra dimensions**: none (structural scope and entity IDs only)

### `hcp.terraform.state.serial`

Current Terraform state version serial per admitted workspace.

- **Prometheus family**: `hcp_terraform_state_serial` (series: `hcp_terraform_state_serial`)
- **Type and unit**: `gauge`, unit `{serial}`
- **Allowed scopes**: `workspace`
- **Collector**: `state` (opt-in)
- **Sensitivity**: `low`
- **Availability**: All HCP Terraform editions (workspace read permission; current-state-version metadata only).
- **Extra dimensions**: none (structural scope and entity IDs only)

### `hcp.terraform.state.age`

Elapsed seconds since the current Terraform state version was created.

- **Prometheus family**: `hcp_terraform_state_age_seconds` (series: `hcp_terraform_state_age_seconds`)
- **Type and unit**: `gauge`, unit `s`
- **Allowed scopes**: `workspace`
- **Collector**: `state` (opt-in)
- **Sensitivity**: `low`
- **Availability**: All HCP Terraform editions (workspace read permission; current-state-version metadata only).
- **Extra dimensions**: none (structural scope and entity IDs only)

### `hcp.terraform.state.size`

Size in bytes of the current Terraform state version.

- **Prometheus family**: `hcp_terraform_state_size_bytes` (series: `hcp_terraform_state_size_bytes`)
- **Type and unit**: `gauge`, unit `By`
- **Allowed scopes**: `organization`, `project`, `workspace`
- **Collector**: `state` (opt-in)
- **Sensitivity**: `low`
- **Availability**: All HCP Terraform editions (workspace read permission; current-state-version metadata only).
- **Extra dimensions**: none (structural scope and entity IDs only)

### `hcp.terraform.state.resource.delta`

Net managed resource count delta since the prior observation when both counts are known.

- **Prometheus family**: `hcp_terraform_state_resource_delta` (series: `hcp_terraform_state_resource_delta`)
- **Type and unit**: `gauge`, unit `{resource}`
- **Allowed scopes**: `organization`, `project`, `workspace`
- **Collector**: `state` (opt-in)
- **Sensitivity**: `low`
- **Availability**: All HCP Terraform editions (omitted when resource count is null/unknown or serial resets).
- **Extra dimensions**: none (structural scope and entity IDs only)

### `hcp.terraform.state.resource.changes`

Cumulative count of managed resource additions and removals inferred across state observations.

- **Prometheus family**: `hcp_terraform_state_resource_changes_total` (series: `hcp_terraform_state_resource_changes_total`)
- **Type and unit**: `counter`, unit `{resource}`
- **Allowed scopes**: `organization`, `project`, `workspace`
- **Collector**: `state` (opt-in)
- **Sensitivity**: `low`
- **Availability**: All HCP Terraform editions (omitted when resource count is null/unknown or serial resets).
- **Extra dimensions**:
  - `direction` (Prometheus: `direction`): Direction of inferred resource count change. Allowed values: `added`, `removed`, `unknown`.

### `hcp.terraform.state.serial.resets`

Cumulative count of detected Terraform state serial resets (new serial < previous serial).

- **Prometheus family**: `hcp_terraform_state_serial_resets_total` (series: `hcp_terraform_state_serial_resets_total`)
- **Type and unit**: `counter`, unit `{reset}`
- **Allowed scopes**: `organization`, `project`, `workspace`
- **Collector**: `state` (opt-in)
- **Sensitivity**: `low`
- **Availability**: All HCP Terraform editions (workspace read permission; current-state-version metadata only).
- **Extra dimensions**: none (structural scope and entity IDs only)

### `hcp.terraform.subscription.ceiling`

Configured HCP Terraform organization subscription and current feature-set numeric ceilings and limits.

- **Prometheus family**: `hcp_terraform_subscription_ceiling` (series: `hcp_terraform_subscription_ceiling`)
- **Type and unit**: `gauge`, unit `{limit}`
- **Allowed scopes**: `organization`
- **Collector**: `subscription` (opt-in)
- **Sensitivity**: `low`
- **Availability**: HCP Terraform feature-sets (organization read) and subscriptions (organization admin/owner); null or denied ceilings omitted without zero fabrication.
- **Extra dimensions**:
  - `ceiling` (Prometheus: `ceiling`): Bounded subscription or feature-set ceiling identifier. Allowed values: `agents`, `runs`, `contract_managed_resources`, `rum_alert_threshold`, `contract_apply`, `contract_user`, `default_agents`, `default_runs`, `policy`, `policy_set`, `run_task`, `user`, `unknown`.

### `hcp.terraform.subscription.feature.enabled`

Boolean entitlement state (1=enabled, 0=disabled) for the organization's current HCP Terraform feature-set.

- **Prometheus family**: `hcp_terraform_subscription_feature_enabled` (series: `hcp_terraform_subscription_feature_enabled`)
- **Type and unit**: `gauge`, unit `{feature}`
- **Allowed scopes**: `organization`
- **Collector**: `subscription` (opt-in)
- **Sensitivity**: `low`
- **Availability**: HCP Terraform /organizations/{org}/feature-sets (organization read permission; omitted when denied or absent).
- **Extra dimensions**:
  - `feature` (Prometheus: `feature`): Bounded HCP Terraform feature entitlement or tier flag. Allowed values: `assessments`, `audit_logging`, `cost_estimation`, `hyok`, `policy_enforcement`, `recoverable_items`, `run_tasks`, `sentinel`, `sso`, `stacks`, `teams`, `free_tier`, `managed_resource_plan`, `unknown`.

### `hcp.terraform.subscription.status`

HCP Terraform organization subscription lifecycle and accessibility status.

- **Prometheus family**: `hcp_terraform_subscription_status` (series: `hcp_terraform_subscription_status`)
- **Type and unit**: `gauge`, unit `{subscription}`
- **Allowed scopes**: `organization`
- **Collector**: `subscription` (opt-in)
- **Sensitivity**: `low`
- **Availability**: HCP Terraform /subscriptions/{id} (organization admin/owner; degrades to unavailable when unlinked or denied on 403/404).
- **Extra dimensions**:
  - `status` (Prometheus: `status`): Bounded subscription lifecycle or access status. Allowed values: `active`, `inactive`, `expired`, `unavailable`, `denied`, `unknown`.

### `hcp.terraform.subscription.expiry.remaining`

Remaining seconds until the HCP Terraform organization subscription end-at timestamp (clamped to 0 when expired).

- **Prometheus family**: `hcp_terraform_subscription_expiry_remaining_seconds` (series: `hcp_terraform_subscription_expiry_remaining_seconds`)
- **Type and unit**: `gauge`, unit `s`
- **Allowed scopes**: `organization`
- **Collector**: `subscription` (opt-in)
- **Sensitivity**: `low`
- **Availability**: HCP Terraform /subscriptions/{id} when end-at is present (omitted when null, unlinked, or denied).
- **Extra dimensions**: none (structural scope and entity IDs only)

### `hcp.terraform.subscription.expiry.timestamp`

Unix epoch timestamp in seconds of the HCP Terraform organization subscription end-at date.

- **Prometheus family**: `hcp_terraform_subscription_expiry_timestamp_seconds` (series: `hcp_terraform_subscription_expiry_timestamp_seconds`)
- **Type and unit**: `gauge`, unit `s`
- **Allowed scopes**: `organization`
- **Collector**: `subscription` (opt-in)
- **Sensitivity**: `low`
- **Availability**: HCP Terraform /subscriptions/{id} when end-at is present (omitted when null, unlinked, or denied).
- **Extra dimensions**: none (structural scope and entity IDs only)

### `hcp.terraform.vcs.event.count`

Number of visible organization VCS integration events grouped by severity level and bounded suggested action category.

- **Prometheus family**: `hcp_terraform_vcs_event_count` (series: `hcp_terraform_vcs_event_count`)
- **Type and unit**: `gauge`, unit `{event}`
- **Allowed scopes**: `organization`
- **Collector**: `vcs` (opt-in)
- **Sensitivity**: `low`
- **Availability**: All HCP Terraform editions (organization VCS event read permission; free-text message redacted).
- **Extra dimensions**:
  - `level` (Prometheus: `level`): Bounded VCS event severity level. Allowed values: `info`, `warning`, `error`, `unknown`.
  - `suggested_action` (Prometheus: `suggested_action`): Bounded suggested remediation category (free-text messages and URLs are never emitted). Allowed values: `none`, `reauthorize`, `reconnect`, `check_permissions`, `action_required`, `unknown`.

### `hcp.terraform.oauth_client.count`

Number of configured organization VCS OAuth clients grouped by service provider and organization-scoped posture.

- **Prometheus family**: `hcp_terraform_oauth_client_count` (series: `hcp_terraform_oauth_client_count`)
- **Type and unit**: `gauge`, unit `{client}`
- **Allowed scopes**: `organization`
- **Collector**: `vcs` (opt-in)
- **Sensitivity**: `low`
- **Availability**: All HCP Terraform editions (OAuth client read permission; secrets, keys, URLs, and names redacted).
- **Extra dimensions**:
  - `service_provider` (Prometheus: `service_provider`): Bounded VCS OAuth service provider enum. Allowed values: `github`, `github_enterprise`, `gitlab_hosted`, `gitlab_community_edition`, `gitlab_enterprise_edition`, `bitbucket_hosted`, `bitbucket_server`, `bitbucket_data_center`, `ado_services`, `ado_server`, `unknown`.
  - `organization_scoped` (Prometheus: `organization_scoped`): Whether the OAuth client is scoped to the whole organization. Allowed values: `true`, `false`, `unknown`.

### `hcp.terraform.oauth_client.affected_workspaces.count`

Total affected workspaces reported across visible organization VCS OAuth clients by service provider and scope.

- **Prometheus family**: `hcp_terraform_oauth_client_affected_workspaces_count` (series: `hcp_terraform_oauth_client_affected_workspaces_count`)
- **Type and unit**: `gauge`, unit `{workspace}`
- **Allowed scopes**: `organization`
- **Collector**: `vcs` (opt-in)
- **Sensitivity**: `low`
- **Availability**: All HCP Terraform editions (OAuth client read permission; omitted when affected-workspaces-count is absent or access is denied).
- **Extra dimensions**:
  - `service_provider` (Prometheus: `service_provider`): Bounded VCS OAuth service provider enum. Allowed values: `github`, `github_enterprise`, `gitlab_hosted`, `gitlab_community_edition`, `gitlab_enterprise_edition`, `bitbucket_hosted`, `bitbucket_server`, `bitbucket_data_center`, `ado_services`, `ado_server`, `unknown`.
  - `organization_scoped` (Prometheus: `organization_scoped`): Whether the OAuth client is scoped to the whole organization. Allowed values: `true`, `false`, `unknown`.

### `hcp.terraform.github_app.installation.count`

Number of organization GitHub App installations grouped by installation type and bounded connection health status.

- **Prometheus family**: `hcp_terraform_github_app_installation_count` (series: `hcp_terraform_github_app_installation_count`)
- **Type and unit**: `gauge`, unit `{installation}`
- **Allowed scopes**: `organization`
- **Collector**: `vcs` (opt-in)
- **Sensitivity**: `low`
- **Availability**: All HCP Terraform editions (organization read permission; names, URLs, and installation IDs redacted).
- **Extra dimensions**:
  - `installation_type` (Prometheus: `installation_type`): Bounded GitHub App installation target type. Allowed values: `organization`, `user`, `unknown`.
  - `health_status` (Prometheus: `health_status`): Bounded GitHub App installation health status derived from disconnected and suspended flags. Allowed values: `connected`, `disconnected`, `suspended`, `unknown`.

### `hcp2otel.webhook.delivery.count`

Cumulative count of inbound HCP Terraform webhook deliveries by outcome and bounded reason.

- **Prometheus family**: `hcp2otel_webhook_delivery_count_total` (series: `hcp2otel_webhook_delivery_count_total`)
- **Type and unit**: `counter`, unit `{delivery}`
- **Allowed scopes**: `global`, `organization`
- **Collector**: `webhooks` (opt-in)
- **Sensitivity**: `low`
- **Availability**: Optional isolated webhook ingress when enabled per organization.
- **Extra dimensions**:
  - `outcome` (Prometheus: `outcome`): Webhook delivery handling outcome. Allowed values: `accepted`, `verified`, `rejected`, `replayed`, `coalesced`, `dropped`, `unknown`.
  - `reason` (Prometheus: `reason`): Bounded reason classifying the webhook delivery outcome. Allowed values: `enqueued`, `verification`, `missing_signature`, `invalid_signature`, `unknown_source`, `method_not_allowed`, `oversized`, `malformed_payload`, `organization_mismatch`, `duplicate`, `stale_order`, `pending_coalesced`, `queue_full`, `overloaded`, `read_error`, `unsupported_trigger`, `unknown`.

### `hcp2otel.webhook.reconcile.count`

Cumulative count of asynchronous webhook-triggered polling hint reconciliations by hint kind and outcome.

- **Prometheus family**: `hcp2otel_webhook_reconcile_count_total` (series: `hcp2otel_webhook_reconcile_count_total`)
- **Type and unit**: `counter`, unit `{reconcile}`
- **Allowed scopes**: `organization`
- **Collector**: `webhooks` (opt-in)
- **Sensitivity**: `low`
- **Availability**: Optional isolated webhook ingress when enabled per organization.
- **Extra dimensions**:
  - `hint_kind` (Prometheus: `hint_kind`): Reconciled hint kind (run, workspace, or assessment). Allowed values: `run`, `workspace`, `assessment`, `unknown`.
  - `outcome` (Prometheus: `outcome`): Asynchronous reconciliation outcome. Allowed values: `ok`, `error`, `skipped`, `unknown`.

### `hcp.terraform.audit.event.count`

Cumulative count of HCP Terraform audit trail events, each counted once, by resource type and action.

- **Prometheus family**: `hcp_terraform_audit_event_count_total` (series: `hcp_terraform_audit_event_count_total`)
- **Type and unit**: `counter`, unit `{event}`
- **Allowed scopes**: `organization`
- **Collector**: `audit` (opt-in)
- **Sensitivity**: `low`
- **Availability**: Organisations with audit trail access (audit trails token with can-manage-auditing).
- **Extra dimensions**:
  - `resource_type` (Prometheus: `resource_type`): Audited resource type from the documented audit trail list. Allowed values: `agent`, `authentication_token`, `configuration_version`, `data_retention_policy`, `notification_configuration`, `oauth_client`, `oauth_token`, `organization`, `organization_user`, `policy`, `policy_check`, `policy_config`, `policy_set`, `policy_version`, `project`, `registry_module`, `registry_provider`, `registry_provider_platform`, `registry_provider_version`, `run`, `run_trigger`, `saml_configuration`, `ssh_key`, `stack`, `state_version`, `task_result`, `task_stage`, `team`, `user`, `var`, `vcs_repo`, `workspace`, `workspace_comment`, `workspace_task`, `unknown`.
  - `action` (Prometheus: `action`): Audited action from the documented audit trail list. Allowed values: `add_member`, `add_team`, `apply`, `callback`, `cancel`, `canceled`, `create`, `destroy`, `destroy_version`, `discard`, `disable`, `download`, `enable`, `error`, `errored`, `fail`, `force_cancel`, `force_canceled`, `force_execute`, `hard_failed`, `index`, `override`, `overridden`, `pass`, `passed`, `permanently_delete_backing_data`, `queue`, `queued`, `remove_member`, `remove_team`, `restore_backing_data`, `run`, `show`, `soft_delete_backing_data`, `soft_failed`, `update`, `update_team_permissions`, `unknown`.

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
| `hcp.terraform.assessment.last_success.age` | 1 | 0 | 1 | 10 | 1000 | 1011 |
| `hcp.terraform.agent.pool.queued_runs` | 1 | 0 | 5 | 0 | 0 | 5 |
| `hcp.terraform.agent.pool.workspaces` | 1 | 0 | 5 | 0 | 0 | 5 |
| `hcp.terraform.agent.pool.idle_capacity` | 1 | 0 | 5 | 0 | 0 | 5 |
| `hcp.terraform.agent.pool.offline` | 1 | 0 | 5 | 0 | 0 | 5 |
| `hcp.terraform.agent.pool.last_contact_age` | 1 | 0 | 5 | 0 | 0 | 5 |
| `hcp.terraform.agent.pool.saturation` | 1 | 0 | 5 | 0 | 0 | 5 |
| `hcp.terraform.plan.count` | 1 | 0 | 27 | 270 | 27000 | 27297 |
| `hcp.terraform.plan.resource_changes` | 1 | 0 | 5 | 50 | 5000 | 5055 |
| `hcp.terraform.plan.duration` | 14 | 0 | 280 | 0 | 0 | 280 |
| `hcp.terraform.apply.count` | 1 | 0 | 9 | 90 | 9000 | 9099 |
| `hcp.terraform.apply.resource_changes` | 1 | 0 | 5 | 50 | 5000 | 5055 |
| `hcp.terraform.apply.duration` | 14 | 0 | 280 | 0 | 0 | 280 |
| `hcp.terraform.configuration_version.count` | 1 | 0 | 54 | 540 | 54000 | 54594 |
| `hcp.terraform.configuration_version.upload_failures` | 1 | 0 | 63 | 630 | 63000 | 63693 |
| `hcp.terraform.module.workspace.count` | 1 | 0 | 10020 | 100200 | 0 | 110220 |
| `hcp.terraform.module.latest_version.info` | 1 | 0 | 501 | 0 | 0 | 501 |
| `hcp.terraform.module.adoption.count` | 1 | 0 | 1503 | 15030 | 0 | 16533 |
| **Total** | | | | | | **556958** |

The bound for `http.client.request.duration` assumes that every route returns every registered status code. In practice each route has 17 series for each outcome it has had, and most routes only ever return `200`.

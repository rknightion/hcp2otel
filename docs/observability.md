# Observability: Dashboards, Alerts and Verification

`hcp2otel` ships provisioned Grafana dashboards and portable Prometheus alert rules backed by the validated catalogue in [the metric reference](metrics.md) and the private listener described in [the admin guide](admin.md).

The Managed Resources panel shows both total resources and resources under management (RUM). RUM requires Explorer access. A missing RUM series leaves the total visible.

## Grafana provisioning and datasource mapping

Mount `deploy/grafana/provisioning/dashboards/` to `/etc/grafana/provisioning/dashboards`, `deploy/grafana/provisioning/datasources/` to `/etc/grafana/provisioning/datasources`, and `deploy/grafana/dashboards/` to `/var/lib/grafana/dashboards/hcp2otel` in Grafana.

- **Datasource provisioning**: [`deploy/grafana/provisioning/datasources/datasources.yaml`](../deploy/grafana/provisioning/datasources/datasources.yaml) defines `Prometheus` (`uid: prometheus`) and `Loki` (`uid: loki`). Override their URLs for your environment or point the dashboard template variables `$datasource` and `$logs_datasource` at your existing Grafana stack datasources.
- **UI import portability**: Every dashboard also declares `__inputs` (`DS_PROMETHEUS` and `DS_LOKI`) so the JSON files import cleanly in Grafana UIs where datasources already exist under other UIDs.
- **Prometheus vs OTLP metric names**: Both Prometheus `/metrics` scrapes and OTLP metric pushes expose the same underlying observations. Do not ingest both paths into the same metrics backend without filtering. OTLP gauge points carry the export time rather than the collection time, so a series stays queryable between slow collections; read staleness from `hcp2otel_collection_age_seconds`. Queries use the canonical Prometheus names emitted by `internal/promexporter` (dots translated to underscores, UCUM units mapped such as `s` to `_seconds` and `1` to `_ratio`, counters suffixed once with `_total`, and histograms suffixed with `_bucket`, `_sum`, and `_count`).

## Dashboard views and scoping

Every dashboard provides `datasource`, `logs_datasource`, `organization`, and `scope` (defaulting to `organization`).

1. **Fleet Overview (`hcp2otel-overview`)** - Collector health and staleness first, followed by workspace and resource counts, idle workspaces by age band, a top-10 table of workspaces by run failures (with policy check failures, run count and average plan and apply durations; workspace scope), active and completed run rates, Terraform versions in use (`hcp_terraform_workspace_terraform_version_count`) and workspaces by workflow and VCS provider (`hcp_terraform_workspace_workflow_count`), drift summary, structured event logs, and a link to `/admin`. The degraded collector stat leaves out stable capability-unavailable collectors, which have their own stat.
2. **Runs and Durations (`hcp2otel-runs`)** - Active runs by phase, terminal outcomes and operations, `queue`/`plan`/`apply`/`total` P50 and P95 histograms (`scope="organization"`), policy and run-task failure separation, plan/apply completion rates, oldest active run age by phase, run creations by source, and `run_transition` log drill-down.
3. **Drift and Assessments (`hcp2otel-drift`)** - Assessment classification counts (`clean`, `drifted`, `assessment_failed`, `failed_checks`, `stale`, `never_assessed`, `disabled`, `unknown`), assessment last-success age, collector coverage state, and `drift_detected`/`drift_resolved` log drill-down.
4. **Policy and Governance (`hcp2otel-governance`)** - Policy checks, evaluations, and overrides by enforcement and result, run-task stage outcomes, workspace execution/auto-apply/VCS/retention/varset governance rollups, workspace setting posture, run task posture (enabled, global, enforcement), audit events by resource type and action (opt-in: needs `audit.enabled`, otherwise the panels show No data), and governance log drill-down.
5. **Agent Capacity and Queues (`hcp2otel-capacity`)** - Agent counts by pool and status (`idle`, `busy`, `exited`, `errored`, `unknown`), offline agents, queued runs, pool saturation ratio (`hcp_terraform_agent_pool_saturation_ratio`), last contact age, and scoped pending/queued run demand.
6. **Token Expiry and Access (`hcp2otel-expiry`)** - Team authentication token counts by UTC expiry band (`expired`, `0-7d`, `7-30d`, `later`, `none`, `unknown`), revoked tokens, team token endpoint visibility, team memberships, organisation membership status (`active`, `invited`), and grants.
7. **Exporter Health (`hcp2otel-exporter-health`)** - Per-collector coverage status and age, last success timestamps, upstream request rate by route template and status class (including `429`, `5xx`, and `error`), dropped export records, failed log deliveries, cardinality exclusions, the scheduler failure class per collector (`hcp2otel_collection_failure`), active exporter instances (distinct `service_instance_id` across `hcp2otel_target_info` on the Prometheus path and `target_info` on the OTLP path), and `/admin` / `/status` operational references.

Always filter multi-scope metrics by a single `scope` value (`organization`, `project`, or `workspace`) before summing. Organisation-only metrics (`hcp_terraform_run_duration_seconds_*`, `hcp_terraform_agent_*`, `hcp_terraform_token_*`, `hcp_terraform_team_*`, `hcp_terraform_organization_membership_count`, `hcp_terraform_run_task_count`, `hcp_terraform_audit_event_count_total`, `hcp2otel_collection_*`, `hcp2otel_cardinality_excluded`) pin `scope="organization"` so changing `$scope` never blanks those panels. Families that exist only at organisation and project scope (`hcp_terraform_workspace_idle_count`, `hcp_terraform_workspace_setting_count`, `hcp_terraform_run_active_oldest_age_seconds`, `hcp_terraform_workspace_terraform_version_count`, `hcp_terraform_workspace_workflow_count`) are pinned the same way, and the workspace KPI families (`hcp_terraform_workspace_run_failures` and its siblings) pin `scope="workspace"`.

## Structured log drill-down correlation

The log panels select streams with the `logs_selector` variable, `service_name="hcp2otel"` by default. Change it if your Loki does not index `service_name` (see [resource attributes](operator-guide.md#resource-attributes)).

When OTLP logs are ingested into Loki, `hcp2otel` attaches bounded structural attributes (`hcp_organization_id`, `hcp_project_id`, `hcp_workspace_id`, `action`, `outcome`, and `event_id`) without secrets or raw upstream payloads.

- **Overview**: filters `{${logs_selector:raw}} | hcp_organization_id =~ "$organization"`.
- **Runs**: filters `| action = "run_transition"` alongside `hcp_organization_id`.
- **Drift**: filters `| action =~ "drift_detected|drift_resolved|drift_unknown"` alongside `hcp_organization_id`.
- **Governance**: correlates policy, run-task, and audit action logs with `hcp_organization_id`.

## Alert rules, freshness guards and threshold tuning

[`deploy/alerts/hcp2otel-rules.yaml`](../deploy/alerts/hcp2otel-rules.yaml) provides portable Prometheus recording and alert rules across exporter health, runs, agent capacity, drift, and token expiry.

- **Organisations configured by name only**: until the first inventory scan reads the organisation, `hcp2otel` does not know its immutable ID and publishes no series for it. The configured name is never used as `hcp_organization_id`. A failing organisation read therefore has no `hcp2otel_collection_*` series to alert on. `Hcp2OtelOrganizationReadFailing` covers it from the label-free global `hcp2otel_request_count_total{route_template="organizations"}` series (more than one non-`2xx` response and no `2xx` in 15m, held for 10m), and `/status` shows the failing job. The `hcp2otel_collection_*` series appear under the immutable ID after the first successful scan. Set `id` on the organisation to publish failure series from the first attempt.
- **Failed log deliveries**: `Hcp2OtelExportFailing` warns when the receiver has refused or not answered log batches for 15m. `reason="rejected"` does not clear by itself: read the receiver's message in the exporter log, then change the receiver or the configuration. `unavailable` and `timeout` can clear without a change. The records are kept for retry while the outbox has room.
- **Freshness guards**: Domain alerts require both `hcp2otel_collection_status{scope="organization",coverage="healthy"} == 1` and `hcp2otel_collection_age_seconds` within that collector's freshness limit before firing. Once an organisation's ID is known, exporter outages, stale snapshots, or persistent partial coverage trigger `Hcp2OtelCollectorUnhealthy`, `Hcp2OtelCollectionStale`, or `Hcp2OtelCollectorPartialCoverage` instead of false-positive domain alerts.
- **Stable unavailable capability**: a collector that reports `coverage="unavailable"` because the plan or API lacks the capability (for example the stacks list returning `404`) is not an outage. `hcp2otel_collection_failure{failure_class}` carries the scheduler's class for each collector's last run (`none`, `transient`, `rate_limited`, `denied`, `canceled`, `permanent`, `unavailable`, `unknown`; the active class is `1`). `Hcp2OtelCollectorUnhealthy` skips `coverage="unavailable"` only while `failure_class="unavailable"` is active, joining on `hcp_organization_id` and `collector` so exporter restarts and instance labels do not matter. The `info` alert `Hcp2OtelCollectorCapabilityUnavailable` reports it without paging. `denied`, `stale` and `unknown` coverage always page, and so does unavailable coverage with any other class, including no class yet after a restart (the 5m `for` covers the first run). The class is held in memory and a restart clears it until the job runs again.
- **Zero-online agent pool alert**: `Hcp2OtelAgentPoolNoOnlineAgents` warns when a readable pool has positive `hcp_terraform_agent_pool_queued_runs` and zero online agents (`sum(hcp_terraform_agent_count) - hcp_terraform_agent_pool_offline == 0`, catching both readable-empty pools and pools where every agent has gone stale/offline), while keeping `hcp_terraform_agent_pool_saturation_ratio` undefined/absent and leaving denied or missing capacity uncoerced.
- **Stuck run alert**: `Hcp2OtelRunStuck` warns when the oldest `awaiting_confirmation` or `pending` run (`hcp_terraform_run_active_oldest_age_seconds`) has waited longer than `hcp2otel:threshold:run_stuck_seconds` (default `14400`, 4h) for 10m. The age is measured at the last collection, so the freshness guards apply; raise the threshold if your workflow holds runs for manual approval.
- **Assessment failures** - `Hcp2OtelAssessmentFailuresRising` warns when more workspaces fail assessment. A completed assessment with failing checks has a separate result.
- **Quiet-organisation guard**: `Hcp2OtelRunFailureRateHigh` requires at least `hcp2otel:threshold:run_failure_min_samples` (default `5`) completed runs in 15m so silent or low-volume organisations never trigger failure-rate alerts.
- **Threshold tuning**: Override recording rules in the `hcp2otel.thresholds` group (`hcp2otel:threshold:*`), or edit the inline fallback `vector(...)` defaults directly in the alert expressions.

## Local synthetic verification

All checks run offline against synthetic fixture data and local listeners without live HCP calls or remote Grafana Cloud stacks:

```bash
# Validate PromQL syntax, rule semantics, freshness guards, and unit test scenarios
promtool check rules deploy/alerts/hcp2otel-rules.yaml
promtool test rules deploy/alerts/hcp2otel-rules-test.yaml

# Run Go observability contract tests (dashboards, alerts, dual-mode OTLP/Prometheus parity)
CGO_ENABLED=1 go test -race -count=1 -v ./deploy -run TestObservability

# Run full repository gate
just check </dev/null
```

To smoke-test Grafana provisioning locally with Docker:

```bash
docker run --rm -p 127.0.0.1:3000:3000 \
  -e GF_AUTH_ANONYMOUS_ENABLED=true \
  -e GF_AUTH_ANONYMOUS_ORG_ROLE=Admin \
  -v "$(pwd)/deploy/grafana/provisioning/dashboards:/etc/grafana/provisioning/dashboards:ro" \
  -v "$(pwd)/deploy/grafana/provisioning/datasources:/etc/grafana/provisioning/datasources:ro" \
  -v "$(pwd)/deploy/grafana/dashboards:/var/lib/grafana/dashboards/hcp2otel:ro" \
  grafana/grafana:13.0.14
```

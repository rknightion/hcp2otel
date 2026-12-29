---
kind: guide
reader: operator
---

# Grafana dashboard and Prometheus alerts

Use the **HCP Terraform** dashboard in **Grafana 13 or later** to check collection coverage, investigate unhealthy workspaces and track module versions. You need a Prometheus data source for metrics and a Loki data source for log panels.

See the [health and drift view](https://github.com/rknightion/hcp2otel/blob/main/deploy/grafana/screenshots/dark-health-and-drift.png) and [module adoption view](https://github.com/rknightion/hcp2otel/blob/main/deploy/grafana/screenshots/light-modules-and-versions.png) with synthetic data.

## Install the dashboard

Choose file provisioning or UI import. Both use the same [dashboard JSON](https://github.com/rknightion/hcp2otel/blob/main/deploy/grafana/dashboards/hcp2otel.json). Keep the complete `dashboard.grafana.app/v2` resource, including its metadata and `spec`.

### Provision from files

Mount the following directories from the repository or a Linux release archive into Grafana. If you already have data sources, omit the third mount. Otherwise, set the URLs in the [data source configuration](https://github.com/rknightion/hcp2otel/blob/main/deploy/grafana/provisioning/datasources/datasources.yaml) to addresses that Grafana can reach.

| Source directory | Mount point in Grafana | Purpose |
| --- | --- | --- |
| `deploy/grafana/provisioning/dashboards` | `/etc/grafana/provisioning/dashboards` | Registers the file provider for the `hcp2otel` folder. |
| `deploy/grafana/dashboards` | `/var/lib/grafana/dashboards/hcp2otel` | Supplies `hcp2otel.json`. |
| `deploy/grafana/provisioning/datasources` | `/etc/grafana/provisioning/datasources` | Creates Prometheus and Loki with UIDs `prometheus` and `loki`. |

Start Grafana and open **Dashboards** > **hcp2otel** > **HCP Terraform**. Save permanent changes in the JSON file. [Grafana file provisioning](https://grafana.com/docs/grafana/latest/administration/provisioning/) can overwrite edits made in the UI.

### Import in the Grafana UI

1. Download the raw `hcp2otel.json` file.
2. In Grafana, open **Dashboards** > **New** > **Import dashboard** and upload the JSON file.
3. Choose a folder and keep the UID `hcp2otel` so links from **Overview** open the correct tab. Select **Import**.
4. On the dashboard, choose your Prometheus data source under **Metrics** and your Loki data source under **Logs**. The menus list sources by plugin type, so existing UIDs work without editing the JSON.

For other import methods, see [Import dashboards](https://grafana.com/docs/grafana/latest/visualizations/dashboards/build-dashboards/import-dashboards/).

## Choose a tab and filter the data

Start on **Overview**. Check **Collectors needing attention** and **Oldest collection** before interpreting a change. Follow the links on the overview panels to keep your time range and filters. Expand a collapsed row to see its details.

| Tab | What to check |
| --- | --- |
| Overview | Visible workspaces, assessments, run activity, collection freshness and export drops. Stable capability gaps have a separate count. |
| Health and drift | Unhealthy workspaces, drifted resources, health changes and assessment coverage. Expand the project and workspace group rows to compare counts and percentages. |
| Modules and versions | Versions in use, adoption of the latest stable release, recent outdated workspaces, Terraform versions and resource counts. |
| Runs | Queue, plan and apply durations, stuck phases, failed runs, policy and task failures, and run transitions. |
| Governance | Enforcement, overrides, run tasks and workspace settings. Expand **Audit, stacks and cost** for optional collectors. |
| Capacity | Queued work, idle and offline agents, saturation and last contact by pool. |
| Access and expiry | Token expiry and visibility, memberships, project access and grants. Check for denied reads before relying on expiry counts. |
| Exporter | Collector coverage, age, failure class, dropped records, excluded entities, request errors and [private diagnostics](admin.md). |

- **Organisation** selects one or more organisation IDs. Global exporter counters, such as dropped records, cover the whole process.
- **Project** narrows the health breakdowns, workspace failure table and project-level module panels. An organisation-wide panel still includes all projects.
- **Scope** selects the rollup for panels that support multiple scopes. Leave it at `organization` for estate totals. The `workspace` scope includes only workspaces within the metric limit. When writing queries, select a single scope before summing to avoid counting the same work twice.
- **Module** and **Pool** control their respective panels and repeat the detail rows for each selection. Choose one module to compare versions or one pool to inspect its capacity.

The optional audit, stack and cost panels appear when the query returns data. A failed or denied collector can still appear under **Optional collectors needing attention**. Check **Exporter** for coverage and [the collector matrix](operator-guide.md#supported-reads-and-collector-matrix) for required permissions and settings.

### Investigate workspace health

The dashboard counts `clean` as healthy. Unhealthy includes `drifted`, `assessment_failed` and `failed_checks`. Each workspace has one result. Shares include stale, never assessed, disabled and unknown results in the denominator, so the healthy and unhealthy percentages can add up to less than 100%.

Use **Unhealthy workspaces by name** to compare drifted and undrifted resource counts alongside the result. Missing counts are unknown. The dashboard [joins names by ID](operator-guide.md#join-names-to-metrics) from the latest available workspace and project info series. When a name is missing, the workspace table retains the ID. Project totals include workspaces beyond the metric limit. The table and group breakdowns cover admitted workspaces only.

**Group regex** takes the first capture from each workspace name. The default `([^-]+).*` groups `payments-dev` and `payments-prod` under `payments`. To group by the final suffix instead, enter `.*-([^-]+)`. Enter backslashes once, as in `([a-z]+)-\d+` for `payments-42`. To match a literal backtick, use `\x60`. A missing name or unmatched expression leaves the group empty. Expand **Project, group and result** to see how each project contributes.

**Latest 20 health changes** shows confirmed changes in the selected projects and time range. Open an entry to compare the previous and current results. The [first reading after a gap](operator-guide.md#read-snapshots-and-health-changes) establishes a baseline.

### Check module adoption and resource totals

**Distinct versions in use** counts known versions per module across the selected organisations. Excluded pairs can make this a lower bound. **Workspaces by version** uses the selected projects. A workspace using two versions appears in both series. **Workspaces on the latest stable release** counts each workspace once and requires all its uses of that module to be on the latest stable version. See [module usage by version](operator-guide.md#module-usage-by-version) for Explorer permissions, limits and missing comparisons.

**Workspaces behind the latest** shows up to 250 recent log observations of outdated usage in the selected time range. A workspace can have changed since the observation. Cover at least the snapshot interval plus one collection interval and check the latest record before acting.

Expand **Terraform and resources** to compare [total resources and resources under management (RUM)](operator-guide.md#resource-and-assessment-counts). If Explorer cannot provide RUM, the workspace resource total can still appear.

### Select log streams

The hidden `logs_selector` variable defaults to `service_name="hcp2otel"`. If Loki indexes another [resource attribute](operator-guide.md#resource-attributes), set the variable to a matching label expression without braces. For example, append `&var-logs_selector=job%3D%22hcp2otel%22` to a dashboard URL that already has a query string to select `job="hcp2otel"`.

The log panels match `hcp_organization_id`. Health and module panels also match `hcp_project_id`. Keep names, workspace IDs and module details in structured metadata to avoid creating a separate Loki stream for each combination. If metrics appear but log panels are empty, check OTLP log delivery, the selector and the [dataset switches](operator-guide.md#choose-which-details-to-export).

### Check metric freshness

Use one metric path per backend. Prometheus scrapes and OTLP pushes carry the same observations. The dashboard uses the Prometheus names in the [metric reference](metrics.md). OTLP gauge timestamps reflect export time. To measure time since the collector last finished a job successfully, subtract its last success from `time()`. A job can publish a snapshot and then fail. In that case the snapshot's age and expiry follow publication, but the last success stays unchanged:

```promql
time() - io_m7kni_exporter_collector_last_success_timestamp_seconds{scope="organization"}
```

### Read the collector metrics

Three metric names are shared with other m7kni.io exporters that have adopted them, so one query can cover several exporters. They start with `io.m7kni.exporter.collector`, or `io_m7kni_exporter_collector` in Prometheus.

- **Last success**: `io_m7kni_exporter_collector_last_success_timestamp_seconds` follows complete healthy or partial snapshots. A job can fail after publishing its snapshot, so also check `hcp2otel_collection_failure`. The timestamp series is absent until every partition has a successful snapshot. Use `absent()` or `hcp2otel_collection_status` to find missing series.
- **Duration**: `io_m7kni_exporter_collector_duration_seconds` covers finished collections except those classified as cancelled. Only a failed one has `error_type`.
- **Errors**: `io_m7kni_exporter_collector_errors_total` counts reads that failed after their retries. A collection can count errors and still succeed. If a collection fails without any counted read errors, it adds one error in its failure class. A `404` for an optional resource is not counted as a read error. A collector that needs inventory can count `transient` errors until the first inventory scan finishes.
- **Organisations configured by name only**: duration and errors use `scope="global"` with no `hcp_organization_id` until the first inventory scan has read the ID.

### Read the request and export metrics

These metrics follow the OpenTelemetry semantic conventions, so other services in your backend can send the same names. Filter on `scope` to leave those out. A success has no `error_type`, so `error_type!=""` selects the failures.

- **Requests to HCP Terraform**: `http_client_request_duration_seconds` has one sample for each attempt. Use its `_count` series for request rates. `error_type` is the status code of an error response, or `transient`, `malformed` or `canceled` when no usable response arrived. Each combination of route and status that occurs adds 17 series for each organisation.
- **Exports**: `otel_sdk_exporter_log_exported_total`, `otel_sdk_exporter_metric_data_point_exported_total` and `otel_sdk_exporter_span_exported_total` count the records whose export has finished. `otel_component_type` names the exporter, for example `otlp_http_log_exporter`.
- **Lost or waiting**: log records with `error_type` `timeout`, `unavailable` or `rejected` stay in the outbox for another attempt and count again when it finishes. Every other failure is a loss: log records with another `error_type`, and all failed data points and spans. A batch the receiver takes only in part counts its refused records as `partial_rejection`.

### Move queries to the shared names

!!! warning "Queries on the old names return nothing"
    Update your own dashboards, alerts and recording rules when you upgrade. An alert that still uses an old name stops firing without an error.

| Old Prometheus name | New Prometheus name | Old OTLP name | New OTLP name |
| --- | --- | --- | --- |
| `hcp2otel_collection_last_success_seconds` | `io_m7kni_exporter_collector_last_success_timestamp_seconds` | `hcp2otel.collection.last_success` | `io.m7kni.exporter.collector.last_success.timestamp` |
| label `collector` | label `io_m7kni_exporter_collector_name` | attribute `collector` | attribute `io.m7kni.exporter.collector.name` |
| `hcp2otel_collection_age_seconds` | `time() - io_m7kni_exporter_collector_last_success_timestamp_seconds` | `hcp2otel.collection.age` | none |
| `hcp2otel_request_count_total` | `http_client_request_duration_seconds_count` | `hcp2otel.request.count` | `http.client.request.duration` |
| label `status_class` on that metric | labels `http_response_status_code` and `error_type` | attribute `status_class` on that metric | attributes `http.response.status_code` and `error.type` |
| `hcp2otel_export_dropped_total`, `hcp2otel_export_failed_total` | `otel_sdk_exporter_log_exported_total`, `otel_sdk_exporter_metric_data_point_exported_total`, `otel_sdk_exporter_span_exported_total` | `hcp2otel.export.dropped`, `hcp2otel.export.failed` | `otel.sdk.exporter.log.exported`, `otel.sdk.exporter.metric_data_point.exported`, `otel.sdk.exporter.span.exported` |
| label `signal` | label `otel_component_type` | attribute `signal` | attribute `otel.component.type` |
| label `reason` on those two | label `error_type` | attribute `reason` | attribute `error.type` |
| `hcp2otel_target_info` | `target_info` | none | none |

The `collector` label also changes on `hcp2otel_collection_status` and `hcp2otel_collection_failure`. Alerts from the bundled rules carry the new labels, so check Alertmanager routes and silences that match `collector`, `signal` or `reason`. The old last success metric was `0` before the first success. The new one is absent, so remove any `> 0` filter. The new export metrics count successes too, so add `error_type!=""` to a query for failures. Failed log deliveries count records, not batches. The totals of the request and export counters start again from zero.

Import the bundled dashboard and rules again with the upgrade.

## Alert rules, freshness guards and threshold tuning

[`deploy/alerts/hcp2otel-rules.yaml`](https://github.com/rknightion/hcp2otel/blob/main/deploy/alerts/hcp2otel-rules.yaml) provides portable Prometheus recording and alert rules across exporter health, runs, agent capacity, drift, and token expiry.

- **Organisations configured by name only**: until the first inventory scan reads the organisation, `hcp2otel` does not know its immutable ID and publishes no series for it. The configured name is never used as `hcp_organization_id`. A failing organisation read therefore has no `hcp2otel_collection_*` series to alert on. `Hcp2OtelOrganizationReadFailing` covers it from the global `http_client_request_duration_seconds_count{scope="global",route_template="organizations"}` series (more than one failure and no success in 15m, held for 10m), and `/status` shows the failing job. The `hcp2otel_collection_*` series appear under the immutable ID after the first successful scan. Set `id` on the organisation to publish failure series from the first attempt.
- **Failed log deliveries**: `Hcp2OtelExportFailing` warns when the receiver has refused or not answered log batches for 15m. `error_type="rejected"` does not clear by itself: read the receiver's message in the exporter log, then change the receiver or the configuration. `unavailable` and `timeout` can clear without a change. The records are kept for retry while the outbox has room. For retryable OTLP/HTTP log responses, `Retry-After` accepts seconds or an HTTP date. If the delay exceeds the remaining retry budget, the current delivery attempt ends and the records stay in the outbox.
- **Freshness guards**: Domain alerts require both `hcp2otel_collection_status{scope="organization",coverage="healthy"} == 1` and a last success within that collector's freshness limit before firing. Once an organisation's ID is known, exporter outages, stale snapshots, or persistent partial coverage trigger `Hcp2OtelCollectorUnhealthy`, `Hcp2OtelCollectionStale`, or `Hcp2OtelCollectorPartialCoverage` instead of false-positive domain alerts.
- **Stable unavailable capability**: a collector that reports `coverage="unavailable"` because the plan or API lacks the capability (for example the stacks list returning `404`) is not an outage. `hcp2otel_collection_failure{failure_class}` carries the scheduler's class for each collector's last run (`none`, `transient`, `rate_limited`, `denied`, `canceled`, `permanent`, `unavailable`, `unknown`; the active class is `1`). `Hcp2OtelCollectorUnhealthy` skips `coverage="unavailable"` only while `failure_class="unavailable"` is active, joining on `hcp_organization_id` and `io_m7kni_exporter_collector_name` so exporter restarts and instance labels do not matter. The `info` alert `Hcp2OtelCollectorCapabilityUnavailable` reports it without paging. `denied`, `stale` and `unknown` coverage always page, and so does unavailable coverage with any other class, including no class yet after a restart (the 5m `for` covers the first run). The class is held in memory and a restart clears it until the job runs again.
- **Zero-online agent pool alert**: `Hcp2OtelAgentPoolNoOnlineAgents` warns when a readable pool has positive `hcp_terraform_agent_pool_queued_runs` and zero online agents (`sum(hcp_terraform_agent_count) - hcp_terraform_agent_pool_offline == 0`, catching both readable-empty pools and pools where every agent has gone stale/offline), while keeping `hcp_terraform_agent_pool_saturation_ratio` undefined/absent and leaving denied or missing capacity uncoerced.
- **Stuck run alert**: `Hcp2OtelRunStuck` warns when the oldest `awaiting_confirmation` or `pending` run (`hcp_terraform_run_active_oldest_age_seconds`) has waited longer than `hcp2otel:threshold:run_stuck_seconds` (default `14400`, 4h) for 10m. The age is measured at the last collection, so the freshness guards apply; raise the threshold if your workflow holds runs for manual approval.
- **Assessment failures** - `Hcp2OtelAssessmentFailuresRising` warns when more workspaces fail assessment. A completed assessment with failing checks has a separate result.
- **Quiet-organisation guard**: `Hcp2OtelRunFailureRateHigh` requires at least `hcp2otel:threshold:run_failure_min_samples` (default `5`) completed runs in 15m so silent or low-volume organisations never trigger failure-rate alerts.
- **Threshold tuning**: Override recording rules in the `hcp2otel.thresholds` group (`hcp2otel:threshold:*`), or edit the inline fallback `vector(...)` defaults directly in the alert expressions.

## Local synthetic verification

Run these checks from the repository root. They use synthetic data and local listeners.

```bash
# Validate PromQL syntax, rule semantics, freshness guards, and unit test scenarios
promtool check rules deploy/alerts/hcp2otel-rules.yaml
promtool test rules deploy/alerts/hcp2otel-rules-test.yaml
```

Use this disposable Docker container to check provisioning on the loopback interface. It grants anonymous admin access, so keep it local and use synthetic data only.

```bash
docker run --rm -p 127.0.0.1:3000:3000 \
  -e GF_AUTH_ANONYMOUS_ENABLED=true \
  -e GF_AUTH_ANONYMOUS_ORG_ROLE=Admin \
  -v "$(pwd)/deploy/grafana/provisioning/dashboards:/etc/grafana/provisioning/dashboards:ro" \
  -v "$(pwd)/deploy/grafana/provisioning/datasources:/etc/grafana/provisioning/datasources:ro" \
  -v "$(pwd)/deploy/grafana/dashboards:/var/lib/grafana/dashboards/hcp2otel:ro" \
  grafana/grafana:13.0.14
```

Open `http://127.0.0.1:3000/d/hcp2otel/hcp-terraform` and check that all eight tabs appear. This command starts Grafana alone. Panel queries need reachable data sources with exporter data.

If Grafana logs `failed to update managedFields`, check whether the dashboard opens and the panels load. [Grafana issue #128991 (provisioning diagnostics)](https://github.com/grafana/grafana/issues/128991) tracks this message. If the dashboard is absent, check the provider path, mounts and Grafana provisioning logs.

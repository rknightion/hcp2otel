# hcp2otel design

## Why

An operator needs to find the workspaces that drifted, the runs that waited longest and the pools short of agents. They also need to see when the exporter lost access. A silent organisation must never look healthy.

## Decision

Build a single Go binary. Start with HCP Terraform (formerly Terraform Cloud). Run one active writer for a set of organisations sharing a telemetry destination. Give each organisation its own credentials, polling progress and coverage. Use separate instances across trust boundaries.

Push metrics and structured events over OTLP by default. Support Prometheus pull alone or alongside OTLP. Both readers see the same observations. Bound the number of workspace and module series independently. Let operators select [metrics and logs per dataset](docs/operator-guide.md#choose-which-details-to-export) for each organisation.

## Context and alternatives

The [API evidence](reference/sources.md) and [event and capacity notes](reference/events.md) distinguish documented behaviour from assumptions. The [read inventory](reference/reads.md) records the pinned OpenAPI surface (revision `124db3db`). A listed operation may require privileges or a product outside HCP Terraform.

Extending TFBI would give us workspace metrics quickly. A fork would also inherit label choices we'd need to break. Running Grove alongside it adds a second runtime, separate progress tracking and no shared budget. Take the bulk inventory and overlapping audit read patterns and implement them in one service. Native metrics can cut polling costs but token age cannot answer an expiry question. Polling works without inbound access. Notifications reduce latency where ingress is acceptable.

## Boundaries

Keep startup in `cmd/hcp2otel`, composition in `internal/app` and strict settings in `internal/config`. Put API types, permissions, IDs and joins under `internal/terraform`. Share scheduling, checkpoints, telemetry and admin across products. Vault, Packer, Vagrant and Boundary can add their own sources later. Do not require a Terraform workspace for a generic observation.

1. A scheduled job receives a context, scoped client, clock and previous checkpoint. It returns a complete snapshot partition or a page of events with a proposed checkpoint. Key partitions by product, host, organisation ID, collector and scope.
2. The coordinator validates fields and replaces a complete partition atomically. A failed page leaves the prior generation intact. Publish last success, age and coverage. Remove disappeared entities on a complete scan. Expire stale gauges after three scheduled intervals. A valid empty list publishes zero. Missing permission or null data leaves the value unknown.
3. Commit event IDs and cumulative deltas together in a local transactional store. Retain recent IDs through the overlap and replay window. Store only allowlisted pending event records. Acknowledge OTLP delivery before retiring pending records. Bound the outbox by bytes and pause the affected stream when full. Report partial rejection and park the affected batch for inspection. A crash after delivery can duplicate logs. Include stable event IDs for downstream deduplication.
4. Readers consume immutable snapshots and cumulative counters. Scrapes do no upstream work. Use independent export timeouts and bounded queues. Stop admission on shutdown, cancel pending reads, flush with a deadline and close the store. Fail startup on corrupt state or another writer. Require explicit recovery from backup or a documented reset.

## Configuration

Illustrative YAML. Resolve secrets once at startup from an environment variable or a mounted file, never both. Reject unknown keys, duplicate aliases or organisation IDs, invalid durations and conflicting listeners. Restart to rotate credentials. Support `--config`, `--check-config` and `--version`. Config checking must work offline.

```yaml
terraform:
  organizations:
    - name: example
      principal: shared-reader
      token_file: /run/secrets/terraform
      signals:
        names: {metrics: true, logs: true}
        workspace_detail: {metrics: true, logs: true}
        assessment_detail: {metrics: true, logs: true}
        module_usage: {metrics: true, logs: true, limit: 500}
        snapshot_interval: 1h
    - name: sandbox
      principal: shared-reader
      token_env: SANDBOX_TOKEN
otlp:
  enabled: true
  endpoint: https://collector.example:4318
  protocol: http/protobuf
prometheus:
  enabled: false
  listen: 127.0.0.1:9464
cardinality:
  workspace_limit: 1000
scheduler:
  requests_per_second: 10
  organization_runs_per_minute: 20
checkpoint:
  directory: /var/lib/hcp2otel
admin:
  listen: 127.0.0.1:8080
```

Default to the hosted Terraform API. Use standard OTLP environment options for headers, TLS and signal endpoints, with explicit YAML taking precedence. Require at least one metric output. Prometheus alone disables OTLP logs and spans. Reject explicit audit enablement without a log sink. Keep optional audit, native metrics and webhook credentials distinct per organisation. Restrict each client to its own origin. Never follow arbitrary response URLs with credentials.

## Collection plan

Intervals and limits here are design defaults. Enable inventory, runs, assessments where available, agent counts and module usage initially. Make additional reads opt-in per organisation. Expose denied, unavailable, partial, stale and healthy separately. Only claim coverage of visible entities.

| Stream | Target interval | Work |
| --- | --- | --- |
| Organisations, projects and workspaces | 5m | Join by immutable ID. Get total resources from the workspace list. Only Explorer supplies billable resources under management (RUM). Keep missing values unknown. |
| Runs | 1m | List newest organisation pages, keep active IDs and revisit them directly. Use scoped workspace reconciliation if the organisation list is inaccessible. |
| Assessments | 15m | Count one result per visible workspace. Distinguish an unsuccessful assessment from failed checks. Sum reported drifted and undrifted resource counts separately. |
| Module usage | 30m | Join Explorer workspace references to inventory and compare exact versions with stable private releases. Keep this read independent of the optional registry summaries. |
| Pools and agents | 2m | Join last contact and status to queued work. Show unknown limits separately. |
| Plan, apply, configuration, policy, tasks and cost | On change | Follow approved relations once per change. Separate advisory, mandatory and overridden outcomes. Export amounts only when enabled and currency is known. |
| Audit and native metrics | 1m | Use dedicated clients and the [source contracts](reference/events.md). Prefer API values for overlapping signals. Preserve source age. |
| Access and token inventory | 1h | Count visible grants and expiry bands. Never infer expiry from age. |
| Stacks, registry, workspace settings and state metadata | 30m | Track deployment failures, version adoption, integration health and resource trends. Require documented cloud reads and safe response fields before enabling. |

Share a rolling request budget across tokens belonging to the same user. Default unknown principals to one shared bucket. Apply the stricter runs bucket as well. Count retries and pagination. Start with four workers, one scan per partition and round-robin service across organisations. Reserve one worker for inventory and events. Jitter starts, honour Retry-After and back off with jitter on 429 and transient errors. Suspend denied reads until the next capability check. Surface backlog age and abandoned scans.

At 10,000 workspaces and 100 rows per page, a five-minute inventory needs about 0.33 requests/s. Reading each workspace individually would need 33/s. At 20 organisation run pages/minute and 100 rows/page the theoretical ceiling is 2,000 rows/minute before overlap. Measure effective page sizes. Resume deep scans across ticks while reserving reads for the newest page. Alert on growing lag.

Start run and audit history one hour back by default. Keep an overlapping five-minute window, deduplicate by scoped ID and transition, and persist outstanding runs independently of the creation watermark. Reconcile older active runs at startup. Verify ordering before early termination. Re-scan overlapping boundaries after page movement. Advance the high-water mark only after a complete interval is durable. Mark any retention gap. Count terminal outcomes once, including cancellation and discard as distinct outcomes. Compute duration from ordered source timestamps only. Do not use discovery time as completion time.

## Signal contract

Use `service.name=hcp2otel`, build version in `service.version` and a unique `service.instance.id`. Take a name from the OpenTelemetry semantic conventions wherever one covers the metric. Define every other metric, log event and attribute name in `telemetry/registry`. Use standard HTTP client spans for optional self tracing. Never invent spans for historical runs.

| OTLP name | Type and unit | Extra dimensions |
| --- | --- | --- |
| hcp.terraform.workspace.count | gauge, {workspace} | execution mode, lock state |
| hcp.terraform.workspace.info, hcp.terraform.project.info | gauge, value 1 | workspace_name or project_name at the corresponding scope |
| hcp.terraform.resource.count, hcp.terraform.resource.all.count | gauge, {resource} | RUM and total resources respectively |
| hcp.terraform.workspace.run_failures, policy_check_failures, plan.duration.average, apply.duration.average, kpi.runs | gauge, {run}, {check} or s | none, workspace scope only |
| hcp.terraform.workspace.idle.count | gauge, {workspace} | idle band |
| hcp.terraform.workspace.setting.count | gauge, {workspace} | setting, enabled |
| hcp.terraform.workspace.terraform_version.count | gauge, {workspace} | terraform version minor, version constraint |
| hcp.terraform.workspace.workflow.count | gauge, {workspace} | workflow, VCS provider |
| hcp.terraform.run.active | gauge, {run} | phase |
| hcp.terraform.run.completed | counter, {run} | outcome, operation |
| hcp.terraform.run.duration | histogram, s | phase, outcome |
| hcp.terraform.assessment.count | gauge, {workspace} | result |
| hcp.terraform.assessment.resource.count | gauge, {resource} | drift_state |
| hcp.terraform.module.adoption.count | gauge, {workspace} | module, adoption (latest only when all uses match) |
| hcp.terraform.module.workspace.count | gauge, {workspace} | module, module_version, source_type, version_status |
| hcp.terraform.module.latest_version.info | gauge, value 1 | module, module_version |
| hcp.terraform.agent.count | gauge, {agent} | pool, status |
| hcp.terraform.policy.count | gauge, {check} | enforcement, result |
| hcp.terraform.token.count | gauge, {token} | expired, 0-7d, 7-30d, later, none, unknown |
| hcp.terraform.cost.delta | gauge, currency units | currency |
| io.m7kni.exporter.collector.last_success.timestamp | gauge, s | io.m7kni.exporter.collector.name |
| io.m7kni.exporter.collector.duration | histogram, s | io.m7kni.exporter.collector.name, error.type (failed collections only) |
| io.m7kni.exporter.collector.errors | counter, {error} | io.m7kni.exporter.collector.name, error.type |
| http.client.request.duration | histogram, s | route template, http.request.method, server.address, server.port, http.response.status_code, error.type (failures only) |
| otel.sdk.exporter.log.exported, otel.sdk.exporter.metric_data_point.exported, otel.sdk.exporter.span.exported | counter, {log_record}, {data_point} or {span} | otel.component.type, error.type (failures only) |

Use organisation ID on every scoped point. Separate organisation, project and workspace rollups with a mandatory scope label. Filter to one scope before summing. Use project and workspace IDs where applicable. Admit the first 1,000 visible workspace IDs per organisation in stable hash order, configurable down to zero. Keep complete rollups and report excluded counts. Keep histograms at organisation scope by default. Track total series including histogram buckets and reject unbounded families in catalogue tests.

Keep IDs as join keys. By default, put sanitised workspace and project names on dedicated info gauges and matching log records. A rename replaces only the info series. Allow registry coordinates and exact module versions on module signals only. Keep the most used module and version pairs per organisation, roll excess usage into `other` and never publish raw sources. Other categorical dimensions use bounded enums with an unknown value.

Translate dots to underscores and add conventional unit and counter suffixes once, for example `hcp_terraform_run_duration_seconds_bucket` and `hcp_terraform_run_completed_total`. Test collisions. Publish the mapping. Do not ingest both copies into the same backend without filtering.

Log run transitions, drift changes, assessment health changes, policy decisions and audit actions with source time, observed time, scoped IDs and outcome. Use the first known health result as a baseline after restart. A read problem does not establish a health change.

Workspace snapshots and module usage describe current state. Emit changed records on successful scans and refresh unchanged records periodically. Metric admission limits never cut these logs. A newer snapshot can replace an undelivered one so current state cannot fill the durable run and audit outbox. Keep names and IDs in log attributes, outside the Loki index.

Permit actor IDs only by explicit opt-in. Keep run IDs, actor IDs, free text, URLs and arbitrary tags off metrics. Exclude credentials, raw payloads, emails, IPs, state contents, variable values, outputs, plans and console logs from telemetry and diagnostics.

## Operations and proof

Run as an unprivileged host process, a container with a writable state volume or a single-replica Helm deployment with a PVC and Recreate upgrades. Keep admin and scrape listeners private. Serve liveness, readiness and read-only collector status separately from webhook ingress. Readiness requires usable config, writable state and running workers. Upstream outages degrade coverage without triggering restart loops. Terminate ingress TLS at a trusted proxy and verify signatures before parsing. Treat deliveries only as hints for a bounded poll.

Start the dashboard with coverage and age. Drill into failed runs and p95 queue times by organisation, then workspace events. Pair drift with assessment freshness, pool utilisation with waiting work and token expiry with visibility. Alert on stale collection first. Gate domain alerts on fresh data. Test sustained queues, failures with a minimum sample count, new drift and expiry within seven days. Provide a metrics-only path for each overview.

Use a fake clock, local API, OTLP receiver and real scrapes. Compare both readers across restarts, missing permissions, page churn and overload. Test 10,000 workspaces and seed sensitive canaries. Keep synthetic examples in Git. Before claiming live support, obtain explicit approval and compare the same time window against a read-only organisation. Record edition, permissions, effective limits, lag and discrepancies without tenant identifiers.

## Open questions for live proof

* Which scoped roles and editions expose Explorer and complete run history? Start with a scoped team and record partial visibility.
* How late can events arrive and how stable is pagination? Measure before tightening overlap or increasing scan depth.
* Which optional surfaces return safe metadata at acceptable cost? Keep them disabled until fixtures and live evidence agree.

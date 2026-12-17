# Offline scale, recovery and privacy checks

Use the [offline harness](https://github.com/rknightion/hcp2otel/tree/main/internal/proof) to check both metric outputs and inspect what reaches an OTLP receiver. The measurements below use synthetic data. Your timings and log volume depend on the fields returned, the number of pages and how often the data changes.

## Reproduce the checks

- The measurements used `go1.27.5 darwin/arm64`.
- All runs executed against local synthetic HTTP upstreams and a local OTLP receiver (`example.invalid` / `127.0.0.1`). No live HCP API calls are made.
- Build-tag wiring (`internal/proof/race_enabled.go` and `internal/proof/race_disabled.go`, defining `proofRaceEnabled`) ensures `BuildBinary` compiles the child `hcp2otel` binary with `-race` and `CGO_ENABLED=1` whenever the proof tests run with `-race`, and compiles a standard uninstrumented production binary otherwise. A `4x` (`100s`) sweep timeout budget applies only when `proofRaceEnabled` is true; non-race runs retain the strict `25s` sweep timeout budget.

Run the proof suite with `-race` (covers both parent harness and compiled child binary):

```sh
CGO_ENABLED=1 go test -race -count=1 -timeout 5m -v ./internal/proof/...
```

Run the proof suite against the standard production binary (non-race RSS and sweep timings):

```sh
go test -count=1 -v ./internal/proof/...
```

Run the full repository gate:

```sh
just check </dev/null
```

## Test harness

- `internal/proof/upstream.go` - synthetic HCP Terraform API server serving up to 10,000 workspaces across 10 projects, Explorer workspace and module pages, registry versions, busy active/terminal run pages, audit trail events, native metrics, drift assessments, teams/tokens, policies, variable sets, stacks, state versions, cost estimates, plans, applies, configuration versions, signed webhook delivery, request timestamp tracking, and per-route `401`/`403`/`404`/`429` fault injection.
- `internal/proof/otlp_receiver.go` - local OTLP HTTP/protobuf receiver capturing raw payloads and decoded metric points, log records, and trace spans on `/v1/metrics`, `/v1/logs`, and `/v1/traces`, with `503` fault injection for sink outages.
- `internal/proof/canaries.go` - dynamic canary generator (`NewCanarySet`) and five-surface leak scanner (`ScanAllSurfaces`).
- `internal/proof/harness.go`, `internal/proof/race_enabled.go`, `internal/proof/race_disabled.go` - compiled binary runner (`-race`-matched to parent build tags), `SIGTERM` lifecycle helper, Prometheus scraper, RSS/DB size readers, and polling assertions.
- `internal/proof/proof_test.go` - four test suites covering 10,000-workspace scale and cardinality enforcement, busy runs with signed webhooks and `SIGTERM` restart recovery, `429`/auth rotation/`503` outbox durability, unavailable tiers (`403`/`404`), abrupt checkpoint backup recovery, and five-surface privacy scanning.

## Dataset controls

`TestProof_CompiledBinary_SignalSwitches` runs four configurations against a local Terraform API and OTLP receiver. Each of the four datasets runs with metrics only, logs only, both outputs and neither output. The configurations mix the switches to catch one dataset changing another. The test compares the project and workspace names on both metric paths and checks how the log switch affects run events, health changes and snapshots. It checks the workspace count, adoption count and latest version for modules. With both module outputs off, the binary makes no module requests.

`TestProof_CompiledBinary_SnapshotRefreshWithoutExplorer` sets `workspace_limit: 0` and returns HTTP `403` from Explorer. Both workspaces still have snapshot logs. Each shows the workspace total and omits resources under management (RUM). One workspace changes, producing one more record. The next full refresh includes both workspaces. The module collector reports denied coverage and emits no module readings.

## Scale and cardinality

`TestProof_CompiledBinary_Scale10k_Cardinality_And_Privacy` runs with 10 projects of 1,000 workspaces, 100 active assessments and four workers. The local fixture allows 500 requests per second to keep the test short. These timings cannot predict the duration of a live poll.

The test measures one cold sweep from a fresh checkpoint. Inventory and assessment polls run every two minutes so a later poll cannot replace the first scan during either the 25-second standard check or the 100-second race check. Their data stays fresh for six minutes. The test reads each incoming log batch once. After it sees a complete snapshot for every workspace, it samples the latest OTLP metrics and scrapes Prometheus within the same deadline.

The table records the original local measurements. A separate run with the single-sweep schedule completed in 5.329 seconds with a standard build and 27.263 seconds with the race detector and `GOMAXPROCS=2`. Both received the same 10,000 complete records and byte count.

| Measurement | Race detector enabled | Standard binary |
| --- | --- | --- |
| Time to complete metrics and snapshot publication | `21.143s` | `3.976s` |
| Maximum collection age at capture | `17.774s` | `2.961s` |
| Upstream requests including two denied reads | 1,410 | 533 |
| Prometheus series with `workspace_limit: 1000` | 5,759 | 5,759 |
| Distinct workspace IDs on each metric output | 1,000 | 1,000 |
| Workspaces in the organisation rollup | 10,000 | 10,000 |
| Workspaces per project rollup | 1,000 | 1,000 |
| OTLP data points in the captured batch | 5,533 | 5,533 |
| Workspace snapshot log records in one full set | 10,000 | 10,000 |
| Protobuf bytes for this set | 5,905,638 | 5,905,638 |
| Resident memory at capture | 380.22 MiB | 101.45 MiB |
| Checkpoint database size after shutdown | 2,097,152 bytes | 2,097,152 bytes |

The receiver sums the encoded size of one `LogRecord` per distinct workspace after both inventory and assessments have published. Every record includes the workspace and project names and an assessment result. The measurement excludes request envelopes, compression, earlier inventory-only records, changes and other events. A name change or a newly available assessment can produce another record before the next full refresh.

The default module scan made two additional requests in this fixture. Explorer returned the module rows in one page and the private registry returned its modules in one page. The scan made no provider requests. Each extra page adds another request before retries. For the upper bound on series, see the [metric reference](metrics.md#reference-series-budget).

### Cost of workspace metrics

The in-process inventory comparison uses the same 10,000 workspaces at two metric limits. It measures the Go heap after garbage collection while the published data and Prometheus output remain in memory. It excludes the log exporter.

| Build | Workspace limit | Inventory series | Heap allocated | Heap in use | Heap increase | Sweep |
| --- | --- | --- | --- | --- | --- | --- |
| Race detector enabled | 1,000 | 4,118 | 72.27 MiB | 81.02 MiB | 3.51 MiB | `4.679s` |
| Race detector enabled | 10,000 | 40,118 | 101.95 MiB | 113.14 MiB | 33.13 MiB | `6.818s` |
| Standard | 1,000 | 4,118 | 71.46 MiB | 77.68 MiB | 3.52 MiB | `235ms` |
| Standard | 10,000 | 40,118 | 100.75 MiB | 109.13 MiB | 32.68 MiB | `318ms` |

## Recovery

The compiled binary tests exercise a signed webhook, a missed notification, a clean restart, throttling, an unavailable log receiver and credential rotation. The local measurements include polling and test detection time.

| Scenario | Observed outcome | Race detector enabled | Standard binary |
| --- | --- | --- | --- |
| Clean restart | The completed run counter stays at 163 and reaches 164 after one new run. The histogram retains 570 observations. | `1.349s` | `72ms` |
| HTTP `429` with `Retry-After: 1` | Polling backs off before recovering. | `1.244s` | `1.309s` |
| HTTP `503` on OTLP logs | The receiver refuses workspace snapshots. The outbox stays within 65,536 bytes. After recovery the receiver gets all 12 run events in order and all 160 audit events by ID. | `1.133s` | `1.081s` |
| HTTP `401` and token rotation | Restarting with the replacement file restores readiness, successful inventory and run scans, and a count of 40 workspaces. | `958ms` | `887ms` |

The in-process recovery test checks that missing access to Stacks, audit, native metrics and assessments degrades coverage without fabricating zeros. It also restores a mid-run copy of the checkpoint database and verifies the completed run counter stays at eight after replay.

## Privacy checks

The scale test checks 11 synthetic canaries. The fixture puts the state URL canary in a Git module source as well as in the state metadata.

1. `api_token`
2. `rotated_api_token`
3. `audit_token`
4. `webhook_hmac_secret`
5. `run_message`
6. `policy_body_message`
7. `state_download_url`
8. `output_value`
9. `variable_value`
10. `user_email` (`example.invalid`)
11. `raw_error_detail`

`ScanAllSurfaces` verifies zero canary matches across all 5 surfaces emitted by `hcp2otel`:

| Surface | Captured Artifacts Scanned | Canary Leaks Found (`11` seeded) |
| --- | --- | --- |
| Logs | Process stdout, process stderr, OTLP `/v1/logs` payloads | `0` |
| Metrics | Prometheus `/metrics` exposition, OTLP `/v1/metrics` payloads | `0` |
| Traces | OTLP `/v1/traces` self-tracing span payloads | `0` |
| Admin output | `GET /healthz`, `GET /readyz`, `GET /status` | `0` |
| Local state | Raw `checkpoint.db` file bytes and every `bbolt` bucket/key/value | `0` |

## Defects Surfaced and Fixed During Proof Construction

Building the proof against the unchanged code exposed two defects, each fixed at its root with targeted regression unit tests:

1. Raw upstream JSON:API `errors[0].detail` leaked into `scheduler.JobStatus.LastError` and `GET /status` - fixed in `internal/terraform/transport/errors.go` (`summarizeAPIErrors`) so `transport.Error.Message` retains only safe `Title` / `[REDACTED]` markers (`TestRawJSONAPIDetailOmittedFromTransportError`).
2. Pre-inventory fallback workspace counters admitted by `runs.Collector` on tick 1 before a large 10,000-workspace inventory sweep completed were retained in `MetricRunCompleted` instead of pruned once `inventory.Admission` arrived - fixed in `internal/terraform/runs/collector.go` (`counterRetainer` / `RetainCounters`) so workspace-scoped series stay strictly bounded at `workspace_limit` while organisation and project rollups remain intact (`TestRunsPrunesFallbackWorkspaceCountersOnceInventoryAdmissionArrives`).

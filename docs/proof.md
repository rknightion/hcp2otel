# Offline Scale, Recovery, and Privacy Proof

This document records the offline verification harness in `internal/proof/` and repeatable measurements collected from both `-race`-instrumented and standard (non-race) compiled `hcp2otel` binaries plus deterministic in-process proofs.

## Environment and Reproduction

- Host and toolchain: `go1.27.5 linux/arm64`
- All runs executed against local synthetic HTTP upstreams and a local OTLP receiver (`example.invalid` / `127.0.0.1`). No live HCP API calls are made.
- Build-tag wiring (`internal/proof/race_enabled.go` and `internal/proof/race_disabled.go`, defining `proofRaceEnabled`) ensures `BuildBinary` compiles the child `hcp2otel` binary with `-race` and `CGO_ENABLED=1` whenever the proof tests run with `-race`, and compiles a standard uninstrumented production binary otherwise. A `2x` (`50s`) sweep timeout budget applies only when `proofRaceEnabled` is true; non-race runs retain the strict `25s` sweep timeout budget.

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

## Proof Harness (`internal/proof/`)

- `internal/proof/upstream.go` - synthetic HCP Terraform API server serving up to 10,000 workspaces across 10 projects, busy active/terminal run pages, audit trail events, native metrics, drift assessments, teams/tokens, policies, variable sets, stacks, state versions, cost estimates, plans, applies, configuration versions, signed webhook delivery, request timestamp tracking, and per-route `401`/`403`/`404`/`429` fault injection.
- `internal/proof/otlp_receiver.go` - local OTLP HTTP/protobuf receiver capturing raw payloads and decoded metric points, log records, and trace spans on `/v1/metrics`, `/v1/logs`, and `/v1/traces`, with `503` fault injection for sink outages.
- `internal/proof/canaries.go` - dynamic canary generator (`NewCanarySet`) and five-surface leak scanner (`ScanAllSurfaces`).
- `internal/proof/harness.go`, `internal/proof/race_enabled.go`, `internal/proof/race_disabled.go` - compiled binary runner (`-race`-matched to parent build tags), `SIGTERM` lifecycle helper, Prometheus scraper, RSS/DB size readers, and polling assertions.
- `internal/proof/proof_test.go` - four test suites covering 10,000-workspace scale and cardinality enforcement, busy runs with signed webhooks and `SIGTERM` restart recovery, `429`/auth rotation/`503` outbox durability, unavailable tiers (`403`/`404`), abrupt checkpoint backup recovery, and five-surface privacy scanning.

## Scale and Cardinality Measurements (10,000 Workspaces)

Measured by `TestProof_CompiledBinary_Scale10k_Cardinality_And_Privacy` driving the compiled `hcp2otel` binary (`workspace_limit: 1000`, `scheduler.requests_per_second: 500`, `workers: 4`, 10 projects x 1,000 workspaces):

| Metric | `-race` Child Binary | Standard Binary (Non-Race) | Notes |
| --- | --- | --- | --- |
| Full 10,000-workspace sweep duration | `8.457s` | `4.358s` | Time from binary start to complete 10,000-workspace Prometheus and OTLP publication |
| Max collection age at capture | `8.319s` | `4.170s` | Observed collection lag after full sweep |
| Upstream HTTP requests | `720` (`718` `200`, `2` `403`) | `651` (`649` `200`, `2` `403`) | Includes `403` denied access surface probe |
| Prometheus total series (`workspace_limit: 1000`) | `3,469` | `3,469` | Strictly bounded well below the 76,754 series budget in `docs/metrics.md` |
| Distinct workspace IDs in Prometheus | `1,000` | `1,000` | Enforced at `workspace_limit: 1000` across workspace-scoped metrics |
| Organisation & project rollup accuracy | `10,000` / `1,000` each | `10,000` / `1,000` each | All 10,000 workspaces counted accurately despite the 1,000-workspace detail cap |
| OTLP metric data points (captured batch) | `3,243` | `3,243` | Organisation `hcp_terraform_workspace_count` sums to `10,000` |
| Compiled process resident memory (`VmRSS`) | `250.32 MiB` | `55.94 MiB` | `-race` shadow memory adds ~194 MiB overhead over the `55.94 MiB` standard binary footprint |
| On-disk `bbolt` state (`checkpoint.db`) | `1,048,576` bytes (`1.00 MiB`) | `1,048,576` bytes (`1.00 MiB`) | Persistent checkpoint and outbox database size after sweep |

Capped vs uncapped cardinality delta (`TestProof_InProcess_UnavailableTiers_AbruptRecovery_And_ScaleMemory/scale_10k_cardinality_cap_vs_uncapped_memory_and_series`):

| Build / Configuration | Inventory Series | `HeapAlloc` | `HeapInuse` | Sweep Heap Delta | Sweep Duration |
| --- | --- | --- | --- | --- | --- |
| `-race` Capped (`workspace_limit: 1000`) | `2,056` | `70.28 MiB` | `78.61 MiB` | `+2.06 MiB` | `6.294s` |
| `-race` Uncapped (`workspace_limit: 10000`) | `20,056` | `85.63 MiB` | `98.89 MiB` | `+17.35 MiB` | `6.579s` |
| Non-race Capped (`workspace_limit: 1000`) | `2,056` | `70.53 MiB` | `78.31 MiB` | `+2.33 MiB` | `430ms` |
| Non-race Uncapped (`workspace_limit: 10000`) | `20,056` | `85.31 MiB` | `93.73 MiB` | `+17.05 MiB` | `502ms` |

The 10:1 cardinality cap reduces inventory series from `20,056` to `2,056` and cuts heap growth across a 10,000-workspace sweep by nearly an order of magnitude (`+2.06 MiB` vs `+17.35 MiB` under `-race`; `+2.33 MiB` vs `+17.05 MiB` non-race) while preserving exact organisation and project totals.

## Recovery and Fault-Tolerance Measurements

| Scenario | Test Coverage | Observed Behaviour & Timing (`-race` / Non-Race) |
| --- | --- | --- |
| Signed webhooks + lost-hint polling repair | `TestProof_CompiledBinary_BusyRuns_Webhooks_And_RestartRecovery` | Valid HMAC webhook accepted with HTTP `202` and accelerated collection; unnotified new runs recovered on the next poll |
| Clean `SIGTERM` restart against persistent `bbolt` state | `TestProof_CompiledBinary_BusyRuns_Webhooks_And_RestartRecovery` | Shutdown + `/readyz` recovery in `1.186s` (`63ms` non-race); cumulative completed runs (`163`) preserved immediately on restart and incremented strictly by `+1` to `164` (`histogram_count=570`, zero double-counting) |
| Upstream `429 Retry-After: 1s` throttling | `TestProof_CompiledBinary_Throttling429_AuthRotation_And_BlockedOTLPOutbox` | Budget backoff prevents tight-loop retry storms on `/runs` while `429` is active; recovers healthy polling in `1.308s` (`1.313s` non-race) after fault clearance |
| Blocked OTLP sink (`503`) and bounded outbox drain | `TestProof_CompiledBinary_Throttling429_AuthRotation_And_BlockedOTLPOutbox` | `bbolt` outbox (`max_outbox_bytes: 65536`) buffers metric deltas and run transition logs under cap (verified via `GET /status` `drops.outbox_bytes` and `drops.outbox_records`) during `503` outage, then drains in order with zero data loss in `833ms` (`1.069s` non-race) |
| Auth failure (`401`) and `token_file` rotation | `TestProof_CompiledBinary_Throttling429_AuthRotation_And_BlockedOTLPOutbox` | Invalidated token triggers auth failure cleanly; updating `token_file` and restarting recovers collection in `53ms` (`52ms` non-race) with zero fabricated zeros |
| Unavailable tiers (`404` / `403` on Stacks, audit, native metrics, assessments) | `TestProof_InProcess_UnavailableTiers_AbruptRecovery_And_ScaleMemory` | Degrades coverage status in `/status` without emitting fabricated zero values |
| Abrupt crash recovery (mid-run `checkpoint.db` copy) | `TestProof_InProcess_UnavailableTiers_AbruptRecovery_And_ScaleMemory` | Restores exact cumulative completed-run counter (`163`) and skips already-checkpointed runs cleanly with zero double-counting |

## Privacy Scan Across All 5 Output Surfaces

Each proof test seeds 11 dynamically constructed synthetic canary strings (zero static token literals in source):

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

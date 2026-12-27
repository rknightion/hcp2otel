# hcp2otel - OpenTelemetry and Prometheus exporter for HCP Terraform

[![CI](https://github.com/rknightion/hcp2otel/actions/workflows/ci.yml/badge.svg)](https://github.com/rknightion/hcp2otel/actions/workflows/ci.yml)
[![Latest release](https://img.shields.io/github/v/release/rknightion/hcp2otel)](https://github.com/rknightion/hcp2otel/releases)
[![Go version](https://img.shields.io/github/go-mod/go-version/rknightion/hcp2otel)](go.mod)
[![Container image](https://img.shields.io/badge/ghcr.io-rknightion%2Fhcp2otel-003f40)](https://github.com/rknightion/hcp2otel/pkgs/container/hcp2otel)
[![Licence](https://img.shields.io/github/license/rknightion/hcp2otel)](LICENSE)

hcp2otel monitors workspace drift, run outcomes, module adoption and agent pool capacity in
**HCP Terraform** (formerly Terraform Cloud) and **Terraform Enterprise**. One Go binary reads
metadata through `GET` requests and sends OpenTelemetry metrics and logs over OTLP and can expose
metrics through Prometheus `/metrics`. Optional traces describe the exporter's own API calls.

`hcp2otel` keeps one active writer per local `bbolt` state directory, shares rolling API rate budgets per credential principal, bounds per-workspace and per-module cardinality while preserving exact organisation and project rollups, and strips secrets, state payloads, variable values, emails and raw upstream error text across every output surface. Prometheus scrapes read published snapshots only and never call HCP Terraform upstream APIs.

Full documentation is published at <https://m7kni.io/hcp2otel/>.

**Before you connect an organisation**, check who can read your telemetry. Workspace and project names, module coordinates and versions are on by default. [Choose which details to export](docs/operator-guide.md#choose-which-details-to-export) to metrics and logs independently.

## Quick start

Run the self-contained offline demo (`--demo`) with zero HCP credentials, zero live API calls and zero external infrastructure. It launches a synthetic HCP Terraform upstream, a local OTLP receiver, Prometheus `/metrics` and the private `/admin` dashboard on `127.0.0.1`:

```sh
# From source
just build
./bin/hcp2otel --demo --demo-duration 15s

# Or via the published multi-arch container image (linux/amd64, linux/arm64)
docker run --rm ghcr.io/rknightion/hcp2otel:latest --demo --demo-duration 15s
```

The demo prints the local service addresses and an OTLP delivery summary before it exits.
To inspect the synthetic workspace and run metrics while it runs, follow the
[offline quick start](docs/quickstart.md).

For production deployments:

- **Kubernetes (OCI Helm chart)**: `oci://ghcr.io/rknightion/charts/hcp2otel` - enforces single-writer `Recreate` upgrades, `ReadWriteOnce` storage, read-only secret mounts and `restricted` Pod Security Standards ([Helm chart guide](docs/helm.md)).
- **Container, Docker Compose, systemd and static Linux binaries**: signed `linux/amd64` and `linux/arm64` archives with SPDX/CycloneDX SBOMs, keyless Cosign bundles and SLSA provenance ([deployment guide](docs/deployment.md), [release verification](docs/release.md)).
- **Offline config validation**: `./bin/hcp2otel --check-config --config examples/demo/config.yaml` ([offline quick start](docs/quickstart.md)).

## Architecture

```mermaid
flowchart LR
    HCP["HCP Terraform / TFE API (Read-only GET)"] --> Sched["Rate-budgeted scheduler (Shared per principal)"]
    WH["Run notifications (Optional HMAC-SHA512 webhook)"] --> Sched
    Sched --> Store["Single-writer bbolt store (Watermarks, outbox, snapshots)"]
    Store --> OTLP["OTLP exporter (Metrics and logs)"]
    Sched -.->|"Optional API client traces"| OTLP
    Store --> Prom["Prometheus /metrics (Snapshot reads only)"]
    Store --> Admin["Private admin listener (/healthz, /readyz, /status, /admin)"]
    OTLP --> Obs["Grafana, Loki and Prometheus (Dashboard and freshness-guarded alerts)"]
    Prom --> Obs
```

## What it collects

| Area | Signals and behaviour | Reference |
| --- | --- | --- |
| Organisations, projects and workspaces | Execution modes, lock state, idle bands, total resources and billable resources under management (RUM) joined by immutable ID | [Operator guide](docs/operator-guide.md) |
| Drift and health assessments | One result per visible workspace (`clean`, `drifted`, `assessment_failed`, `failed_checks`, `stale`, `never_assessed`, `disabled`), drifted vs undrifted resource counts and confirmed health-change logs | [Metric reference](docs/metrics.md) |
| Runs, policy and governance | Active and stuck run age, queue/plan/apply durations, terminal outcomes, Sentinel/OPA policy checks, run tasks and opt-in cost estimates | [Event and capacity notes](reference/events.md) |
| Module adoption and Terraform versions | Private registry version usage vs latest stable release and outdated workspace log observations | [Observability guide](docs/observability.md) |
| Agent pools and capacity | Queued work, idle and offline agents, pool saturation and last contact timestamps | [Metric reference](docs/metrics.md) |
| Access, audit and optional streams | Token expiry bands, team/project access, opt-in audit trail, stacks, VCS health, state metadata and native metrics | [Read inventory](reference/reads.md) |
| Exporter health and privacy | Explicit `healthy`, `partial`, `stale`, `denied` and `unavailable` coverage states, freshness-guarded alerts and 5-surface privacy redaction | [Offline proof](docs/proof.md) |

## Grafana dashboard and alerts

`hcp2otel` ships a multi-tab **Grafana 13+** dashboard (`Overview`, `Health and drift`, `Modules and versions`, `Runs`, `Governance`, `Capacity`, `Access and expiry` and `Exporter`) alongside freshness-guarded Prometheus alert rules. See [the observability guide](docs/observability.md) for provisioning and threshold tuning.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="deploy/grafana/screenshots/dark-overview.png">
  <source media="(prefers-color-scheme: light)" srcset="deploy/grafana/screenshots/light-overview.png">
  <img alt="hcp2otel Grafana dashboard Overview tab showing visible workspaces, active runs, drifted workspaces, assessment breakdown, run completions and collector health" src="deploy/grafana/screenshots/dark-overview.png">
</picture>

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="deploy/grafana/screenshots/dark-health-and-drift.png">
  <source media="(prefers-color-scheme: light)" srcset="deploy/grafana/screenshots/light-health-and-drift.png">
  <img alt="hcp2otel Grafana dashboard Health and drift tab showing unhealthy workspaces by name, drifted resources over time and latest health change log entries" src="deploy/grafana/screenshots/dark-health-and-drift.png">
</picture>

## Documentation map

The published site at <https://m7kni.io/hcp2otel/> carries the same pages as `docs/`.

- **Start here**: [Offline Quick Start](docs/quickstart.md), [Operator Guide](docs/operator-guide.md) (collector permissions, rate budgets, sizing, privacy, [interpreting resource and assessment counts](docs/operator-guide.md#resource-and-assessment-counts) and recovery) and [Architecture and Design](DESIGN.md).
- **API and signal contracts**: [read inventory](reference/reads.md), [API surface classification](reference/api-surface.md), [API evidence](reference/sources.md), [metric reference](docs/metrics.md) and [event and capacity notes](reference/events.md).
- **Configuration and examples**: [JSON Schema](docs/config.schema.json), [generated config reference](docs/config.example.yaml), [synthetic config profiles](examples/configs/otlp-minimal.yaml) and [offline demo fixtures](examples/demo/README.md).
- **Operations and deployment**: [deployment guide](docs/deployment.md), [Kubernetes Helm chart](docs/helm.md), [release verification](docs/release.md), [release process](RELEASING.md), [admin and status endpoints](docs/admin.md), [webhook notifications](docs/webhooks.md) and [Grafana dashboard and Prometheus alerts](docs/observability.md).
- **Verification**: [offline 10k scale, recovery and privacy proof](docs/proof.md) and [live verification limits](docs/operator-guide.md#live-verification-limits).

Licensed under [Apache-2.0](LICENSE).

---
description: Read-only exporter that sends HCP Terraform and Terraform Enterprise health, drift, run and capacity data to OpenTelemetry and Prometheus backends.
---

# hcp2otel

`hcp2otel` is a single Go binary that reads metadata from HCP Terraform (formerly Terraform Cloud) and Terraform Enterprise and exports metrics and logs over OTLP, with an optional Prometheus `/metrics` endpoint. Optional OTLP traces describe the exporter's own API calls. It only issues `GET` requests for metadata. It does not write to HCP Terraform.

It keeps one active writer per local `bbolt` state directory, shares rolling API rate budgets per credential principal, and bounds per-workspace and per-module cardinality while keeping exact organisation and project rollups. It strips secrets, state payloads, variable values, emails and raw upstream error text from every output surface. A Prometheus scrape reads published snapshots only and never calls HCP Terraform.

!!! warning "Check who can read your telemetry"
    Workspace and project names, module coordinates and module versions are exported by default. [Choose which details to export](operator-guide.md#choose-which-details-to-export) to metrics and logs independently before you connect an organisation.

## Quick start

The offline demo needs no HCP Terraform credentials, makes no live API calls and needs no external infrastructure. It starts a synthetic HCP Terraform upstream, a local OTLP receiver, a Prometheus `/metrics` listener and the private `/admin` page on `127.0.0.1`.

Build from a checkout of [the repository](https://github.com/rknightion/hcp2otel) and run it for 15 seconds:

```sh
just build
./bin/hcp2otel --demo --demo-duration 15s
```

Or run the container image (`linux/amd64` and `linux/arm64`), replacing `<version>` with a release version:

```sh
docker run --rm ghcr.io/rknightion/hcp2otel:<version> --demo --demo-duration 15s
```

The [quick start](quickstart.md) shows the endpoints to inspect while the demo runs and how to validate the example configurations offline.

## Connect an organisation

A minimal configuration reads one organisation with an API token from a file and pushes OTLP over HTTP/protobuf. The API URL defaults to `https://app.terraform.io`, and the state directory defaults to `/var/lib/hcp2otel`.

```yaml
terraform:
  organizations:
    - name: my-org
      token_file: /run/secrets/terraform_token

otlp:
  enabled: true
  endpoint: https://collector.example:4318
  protocol: http/protobuf
```

Validate the file offline, then start the exporter:

```sh
hcp2otel --check-config --config /etc/hcp2otel/config.yaml
hcp2otel --config /etc/hcp2otel/config.yaml
```

The [operator guide](operator-guide.md) lists the token permissions each collector needs, the rate budgets and the recovery procedures. Secrets resolve once at startup, so restart the exporter to rotate a token.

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
| Organisations, projects and workspaces | Execution modes, lock state, idle bands, total resources and billable resources under management (RUM) joined by immutable ID | [Operator guide](operator-guide.md) |
| Drift and health assessments | One result per visible workspace (`clean`, `drifted`, `assessment_failed`, `failed_checks`, `stale`, `never_assessed`, `disabled`), drifted and undrifted resource counts, and confirmed health-change logs | [Metric reference](metrics.md) |
| Runs, policy and governance | Active and stuck run age, queue, plan and apply durations, terminal outcomes, Sentinel and OPA policy checks, run tasks and opt-in cost estimates | [Audit, capacity and token events](https://github.com/rknightion/hcp2otel/blob/main/reference/events.md) |
| Module adoption and Terraform versions | Private registry version usage against the latest stable release, and outdated workspace log observations | [Grafana dashboard and alerts](observability.md) |
| Agent pools and capacity | Queued work, idle and offline agents, pool saturation and last contact timestamps | [Metric reference](metrics.md) |
| Access, audit and optional streams | Token expiry bands, team and project access, opt-in audit trail, stacks, VCS health, state metadata and native metrics | [Read inventory](https://github.com/rknightion/hcp2otel/blob/main/reference/reads.md) |
| Exporter health and privacy | Explicit `healthy`, `partial`, `stale`, `denied` and `unavailable` coverage states, freshness-guarded alerts and redaction across five output surfaces | [Offline proof](proof.md) |

## Deploy it

- **Kubernetes**: the OCI Helm chart `oci://ghcr.io/rknightion/charts/hcp2otel` enforces one replica, `Recreate` upgrades and `ReadWriteOnce` storage. See [Kubernetes Helm chart](helm.md).
- **Container, Docker Compose, systemd and static binaries**: see [Container, Compose and systemd](deployment.md). Release archives carry SPDX and CycloneDX SBOMs, keyless Cosign bundles and SLSA provenance, and [Releases and supply chain](release.md) shows how to verify them.
- **Offline configuration check**: `hcp2otel --check-config --config <file>` validates a configuration without network calls.

## Grafana dashboard and alerts

The repository ships a multi-tab Grafana 13 or later dashboard and freshness-guarded Prometheus alert rules. The dashboard has tabs for Overview, Health and drift, Modules and versions, Runs, Governance, Capacity, Access and expiry and Exporter. See [Grafana dashboard and alerts](observability.md) for provisioning and threshold tuning.

## Where to read next

- **Start here**: [Quick start](quickstart.md) and [Operator guide](operator-guide.md).
- **Run it**: [Container, Compose and systemd](deployment.md), [Kubernetes Helm chart](helm.md), [Admin and status](admin.md) and [Webhook notifications](webhooks.md).
- **Reference**: [Metric reference](metrics.md), [Audit, capacity and token events](https://github.com/rknightion/hcp2otel/blob/main/reference/events.md), [Read inventory](https://github.com/rknightion/hcp2otel/blob/main/reference/reads.md), [API surface classification](https://github.com/rknightion/hcp2otel/blob/main/reference/api-surface.md) and [API evidence](https://github.com/rknightion/hcp2otel/blob/main/reference/sources.md).
- **Configuration files**: the [JSON Schema](https://github.com/rknightion/hcp2otel/blob/main/docs/config.schema.json), the [generated configuration reference](https://github.com/rknightion/hcp2otel/blob/main/docs/config.example.yaml) and the [example profiles](https://github.com/rknightion/hcp2otel/tree/main/examples/configs).
- **Verification**: [Offline proof](proof.md) and [live verification limits](operator-guide.md#live-verification-limits).

hcp2otel is licensed under [Apache-2.0](https://github.com/rknightion/hcp2otel/blob/main/LICENSE).

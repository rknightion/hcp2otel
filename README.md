# hcp2otel

Single-writer, strictly read-only (`GET` metadata only) HCP Terraform and Terraform Enterprise exporter for OpenTelemetry (OTLP metrics, logs, and traces) and Prometheus (`/metrics`).

`hcp2otel` keeps one active writer per local `bbolt` state directory, shares rolling API rate budgets per credential principal, bounds per-workspace metric cardinality while preserving exact organisation and project rollups, and strips secrets, state payloads, variable values, emails, and raw upstream error text across every output surface.

## Start here

- [Offline Quick Start](docs/quickstart.md) - build, run `--check-config`, and launch `--demo` with zero HCP credentials.
- [Operator Guide](docs/operator-guide.md) - 15-collector capability matrix, rate budgets, 1k-10k tuning, cardinality/privacy boundaries, recovery, and known limits.
- [Architecture and Design](DESIGN.md) - boundaries, collection plan, and signal contract.

```sh
just build
./bin/hcp2otel --demo --demo-duration 15s
```

## Documentation map

- **API and signal contracts**: [read inventory](docs/reads.md), [API surface classification](docs/api-surface.md), [API evidence](docs/sources.md), [metric reference](docs/metrics.md), and [event and capacity notes](docs/events.md).
- **Configuration and examples**: [JSON Schema](docs/config.schema.json), [generated config reference](docs/config.example.yaml), [synthetic config profiles](examples/configs/otlp-minimal.yaml), and [offline demo fixtures](examples/demo/README.md).
- **Operations and deployment**: [deployment guide](docs/deployment.md), [Kubernetes Helm chart](docs/helm.md), [release automation](docs/release.md), [admin and status endpoints](docs/admin.md), [webhook notifications](docs/webhooks.md), and [Grafana dashboards and Prometheus alerts](docs/observability.md).
- **Verification**: [offline 10k scale, recovery, and privacy proof](docs/proof.md). Live HCP Terraform verification is tracked separately under `#35`.

Licensed under [Apache-2.0](LICENSE).

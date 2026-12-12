# hcp2otel

HCP Terraform estate monitoring for OpenTelemetry and Prometheus.

**Design and CLI scaffold only.** The binary prints its version and help. It cannot collect or export telemetry yet.

The first working slice will collect workspaces and runs across multiple organisations. OTLP will be on by default. Operators will be able to serve Prometheus metrics on their own or alongside OTLP, with a configurable limit on workspace series.

## Start here

Read the [design](DESIGN.md), [API evidence](docs/sources.md), [event contracts](docs/events.md) and [OpenAPI inventory](docs/reads.md).
The [implementation queue](https://github.com/rknightion/hcp2otel/issues?q=is%3Aissue%20is%3Aopen%20label%3Aready) lists unblocked work.
The [full backlog](https://github.com/rknightion/hcp2otel/issues) includes dependencies and acceptance checks.

With Go 1.27.4 or later and just installed, run

```sh
just check
./bin/hcp2otel --version
```

## Implementation order

1. Start with configuration, API fixtures, the metric catalogue, checkpoints and hosted checks. These can proceed independently.
2. Connect the client and scheduler to inventory and runs. Prove both export paths from the same process against local fixtures.
3. Add the remaining collectors, admin page, dashboards and packaging. Check recovery, privacy and cost at scale.
4. Record live proof separately once access is authorised. Keep tenant data out of fixtures, issues and pull requests.

Licensed under [Apache-2.0](LICENSE).

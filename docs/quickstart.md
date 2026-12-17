# Offline Quick Start

Verify `hcp2otel` from a clean checkout with **zero HCP credentials**, **zero live API calls**, and **zero external infrastructure**. All fixtures, OTLP receivers, and endpoints run locally on `127.0.0.1` using synthetic data.

## Prerequisites

- Go `1.27.5` or later (see `go.mod`)
- Optional: `just`, `helm`, `promtool`, `docker` for packaging and alert checks

## 1. Build the binary

```sh
just build
```

Or directly with Go:

```sh
go build -trimpath -o bin/hcp2otel ./cmd/hcp2otel
./bin/hcp2otel --version
./bin/hcp2otel --help
```

## 2. Validate example configurations offline

`--check-config` parses YAML strictly, resolves secret placeholders, checks listeners and export invariants, and exits without making network calls.

Validate the clean-checkout demo configuration directly (uses synthetic placeholder files in [examples/demo](../examples/demo/README.md) containing `example-synthetic-token-placeholder`):

```sh
./bin/hcp2otel --check-config --config examples/demo/config.yaml
```

Validate the production-style profile templates in `examples/configs/` (`otlp-minimal.yaml`, `prometheus-only.yaml`, `dual-production.yaml`) by mapping their `/run/secrets/...` paths to a synthetic placeholder file in a temporary directory:

```sh
tmp_dir="$(mktemp -d)"
cp examples/demo/tokens/example-org.token "$tmp_dir/synthetic.token"
for cfg in examples/configs/*.yaml; do
  sed "s|/run/secrets/[^[:space:]]*|$tmp_dir/synthetic.token|g" "$cfg" > "$tmp_dir/$(basename "$cfg")"
  ./bin/hcp2otel --check-config --config "$tmp_dir/$(basename "$cfg")"
done
rm -rf "$tmp_dir"
```

Every configuration conforms to [the JSON Schema](config.schema.json) and [the configuration reference](config.example.yaml).

## 3. Run the zero-credential offline demo (`--demo`)

Start the self-contained demonstration mode for 15 seconds. `--demo` launches a local synthetic HCP Terraform fixture upstream (`example-org` and `sandbox-org`), a local OTLP HTTP/protobuf receiver, a Prometheus `/metrics` listener, and the private `/admin` HTTP server on ephemeral loopback ports (or fixed ports via `--demo-admin-listen` and `--demo-prometheus-listen`):

```sh
./bin/hcp2otel --demo \
  --demo-duration 15s \
  --demo-admin-listen 127.0.0.1:18080 \
  --demo-prometheus-listen 127.0.0.1:19464
```

While `--demo` is running, inspect the local endpoints in another terminal:

```sh
# Liveness and readiness probes
curl -fsS http://127.0.0.1:18080/healthz
curl -fsS http://127.0.0.1:18080/readyz

# Redacted operational status JSON and read-only HTML admin dashboard
curl -fsS http://127.0.0.1:18080/status
curl -fsS http://127.0.0.1:18080/admin | head -n 30

# Prometheus exposition (synthetic workspace, run, assessment, agent, token, and exporter metrics)
curl -fsS http://127.0.0.1:19464/metrics | grep -E '^(hcp_terraform_|hcp2otel_)' | head -n 40
```

After 15 seconds, `--demo` flushes pending OTLP batches, closes its temporary `bbolt` state cleanly, prints an OTLP delivery summary (`metric batch(es)`, `log batch(es)`, `trace batch(es)`), and exits `0`.

## 4. Run offline scale, privacy, and packaging checks

Run the 10,000-workspace scale, recovery, and 5-surface privacy canary proof suite ([details](proof.md)):

```sh
CGO_ENABLED=1 go test -race -count=1 -timeout 3m -v ./internal/proof/...
```

Run documentation, schema, and clean-checkout smoke checks (`deploy/docs_test.go`), plus observability, Helm, and Compose offline checks:

```sh
CGO_ENABLED=1 go test -race -count=1 -v ./deploy -run TestDocs
CGO_ENABLED=1 go test -race -count=1 -v ./deploy -run TestObservability
```

Optional offline chart and alert checks (when `helm` and `promtool` are installed):

```sh
helm lint --strict charts/hcp2otel -f charts/hcp2otel/examples/values-dual.yaml
promtool check rules deploy/alerts/hcp2otel-rules.yaml
promtool test rules deploy/alerts/hcp2otel-rules-test.yaml
```

Run the full local gate:

```sh
just check </dev/null
```

## Next steps

- Check [which details to export](operator-guide.md#choose-which-details-to-export) before using live credentials. The defaults include workspace and project names on info metrics and log events. Setting the workspace metric limit to zero still allows workspace snapshots in logs.
- Read [the operator guide](operator-guide.md) for collector permissions, rate budgets, cardinality controls and recovery procedures.
- Follow [the deployment guide](deployment.md) or [the Helm chart guide](helm.md) for production rollout.
- Review [the admin and status guide](admin.md) and [the observability guide](observability.md) to set up the Grafana dashboard and Prometheus alerts with freshness checks.

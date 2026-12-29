---
kind: guide
reader: operator
---

# Kubernetes Helm chart

The chart in [charts/hcp2otel](https://github.com/rknightion/hcp2otel/tree/main/charts/hcp2otel) deploys `hcp2otel` as a single-writer exporter on Kubernetes. It enforces one replica, `Recreate` upgrades over a dedicated `PersistentVolumeClaim`, read-only secret file mounts, hardened pod security defaults, and isolated webhook ingress.

## Single-writer storage and `Recreate` upgrades

`hcp2otel` stores run watermarks, pending OTLP outbox batches, and cumulative snapshot counters in `checkpoint.db` under `/var/lib/hcp2otel`, guarded by an exclusive file lock (`checkpoint.lock`). Concurrent pods sharing that directory would race on the lock and fail startup.

Both [values.schema.json](https://github.com/rknightion/hcp2otel/blob/main/charts/hcp2otel/values.schema.json) and the chart templates enforce:

- `replicaCount: 1` - values other than `1` are rejected, and `autoscaling` / HPA keys are forbidden.
- `strategy.type: Recreate` - `RollingUpdate` is rejected so the old pod terminates and releases the volume before the new pod starts.
- `persistence.enabled: true` with `ReadWriteOnce` (or `ReadWriteOncePod`) - mounts a dedicated `PersistentVolumeClaim` (or `persistence.existingClaim`) read-write at `/var/lib/hcp2otel`. `ReadWriteMany` is rejected.
- `terminationGracePeriodSeconds: 30` (minimum `30`) - matches `STOPSIGNAL SIGTERM` so active reads cancel, pending OTLP batches flush, and `checkpoint.db` closes cleanly before upgrade replacement.

## Security context and secret mounts

The chart targets the Kubernetes Pod Security Standards `restricted` profile:

- Root filesystem is mounted read-only (`readOnlyRootFilesystem: true`), with a writable `emptyDir` mounted at `/tmp`.
- Pod and container run as non-root `65532:65532` with `fsGroup: 65532`, `allowPrivilegeEscalation: false`, `capabilities.drop: ["ALL"]`, `seccompProfile.type: RuntimeDefault`, and `automountServiceAccountToken: false`.
- Non-secret configuration renders into a `ConfigMap` mounted read-only at `/etc/hcp2otel/config.yaml`, passed via `--config /etc/hcp2otel/config.yaml`. A `checksum/config` pod annotation triggers a clean `Recreate` rollout whenever config values change.

The chart never renders a `Secret` resource and forbids inline tokens, `token_env`, `secret_env`, or `otlp.headers` in Helm values or the rendered `ConfigMap`. Pre-create a Kubernetes `Secret` in the release namespace and mount it read-only under `/run/secrets/...`:

```sh
kubectl create secret generic hcp2otel-secrets \
  --from-literal=terraform_example_token=replace-with-example-token
```

With `defaultMode: 0400` (`256`) and pod `fsGroup: 65532`, kubelet grants group `65532` read access to the mounted files while keeping write bits disabled. Use `secretMounts` if you prefer mounting additional `Secret` objects under `/run/secrets/...`. Restart or roll the deployment after updating secret values because `hcp2otel` reads token files once at startup.

For OTLP collectors requiring `Authorization` or API-key headers, reference a pre-existing Kubernetes `Secret` via `otlp.headersExistingSecret` (`name`, `key` for `OTEL_EXPORTER_OTLP_HEADERS`, and optional `metricsKey` / `logsKey` / `tracesKey`). The chart injects those environment variables using `valueFrom.secretKeyRef` without placing credential strings in `values.yaml` or the `ConfigMap`.

Set `otlp.resource_attributes` when your log store needs labels other than `service.name` (see [resource attributes](operator-guide.md#resource-attributes)).

## Application configuration

Set application configuration in Helm values using the keys in the [configuration schema](config.schema.json), subject to the secret restrictions above. For example, you can enable optional collectors per organisation, set their `scheduler` intervals, disable the HTML status page with `admin.status_page: false`, and configure `log.level` and `log.format`. The [generated example](config.example.yaml) lists the application defaults.

## Export profiles

Three synthetic profiles live under [charts/hcp2otel/examples](https://github.com/rknightion/hcp2otel/tree/main/charts/hcp2otel/examples):

| Profile | File | Behaviour |
| --- | --- | --- |
| Default (OTLP-only) | `values-default.yaml` | Pushes metrics, logs, and traces over OTLP (`otlp.enabled: true`, `prometheus.enabled: false`). |
| Dual export | `values-dual.yaml` | Pushes OTLP and exposes Prometheus `/metrics` with `serviceMonitor.enabled: true`. |
| Metrics-only | `values-metrics-only.yaml` | Disables OTLP (`otlp.enabled: false`) and serves Prometheus `/metrics` with `serviceMonitor.enabled: true`. |

Install a profile against a pre-created Secret:

```sh
helm install hcp2otel ./charts/hcp2otel -f ./charts/hcp2otel/examples/values-dual.yaml
```

## Dataset outputs

Set `signals` on each entry in `terraform.organizations`. Metrics and logs include workspace and project names and module coordinates by default. If your destination cannot receive these values, set both `metrics` and `logs` to `false` under `names` and `module_usage` before installation. Helm replaces the whole organisations list when you supply one, so keep each entry's `name` and `token_file`.

This example omits workspace and project names, keeps module details in logs only and refreshes unchanged snapshots on the first scan after two hours. A Prometheus-only installation ignores the log switches.

```yaml
terraform:
  organizations:
    - name: example
      token_file: /run/secrets/hcp2otel/terraform_example_token
      signals:
        names: {metrics: false, logs: false}
        module_usage: {metrics: false, logs: true}
        snapshot_interval: 2h
```

The [dual profile](https://github.com/rknightion/hcp2otel/blob/main/charts/hcp2otel/examples/values-dual.yaml) shows how to filter module coordinates and cap module and version pairs independently for each organisation. Set `scheduler.registry_interval` to change the scan interval for registry data. Changing `snapshot_interval` alone does not increase polling frequency.

## Probes and partial-outage readiness

Inside the container namespace, `admin.listen` binds `0.0.0.0:8080` so kubelet probes can reach the pod IP on the private `ClusterIP` service port `admin` (`8080`):

- **Liveness** (`GET /healthz`): confirms the HTTP process is alive.
- **Readiness** (`GET /readyz`): requires usable config, a writable checkpoint store, running scheduler workers, and active listeners. Upstream HCP API outages degrade coverage and surface in `/status` without failing `/readyz` or triggering restart loops.

## `ServiceMonitor`

Set `prometheus.enabled: true` and `serviceMonitor.enabled: true` to render a `monitoring.coreos.com/v1` `ServiceMonitor`. It selects only the admin/metrics `ClusterIP` service (`app.kubernetes.io/component: admin-metrics`) on the named `metrics` port (`9464` by default) and `prometheus.path` (`/metrics`). Enabling `serviceMonitor.enabled` while `prometheus.enabled` is `false` fails template validation.

## Isolated webhook service and `Ingress`

Admin (`/healthz`, `/readyz`, `/status`) and Prometheus (`/metrics`) listeners stay strictly on the private `ClusterIP` service (`service.type: ClusterIP`). When `webhook.enabled: true`, the chart creates a separate `ClusterIP` service (`<fullname>-webhook`) exposing only the `webhook` port (`8081` by default).

`webhook.ingress.enabled` defaults to `false`. When enabled:

- Template validation fails unless `webhook.enabled` is also `true` and `webhook.ingress.hosts` is non-empty.
- The rendered `networking.k8s.io/v1` `Ingress` routes traffic exclusively to `<fullname>-webhook` on port `webhook`. It never targets the admin or metrics service or ports.
- Terminate TLS at the ingress controller (`webhook.ingress.tls`) and configure per-organisation `webhook.secret_file` mounts under `/run/secrets/...` so HMAC-SHA512 signatures are verified before payloads trigger a bounded poll.

Optionally enable `networkPolicy.enabled: true` to restrict pod ingress to `admin`, `metrics` (when enabled), and `webhook` (when enabled) ports. Empty `adminFrom`, `metricsFrom`, and `webhookFrom` lists fall back to `from: [{ podSelector: {} }]` (same-namespace pods only) rather than opening ingress across namespaces. Set explicit `namespaceSelector` / `podSelector` peers when Prometheus or an ingress controller runs in a separate namespace.

## Offline lint and render verification

Validate the chart, schema, and rendered profiles offline before applying to a cluster:

```sh
helm lint --strict charts/hcp2otel
helm lint --strict charts/hcp2otel -f charts/hcp2otel/examples/values-default.yaml
helm lint --strict charts/hcp2otel -f charts/hcp2otel/examples/values-dual.yaml
helm lint --strict charts/hcp2otel -f charts/hcp2otel/examples/values-metrics-only.yaml

helm template hcp2otel charts/hcp2otel -f charts/hcp2otel/examples/values-dual.yaml
```

The repository test suite in [deploy/helm_test.go](https://github.com/rknightion/hcp2otel/blob/main/deploy/helm_test.go) automates `helm lint --strict`, YAML manifest parsing, `internal/config` validation of the rendered `ConfigMap`, security and single-writer assertions, and negative validation checks.

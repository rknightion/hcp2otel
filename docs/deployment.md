---
kind: guide
reader: operator
---

# Deployment

`hcp2otel` runs as a single-writer exporter process. Every deployment mode keeps one active process attached to one local state directory, mounts credentials read-only, binds admin and scrape endpoints privately, and stops cleanly on `SIGTERM`.

Review the [per-organisation signal settings](operator-guide.md#choose-which-details-to-export) before you start the service. The defaults include workspace and project names in metrics and logs.

## Reproducible static binaries

Build statically linked Linux `amd64` and `arm64` binaries into `dist/`:

```sh
just build-static
```

Each build compiles with `CGO_ENABLED=0`, `-trimpath`, `-buildvcs=false`, and stripped symbols (`-s -w`). By default `VERSION`, `COMMIT`, and `DATE` resolve from Git metadata (`HEAD` commit and committer UTC timestamp) or `SOURCE_DATE_EPOCH`, so repeated builds from the same revision produce identical SHA-256 checksums in `dist/SHA256SUMS`.

Override version metadata explicitly for release builds:

```sh
VERSION=0.1.0 COMMIT=0123456789ab DATE=2026-01-01T00:00:00Z just build-static
```

Single-architecture targets are `just build-linux-amd64` and `just build-linux-arm64`.

## Container image and Docker Compose

The [Dockerfile](https://github.com/rknightion/hcp2otel/blob/main/Dockerfile) builds a static binary in a pinned Go builder stage and copies it into `gcr.io/distroless/static-debian12:nonroot`:

- Runs as non-root `65532:65532`.
- Pre-creates `/var/lib/hcp2otel` (`0750`, owned by `65532:65532`) so newly created named volumes inherit writable ownership.
- Compatible with a read-only root filesystem (`--read-only`), dropped Linux capabilities (`--cap-drop=ALL`), and `no-new-privileges`.
- Stops on `SIGTERM`.

Build the image locally:

```sh
docker build -t hcp2otel:local .
```

The synthetic Compose stack in [deploy/compose/docker-compose.yaml](https://github.com/rknightion/hcp2otel/blob/main/deploy/compose/docker-compose.yaml) and [deploy/compose/config.example.yaml](https://github.com/rknightion/hcp2otel/blob/main/deploy/compose/config.example.yaml) demonstrates the hardened runtime layout. Because standalone Docker Compose ignores `uid`, `gid`, and `mode` on file-backed secrets, set host ownership to `65532:65532` with mode `0400`:

```sh
mkdir -p deploy/compose/secrets
printf '%s\n' 'replace-with-example-token' > deploy/compose/secrets/terraform_example_token
printf '%s\n' 'replace-with-sandbox-token' > deploy/compose/secrets/terraform_sandbox_token
sudo chown 65532:65532 deploy/compose/secrets/terraform_*_token
sudo chmod 0400 deploy/compose/secrets/terraform_*_token
docker compose -f deploy/compose/docker-compose.yaml up -d
```

To opt in to Docker health status, add the [readiness override](https://github.com/rknightion/hcp2otel/blob/main/deploy/compose/docker-compose.healthcheck.yaml) when starting the stack:

```sh
docker compose -f deploy/compose/docker-compose.yaml -f deploy/compose/docker-compose.healthcheck.yaml up -d
```

The override runs the [built-in readiness probe](admin.md#command-line-readiness-probe) inside the container without adding a shell, `curl` or `wget` to the image. It checks every `30s`, with a `5s` timeout, three retries and a `10s` start period. If you change the config path inside the container, pass that same path to the healthcheck command. Docker reports health status but does not restart an unhealthy container for that reason alone.

You can still probe `http://127.0.0.1:8080/healthz` and `http://127.0.0.1:8080/readyz` from the host or orchestrator.

## Systemd host installation

Install the static binary and hardened unit from [deploy/systemd/hcp2otel.service](https://github.com/rknightion/hcp2otel/blob/main/deploy/systemd/hcp2otel.service):

1. Copy the static binary for your host architecture to `/usr/local/bin/hcp2otel` (`chmod 0755`).
2. Create `/etc/hcp2otel/secrets` (`chmod 0700`, owned by `root:root`) and place each token file inside with mode `0400`.
3. Write `/etc/hcp2otel/config.yaml` with `token_file` pointing at `terraform-example-token` inside the unit's `CREDENTIALS_DIRECTORY` runtime path created by `LoadCredential`.
4. Optionally copy [deploy/systemd/hcp2otel.env.example](https://github.com/rknightion/hcp2otel/blob/main/deploy/systemd/hcp2otel.env.example) to `/etc/default/hcp2otel` (`chmod 0600`).
5. Install `hcp2otel.service` to `/etc/systemd/system/hcp2otel.service` and enable it:

```sh
sudo systemctl daemon-reload
sudo systemctl enable --now hcp2otel
```

The unit uses `DynamicUser=yes`, `StateDirectory=hcp2otel` (`0750`), `ConfigurationDirectory=hcp2otel` (`0755`, traversable by the dynamic user while `/etc/hcp2otel/secrets` stays `0700` `root:root`), `ReadOnlyPaths=/etc/hcp2otel`, `ProtectSystem=strict`, `ProtectHome=yes`, `PrivateTmp=yes`, `NoNewPrivileges=yes`, `CapabilityBoundingSet=`, `RestrictAddressFamilies=AF_INET AF_INET6`, `MemoryDenyWriteExecute=yes`, `SystemCallFilter=@system-service`, and `UMask=0077`. `ExecStartPre` runs `--check-config` before starting the exporter.

## Durable single-writer state

`hcp2otel` stores run watermarks, outbox batches, and cumulative snapshot counters in `checkpoint.db` under `checkpoint.directory` (default `/var/lib/hcp2otel`) guarded by an exclusive `flock` (`checkpoint.lock`):

- Run exactly one writer per state directory. If another writer holds the lock, startup fails fast rather than corrupting state.
- For Docker Compose, back `/var/lib/hcp2otel` with a dedicated named volume and keep `replicas: 1`.
- For Kubernetes, use a single-replica `Deployment` with `strategy.type: Recreate` and a `ReadWriteOnce` `PersistentVolumeClaim` so the old pod stops before the new pod mounts the store.
- Never place `checkpoint.db` on an un-locked network share or share it across instances.

## Secret mounts and rotation

Prefer `token_file` over `token_env` so bearer tokens never sit in process environments or unit files:

- In systemd, `LoadCredential=terraform-example-token:/etc/hcp2otel/secrets/terraform-example-token` copies root-owned `0400` files into the unit's `CREDENTIALS_DIRECTORY` runtime directory, readable only by the dynamic service UID.
- In Docker Compose, mount host secret files into `/run/secrets/` with permissions readable by UID/GID `65532:65532`. Because standalone Compose ignores `uid`, `gid`, and `mode` on file-backed secrets, set host ownership to `65532:65532` and mode `0400` (`sudo chown 65532:65532` and `sudo chmod 0400`).
- `hcp2otel` resolves secrets once at startup after passing `--check-config`. Restart the container or service (`systemctl restart hcp2otel`) to pick up rotated credentials.

## Listener binding and network isolation

Keep operational listeners private and separate from ingress:

- `admin.listen` defaults to `127.0.0.1:8080` (`/healthz`, `/readyz`, `/status`).
- `prometheus.listen` defaults to `127.0.0.1:9464` (`/metrics`).
- In bridged Docker Compose networks, `deploy/compose/config.example.yaml` binds `0.0.0.0:8080` and `0.0.0.0:9464` inside the container namespace while `docker-compose.yaml` publishes only `127.0.0.1:8080:8080` and `127.0.0.1:9464:9464` on the host.
- If webhook ingestion is enabled (`webhook.listen`, default `127.0.0.1:8081`), keep it on its separate listener behind a TLS-terminating reverse proxy rather than exposing `/healthz`, `/readyz`, `/status`, or `/metrics`.

## Graceful shutdown and restart recovery

Both `Dockerfile` (`STOPSIGNAL SIGTERM`) and `hcp2otel.service` (`KillSignal=SIGTERM`) give the process `30s` (`stop_grace_period: 30s` / `TimeoutStopSec=30`) to shut down cleanly:

1. `hcp2otel` stops admitting new scheduler ticks and cancels active upstream reads.
2. Pending OTLP batches flush within the shutdown deadline.
3. Cumulative snapshot counters and watermarks persist to `checkpoint.db` before releasing the file lock and exiting `0`.
4. On restart against the same `/var/lib/hcp2otel` directory, `hcp2otel` restores its watermarks and cumulative counters so neither Prometheus scrapes nor OTLP exports double-count prior completions.

On the first start after upgrading from a build that labelled series with the organisation name, `hcp2otel` drops those name-labelled persisted counters once and then writes state in the new format. For a name-only organisation whose resolved id equals its name, that one-off upgrade resets its counters too. Downgrading to an older build and upgrading again repeats the reset.

A build that does not know a persisted metric refuses to start with `unknown instrument`. Back up `checkpoint.db` before you upgrade, and restore that copy if you have to go back to the earlier build.

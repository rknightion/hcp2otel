---
kind: reference
reader: operator
---

# Admin, Health, and Read-Only Status Page

`hcp2otel` serves liveness, readiness, and a read-only operational status page on a private HTTP listener configured under `admin`.

## Listener binding and disabled mode

```yaml
admin:
  listen: 127.0.0.1:8080
  status_page: true
```

- **Localhost-only default binding**: `admin.listen` defaults to `127.0.0.1:8080`. Keep this listener private and separate from `webhook.listen`; do not expose it directly to untrusted networks.
- **Disabling the HTML status page**: set `admin.status_page: false` to disable the HTML dashboard (`GET /`, `GET /admin`, `GET /admin/status.json`, and HTML negotiation on `/status` return `404 Not Found`). The probe endpoints (`GET /healthz`, `GET /readyz`, and JSON `GET /status`) remain active for process supervisors and orchestrators.

## Endpoints

| Path | Method(s) | Response | Description |
| --- | --- | --- | --- |
| `/` and `/admin` | `GET`, `HEAD` | HTML (`text/html`) | Read-only operational status dashboard (`404` when `admin.status_page: false`). |
| `/status` | `GET`, `HEAD` | JSON by default; HTML with `?format=html` or `Accept: text/html` | Redacted operational status report (HTML form returns `404` when `admin.status_page: false`). |
| `/admin/status.json` | `GET`, `HEAD` | JSON (`application/json`) | Redacted operational status report (`404` when `admin.status_page: false`). |
| `/healthz` | `GET`, `HEAD` | JSON (`application/json`) | Process liveness probe. |
| `/readyz` | `GET`, `HEAD` | JSON (`application/json`) | Service readiness and degraded-coverage probe. |

All admin endpoints read only local in-memory snapshot, scheduler, budget, and checkpoint state. Loading any endpoint never triggers live HCP API calls.

## `/healthz` vs `/readyz` semantics

- **`/healthz` (Liveness)**: returns `200 OK` (`{"status":"ok","version":...}`) whenever the admin HTTP server is running. Upstream HCP outages never fail `/healthz`.
- **`/readyz` (Readiness)**:
  - **Healthy (`200 OK`)**: `{"ready":true,"status":"ready","degraded":false}` when the service has started, the collector scheduler is running, and the local checkpoint store is open and readable.
  - **Partial outage (`200 OK`, degraded)**: if one organization or optional collector fails (`denied`, `unavailable`, `partial`, `stale`, or `unknown`), `/readyz` stays `200 OK` with `"ready": true` and `"degraded": true`. Remaining healthy organizations continue polling and Prometheus/OTLP readers keep serving retained data without triggering orchestrator restart loops.
  - **Fatal local failure (`503 Service Unavailable`)**: returns `503` with `"ready": false` and a bounded `reason` when the service has not started, is shutting down, the scheduler has stopped running, or the local checkpoint store is unavailable.

## Command-line readiness probe

Run the built-in probe with the same configuration file as the running service:

```sh
hcp2otel --healthcheck --config /etc/hcp2otel/config.yaml
```

The probe reads `admin.listen` without resolving credentials or starting the service. Without `--config`, or when the file omits `admin.listen`, it uses the default listener. An unspecified bind address is probed on the corresponding loopback address. The probe sends a direct HTTP `GET /readyz` with a `3s` timeout and does not follow redirects. It exits `0` only for HTTP `200`; connection errors and other responses exit `1`. Invalid flag combinations exit `2`: do not combine `--healthcheck` with `--demo`, `--check-config` or `--version`.

An upstream outage can leave readiness successful while coverage is degraded. Check `/status` for the affected collectors. For Docker Compose, see the [readiness override](deployment.md#container-image-and-docker-compose).

## Operational views

On the HTML page, use the admin endpoint navigation to reach the probes and JSON report. Table regions can receive keyboard focus and scroll horizontally.

The HTML status page and JSON status report expose seven operational views:

1. **Coverage per organization and collector**: effective coverage state (`healthy`, `partial`, `stale`, `denied`, `unavailable`, `unknown`), reported coverage, observation count, and partition generation.
2. **Budget utilization, throttling, and headroom**: per-bucket rolling usage against limits, remaining headroom, utilization percentage, active 429 cooldowns, remaining cooldown time, and waiting request count.
3. **Lag and last success**: elapsed age since the last successful collection, last attempt time, staleness threshold (`3 * interval`), and scheduler job backlog lag. Each scheduler job is named by its organisation's configured `id`, or by the organisation's position in the configuration (for example `org#2`) when no `id` is set, never by its name. The key stays fixed for the life of the process, so learning the ID never resets a job's backoff; the job's partition shows the organisation ID once inventory has learned it.
4. **Stale partitions**: partitions whose last successful snapshot expired past the staleness threshold are highlighted in a dedicated alert section and marked `stale: true`.
5. **Drops, cardinality exclusions, and outbox depth**: cumulative counts of records that will not be sent again, by signal and reason, `hcp2otel.cardinality.excluded` counts by organization and entity type, pending durable outbox records/bytes, and parked batches.
6. **Cursors by age**: durable stream cursors sorted oldest-first by age since `UpdatedAt` and `HighWaterMark`, along with stream class and retention gap indicator.
7. **Export failures**: OTLP export failure and drop counts grouped by signal and bounded failure class, the time of the last failure, plus parked batch counts. The count adds dropped records and log records that stay in the outbox, which count once for each failed delivery. Both come from the [export metrics](observability.md#read-the-request-and-export-metrics). A count that rises while `outbox_records` stays above zero means the receiver is not accepting logs.

## Read-only hardening and privacy boundary

- **Methods**: only `GET` and `HEAD` are permitted. `POST`, `PUT`, `PATCH`, and `DELETE` return `405 Method Not Allowed` with `Allow: GET, HEAD`.
- **HTML escaping and security headers**: the HTML page is rendered with Go `html/template` (never `text/template` or unescaped `template.HTML`), contains zero `<script>`, `<form>`, `<button>`, or `<input>` elements, and sets these headers on every admin response:
  - `Content-Security-Policy: default-src 'none'; style-src 'unsafe-inline'`
  - `X-Content-Type-Options: nosniff`
  - `X-Frame-Options: DENY`
  - `Referrer-Policy: no-referrer`
  - `Cache-Control: no-store`
- **Strict redaction / allowlist**: both HTML and JSON outputs exclude raw upstream/transport error strings (only bounded failure classes such as `transient`, `rate_limited`, `denied`, `unavailable`, `timeout`, `partial_rejection`, or `none` are shown), configuration values, secret paths, tokens, headers, TLS keys, OTLP endpoints, raw cursor continuation tokens, and sensitive run, workspace, token, or user identifiers.

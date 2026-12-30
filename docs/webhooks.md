---
kind: guide
reader: operator
---

# Webhook notifications

`hcp2otel` can optionally accept signed HCP Terraform generic webhook notifications as low-latency polling hints. Polling remains the authoritative source of truth. Webhook ingress is disabled by default and only binds a listener when at least one organisation enables `webhook.enabled: true`.

All examples below are synthetic and use reserved `.invalid` hostnames and placeholder identifiers.

## What webhooks add to polling

Webhooks are optional. Polling finds every run in its scan window and counts each finished run once. Webhooks make `hcp2otel` look sooner, so run and drift changes reach your backend with less delay.

| | Polling only | Polling and webhooks |
| --- | --- | --- |
| Run changes (`runs`) | Read on the next poll, every `1m` by default (`scheduler.runs_interval`) | The run is read as soon as its notification is processed |
| Drift and health checks (`assessments`) | Read on the next scan, every `15m` by default (`scheduler.assessments_interval`) | The notification starts a scan straight away, and that scan reads the notified result first |
| Policy, cost and run details (`policies`, `cost_estimates`, `run_details`, opt-in) | Read after the poll that sees the run change | Read after the notified run is read, so they arrive sooner too |
| Run transition logs | One event for each status that a poll sees. A status that starts and ends between two polls has no event | More of the short-lived statuses are seen. This is not guaranteed, because `hcp2otel` logs the status it reads back, not the one in the notification |
| Runs that start and finish between two polls | Counted as completed, but never shown in `hcp.terraform.run.active` | Can show as active, if a metric export or scrape happens during the run |
| Completed run counts and durations | Complete for runs in the scan window | The same values, sooner |
| Runs created before the scan window, such as one that was already waiting for approval when you first start `hcp2otel` | Can be missed if older than `scheduler.runs_initial_lookback` (`1h` by default) | Read when HCP Terraform sends a notification for them |
| HCP Terraform API requests | The normal polling load | The normal polling load, plus one read for each run notification and one assessment scan for each assessment notification. Several notifications for the same run that arrive close together share a read |
| Network access | Outbound only | Also needs an HTTPS address that HCP Terraform can reach |
| Setup in HCP Terraform | None | A notification configuration for each workspace or project, and a shared secret for each organisation |

Webhooks do not change these things:

- **Other collectors**: inventory, agents, tokens, audit and the others not listed above keep their own intervals.
- **Polling load**: polling continues at the same rate, so webhooks add API requests and do not save any. If you lengthen `scheduler.runs_interval` to save requests, workspaces without a notification configuration are read later too.
- **Export timing**: metrics still leave on the next OTLP export or Prometheus scrape.
- **Coverage**: a workspace without a notification configuration is still polled. New workspaces work without any webhook setup.

### When to enable them

Enable webhooks when a minute of delay on runs, or up to 15 minutes on drift, is too long. Examples are alerting on failed production runs, on runs that wait for approval, or on drift.

Stay with polling when you use the data for trends and capacity, when you cannot accept inbound traffic, or when you do not want to maintain notification configurations. You can enable webhooks later, for some organisations or workspaces only, without losing data.

Run notifications need `collectors.runs`, and assessment notifications need `collectors.assessments`. Both are on by default. If the collector is off, the notification is accepted but `hcp2otel` reads nothing.

### Check that they work

`hcp2otel.webhook.delivery.count` with `outcome="accepted"` rises when notifications arrive, and `hcp2otel.webhook.reconcile.count` with `outcome="ok"` rises when the follow-up reads succeed. See [telemetry](#telemetry) for the other outcomes.

## Security and isolation model

* **Isolated listener**: Webhook ingress runs on its own HTTP/HTTPS listener (`webhook.listen`, default `127.0.0.1:8081`) with a dedicated request handler. It does not share a mux with the Prometheus scrape listener (`prometheus.listen`) or the private admin listener (`admin.listen`, serving `/healthz`, `/readyz`, and `/status`). See the [listener configuration rules](operator-guide.md#configuration-and-validated-examples).
* **TLS termination**: Terminate public HTTPS TLS (TLS 1.2 or higher) at a trusted reverse proxy or ingress controller forwarding to `webhook.listen`, or enable TLS 1.2+ directly on the webhook server with PEM certificate and key files when embedding `internal/terraform/webhooks`.
* **Per-source HMAC-SHA512 verification**: Every organisation has its own isolated path (default `/webhooks/terraform/<org>`) and its own HMAC-SHA512 shared secret (`secret_env` or `secret_file`, never both). `hcp2otel` verifies `X-TFE-Notification-Signature` over the exact raw request bytes in constant time (`hmac.Equal`) before decoding JSON. Secrets are never shared across sources unless explicitly configured.
* **Bounded admission**: Only `POST` requests are accepted. Request bodies are bounded with `http.MaxBytesReader` (default 64 KiB; oversized payloads receive `413 Request Entity Too Large` without full buffering). In-flight handlers, HTTP timeouts, replay caches, and coalescing queues all have hard caps.
* **Strict field allowlist and redaction**: Only `payload_version`, `run_id`, `workspace_id`, `organization_name`, `notifications[].trigger`, `notifications[].run_status`, `notifications[].run_updated_at` (and `details.id` for v2 assessment triggers) are extracted. Free-text messages (`message`, `run_message`), URLs (`run_url`), actor fields (`run_created_by`, `run_updated_by`), raw secrets, signatures, and arbitrary payload fields are discarded and never appear in HTTP responses, metrics, logs, or errors.

## Configure `hcp2otel`

Enable webhooks per organisation and supply a distinct secret for each source via an environment variable or a mounted secret file:

```yaml
terraform:
  organizations:
    - name: example-org
      token_file: /run/secrets/example-api-token
      webhook:
        enabled: true
        path: /webhooks/terraform/example-org
        secret_file: /run/secrets/example-webhook-secret
    - name: sandbox-org
      token_env: SANDBOX_API_TOKEN
      webhook:
        enabled: true
        path: /webhooks/terraform/sandbox-org
        secret_env: SANDBOX_WEBHOOK_SECRET

webhook:
  listen: 127.0.0.1:8081
```

Validate the configuration offline before restarting:

```sh
hcp2otel --config /etc/hcp2otel/config.yaml --check-config
```

`--check-config` rejects duplicate webhook paths, missing secrets, dual `secret_env`/`secret_file` definitions, and listener conflicts with `admin.listen` or `prometheus.listen`.

## Manual registration in HCP Terraform

`hcp2otel` is strictly read-only against the HCP Terraform API and never creates or modifies notification configurations automatically. Register each generic notification manually in HCP Terraform:

### Workspace notification configuration

1. Generate a high-entropy shared secret (at least 32 random bytes) dedicated to this organisation and store it in your secret manager (mounted to `secret_file` or injected into `secret_env`).
2. Start or restart `hcp2otel` with the matching `webhook` configuration and expose only the configured webhook path over HTTPS (TLS 1.2+) through your ingress proxy.
3. In HCP Terraform, open the target workspace and navigate to **Settings -> Notifications -> Create a Notification**.
4. Select **Webhook** (API destination type `generic`).
5. Fill in:
   * **Name**: `hcp2otel-run-events` (or your naming convention)
   * **Webhook URL**: `https://webhooks.example.invalid/webhooks/terraform/example-org`
   * **Token**: the shared secret configured for `example-org`
6. Select the triggers to forward:
   * Run lifecycle hints: `run:created`, `run:planning`, `run:needs_attention`, `run:applying`, `run:completed`, `run:errored`
   * Optional health assessment hints: `assessment:drifted`, `assessment:failed`, `assessment:check_failure`
7. Save the notification configuration. HCP Terraform immediately sends a signed `verification` POST request with `X-TFE-Notification-Signature`. `hcp2otel` validates the signature first and replies `200 OK` (`{"status":"verified"}`) without making any upstream API call. Unsigned or badly signed verification requests receive `401 Unauthorized`.

### Project notification configuration

Project-level notification configurations (available on plans that support project notifications) follow the same steps under **Project -> Settings -> Notifications**:

1. Use the same organisation-scoped HTTPS webhook URL (`https://webhooks.example.invalid/webhooks/terraform/example-org`) and secret token.
2. Subscribe to the desired run or assessment triggers and verify delivery succeeds (`200 OK`).

Keep separate notification configurations and secrets for separate HCP Terraform organisations. A payload whose `organization_name` does not match the configured organisation for that endpoint path is rejected with `403 Forbidden`.

## Secret rotation

`hcp2otel` resolves webhook secrets once at startup (restart to rotate credentials):

1. Create a new secret value and update the secret file or environment source used by `hcp2otel`.
2. Update the **Token** field on the HCP Terraform notification configuration (or create a second configuration and delete the old one after switchover).
3. Restart `hcp2otel` so it loads the new secret.
4. Trigger a verification request in HCP Terraform and confirm `200 OK`.

Any notifications dropped or rejected during the brief cutover window are repaired automatically by normal polling.

## Replay suppression, ordering, and burst coalescing

* **Replay suppression**: Verified deliveries are fingerprinted by source and allowlisted transition tuple (`run_id`, `workspace_id`, `trigger`, `run_status`, `run_updated_at`) inside a bounded LRU cache with TTL expiry (default 4,096 entries, 15m TTL). Duplicate retries return `200 OK` (`{"status":"duplicate"}`) without triggering redundant upstream API calls.
* **Out-of-order deliveries**: A bounded per-entity ordering cache tracks the newest `run_updated_at` seen per `(source, entity)`. Strictly older late-arriving deliveries return `200 OK` (`{"status":"stale"}`) without regressing state. Even after a process restart, reconciliation fetches authoritative state directly from HCP Terraform and never trusts claims in the webhook body.
* **Burst coalescing**: Accepted hints enter a bounded coalescing queue (default 256 entries, 2 workers). Multiple rapid deliveries for the same `(source, run_id)` or `(source, workspace_id)` collapse into a single pending reconciliation (or at most one follow-up if already in flight). All follow-up HCP API reads run asynchronously and share the organisation's rolling rate budget; HTTP responses never block on HCP API calls.

## Polling repairs lost notifications

Webhook deliveries are advisory hints only:

* Webhook-triggered reconciliations (`ReconcileRun` and `ReconcileWorkspace`) share the same transactional checkpoint store and deduplication state as scheduled polling.
* Webhook hints **never** advance the organisation run creation high-water mark (`HighWaterMark`).
* If webhooks are delayed, dropped by the network, dropped due to queue saturation, or disabled during maintenance, scheduled polling discovers every missed run and transition on subsequent ticks, counts every terminal outcome exactly once, and publishes identical snapshot state with zero data loss and zero double-counting.

## Telemetry

All webhook metrics use strictly bounded enumeration dimensions (zero run IDs, organisation names, URLs, or error text):

| OTLP metric | Type | Scopes | Dimensions |
| --- | --- | --- | --- |
| `hcp2otel.webhook.delivery.count` | counter (`{delivery}`) | `global`, `organization` | `outcome` (`accepted`, `verified`, `rejected`, `replayed`, `coalesced`, `dropped`, `unknown`), `reason` (bounded enum) |
| `hcp2otel.webhook.reconcile.count` | counter (`{reconcile}`) | `organization` | `hint_kind` (`run`, `workspace`, `assessment`, `unknown`), `outcome` (`ok`, `error`, `skipped`, `unknown`) |

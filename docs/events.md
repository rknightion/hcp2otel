---
kind: reference
reader: contributor
---

# Audit, capacity, notifications and token expiry

These are documentary contracts. No live organisation was queried. Paths below use GET under `/api/v2` unless stated otherwise. The [go-tfe OpenAPI definition](https://github.com/hashicorp/go-tfe/blob/52de2ac93fd064ab69d9a6a2ef19c73051a254a4/v2/openapi/spec.json) includes `showOrganizationAuditTrail`, `listAgentPools`, `listAgents`, `listTeamTokensForAnOrganization` and `listMetricsTokens`. The separate Prometheus feed and incoming notification payloads need their own fixtures.

The [general API limit](https://developer.hashicorp.com/terraform/cloud-docs/api-docs#rate-limits) is 30 requests per second per user for most endpoints. Share the budget across collectors, respect 429 responses and allow for lower limits. The request counts below assume default page sizes, a stable result set and no retries. Allow at least one call for each list even when empty. Only audit has a documented history window among these reads.

## Audit

[Audit trails](https://developer.hashicorp.com/terraform/cloud-docs/api-docs/audit-trails) cover Standard and Premium. Use a separate audit trail token per organisation. The token selects the organisation. An organisation token also works, while team and user tokens cannot read the feed. A user token gets no error: live, `GET /organization/audit-trail` answered `200` with an empty `data` array and `total_count: 0` on an organisation entitled to audit logging. With the wrong token the `audit` collector therefore looks healthy and exports no events, so check that `audit_token` is an audit trail or organisation token.

`/organization/audit-trail` keeps 14 days. The [generated client](https://github.com/hashicorp/go-tfe/blob/52de2ac93fd064ab69d9a6a2ef19c73051a254a4/v2/api/organization/audit_trail_request_builder.go) accepts UTC `since`, `page[number]` and `page[size]`. The response has its own `data` array and `pagination.next_page`. At 1,000 events per page, 2,501 events take three calls.

The API describes `since` as exclusive. Keep it fixed while walking pages. Overlap the next read and deduplicate by event ID per organisation. Persist a timestamp and recent IDs only after the whole interval has been accepted for delivery. A crash can replay events. Test equal timestamps across pages, a failed second page, late arrivals and a checkpoint older than retention. Report an irrecoverable gap explicitly. Verify ordering and delay live. Keep actor details, IP addresses and arbitrary payloads out of default exports.

## Agent capacity

[List pools and agents](https://developer.hashicorp.com/terraform/cloud-docs/api-docs/agents) using `/organizations/{name}/agent-pools` then `/agent-pools/{id}/agents`. Both default to 20 items per numbered page. For 50 pools with 25 agents each, budget 3 + 50 × 2 = 103 calls. Count agents by pool and status. Use `last-ping-at` for freshness. A 404 can mean insufficient access, so an unreadable pool must not count as empty.

[Agent allowances](https://developer.hashicorp.com/terraform/cloud-docs/agents) depend on the plan. Confirm minimum edition and read permissions with a scoped team identity. [Agent registration tokens](https://developer.hashicorp.com/terraform/cloud-docs/users-teams-organizations/api-tokens) cannot call the general API. Avoid token relationships. Busy agents alone do not establish queue pressure or licensed capacity.

## Team token expiry

[Team tokens](https://developer.hashicorp.com/terraform/cloud-docs/api-docs/team-tokens) expose metadata via `/organizations/{name}/team-tokens`. A thousand tokens take 50 numbered pages at 20 per page. Use `expired-at` in UTC and keep unknown expiry distinct from confirmed `no_expiration`. Test expired, exactly seven days remaining, missing dates and duplicate pages. Count by expiry band without token IDs, names or secret values.

The [access matrix](https://developer.hashicorp.com/terraform/cloud-docs/users-teams-organizations/api-tokens#access-levels) grants organisation tokens team token management and allows explicit grants to team and user identities. Verify minimum list rights, visibility and edition before claiming complete coverage. Avoid granting management rights automatically. This endpoint cannot establish expiry for all other credential types.

## What the metrics service provides

[Organisation metrics](https://developer.hashicorp.com/terraform/cloud-docs/users-teams-organizations/organizations/metrics) are available on Standard and Premium. One HTTPS GET to `api.cloud.hashicorp.com/telemetry/hcpt/{organisation-id}/metrics` with a metrics service bearer token returns Prometheus samples. Collection stops without a valid token. The guide gives update intervals but no dedicated rate or historical query contract.

Agent status by pool, run phase and terminal counters, concurrent runs, workspace resources and VCS traffic update every minute. Current run status, project count, stack billable resources and team token **age** buckets update hourly. Age cannot predict expiry. Treat this as a potential low-cost source for overlapping signals. Pick one source per signal to avoid double counting. The exporter's own Prometheus endpoint can serve API-derived metrics independently.

[Metrics token administration](https://developer.hashicorp.com/terraform/cloud-docs/api-docs/metrics-service-tokens) uses `/organizations/{name}/metrics-tokens`. Its list example shows creation time, name and token identifier. It gives no reliable expiry field or paging contract. Access requires an owner, owners team token or organisation token. Scraping metrics needs none of those administrative calls.

## Generic notifications

[Notification configurations](https://developer.hashicorp.com/terraform/cloud-docs/api-docs/notification-configurations) require workspace or project admin access at the corresponding scope, or team management rights for team settings. Operators configure the sender separately. The receiver needs only the shared secret. Check the hex HMAC-SHA512 over the original request bytes against `X-TFE-Notification-Signature` in constant time before decoding. Test verification requests, modified bodies, missing signatures, redeliveries and out-of-order events.

Push delivery has no list pages or regular API cost. Charge any follow-up reads to the shared budget. Verify tier, supported triggers and retry behaviour per scope. Assume no replay guarantee and reconcile with polling.

## Existing approaches

[TFBI's workspace collector](https://github.com/nicolaka/TFBI/blob/main/internal/collector/workspaces.go) pages through workspaces in parallel and includes run IDs and descriptions in Prometheus labels. Use its bulk read pattern with bounded concurrency. Keep those dimensions off metrics. [Grove's audit connector](https://github.com/hashicorp-forge/grove/blob/main/grove/connectors/tfc/audit_trails.py) follows pages from a timestamp pointer and starts a week back on first use. Its reverse chronological assumption needs live proof. Both patterns can inform a single exporter without adopting either runtime.

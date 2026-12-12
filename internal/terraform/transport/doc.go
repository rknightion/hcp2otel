// Package transport implements read-only, origin-bound, auth-scoped HTTP
// clients for HCP Terraform and Terraform Enterprise surfaces.
//
// Design and security invariants:
//
//   - Narrow stdlib clients over net/http: avoids hidden retry loops in
//     go-tfe/go-retryablehttp so every HTTP attempt (including pagination pages,
//     retries, redirects and transport errors) passes through BudgetHook before
//     sending and RequestObserver after completion. Callers that need to adapt
//     go-tfe or another http.Client can wrap NewReadOnlyRoundTripper directly to
//     preserve the same read-only, origin and credential guards.
//   - Read-only enforcement: only HTTP GET requests to explicitly allowlisted
//     metadata paths for the client's AuthScope are permitted. Non-GET methods
//     and unapproved or secret-bearing paths (such as variables, outputs, logs,
//     downloads and admin endpoints) are rejected before hitting the wire.
//   - Strict auth scope and token isolation: Core JSON:API & Explorer (Client),
//     Audit Trail (AuditClient) and HCP Native Metrics (NativeMetricsClient)
//     are distinct Go types bound to one origin and one config.Secret each.
//     Credentials are never sent to another origin and are scrubbed from errors
//     and formatted values.
//   - No automatic redirects: HTTP 3xx responses are never followed so
//     Authorization headers cannot leak across origins.
//   - Bounded reads and cycle-safe same-origin pagination: response bodies are
//     capped with io.LimitReader, Content-Type and JSON envelopes are validated,
//     links.next must match the bound origin and initial path, visited URLs and
//     page numbers are tracked to break cycles, and total pages are capped.
//   - Typed error classification: outcomes are classified into ClassDenied
//     (401/403), ClassHidden / ClassAbsent (404, with MayBeHidden and AsHidden
//     helpers reflecting HCP Terraform's 404 hiding semantics), ClassRateLimited
//     (429 with clock-aware Retry-After and X-RateLimit-Reset parsing),
//     ClassTransient (5xx, connection resets, per-request timeouts),
//     ClassMalformed (redirects, bad payloads, oversized bodies, cycles,
//     cross-origin links) and ClassCanceled (caller context cancellation).
package transport

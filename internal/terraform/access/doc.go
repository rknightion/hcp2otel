// Package access collects HCP Terraform teams, team memberships, safe
// access grants, and team authentication token expiry windows into telemetry
// observations and snapshot partitions.
//
// The collector is opt-in per organization via [config.OrganizationCollectorsConfig.Tokens]
// and schedules on [scheduler.ClassStandard] with a default 1h polling interval.
//
// # Visibility by credential scope
//
// Upstream visibility depends on the privileges of the configured Terraform API
// bearer token:
//
//   - Organization owner or organization token: sees all teams (including secret
//     teams), team membership headcounts, organization-access grants, and all
//     team authentication tokens via GET /api/v2/organizations/{organization_name}/team-tokens.
//   - Scoped user or team token: sees organization-visible teams and secret teams
//     to which the principal belongs, and only the team tokens permitted by the
//     credential's access grants. If /organizations/{organization_name}/teams or
//     /organizations/{organization_name}/team-tokens returns 403/404 while the
//     other remains accessible, the collector publishes CoveragePartial and never
//     fabricates zero counts for the denied surface.
//   - Read-only or unprivileged token denied on both endpoints: records
//     CoverageDenied without fabricating counts and suspends until the next
//     capability recheck.
//   - Non-team credentials: user personal tokens, agent pool tokens, and
//     organization tokens are outside this collector's scope.
//
// # Organization membership and run task posture
//
// Every scan also reads two cheap organization-level surfaces without extra
// opt-in. GET /organizations/{organization_name}/organization-memberships is
// requested once with page[size]=1 and only meta.status-counts is used; the
// returned member is never decoded and include=user is never sent. GET
// /organizations/{organization_name}/tasks is parsed for enabled and the
// global configuration (enabled, enforcement-level) only. A 403 or 404 on
// either read gives CoveragePartial and omits that read's metric, never zero.
//
// # Privacy and expiry rules
//
// Token expiry bands (expired, 0-7d, 7-30d, later, none, unknown) are
// computed strictly from expired-at against the injected UTC clock and never
// inferred from token age (created-at or last-used-at). Revoked tokens
// (revoked == true or non-empty revoked-at) are excluded from active expiry
// bands and counted separately. Token values, token IDs, token descriptions or
// names, team names, team IDs, user IDs, usernames, and email addresses are
// never emitted in metrics, attributes, summaries, or errors.
package access

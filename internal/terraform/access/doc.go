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
//     teams), team membership headcounts, organization-access grants, and
//     authentication tokens across all teams.
//   - Scoped user or team token: sees organization-visible teams and secret teams
//     to which the principal belongs. Per-team token reads
//     (GET /api/v2/teams/{team_id}/authentication-tokens) succeed only for teams
//     where the credential holds token access; denied or hidden teams (403/404)
//     publish CoveragePartial and never fabricate zero tokens for those teams.
//   - Read-only token without token access: may still see team metadata and
//     membership counts while all per-team token endpoints return 403/404,
//     publishing CoverageDenied without fabricating token counts. When the teams
//     list itself returns 403/404, the partition records CoverageDenied and
//     suspends until the next capability recheck.
//   - Non-team credentials: user personal tokens, agent pool tokens, and
//     organization tokens are outside this collector's scope.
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

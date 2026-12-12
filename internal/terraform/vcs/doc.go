// Package vcs implements a read-only, organization-scoped HCP Terraform VCS
// health collector covering VCS events, OAuth clients, and GitHub App
// installations.
//
// It strictly allowlists bounded metadata (event level and bounded suggested
// action category, OAuth service provider, organization-scoped flag, affected
// workspace count, GitHub App installation type and connected/disconnected/
// suspended status) and discards free-text messages, URLs, credentials, RSA
// public keys, tokens, emails, client names, and installation IDs.
//
// All instruments are scoped to telemetry.ScopeOrganization and scheduled on
// scheduler.ClassStandard with a default 15m polling interval. HTTP 403 and
// 404 responses degrade cleanly to partial, denied, or unavailable coverage
// without fabricating zero counts.
package vcs

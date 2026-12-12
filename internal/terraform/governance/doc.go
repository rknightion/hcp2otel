// Package governance implements an opt-in HCP Terraform workspace governance
// and integration health collector.
//
// It reports bounded telemetry for execution and auto-apply settings, data
// retention policy modes, health assessment settings, VCS connection health,
// run-trigger counts, variable-set attachment counts, and opt-in organization
// recovery, workspace transfer, and HYOK status metadata using safe fields
// only.
//
// Endpoints exposing variable values (/vars), notification delivery secrets
// (/notification-configurations), OAuth/SSH credentials, encrypted DEKs, OIDC
// configurations, or configuration/state payload downloads are explicitly
// rejected before any HTTP call.
package governance

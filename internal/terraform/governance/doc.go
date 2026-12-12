// Package governance implements an opt-in HCP Terraform workspace governance
// and integration health collector.
//
// It reports bounded telemetry for execution and auto-apply settings, data
// retention policy modes, health assessment settings, VCS connection health,
// run-trigger counts, and variable-set attachment counts using safe metadata
// only.
//
// Endpoints exposing variable values (/vars), notification delivery secrets
// (/notification-configurations), OAuth/SSH credentials, or configuration/state
// payload downloads are explicitly rejected before any HTTP call.
package governance

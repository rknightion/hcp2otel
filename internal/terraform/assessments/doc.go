// Package assessments collects HCP Terraform workspace health and drift
// assessment coverage into telemetry observations, immutable per-organization
// snapshots, and optional drift and health transition events.
//
// It joins visible workspaces from an [inventory.Provider] with bounded
// per-tick reads of current assessment results so disabled health, missing
// permissions, failed assessments, failed checks, overdue assessments, and never-assessed
// workspaces can never masquerade as clean.
package assessments

// Package stacks collects HCP Terraform Stacks metadata, deployment health,
// optional deployment/approval run summaries, failed deployment steps, latest
// deployment age, and available resource totals into bounded-cardinality
// telemetry observations without reading or emitting diagnostics text, output
// values, plan details, branch/deployment names, or state content.
package stacks

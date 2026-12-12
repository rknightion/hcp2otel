// Package policy implements the HCP Terraform policy checks, policy
// evaluations, policy sets, and run-task stages/results collector.
//
// It implements runs.ChangeObserver to follow approved run-scoped policy and
// task relations once per change, polls organization policy-set metadata on
// scheduled ticks, deduplicates repeated or shared stages/evaluations by ID,
// enforces strict per-tick fetch caps, and excludes policy source bodies,
// messages, override comments, and callback URLs from decoded structs, metrics,
// logs, and errors.
package policy

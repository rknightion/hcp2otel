// Package agents collects HCP Terraform agent pools, agent statuses, last
// contact freshness, and joined workspace queued work.
//
// Each agent is deduplicated once per organization, unreadable pools (403/404)
// degrade coverage to partial without fabricating zero counts, empty readable
// pools publish explicit zeros, unknown plan concurrency limits remain distinct
// from observed online idle capacity, and shared pools join multiple workspaces
// without multiplying agent counts.
package agents

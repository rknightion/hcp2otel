// Package scheduler provides product-generic fair polling, bounded worker
// pools with reserved high-priority capacity, and rolling API request budgets.
//
// The package intentionally excludes product-specific API types so HCP
// Terraform, Vault, Packer, Vagrant and Boundary sources can share one
// scheduler and budget implementation through narrow adapter interfaces.
package scheduler

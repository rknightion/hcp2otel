// Package telemetry defines the product-generic metric catalogue, typed
// observations, resource identity, bounded dimension rules, Prometheus naming
// translations, stable entity cardinality admission, series budget accounting
// and metric reference rendering shared across collectors and exporters.
//
// Product-specific API types, permissions and joins live under product
// adapters such as internal/terraform. Generic observations do not require a
// Terraform workspace so future HCP sources (Vault, Packer, Vagrant, Boundary)
// can register their own instruments against the same contract.
package telemetry

// Package app composes the hcp2otel runtime service: transactional checkpoint
// storage, immutable snapshot store, shared rolling rate-limit budget, bounded
// collector scheduler, OTLP metrics/logs/traces pipeline, Prometheus scrape
// listener, private admin health/readiness/status listener, and offline demo
// harness.
package app

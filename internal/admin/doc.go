// Package admin serves the private, read-only operational status page and
// health/readiness endpoints for hcp2otel.
//
// Every HTTP endpoint only permits GET and HEAD, enforces strict Content-Security-Policy
// and framing headers, escapes all rendered HTML via html/template, reads only
// local in-memory and checkpoint state (never triggering live HCP API calls),
// and strictly excludes raw error strings, config values, credentials, OTLP
// endpoints, raw cursor tokens, and sensitive entity identifiers.
package admin

// Package audit streams sanitised HCP Terraform organisation audit trail events
// over OTLP logs with crash-safe restart recovery.
//
// The audit collector is strictly isolated from the core Terraform JSON:API
// client: it accepts only a dedicated [transport.AuditClient] bound to
// [transport.AuthScopeAudit] and reads /api/v2/organization/audit-trail using
// the separate audit trail JSON envelope and an exclusive UTC since cursor.
//
// Every audit record passes through a strict field allowlist before durable
// persistence in [checkpoint.Store] and again before OTLP export. Credentials,
// emails, IP addresses, request metadata, raw payloads, descriptions, and
// resource.meta free text are dropped at parse time; actor IDs are excluded by
// default and included only when explicitly opted in per organisation.
//
// Polling and persistence are decoupled from OTLP log delivery via the durable
// transactional outbox. High-water marks advance only after every page of the
// overlapping interval completes and commits atomically with deduplication IDs
// and allowlisted outbox entries. When a stalled sink fills the bounded outbox,
// polling pauses cleanly without advancing the cursor or losing events; partial
// OTLP rejections park the affected batch for operator inspection so healthy
// events continue draining.
package audit

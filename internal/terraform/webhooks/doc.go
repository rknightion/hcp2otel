// Package webhooks implements optional, isolated HTTPS webhook ingress for HCP
// Terraform generic notifications.
//
// Webhook deliveries are treated strictly as untrusted advisory polling hints:
//
//   - The ingress server binds its own isolated listener and HTTP handler,
//     completely separate from Prometheus /metrics and private admin endpoints.
//   - Request bodies are bounded with http.MaxBytesReader before buffering.
//   - Every delivery (including HCP Terraform's verification handshake) is
//     authenticated per source via constant-time HMAC-SHA512 verification of
//     X-TFE-Notification-Signature over the exact raw request bytes BEFORE any
//     JSON decoding takes place.
//   - Only strictly allowlisted metadata fields are extracted; free-text
//     messages, URLs, actor details, raw secrets, and signatures are discarded
//     and never emitted in HTTP responses, metrics, logs, or errors.
//   - Bounded replay suppression, out-of-order timestamp suppression, and
//     coalescing hint queues prevent duplicate deliveries and bursts from
//     amplifying upstream API traffic.
//   - Reconciliation runs asynchronously under the shared HCP API rate budget
//     and never advances polling high-water marks; periodic polling remains the
//     authoritative source of truth and repairs lost notifications cleanly.
package webhooks

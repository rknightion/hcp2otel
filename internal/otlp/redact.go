package otlp

import (
	"fmt"
	"net"
	"net/url"
	"regexp"
	"strings"
	"time"
	"unicode"

	"go.opentelemetry.io/otel/attribute"

	"github.com/rknightion/hcp2otel/internal/telemetry"
)

const (
	maxLogAttrValueLen = 256
	maxLogBodyLen      = 1024
)

var (
	reURLCreds   = regexp.MustCompile(`(?i)([a-z][a-z0-9+.-]*://)([^\s/@]+)@`)
	reURLQuery   = regexp.MustCompile(`(?i)([a-z][a-z0-9+.-]*://[^\s?#]+)\?[^\s#]+`)
	reAuthScheme = regexp.MustCompile(`(?i)\b(bearer|basic|token)\s+[A-Za-z0-9._~+/=-]{6,}`)
	reHCPToken   = regexp.MustCompile(`\batlasv1\.[A-Za-z0-9._-]{8,}`)
	rePrefToken  = regexp.MustCompile(`\b(?:ghp|gho|ghu|ghs|glpat|xoxb|xoxp|tok|tfe)-[A-Za-z0-9._-]{8,}|\bAKIA[0-9A-Z]{16}\b`)
	reEmail      = regexp.MustCompile(`[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}`)
	reIPv4       = regexp.MustCompile(`\b(?:(?:25[0-5]|2[0-4]\d|1?\d\d?)\.){3}(?:25[0-5]|2[0-4]\d|1?\d\d?)\b`)
	reIPv6Cand   = regexp.MustCompile(`[0-9A-Fa-f:]*:[0-9A-Fa-f:]*:[0-9A-Fa-f:]*`)
)

// forbiddenTelemetryKeys covers keys that must never appear on exported logs or
// traces (credentials, PII, raw payloads, Terraform state/plan/variables/outputs,
// console logs, and network IP addresses).
var forbiddenTelemetryKeys = map[string]struct{}{
	"actor":                             {},
	"actor_id":                          {},
	"actor_name":                        {},
	"user_id":                           {},
	"username":                          {},
	"email":                             {},
	"user_email":                        {},
	"ip":                                {},
	"ip_address":                        {},
	"client_address":                    {},
	"client_ip":                         {},
	"remote_addr":                       {},
	"remote_ip":                         {},
	"source_ip":                         {},
	"x_forwarded_for":                   {},
	"network_peer_address":              {},
	"http_client_ip":                    {},
	"token":                             {},
	"token_id":                          {},
	"token_name":                        {},
	"access_token":                      {},
	"refresh_token":                     {},
	"id_token":                          {},
	"secret":                            {},
	"client_secret":                     {},
	"signing_secret":                    {},
	"webhook_secret":                    {},
	"password":                          {},
	"passwd":                            {},
	"passphrase":                        {},
	"authorization":                     {},
	"http_request_header_authorization": {},
	"cookie":                            {},
	"set_cookie":                        {},
	"http_request_header_cookie":        {},
	"http_response_header_set_cookie":   {},
	"credential":                        {},
	"credentials":                       {},
	"api_key":                           {},
	"x_api_key":                         {},
	"private_key":                       {},
	"jwt":                               {},
	"session":                           {},
	"session_id":                        {},
	"hmac":                              {},
	"x_tfe_notification_signature":      {},
	"payload":                           {},
	"raw":                               {},
	"raw_payload":                       {},
	"body":                              {},
	"request_body":                      {},
	"response_body":                     {},
	"http_request_body":                 {},
	"http_response_body":                {},
	"state":                             {},
	"state_content":                     {},
	"terraform_state":                   {},
	"tfstate":                           {},
	"plan":                              {},
	"plan_output":                       {},
	"terraform_plan":                    {},
	"tfplan":                            {},
	"variable":                          {},
	"variables":                         {},
	"variable_value":                    {},
	"env_vars":                          {},
	"environment_variables":             {},
	"output":                            {},
	"outputs":                           {},
	"console_log":                       {},
	"console_logs":                      {},
	"ssn":                               {},
	"phone":                             {},
}

var forbiddenTelemetrySuffixes = []string{
	"_actor_id",
	"_user_id",
	"_email",
	"_ip",
	"_ip_address",
	"_token",
	"_token_id",
	"_token_name",
	"_secret",
	"_password",
	"_passwd",
	"_passphrase",
	"_authorization",
	"_cookie",
	"_credential",
	"_credentials",
	"_api_key",
	"_private_key",
	"_secret_key",
	"_access_key",
	"_signing_key",
	"_client_key",
	"_encryption_key",
	"_jwt",
	"_session",
	"_payload",
	"_request_body",
	"_response_body",
	"_state",
	"_state_content",
	"_plan",
	"_plan_output",
	"_variable",
	"_variables",
	"_output",
	"_outputs",
	"_console_log",
	"_console_logs",
}

var forbiddenTelemetryPrefixes = []string{
	"secret_",
	"token_",
	"password_",
	"passwd_",
	"passphrase_",
	"private_key_",
	"credential_",
	"credentials_",
	"authorization_",
	"cookie_",
	"raw_payload_",
	"raw_",
}

func normalizeTelemetryKey(key string) string {
	r := strings.NewReplacer(".", "_", "-", "_")
	return strings.ToLower(strings.TrimSpace(r.Replace(key)))
}

func isForbiddenTelemetryKey(key string) bool {
	norm := normalizeTelemetryKey(key)
	if norm == "" {
		return true
	}
	if _, ok := forbiddenTelemetryKeys[norm]; ok {
		return true
	}
	for _, prefix := range forbiddenTelemetryPrefixes {
		if strings.HasPrefix(norm, prefix) {
			return true
		}
	}
	for _, suffix := range forbiddenTelemetrySuffixes {
		if strings.HasSuffix(norm, suffix) {
			return true
		}
	}
	return false
}

func isReservedLogKey(key string) bool {
	switch strings.ToLower(strings.TrimSpace(key)) {
	case telemetry.AttrEventID, "event_id",
		telemetry.AttrOrganizationID, "organization_id",
		telemetry.AttrProjectID, "project_id",
		telemetry.AttrWorkspaceID, "workspace_id",
		telemetry.AttrOutcome,
		telemetry.AttrAction,
		telemetry.AttrActorID:
		return true
	default:
		return false
	}
}

// ScrubSensitiveText removes URL userinfo credentials, authorization headers,
// bearer/API tokens, email addresses, IPv4 addresses, and control characters
// from free-text strings.
func ScrubSensitiveText(raw string) string {
	if raw == "" {
		return ""
	}
	s := reURLCreds.ReplaceAllString(raw, `${1}[REDACTED]@`)
	s = reURLQuery.ReplaceAllString(s, `${1}?[REDACTED]`)
	s = reAuthScheme.ReplaceAllString(s, `${1} [REDACTED]`)
	s = reHCPToken.ReplaceAllString(s, `[REDACTED_TOKEN]`)
	s = rePrefToken.ReplaceAllString(s, `[REDACTED_TOKEN]`)
	s = reEmail.ReplaceAllString(s, `[REDACTED_EMAIL]`)
	s = reIPv4.ReplaceAllString(s, `[REDACTED_IP]`)
	s = reIPv6Cand.ReplaceAllStringFunc(s, func(cand string) string {
		if ip := net.ParseIP(cand); ip != nil && ip.To4() == nil {
			return `[REDACTED_IP]`
		}
		return cand
	})
	return stripControlChars(s)
}

func stripControlChars(s string) string {
	return strings.Map(func(r rune) rune {
		if r == '\n' || r == '\r' || r == '\t' {
			return ' '
		}
		if unicode.IsControl(r) {
			return -1
		}
		return r
	}, s)
}

func truncateString(s string, maxLen int) string {
	if maxLen <= 0 || len(s) <= maxLen {
		return s
	}
	// Walk back from maxLen to avoid splitting a multi-byte UTF-8 rune.
	cut := maxLen
	for cut > 0 && (s[cut]&0xc0) == 0x80 {
		cut--
	}
	return s[:cut]
}

// SanitizeErrorMessage scrubs sensitive patterns from collector or transport
// error messages before surfacing them to callers or telemetry.
func SanitizeErrorMessage(msg string) string {
	s := strings.TrimSpace(ScrubSensitiveText(msg))
	return truncateString(s, maxLogAttrValueLen)
}

// SanitizeLogEvent validates required structural fields and strips or scrubs
// any forbidden keys, disallowed actor IDs, secrets, credentials, emails, IPs,
// or raw payloads before OTLP serialization.
func SanitizeLogEvent(ev LogEvent, fallbackTime time.Time) (LogEvent, error) {
	if err := telemetry.ValidateSafeValue(ev.EventID); err != nil {
		return LogEvent{}, fmt.Errorf("%w: event_id: %w", ErrInvalidEvent, err)
	}
	if err := telemetry.ValidateSafeValue(ev.EventName); err != nil {
		return LogEvent{}, fmt.Errorf("%w: event_name: %w", ErrInvalidEvent, err)
	}
	if err := telemetry.ValidateSafeValue(ev.OrganizationID); err != nil {
		return LogEvent{}, fmt.Errorf("%w: organization_id: %w", ErrInvalidEvent, err)
	}
	if ev.ProjectID != "" {
		if err := telemetry.ValidateSafeValue(ev.ProjectID); err != nil {
			return LogEvent{}, fmt.Errorf("%w: project_id: %w", ErrInvalidEvent, err)
		}
	}
	if ev.WorkspaceID != "" {
		if err := telemetry.ValidateSafeValue(ev.WorkspaceID); err != nil {
			return LogEvent{}, fmt.Errorf("%w: workspace_id: %w", ErrInvalidEvent, err)
		}
	}

	out := LogEvent{
		EventID:        ev.EventID,
		EventName:      ev.EventName,
		OrganizationID: ev.OrganizationID,
		ProjectID:      ev.ProjectID,
		WorkspaceID:    ev.WorkspaceID,
		Outcome:        truncateString(strings.TrimSpace(ScrubSensitiveText(ev.Outcome)), maxLogAttrValueLen),
		Action:         truncateString(strings.TrimSpace(ScrubSensitiveText(ev.Action)), maxLogAttrValueLen),
		AllowActorIDs:  ev.AllowActorIDs,
		Severity:       ev.Severity,
		Body:           truncateString(strings.TrimSpace(ScrubSensitiveText(ev.Body)), maxLogBodyLen),
	}
	if !ev.SourceTime.IsZero() {
		out.SourceTime = ev.SourceTime.UTC()
	}
	if !ev.ObservedTime.IsZero() {
		out.ObservedTime = ev.ObservedTime.UTC()
	} else if !fallbackTime.IsZero() {
		out.ObservedTime = fallbackTime.UTC()
	}

	if ev.AllowActorIDs && strings.TrimSpace(ev.ActorID) != "" {
		cleanedActor := truncateString(strings.TrimSpace(ScrubSensitiveText(ev.ActorID)), maxLogAttrValueLen)
		if cleanedActor != "" {
			out.ActorID = cleanedActor
		}
	}

	if len(ev.Attributes) > 0 {
		sanitized := make(map[string]string, len(ev.Attributes))
		for k, v := range ev.Attributes {
			cleanKey := strings.TrimSpace(stripControlChars(k))
			if cleanKey == "" || isReservedLogKey(cleanKey) || isForbiddenTelemetryKey(cleanKey) {
				continue
			}
			cleanVal := truncateString(strings.TrimSpace(ScrubSensitiveText(v)), maxLogAttrValueLen)
			if cleanVal == "" {
				continue
			}
			sanitized[cleanKey] = cleanVal
		}
		if len(sanitized) > 0 {
			out.Attributes = sanitized
		}
	}

	return out, nil
}

// SanitizeTraceAttributes filters forbidden/secret/PII keys and scrubs
// credentials, emails, query strings, and token patterns from span attributes.
func SanitizeTraceAttributes(attrs []attribute.KeyValue) []attribute.KeyValue {
	if len(attrs) == 0 {
		return nil
	}
	out := make([]attribute.KeyValue, 0, len(attrs))
	for _, kv := range attrs {
		key := string(kv.Key)
		if isForbiddenTelemetryKey(key) {
			continue
		}
		norm := normalizeTelemetryKey(key)
		switch kv.Value.Type() {
		case attribute.STRING:
			val := sanitizeTraceStringValue(norm, kv.Value.AsString())
			if val == "" {
				continue
			}
			out = append(out, attribute.String(key, val))
		case attribute.STRINGSLICE:
			rawSlice := kv.Value.AsStringSlice()
			cleaned := make([]string, 0, len(rawSlice))
			for _, elem := range rawSlice {
				val := sanitizeTraceStringValue(norm, elem)
				if val != "" {
					cleaned = append(cleaned, val)
				}
			}
			if len(cleaned) == 0 {
				continue
			}
			out = append(out, attribute.StringSlice(key, cleaned))
		default:
			out = append(out, kv)
		}
	}
	return out
}

func sanitizeTraceStringValue(normKey, val string) string {
	switch normKey {
	case "url_full", "http_url":
		val = sanitizeTraceURL(val)
	case "server_address", "url_path":
		val = ScrubSensitiveText(val)
	case "url_scheme", "http_request_method":
		val = stripControlChars(reURLCreds.ReplaceAllString(val, `${1}[REDACTED]@`))
		val = reEmail.ReplaceAllString(val, `[REDACTED_EMAIL]`)
	default:
		val = ScrubSensitiveText(val)
	}
	return truncateString(strings.TrimSpace(val), maxLogAttrValueLen)
}

func sanitizeTraceURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return ScrubSensitiveText(raw)
	}
	if u.User != nil {
		u.User = url.User("[REDACTED]")
	}
	if u.RawQuery != "" {
		u.RawQuery = "[REDACTED]"
	}
	u.Fragment = ""
	return ScrubSensitiveText(u.String())
}

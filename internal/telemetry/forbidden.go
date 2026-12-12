package telemetry

import (
	"fmt"
	"strings"
	"unicode"
)

const maxAttributeValueLen = 128

// forbiddenNormalizedKeys lists normalized attribute keys (lowercase, dots and
// hyphens mapped to underscores) that must never appear on metrics.
var forbiddenNormalizedKeys = map[string]struct{}{
	"run_id":             {},
	"hcp_run_id":         {},
	"terraform_run_id":   {},
	"hcp_terraform_run":  {},
	"actor_id":           {},
	"actor":              {},
	"actor_name":         {},
	"user_id":            {},
	"username":           {},
	"email":              {},
	"user_email":         {},
	"ip":                 {},
	"ip_address":         {},
	"client_address":     {},
	"remote_addr":        {},
	"url":                {},
	"url_full":           {},
	"http_url":           {},
	"uri":                {},
	"link":               {},
	"description":        {},
	"message":            {},
	"error":              {},
	"error_message":      {},
	"notes":              {},
	"comment":            {},
	"free_text":          {},
	"tag":                {},
	"tags":               {},
	"workspace_tags":     {},
	"labels":             {},
	"token":              {},
	"token_id":           {},
	"token_name":         {},
	"secret":             {},
	"password":           {},
	"authorization":      {},
	"credential":         {},
	"credentials":        {},
	"api_key":            {},
	"payload":            {},
	"raw_payload":        {},
	"body":               {},
	"state":              {},
	"state_content":      {},
	"variable":           {},
	"variable_value":     {},
	"variables":          {},
	"output":             {},
	"outputs":            {},
	"plan":               {},
	"plan_output":        {},
	"console_log":        {},
	"console_logs":       {},
	"log":                {},
	"logs":               {},
	"hcp_terraform_tags": {},
}

// forbiddenSuffixes catches namespaced variants such as "hcp.terraform.run.id"
// or "tfe.actor.id" without enumerating every possible prefix.
var forbiddenSuffixes = []string{
	"_run_id",
	"_actor_id",
	"_user_id",
	"_token_id",
	"_token_name",
	"_email",
	"_ip_address",
	"_url",
	"_uri",
	"_description",
	"_secret",
	"_password",
	"_credential",
	"_api_key",
	"_payload",
	"_console_log",
}

func normalizeKey(key string) string {
	r := strings.NewReplacer(".", "_", "-", "_")
	return strings.ToLower(strings.TrimSpace(r.Replace(key)))
}

// IsForbiddenAttributeKey reports whether key is prohibited on metrics by the
// privacy and cardinality contract (run IDs, actor IDs, free text, URLs,
// arbitrary tags, token identifiers, secrets, PII and raw payloads).
func IsForbiddenAttributeKey(key string) bool {
	norm := normalizeKey(key)
	if norm == "" {
		return false
	}
	if _, ok := forbiddenNormalizedKeys[norm]; ok {
		return true
	}
	for _, suffix := range forbiddenSuffixes {
		if strings.HasSuffix(norm, suffix) {
			return true
		}
	}
	return false
}

// ValidateSafeValue rejects empty, overlong, whitespace-containing,
// control-character, URL or email values on bounded metric dimensions.
func ValidateSafeValue(val string) error {
	if val == "" {
		return fmt.Errorf("%w: value must not be empty", ErrInvalidDimensionValue)
	}
	if len(val) > maxAttributeValueLen {
		return fmt.Errorf("%w: value length %d exceeds maximum %d", ErrInvalidDimensionValue, len(val), maxAttributeValueLen)
	}
	lower := strings.ToLower(val)
	if strings.Contains(lower, "://") || strings.Contains(val, "@") {
		return fmt.Errorf("%w: value %q looks like a URL or email", ErrInvalidDimensionValue, val)
	}
	for _, r := range val {
		if unicode.IsControl(r) || unicode.IsSpace(r) {
			return fmt.Errorf("%w: value %q contains whitespace or control characters", ErrInvalidDimensionValue, val)
		}
	}
	return nil
}

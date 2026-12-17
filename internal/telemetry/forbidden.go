package telemetry

import (
	"fmt"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"
)

const maxAttributeValueLen = 128

// Reject the entire name if it would disclose a URL, address or credential.
// Check before truncating so the byte limit cannot turn a secret into a prefix.
var unsafeName = regexp.MustCompile(`(?i)@|//|www\.|(?:\d{1,3}\.){3}\d{1,3}|::|(?:[\da-f]{1,4}:){7}[\da-f]{1,4}|` +
	`(?:bearer|basic|token)\s+\S{6,}|(?:authorization|password|secret|token|api[_-]?key)\s*[:=]|` +
	`(?:atlasv1|tfev1)\.|(?:gh[pousr]|glpat|github_pat|xox[abposr]|whsec|tfe|tok)[_-][\w.-]{8,}|` +
	`(?:AKIA|ASIA)[A-Z0-9]{16}|eyJ[\w-]{8,}\.eyJ`)

// SafeName returns a workspace or project display name for info metrics and
// log attributes. Empty means omit the name. Never use this lossy value as a
// join key.
func SafeName(raw string) string {
	if !utf8.ValidString(raw) {
		return ""
	}
	name := strings.Map(func(r rune) rune {
		if unicode.IsControl(r) || unicode.Is(unicode.Cf, r) || r == '\u2028' || r == '\u2029' {
			return -1
		}
		return r
	}, raw)
	if unsafeName.MatchString(name) || (name != raw && unsafeName.MatchString(raw)) {
		return ""
	}
	name = strings.TrimSpace(name)
	if len(name) <= maxAttributeValueLen {
		return name
	}
	end := maxAttributeValueLen
	for !utf8.RuneStart(name[end]) {
		end--
	}
	return strings.TrimSpace(name[:end])
}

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

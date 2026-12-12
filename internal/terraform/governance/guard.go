package governance

import (
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"
)

// ErrUnsafeEndpoint is returned before any HTTP call when a path or query
// targets variable values, secret-bearing URLs, configuration/state payloads,
// or an endpoint outside the governance collector's safe-metadata allowlist.
var ErrUnsafeEndpoint = errors.New("governance: unsafe or excluded endpoint rejected")

var (
	forbiddenVariableSegments = []string{
		"vars",
		"all-vars",
		"var",
		"policy-set-params",
	}

	forbiddenSecretURLSegments = []string{
		"notification-configurations",
		"oauth-tokens",
		"ssh-keys",
		"authentication-tokens",
		"team-tokens",
		"metrics-tokens",
		"saml-idp-certificates",
		"hyok-encrypted-data-keys",
		"oidc-configurations",
		"admin",
	}

	forbiddenPayloadSegments = []string{
		"download",
		"configuration-versions",
		"outputs",
		"current-state-version-outputs",
		"errored-state",
		"json-output",
		"json-output-redacted",
		"log-output",
		"sanitized-plan",
		"schemas",
	}

	forbiddenIncludeRelations = map[string]string{
		"vars":                          "variable values",
		"variables":                     "variable values",
		"variable_sets":                 "variable values",
		"varsets":                       "variable values",
		"oauth_token":                   "URLs with secrets",
		"users":                         "PII/credentials",
		"created_by":                    "PII",
		"locked_by":                     "PII",
		"outputs":                       "configuration/state payloads",
		"state_version_outputs":         "configuration/state payloads",
		"ingress_attributes":            "configuration payloads",
		"current_configuration_version": "configuration payloads",
	}
)

var allowedGovernanceRoutes = [][]string{
	{"api", "v2", "organizations", "{organization_name}"},
	{"api", "v2", "organizations", "{organization_name}", "workspaces"},
	{"api", "v2", "workspaces", "{workspace_id}", "run-triggers"},
	{"api", "v2", "organizations", "{organization_name}", "varsets"},
	{"api", "v2", "organizations", "{organization_name}", "recoverable-items"},
	{"api", "v2", "workspace-transfers"},
	{"api", "v2", "organizations", "{organization_name}", "hyok-configurations"},
	{"api", "v2", "hyok-configurations", "{hyok_configuration_id}", "hyok-customer-key-versions"},
}

// ValidateSafeEndpoint verifies before any HTTP call that rawPath and query
// target only safe metadata-only governance endpoints and never request
// variable values, URLs with secrets, or configuration/state payloads.
func ValidateSafeEndpoint(rawPath string, query url.Values) error {
	if rawPath == "" || !strings.HasPrefix(rawPath, "/") {
		return fmt.Errorf("%w: path %q must be an origin-relative path starting with '/'", ErrUnsafeEndpoint, rawPath)
	}
	if strings.ContainsAny(rawPath, "?#\\") || strings.Contains(rawPath, "//") {
		return fmt.Errorf("%w: malformed or smuggled path %q", ErrUnsafeEndpoint, rawPath)
	}
	for i := range len(rawPath) {
		if rawPath[i] < 0x20 || rawPath[i] == 0x7f {
			return fmt.Errorf("%w: control character in path", ErrUnsafeEndpoint)
		}
	}

	rawSegs := strings.Split(strings.Trim(rawPath, "/"), "/")
	if len(rawSegs) == 0 || (len(rawSegs) == 1 && rawSegs[0] == "") {
		return fmt.Errorf("%w: empty endpoint path", ErrUnsafeEndpoint)
	}

	segs := make([]string, len(rawSegs))
	for i, seg := range rawSegs {
		if seg == "" || seg == "." || seg == ".." {
			return fmt.Errorf("%w: traversal segment in %q", ErrUnsafeEndpoint, rawPath)
		}
		unescaped, err := url.PathUnescape(seg)
		if err != nil || unescaped == "" || unescaped == "." || unescaped == ".." || strings.ContainsAny(unescaped, "/\\?#") {
			return fmt.Errorf("%w: invalid or encoded traversal segment in %q", ErrUnsafeEndpoint, rawPath)
		}
		segs[i] = unescaped
	}

	template, ok := matchAllowedGovernanceRoute(segs)
	if !ok {
		for _, seg := range segs {
			lower := strings.ToLower(seg)
			if slices.Contains(forbiddenVariableSegments, lower) {
				return fmt.Errorf("%w: variable values endpoint %q is strictly excluded", ErrUnsafeEndpoint, rawPath)
			}
			if slices.Contains(forbiddenSecretURLSegments, lower) {
				return fmt.Errorf("%w: URLs with secrets or credentials endpoint %q is strictly excluded", ErrUnsafeEndpoint, rawPath)
			}
			if slices.Contains(forbiddenPayloadSegments, lower) {
				return fmt.Errorf("%w: configuration payloads or download endpoint %q is strictly excluded", ErrUnsafeEndpoint, rawPath)
			}
		}
		return fmt.Errorf("%w: endpoint %q is outside governance safe-metadata allowlist", ErrUnsafeEndpoint, rawPath)
	}

	if err := validateSafeQuery(template, query); err != nil {
		return err
	}
	return nil
}

func matchAllowedGovernanceRoute(segs []string) (string, bool) {
	for _, pattern := range allowedGovernanceRoutes {
		if len(pattern) != len(segs) {
			continue
		}
		matched := true
		for i := range pattern {
			if strings.HasPrefix(pattern[i], "{") && strings.HasSuffix(pattern[i], "}") {
				continue
			}
			if pattern[i] != segs[i] {
				matched = false
				break
			}
		}
		if matched {
			return "/" + strings.Join(pattern, "/"), true
		}
	}
	return "", false
}

func validateSafeQuery(routeTemplate string, query url.Values) error {
	if len(query) == 0 {
		return nil
	}
	for key, vals := range query {
		lowerKey := strings.ToLower(strings.TrimSpace(key))
		if lowerKey != "include" && !strings.HasPrefix(lowerKey, "include[") {
			continue
		}
		if routeTemplate != "/api/v2/organizations/{organization_name}/workspaces" {
			return fmt.Errorf("%w: include parameter rejected on %s", ErrUnsafeEndpoint, routeTemplate)
		}
		if key != "include" {
			return fmt.Errorf("%w: non-canonical include key %q rejected", ErrUnsafeEndpoint, key)
		}
		for _, rawVal := range vals {
			for rel := range strings.SplitSeq(rawVal, ",") {
				norm := strings.ReplaceAll(strings.ToLower(strings.TrimSpace(rel)), "-", "_")
				if reason, blocked := forbiddenIncludeRelations[norm]; blocked {
					return fmt.Errorf("%w: include relation %q rejected (%s)", ErrUnsafeEndpoint, rel, reason)
				}
				if norm != "project" && norm != "organization" {
					return fmt.Errorf("%w: include relation %q not permitted on %s", ErrUnsafeEndpoint, rel, routeTemplate)
				}
			}
		}
	}
	return nil
}

package rundetail

import (
	"errors"
	"fmt"
	"strings"

	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

// ErrExcludedContentPath indicates an attempted read targeting a forbidden
// log, archive download, upload URL, plan JSON output, or ingress payload route.
var ErrExcludedContentPath = errors.New("rundetail: content, log, or download path is strictly excluded")

var excludedPathMarkers = []string{
	"/download",
	"/upload-url",
	"/json-output",
	"/json-output-redacted",
	"/json-schema",
	"/errored-state",
	"/ingress-attributes",
	"/log-read-url",
	"/logs",
	"/log",
	"/exports",
}

// PlanPath returns the validated metadata-only path for a plan ID.
func PlanPath(planID string) (string, error) {
	escaped, err := transport.EscapePathSegment(planID)
	if err != nil {
		return "", &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("invalid plan id %q: %v", planID, err),
			Cause:   err,
		}
	}
	path := "/api/v2/plans/" + escaped
	if err := ValidateApprovedMetadataPath(path); err != nil {
		return "", err
	}
	return path, nil
}

// ApplyPath returns the validated metadata-only path for an apply ID.
func ApplyPath(applyID string) (string, error) {
	escaped, err := transport.EscapePathSegment(applyID)
	if err != nil {
		return "", &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("invalid apply id %q: %v", applyID, err),
			Cause:   err,
		}
	}
	path := "/api/v2/applies/" + escaped
	if err := ValidateApprovedMetadataPath(path); err != nil {
		return "", err
	}
	return path, nil
}

// ConfigVersionPath returns the validated metadata-only path for a configuration version ID.
func ConfigVersionPath(cvID string) (string, error) {
	escaped, err := transport.EscapePathSegment(cvID)
	if err != nil {
		return "", &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("invalid configuration version id %q: %v", cvID, err),
			Cause:   err,
		}
	}
	path := "/api/v2/configuration-versions/" + escaped
	if err := ValidateApprovedMetadataPath(path); err != nil {
		return "", err
	}
	return path, nil
}

// ValidateApprovedMetadataPath enforces that rawPath is a clean relative API
// path matching one of the three approved plan, apply, or configuration-version
// metadata routes, strictly rejecting content, download, log, or arbitrary URLs.
func ValidateApprovedMetadataPath(rawPath string) error {
	trimmed := strings.TrimSpace(rawPath)
	if trimmed == "" || trimmed != rawPath {
		return fmt.Errorf("%w: empty or padded path", ErrExcludedContentPath)
	}
	lower := strings.ToLower(trimmed)
	if strings.Contains(lower, "://") || strings.Contains(lower, "log-read-url") || strings.Contains(lower, "upload-url") {
		return fmt.Errorf("%w: arbitrary or presigned URL rejected", ErrExcludedContentPath)
	}
	for _, marker := range excludedPathMarkers {
		if strings.Contains(lower, marker) {
			return fmt.Errorf("%w: path contains forbidden segment %q", ErrExcludedContentPath, marker)
		}
	}
	match, ok := transport.MatchApprovedRoute(transport.AuthScopeAPI, rawPath)
	if !ok {
		return fmt.Errorf("%w: path is not an approved API route", ErrExcludedContentPath)
	}
	switch match.PathTemplate {
	case "/api/v2/plans/{id}",
		"/api/v2/applies/{id}",
		"/api/v2/configuration-versions/{configuration_version_id}":
		return nil
	default:
		return fmt.Errorf("%w: route %q is outside rundetail metadata allowlist", ErrExcludedContentPath, match.PathTemplate)
	}
}

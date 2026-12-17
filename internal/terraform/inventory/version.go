package inventory

import (
	"regexp"
	"slices"
	"strings"

	"github.com/rknightion/hcp2otel/internal/telemetry"
)

var (
	exactVersionPattern = regexp.MustCompile(`^v?(\d+)\.(\d+)\.\d+(?:-[0-9A-Za-z.-]+)?$`)
	firstMinorPattern   = regexp.MustCompile(`(\d+)\.(\d+)`)
)

// parseTerraformVersion reduces a workspace Terraform version setting to its
// MAJOR.MINOR and whether it was pinned (exact) or a constraint. A constraint
// reports the minor of the first version in it; latest reports latest. An
// empty, unparseable or out-of-range setting is unknown.
func parseTerraformVersion(raw string) (minor, kind string) {
	s := strings.TrimSpace(raw)
	if strings.EqualFold(s, "latest") {
		return "latest", "constraint"
	}
	kind = "constraint"
	m := firstMinorPattern.FindStringSubmatch(s)
	if e := exactVersionPattern.FindStringSubmatch(s); e != nil {
		m, kind = e, "exact"
	}
	if m == nil {
		return telemetry.ValueUnknown, telemetry.ValueUnknown
	}
	minor = m[1] + "." + m[2]
	if !slices.Contains(telemetry.TerraformVersionMinors, minor) {
		return telemetry.ValueUnknown, telemetry.ValueUnknown
	}
	return minor, kind
}

// VCSProviderKind maps the workspace's upstream provider to a bounded value
// shared by metrics and snapshot logs.
func (w WorkspaceRecord) VCSProviderKind() string {
	if !w.HasVCSRepo {
		return "none"
	}
	p := strings.ToLower(strings.TrimSpace(w.VCSProvider))
	if p != "none" && p != "other" && slices.Contains(telemetry.VCSProviders, p) {
		return p
	}
	return "other"
}

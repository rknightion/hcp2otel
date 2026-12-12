package registry

import (
	"cmp"
	"fmt"
	"strconv"
	"strings"
)

// SemVer represents a parsed Semantic Versioning 2.0.0 version.
type SemVer struct {
	Major      uint64
	Minor      uint64
	Patch      uint64
	Prerelease []string
	Build      string
}

// IsPrerelease reports whether v carries one or more pre-release identifiers.
func (v SemVer) IsPrerelease() bool {
	return len(v.Prerelease) > 0
}

// String formats v in canonical SemVer form without leading "v".
func (v SemVer) String() string {
	base := fmt.Sprintf("%d.%d.%d", v.Major, v.Minor, v.Patch)
	if len(v.Prerelease) > 0 {
		base += "-" + strings.Join(v.Prerelease, ".")
	}
	if v.Build != "" {
		base += "+" + v.Build
	}
	return base
}

// ParseSemVer parses a strict SemVer 2.0.0 version (accepting an optional
// lowercase "v" prefix). Version constraints (e.g. "~> 1.9.0"), partial
// versions ("1.9"), and non-semver strings ("latest") are rejected.
func ParseSemVer(raw string) (SemVer, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return SemVer{}, fmt.Errorf("empty version")
	}
	s = strings.TrimPrefix(s, "v")
	if s == "" {
		return SemVer{}, fmt.Errorf("empty version after v prefix")
	}

	var build string
	if idx := strings.IndexByte(s, '+'); idx >= 0 {
		build = s[idx+1:]
		s = s[:idx]
		if !validDotIdentifiers(build, false) {
			return SemVer{}, fmt.Errorf("invalid build metadata")
		}
	}

	var prerelease []string
	if idx := strings.IndexByte(s, '-'); idx >= 0 {
		preRaw := s[idx+1:]
		s = s[:idx]
		if !validDotIdentifiers(preRaw, true) {
			return SemVer{}, fmt.Errorf("invalid prerelease metadata")
		}
		prerelease = strings.Split(preRaw, ".")
	}

	parts := strings.Split(s, ".")
	if len(parts) != 3 {
		return SemVer{}, fmt.Errorf("version must have major.minor.patch")
	}
	major, err := parseStrictUint(parts[0])
	if err != nil {
		return SemVer{}, fmt.Errorf("invalid major version: %w", err)
	}
	minor, err := parseStrictUint(parts[1])
	if err != nil {
		return SemVer{}, fmt.Errorf("invalid minor version: %w", err)
	}
	patch, err := parseStrictUint(parts[2])
	if err != nil {
		return SemVer{}, fmt.Errorf("invalid patch version: %w", err)
	}

	return SemVer{
		Major:      major,
		Minor:      minor,
		Patch:      patch,
		Prerelease: prerelease,
		Build:      build,
	}, nil
}

// Compare compares a and b according to SemVer 2.0.0 precedence rules,
// ignoring build metadata.
func CompareSemVer(a, b SemVer) int {
	if c := cmp.Compare(a.Major, b.Major); c != 0 {
		return c
	}
	if c := cmp.Compare(a.Minor, b.Minor); c != 0 {
		return c
	}
	if c := cmp.Compare(a.Patch, b.Patch); c != 0 {
		return c
	}

	aPre, bPre := len(a.Prerelease) > 0, len(b.Prerelease) > 0
	if !aPre && !bPre {
		return 0
	}
	if !aPre && bPre {
		return 1 // stable > prerelease
	}
	if aPre && !bPre {
		return -1 // prerelease < stable
	}

	n := min(len(a.Prerelease), len(b.Prerelease))
	for i := range n {
		if c := comparePrereleaseIdent(a.Prerelease[i], b.Prerelease[i]); c != 0 {
			return c
		}
	}
	return cmp.Compare(len(a.Prerelease), len(b.Prerelease))
}

// LatestStable returns the highest non-prerelease SemVer from rawVersions.
// Prerelease versions and unparseable strings are ignored so a published
// prerelease never makes a stable release appear outdated.
func LatestStable(rawVersions []string) (SemVer, bool) {
	var best SemVer
	var found bool
	for _, raw := range rawVersions {
		v, err := ParseSemVer(raw)
		if err != nil || v.IsPrerelease() {
			continue
		}
		if !found || CompareSemVer(v, best) > 0 {
			best = v
			found = true
		}
	}
	return best, found
}

// ClassifyVersion classifies currentRaw against an optional latestStable
// reference into one of VersionStatuses.
//
// Rules:
//   - Empty or "unavailable" strings return StatusUnavailable.
//   - Unparseable / constraint strings ("~> 1.0", "latest") return StatusUnknown.
//   - Valid SemVer prereleases return StatusPrerelease (never StatusOutdated).
//   - Valid stable SemVer without a comparable latestStable returns StatusUnavailable.
//   - Valid stable SemVer < *latestStable returns StatusOutdated.
//   - Valid stable SemVer >= *latestStable returns StatusCurrent.
func ClassifyVersion(currentRaw string, latestStable *SemVer) string {
	trimmed := strings.TrimSpace(currentRaw)
	if trimmed == "" || strings.EqualFold(trimmed, StatusUnavailable) {
		return StatusUnavailable
	}
	cur, err := ParseSemVer(trimmed)
	if err != nil {
		return StatusUnknown
	}
	if cur.IsPrerelease() {
		return StatusPrerelease
	}
	if latestStable == nil {
		return StatusUnavailable
	}
	if CompareSemVer(cur, *latestStable) < 0 {
		return StatusOutdated
	}
	return StatusCurrent
}

func parseStrictUint(seg string) (uint64, error) {
	if seg == "" {
		return 0, fmt.Errorf("empty numeric segment")
	}
	if len(seg) > 1 && seg[0] == '0' {
		return 0, fmt.Errorf("leading zero in %q", seg)
	}
	for i := range len(seg) {
		if seg[i] < '0' || seg[i] > '9' {
			return 0, fmt.Errorf("non-digit in %q", seg)
		}
	}
	return strconv.ParseUint(seg, 10, 64)
}

func validDotIdentifiers(s string, checkLeadingZeros bool) bool {
	if s == "" {
		return false
	}
	for part := range strings.SplitSeq(s, ".") {
		if part == "" {
			return false
		}
		allDigits := true
		for i := range len(part) {
			c := part[i]
			isDigit := c >= '0' && c <= '9'
			isAlpha := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
			if !isDigit && !isAlpha && c != '-' {
				return false
			}
			if !isDigit {
				allDigits = false
			}
		}
		if checkLeadingZeros && allDigits && len(part) > 1 && part[0] == '0' {
			return false
		}
	}
	return true
}

func comparePrereleaseIdent(a, b string) int {
	aNum, aErr := parseStrictUint(a)
	bNum, bErr := parseStrictUint(b)
	switch {
	case aErr == nil && bErr == nil:
		return cmp.Compare(aNum, bNum)
	case aErr == nil && bErr != nil:
		return -1 // numeric identifiers always have lower precedence than non-numeric
	case aErr != nil && bErr == nil:
		return 1
	default:
		return cmp.Compare(a, b)
	}
}

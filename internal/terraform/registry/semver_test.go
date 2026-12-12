package registry_test

import (
	"testing"

	"github.com/rknightion/hcp2otel/internal/terraform/registry"
)

func TestParseAndCompareSemVer(t *testing.T) {
	valid := []struct {
		raw        string
		major      uint64
		minor      uint64
		patch      uint64
		prerelease bool
	}{
		{"1.9.8", 1, 9, 8, false},
		{"v1.9.8", 1, 9, 8, false},
		{"0.0.0", 0, 0, 0, false},
		{"1.10.0-alpha.1", 1, 10, 0, true},
		{"1.10.0-beta+build.42", 1, 10, 0, true},
		{"2.0.0+20261212", 2, 0, 0, false},
	}
	for _, tc := range valid {
		v, err := registry.ParseSemVer(tc.raw)
		if err != nil {
			t.Fatalf("ParseSemVer(%q) unexpected error: %v", tc.raw, err)
		}
		if v.Major != tc.major || v.Minor != tc.minor || v.Patch != tc.patch || v.IsPrerelease() != tc.prerelease {
			t.Fatalf("ParseSemVer(%q) = %+v, want %d.%d.%d prerelease=%v", tc.raw, v, tc.major, tc.minor, tc.patch, tc.prerelease)
		}
	}

	invalid := []string{
		"",
		"   ",
		"v",
		"1.9",
		"1.2.3.400",
		"01.2.3",
		"1.02.3",
		"1.2.03",
		"~> 1.9.0",
		">= 1.0.0",
		"1.9.x",
		"latest",
		"unavailable",
		"1.9.0-",
		"1.9.0+",
		"1.9.0-alpha..1",
		"1.9.0-01",
		"1.9.0-alpha!1",
		"V1.9.0",
	}
	for _, raw := range invalid {
		if v, err := registry.ParseSemVer(raw); err == nil {
			t.Errorf("ParseSemVer(%q) succeeded with %+v, want error", raw, v)
		}
	}

	// SemVer 2.0.0 precedence order:
	// 1.0.0-alpha < 1.0.0-alpha.1 < 1.0.0-alpha.beta < 1.0.0-beta < 1.0.0-beta.2 < 1.0.0-beta.11 < 1.0.0-rc.1 < 1.0.0
	ordered := []string{
		"1.0.0-alpha",
		"1.0.0-alpha.1",
		"1.0.0-alpha.beta",
		"1.0.0-beta",
		"1.0.0-beta.2",
		"1.0.0-beta.11",
		"1.0.0-rc.1",
		"1.0.0",
		"1.0.1",
		"1.1.0",
		"2.0.0",
	}
	for i := range len(ordered) - 1 {
		a, _ := registry.ParseSemVer(ordered[i])
		b, _ := registry.ParseSemVer(ordered[i+1])
		if cmp := registry.CompareSemVer(a, b); cmp >= 0 {
			t.Fatalf("CompareSemVer(%s, %s) = %d, want < 0", ordered[i], ordered[i+1], cmp)
		}
		if cmp := registry.CompareSemVer(b, a); cmp <= 0 {
			t.Fatalf("CompareSemVer(%s, %s) = %d, want > 0", ordered[i+1], ordered[i], cmp)
		}
	}

	// Build metadata must be ignored during precedence comparison.
	b1, _ := registry.ParseSemVer("1.2.3+build.1")
	b2, _ := registry.ParseSemVer("1.2.3+build.999")
	if cmp := registry.CompareSemVer(b1, b2); cmp != 0 {
		t.Fatalf("CompareSemVer ignoring build = %d, want 0", cmp)
	}
}

func TestLatestStableAndClassifyVersion(t *testing.T) {
	// Prerelease 2.0.0-rc.1 must NOT win over stable 1.9.8.
	latest, ok := registry.LatestStable([]string{"1.8.0", "1.9.8", "2.0.0-rc.1", "invalid", ""})
	if !ok || latest.String() != "1.9.8" {
		t.Fatalf("LatestStable = (%s, %v), want (1.9.8, true)", latest.String(), ok)
	}

	// Only prereleases -> no stable version available.
	if _, ok := registry.LatestStable([]string{"2.0.0-alpha.1", "2.0.0-beta.2"}); ok {
		t.Fatal("expected LatestStable to return false when only prereleases exist")
	}

	cases := []struct {
		name         string
		current      string
		latestStable *registry.SemVer
		want         string
	}{
		{"current equals latest", "1.9.8", &latest, registry.StatusCurrent},
		{"current ahead of latest", "1.10.0", &latest, registry.StatusCurrent},
		{"outdated stable", "1.8.5", &latest, registry.StatusOutdated},
		{"prerelease with stable reference", "2.0.0-rc.1", &latest, registry.StatusPrerelease},
		{"older prerelease never marked outdated", "1.0.0-alpha.1", &latest, registry.StatusPrerelease},
		{"prerelease without stable reference", "2.0.0-rc.1", nil, registry.StatusPrerelease},
		{"stable without latest reference is unavailable", "1.9.8", nil, registry.StatusUnavailable},
		{"empty version is unavailable", "", &latest, registry.StatusUnavailable},
		{"literal unavailable", "unavailable", &latest, registry.StatusUnavailable},
		{"constraint string is unknown", "~> 1.9.0", &latest, registry.StatusUnknown},
		{"latest keyword is unknown", "latest", &latest, registry.StatusUnknown},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := registry.ClassifyVersion(tc.current, tc.latestStable); got != tc.want {
				t.Fatalf("ClassifyVersion(%q) = %q, want %q", tc.current, got, tc.want)
			}
		})
	}
}

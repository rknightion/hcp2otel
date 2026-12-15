package inventory

import "testing"

func TestParseTerraformVersion(t *testing.T) {
	cases := []struct {
		name, raw, minor, kind string
	}{
		{"exact", "1.17.2", "1.17", "exact"},
		{"exact with v prefix", "v1.9.8", "1.9", "exact"},
		{"exact prerelease", "1.18.0-beta1", "1.18", "exact"},
		{"exact old major", "0.15.5", "0.15", "exact"},
		{"pessimistic constraint", "~> 1.15", "1.15", "constraint"},
		{"pessimistic with patch", "~> 1.5.0", "1.5", "constraint"},
		{"range takes the first version", ">= 1.5.0, < 2.0", "1.5", "constraint"},
		{"upper bound first", "< 2.0, >= 1.5.0", "2.0", "constraint"},
		{"no space after operator", ">=1.6.2", "1.6", "constraint"},
		{"partial version is a constraint", "1.12", "1.12", "constraint"},
		{"latest", "latest", "latest", "constraint"},
		{"latest is case and space tolerant", " Latest ", "latest", "constraint"},
		{"empty", "", "unknown", "unknown"},
		{"blank", "   ", "unknown", "unknown"},
		{"garbage", "not-a-version", "unknown", "unknown"},
		{"major only", "~> 1", "unknown", "unknown"},
		{"minor outside the bounded set", "1.999.0", "unknown", "unknown"},
		{"operator only", ">=", "unknown", "unknown"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			minor, kind := parseTerraformVersion(tc.raw)
			if minor != tc.minor || kind != tc.kind {
				t.Errorf("parseTerraformVersion(%q) = (%q, %q), want (%q, %q)", tc.raw, minor, kind, tc.minor, tc.kind)
			}
		})
	}
}

package app

import (
	"testing"

	"github.com/rknightion/hcp2otel/internal/config"
)

func TestStaleOrganizationLabels(t *testing.T) {
	got := staleOrganizationLabels([]config.OrganizationConfig{
		{Name: "example-org", ID: "org-example1"},
		{Name: "other-org", Alias: "other-alias"},
		{Name: "same-org", ID: "same-org"},
	})
	for _, want := range []string{"example-org", "other-org", "other-alias"} {
		if _, ok := got[want]; !ok {
			t.Errorf("%q missing from stale labels %v", want, got)
		}
	}
	for _, keep := range []string{"org-example1", "same-org", ""} {
		if _, ok := got[keep]; ok {
			t.Errorf("%q must not be treated as stale, got %v", keep, got)
		}
	}
}

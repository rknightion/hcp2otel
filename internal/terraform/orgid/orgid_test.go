package orgid_test

import (
	"testing"

	"github.com/rknightion/hcp2otel/internal/terraform/orgid"
)

type fakeResolver map[string]string

func (f fakeResolver) ResolvedOrganizationID(name string) string { return f[name] }

type notAResolver struct{}

func TestResolve(t *testing.T) {
	inv := fakeResolver{"eff": "org-from-inv", "cfg": "org-from-cfg-name"}
	tests := []struct {
		name      string
		configID  string
		own       string
		inv       any
		names     []string
		wantID    string
		wantKnown bool
	}{
		{"config wins", "org-cfg", "org-own", inv, []string{"eff"}, "org-cfg", true},
		{"collector next", "", "org-own", inv, []string{"eff"}, "org-own", true},
		{"inventory by effective name", "", "", inv, []string{"eff", "cfg"}, "org-from-inv", true},
		{"inventory by configured name", "", "", inv, []string{"other", "cfg"}, "org-from-cfg-name", true},
		{"unknown is not the name", "", "", inv, []string{"other"}, "", false},
		{"nil inventory", "", "", nil, []string{"eff"}, "", false},
		{"inventory without resolver", "", "", notAResolver{}, []string{"eff"}, "", false},
		{"empty names skipped", "", "", inv, []string{"", ""}, "", false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			id, known := orgid.Resolve(tc.configID, tc.own, tc.inv, tc.names...)
			if id != tc.wantID || known != tc.wantKnown {
				t.Fatalf("Resolve = (%q, %v), want (%q, %v)", id, known, tc.wantID, tc.wantKnown)
			}
		})
	}
}

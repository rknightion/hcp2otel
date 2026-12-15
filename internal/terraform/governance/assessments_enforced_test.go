package governance_test

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/terraform/governance"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
)

// When the organisation enforces health assessments, every compatible
// workspace is assessed whatever its own assessments-enabled attribute says
// (https://developer.hashicorp.com/terraform/cloud-docs/api-docs/organizations),
// so the governance rollup must not report such a workspace as disabled.
func TestAssessmentsSettingFollowsOrganizationEnforcement(t *testing.T) {
	for _, tc := range []struct {
		name     string
		enforced bool
		want     map[string]string
	}{
		{"enforced", true, map[string]string{"ws-off": "enabled", "ws-on": "enabled", "ws-local": "disabled"}},
		{"not_enforced", false, map[string]string{"ws-off": "disabled", "ws-on": "enabled", "ws-local": "disabled"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clk := scheduler.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
			mock := newMockGovernanceServer("synth-org", "org-synth-01")
			mock.workspaces = []map[string]any{
				makeWorkspace("ws-off", "prj-a", map[string]any{"execution-mode": "remote", "assessments-enabled": false}, nil),
				makeWorkspace("ws-on", "prj-a", map[string]any{"execution-mode": "remote", "assessments-enabled": true}, nil),
				makeWorkspace("ws-local", "prj-a", map[string]any{"execution-mode": "local", "assessments-enabled": false}, nil),
			}
			ts := httptest.NewServer(mock)
			defer ts.Close()

			invProv := stubInventoryProvider{
				ok: true,
				inv: inventory.OrgInventory{
					OrganizationName: "synth-org",
					OrganizationID:   "org-synth-01",
					Workspaces: map[string]inventory.WorkspaceRecord{
						"ws-off":   {ID: "ws-off", ProjectID: "prj-a"},
						"ws-on":    {ID: "ws-on", ProjectID: "prj-a"},
						"ws-local": {ID: "ws-local", ProjectID: "prj-a"},
					},
					Capabilities: map[string]bool{"assessments-enforced": tc.enforced},
				},
			}
			store, cat := newTestStore(t, clk)
			coll, err := governance.NewCollector(governance.Config{Writer: store, Inventory: invProv, Catalogue: cat, Clock: clk.Now})
			if err != nil {
				t.Fatalf("NewCollector: %v", err)
			}
			org := config.OrganizationConfig{Name: "synth-org", ID: "org-synth-01", APIURL: ts.URL}
			res, err := coll.Collect(context.Background(), org, newTestClient(t, ts.URL, org.EffectiveName(), clk))
			if err != nil {
				t.Fatalf("Collect: %v", err)
			}
			for id, want := range tc.want {
				if got := res.Workspaces[id].AssessmentsSetting; got != want {
					t.Errorf("%s AssessmentsSetting = %q, want %q", id, got, want)
				}
			}
		})
	}
}

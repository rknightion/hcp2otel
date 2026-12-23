package runs_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/terraform/fixture"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
	"github.com/rknightion/hcp2otel/internal/terraform/runs"
)

func TestCollectInventoryAliasAndName(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.api+json")
		switch r.URL.Path {
		case "/api/v2/organizations/example-org":
			_, _ = io.WriteString(w, `{"data":{"id":"org-from-api","type":"organizations","attributes":{}}}`)
		case "/api/v2/organizations/example-org/runs":
			_, _ = io.WriteString(w, `{"data":[]}`)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(upstream.Close)

	org := config.OrganizationConfig{Name: "example-org", Alias: "example-alias", APIURL: upstream.URL}
	byAlias := inventory.OrgInventory{OrganizationName: org.Alias, OrganizationID: "org-from-alias"}
	byName := inventory.OrgInventory{OrganizationName: org.Name, OrganizationID: "org-from-name"}
	for _, tc := range []struct {
		name     string
		provider inventory.Provider
		wantID   string
	}{
		{"alias wins conflict", newStaticInventoryProvider(byAlias, byName), "org-from-alias"},
		{"name fallback", newStaticInventoryProvider(byName), "org-from-name"},
		{"provider miss", newStaticInventoryProvider(), "org-from-api"},
		{"no provider", nil, "org-from-api"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clk := scheduler.NewFakeClock(fixture.DefaultClockTime)
			store, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
			if err != nil {
				t.Fatal(err)
			}
			cp := openTestCheckpointStore(t, t.TempDir(), clk, nil)
			t.Cleanup(func() { _ = cp.Close() })
			collector, err := runs.NewCollector(runs.Config{Writer: store, Checkpoints: cp, Inventory: tc.provider, Clock: clk.Now})
			if err != nil {
				t.Fatal(err)
			}
			result, err := collector.Collect(t.Context(), org, newTestClient(t, upstream.URL, org.Name, clk))
			if err != nil {
				t.Fatal(err)
			}
			if result.OrganizationID != tc.wantID {
				t.Errorf("Collect organization ID = %q, want %q", result.OrganizationID, tc.wantID)
			}
		})
	}
}

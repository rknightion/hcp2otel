package fixture_test

import (
	"encoding/json"
	"maps"
	"net/http"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/otlp"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/fixture"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
	"github.com/rknightion/hcp2otel/internal/terraform/registry"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

func TestDemoModuleUsageJoinsAcrossPages(t *testing.T) {
	srv, ts, err := fixture.StartTestServer(fixture.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer ts.Close()
	org := config.OrganizationConfig{Name: "example-org", APIURL: ts.URL}
	client, err := transport.NewClient(transport.ClientConfig{
		Origin: ts.URL, Organization: org.Name, AuthScope: transport.AuthScopeAPI,
		Token: config.NewSecret("synthetic-fixture-token"),
	})
	if err != nil {
		t.Fatal(err)
	}
	cat, err := telemetry.DefaultCatalogue().WithExtra(registry.ExtraInstruments()...)
	if err != nil {
		t.Fatal(err)
	}
	store, err := snapshot.NewStore(snapshot.WithCatalogue(cat))
	if err != nil {
		t.Fatal(err)
	}
	inv, err := inventory.NewCollector(inventory.Config{Writer: store, Catalogue: cat})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := inv.Collect(t.Context(), org, client); err != nil {
		t.Fatal(err)
	}
	srv.Accounting().Reset()
	got := make(map[string]string)
	coll, err := registry.NewCollector(registry.Config{
		Writer: store, Catalogue: cat, Inventory: inv, PageSize: 1,
		OnModuleSnapshot: func(_ config.OrganizationConfig, _ time.Time, events []otlp.LogEvent) {
			for _, e := range events {
				got[e.WorkspaceID] = e.ProjectID + " " + e.Attributes["module"] + " " + e.Attributes["module_version"] + " " + e.Attributes["version_status"]
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := coll.ModuleJob(org, client).Run(t.Context(), scheduler.RunContext{}); err != nil {
		t.Fatal(err)
	}
	want := map[string]string{
		"ws-ex-01": "prj-platform-01 example-org/network/aws 1.2.0 current",
		"ws-ex-02": "prj-app-02 example-org/network/aws 1.0.0 outdated",
		"ws-ex-03": "prj-app-02 example-org/network/aws 1.1.0 outdated",
		"ws-ex-04": "prj-platform-01 example-org/network/aws 1.0.0 outdated",
		"ws-ex-05": "prj-platform-01 example-org/identity/aws 2.0.0 current",
	}
	if !maps.Equal(got, want) {
		t.Fatalf("demo module usage = %v, want %v", got, want)
	}
	if got := srv.Accounting().Snapshot().Total; got != 6 {
		t.Fatalf("got %d reads, want four Explorer pages and two registry pages", got)
	}
}

func TestDemoModuleRoutes(t *testing.T) {
	srv, ts, err := fixture.StartTestServer(fixture.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer ts.Close()
	client := newLoopbackOnlyClient()
	for _, tc := range []struct {
		path   string
		denied bool
		code   int
		count  int
	}{
		{"example-org/explorer?type=unsupported", false, http.StatusBadRequest, 0},
		{"example-org/explorer?type=modules", true, http.StatusForbidden, 0},
		{"example-org/registry-modules", true, http.StatusOK, 2},
		{"sandbox-org/explorer?type=modules", false, http.StatusOK, 0},
		{"sandbox-org/registry-modules", false, http.StatusOK, 0},
		{"unknown-org/registry-modules", false, http.StatusNotFound, 0},
		{"example-org/explorer?type=modules&fields=workspace_count", false, http.StatusOK, 4},
	} {
		t.Run(tc.path, func(t *testing.T) {
			srv.SetExplorerDenied(tc.denied)
			res, err := client.Get(ts.URL + "/api/v2/organizations/" + tc.path)
			if err != nil {
				t.Fatal(err)
			}
			defer res.Body.Close()
			if res.StatusCode != tc.code {
				t.Fatalf("status %d, want %d", res.StatusCode, tc.code)
			}
			if res.StatusCode != http.StatusOK {
				return
			}
			var page struct{ Data []fixture.Resource }
			if err := json.NewDecoder(res.Body).Decode(&page); err != nil {
				t.Fatal(err)
			}
			if len(page.Data) != tc.count {
				t.Fatalf("got %d rows, want %d", len(page.Data), tc.count)
			}
			for _, row := range page.Data {
				if row.Type == "visibility-module" && (len(row.Attributes) != 1 || row.Attributes["workspace-count"] == nil) {
					t.Errorf("incorrect sparse fields: %v", row.Attributes)
				}
			}
		})
	}
}

package state_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/fixture"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
	"github.com/rknightion/hcp2otel/internal/terraform/schedule"
	"github.com/rknightion/hcp2otel/internal/terraform/state"
)

func TestStateReadRotation(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)
	upstream, err := fixture.NewServer(fixture.Options{Clock: clk, ValidTokens: []string{"synthetic-state-token"}})
	if err != nil {
		t.Fatal(err)
	}
	var scan, reads atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tick := scan.Load()
		version := func(id string) string {
			if tick >= 5 && (id == "ws-01" || id == "ws-02") {
				return "sv-new-" + id
			}
			return "sv-" + id
		}
		w.Header().Set("Content-Type", "application/vnd.api+json")
		switch {
		case r.URL.Path == "/api/v2/organizations/example-org/workspaces":
			var rows []json.RawMessage
			for i := 1; i <= 51; i++ {
				id := fmt.Sprintf("ws-%02d", i)
				rel := fmt.Sprintf(`,"current-state-version":{"data":{"type":"state-versions","id":%q}}`, version(id))
				if tick == 3 && id == "ws-03" {
					rel = ""
				}
				rows = append(rows, json.RawMessage(fmt.Sprintf(`{"id":%q,"type":"workspaces","attributes":{"name":%q},"relationships":{"project":{"data":{"type":"projects","id":"prj-app-02"}}%s}}`, id, id, rel)))
			}
			if err := json.NewEncoder(w).Encode(map[string]any{"data": rows}); err != nil {
				t.Error(err)
			}
		case strings.HasSuffix(r.URL.Path, "/current-state-version"):
			reads.Add(1)
			id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/api/v2/workspaces/"), "/current-state-version")
			if tick == 5 && id == "ws-02" {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			processed := tick > 1 && !(tick == 2 && id == "ws-01")
			count := "10"
			if tick == 2 && id == "ws-02" {
				count = "null"
			}
			if tick >= 5 && id == "ws-01" {
				count = "17"
			}
			fmt.Fprintf(w, `{"data":{"type":"state-versions","id":%q,"attributes":{"created-at":%q,"serial":10,"resources-processed":%t,"billable-rum-count":%s}}}`, version(id), start.Format(time.RFC3339), processed, count)
		default:
			upstream.ServeHTTP(w, r)
		}
	}))
	defer ts.Close()

	cat := extendedCatalogue(t)
	store, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatal(err)
	}
	inv, err := inventory.NewCollector(inventory.Config{Writer: store, Catalogue: cat, Clock: clk.Now})
	if err != nil {
		t.Fatal(err)
	}
	coll, err := state.NewCollector(state.Config{Writer: store, Inventory: inv, Catalogue: cat, Clock: clk.Now})
	if err != nil {
		t.Fatal(err)
	}
	org := config.OrganizationConfig{Name: "example-org", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.Name, clk)
	// All 50 initial reads are unfinished. The second batch must reach ws-51.
	// The third handles the deferred workspace, unfinished and null counts,
	// and a missing relationship. The fourth needs no reads.
	for i, want := range []int32{50, 50, 4, 0, 2, 2, 0} {
		tick := int32(i + 1)
		scan.Store(tick)
		clk.Set(start.Add(time.Duration(i) * state.DefaultInterval))
		if _, err := inv.Collect(t.Context(), org, client); err != nil {
			t.Fatal(err)
		}
		snap, err := coll.Collect(t.Context(), org, client)
		if got := reads.Swap(0); got != want {
			t.Fatalf("scan %d: %d state reads, want %d (err=%v)", tick, got, want, err)
		}
		if tick == 5 {
			if err == nil {
				t.Fatal("expected failed scan")
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		if tick == 2 && !snap.Workspaces["ws-51"].HasState {
			t.Fatal("unfinished versions starved ws-51")
		}
		view := store.ReadAt(clk.Now())
		coverage := snapshot.CoverageHealthy
		if tick <= 2 {
			coverage = snapshot.CoveragePartial
		} else if len(snap.Workspaces) != 51 {
			t.Fatalf("scan %d: incomplete snapshot", tick)
		}
		if gauge, ok := findGauge(view, telemetry.MetricCollectionStatus, telemetry.ScopeOrganization, "org-example-01", "", "",
			telemetry.Attribute{Key: telemetry.AttrCollector, Value: "state"},
			telemetry.Attribute{Key: telemetry.AttrCoverage, Value: string(coverage)},
		); !ok || gauge.Value != 1 {
			t.Fatalf("scan %d: want %s coverage, got %+v", tick, coverage, view.Partitions)
		}
		if tick >= 4 {
			age, ok := findGauge(view, state.MetricStateAge, telemetry.ScopeWorkspace, "org-example-01", "prj-app-02", "ws-51")
			if !ok || age.Value != clk.Now().Sub(start).Seconds() {
				t.Fatalf("scan %d: cached age = %+v", tick, age)
			}
		}
		if tick >= 6 {
			ws := snap.Workspaces["ws-01"]
			if !ws.HasResourceDelta || (tick == 6 && ws.ResourceDelta != 7) || (tick == 7 && ws.ResourceDelta != 0) {
				t.Fatalf("scan %d: wrong recovery trend %+v", tick, ws)
			}
		}
	}
}

func TestStateDeniedRotation(t *testing.T) {
	for _, code := range []int{http.StatusForbidden, http.StatusNotFound} {
		t.Run(http.StatusText(code), func(t *testing.T) {
			clk := scheduler.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
			var reads, tick atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				reads.Add(1)
				w.Header().Set("Content-Type", "application/vnd.api+json")
				if r.URL.Path == "/api/v2/workspaces/ws-001/current-state-version" && (tick.Load() == 1 || tick.Load() == 5) {
					fmt.Fprintf(w, `{"data":{"type":"state-versions","id":"sv-%d","attributes":{"serial":%d,"resource-count":%d}}}`, tick.Load(), tick.Load(), tick.Load())
					return
				}
				w.WriteHeader(code)
				fmt.Fprintf(w, `{"errors":[{"status":"%d","title":"Inaccessible"}]}`, code)
			}))
			defer srv.Close()
			org := config.OrganizationConfig{Name: "example-org", ID: "org-example-01", APIURL: srv.URL}
			client := newTestClient(t, srv.URL, org.Name, clk)
			workspaces := make(map[string]inventory.WorkspaceRecord)
			var ids []string
			for i := 1; i <= 101; i++ {
				id := fmt.Sprintf("ws-%03d", i)
				ids = append(ids, id)
				workspaces[id] = inventory.WorkspaceRecord{ID: id, ProjectID: "prj-app-02"}
			}
			admitter, err := telemetry.NewEntityAdmitter(101)
			if err != nil {
				t.Fatal(err)
			}
			admission, err := admitter.Admit(org.ID, ids)
			if err != nil {
				t.Fatal(err)
			}
			inv := newStaticInventoryProvider()
			inv.Set(org.Name, inventory.OrgInventory{OrganizationName: org.Name, OrganizationID: org.ID, Workspaces: workspaces, Admission: admission})
			cat := extendedCatalogue(t)
			store, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
			if err != nil {
				t.Fatal(err)
			}
			coll, err := state.NewCollector(state.Config{Writer: store, Inventory: inv, Catalogue: cat, Clock: clk.Now})
			if err != nil {
				t.Fatal(err)
			}
			// The first batch has mixed access. It takes three more batches
			// to establish denial across the entire inventory.
			for i := int32(1); i <= 5; i++ {
				tick.Store(i)
				clk.Advance(state.DefaultInterval)
				inv.RefreshCollectedAt(org.Name, clk.Now())
				snap, err := coll.Collect(t.Context(), org, client)
				if got := reads.Swap(0); got != 50 {
					t.Fatalf("scan %d: %d reads, want 50", i, got)
				}
				want := snapshot.CoveragePartial
				if i == 4 {
					want = snapshot.CoverageDenied
					if schedule.ClassifyError(err).Kind != scheduler.ErrorDenied {
						t.Fatalf("scan 4: expected scheduler denial after full rotation, got %v", err)
					}
				} else if err != nil {
					t.Fatalf("scan %d: %v", i, err)
				}
				if got := store.ReadAt(clk.Now()).Partitions[0].Coverage; got != want {
					t.Fatalf("scan %d: coverage %s, want %s", i, got, want)
				}
				if i == 5 && snap.Workspaces["ws-001"].ResourceDelta != 4 {
					t.Fatalf("lost recovery trend: %+v", snap.Workspaces["ws-001"])
				}
			}
		})
	}
}

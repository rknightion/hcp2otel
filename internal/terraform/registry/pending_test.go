package registry_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
	"github.com/rknightion/hcp2otel/internal/terraform/registry"
)

// arrivingInventoryWriter lands the inventory while the registry is publishing,
// after that publication has already read it.
type arrivingInventoryWriter struct {
	snapshot.Writer
	inventory *stubInventory
	arriving  inventory.OrgInventory
}

func (w *arrivingInventoryWriter) Publish(update snapshot.PartitionUpdate) error {
	w.inventory.mu.Lock()
	w.inventory.snapshots["example-org"] = w.arriving
	w.inventory.mu.Unlock()
	return w.Writer.Publish(update)
}

func TestPublishPendingAfterInventoryArrivesDuringPublication(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)
	store, cat := newExtendedStore(t, clk)

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		writeJSONAPIPage(w, []map[string]any{}, nil, 1, 20, nil)
	}))
	defer ts.Close()

	inv := &stubInventory{snapshots: map[string]inventory.OrgInventory{}}
	coll, err := registry.NewCollector(registry.Config{
		Writer: &arrivingInventoryWriter{
			Writer:    store,
			inventory: inv,
			arriving: inventory.OrgInventory{
				OrganizationName: "example-org",
				OrganizationID:   "org-example-01",
				Host:             "127.0.0.1",
				CollectedAt:      start,
				Workspaces: map[string]inventory.WorkspaceRecord{
					"ws-1": {ID: "ws-1", TerraformVersion: "1.9.8"},
				},
			},
		},
		Catalogue: cat,
		Inventory: inv,
		Clock:     clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "example-org", ID: "org-example-01", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk)
	snap, err := coll.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if snap.InventoryAvailable {
		t.Fatal("the first publication must not have seen the inventory")
	}

	if err := coll.PublishPending(context.Background(), org.EffectiveName()); err != nil {
		t.Fatalf("PublishPending: %v", err)
	}
	for _, obs := range store.ReadAt(clk.Now()).Gauges {
		if obs.Instrument == registry.MetricVersionCount {
			return
		}
	}
	t.Fatal("Terraform version metrics are missing after PublishPending")
}

func TestPublishPendingSurvivesFailedReplacementScan(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)
	store, cat := newExtendedStore(t, clk)

	var failing atomic.Bool
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if failing.Load() {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		writeJSONAPIPage(w, []map[string]any{}, nil, 1, 20, nil)
	}))
	defer ts.Close()

	inv := &stubInventory{snapshots: map[string]inventory.OrgInventory{}}
	coll, err := registry.NewCollector(registry.Config{
		Writer:    store,
		Catalogue: cat,
		Inventory: inv,
		Clock:     clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "example-org", ID: "org-example-01", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk)
	if _, err := coll.Collect(context.Background(), org, client); err != nil {
		t.Fatalf("Collect: %v", err)
	}
	failing.Store(true)
	if _, err := coll.Collect(context.Background(), org, client); err == nil {
		t.Fatal("the replacement scan must fail")
	}

	inv.mu.Lock()
	inv.snapshots["example-org"] = inventory.OrgInventory{
		OrganizationName: "example-org",
		OrganizationID:   "org-example-01",
		Host:             "127.0.0.1",
		CollectedAt:      start,
		Workspaces: map[string]inventory.WorkspaceRecord{
			"ws-1": {ID: "ws-1", TerraformVersion: "1.9.8"},
		},
	}
	inv.mu.Unlock()

	if err := coll.PublishPending(context.Background(), org.EffectiveName()); err != nil {
		t.Fatalf("PublishPending: %v", err)
	}
	for _, obs := range store.ReadAt(clk.Now()).Gauges {
		if obs.Instrument == registry.MetricVersionCount {
			return
		}
	}
	t.Fatal("Terraform version metrics are missing after a failed replacement scan")
}

package snapshot_test

import (
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
)

func assertCollectionFailure(t *testing.T, view *snapshot.ReadView, orgID, collector, wantActive string) {
	t.Helper()
	for _, class := range telemetry.FailureClasses {
		obs, ok := findGauge(t, view, telemetry.MetricCollectionFailure, telemetry.ScopeOrganization, orgID, "",
			telemetry.Attribute{Key: telemetry.AttrCollector, Value: collector},
			telemetry.Attribute{Key: telemetry.AttrFailureClass, Value: class},
		)
		if !ok {
			t.Fatalf("missing %s for org=%s collector=%s failure_class=%s", telemetry.MetricCollectionFailure, orgID, collector, class)
		}
		want := 0.0
		if class == wantActive {
			want = 1.0
		}
		if obs.Value != want {
			t.Errorf("%s{collector=%s,failure_class=%s} = %v, want %v", telemetry.MetricCollectionFailure, collector, class, obs.Value, want)
		}
	}
}

func TestCollectionFailureGaugeFollowsSchedulerClass(t *testing.T) {
	t0 := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	clk := newFakeClock(t0)
	store, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	keyFor := func(collector string, scope telemetry.Scope) snapshot.PartitionKey {
		return snapshot.PartitionKey{Product: "terraform", Host: "app.terraform.io", OrganizationID: "org-alpha", Collector: collector, Scope: scope}
	}
	stacks := keyFor("stacks", telemetry.ScopeOrganization)
	if err := store.RecordFailure(stacks, snapshot.CoverageUnavailable, time.Minute, t0, "404"); err != nil {
		t.Fatalf("RecordFailure: %v", err)
	}

	// No scheduler result yet: class is none.
	assertCollectionFailure(t, store.Read(), "org-alpha", "stacks", "none")

	store.RecordFailureClass(stacks, "unavailable")
	assertCollectionFailure(t, store.Read(), "org-alpha", "stacks", "unavailable")

	store.RecordFailureClass(stacks, "transient")
	assertCollectionFailure(t, store.Read(), "org-alpha", "stacks", "transient")

	// Recovery clears the class.
	store.RecordFailureClass(stacks, "")
	assertCollectionFailure(t, store.Read(), "org-alpha", "stacks", "none")

	// Several partitions of one collector roll up to the most severe class, so a
	// transient or denied partition is never hidden behind an unavailable one.
	a := keyFor("inventory", telemetry.ScopeOrganization)
	b := keyFor("inventory", telemetry.ScopeProject)
	for _, k := range []snapshot.PartitionKey{a, b} {
		if err := store.RecordFailure(k, snapshot.CoverageUnavailable, time.Minute, t0, "x"); err != nil {
			t.Fatalf("RecordFailure %v: %v", k, err)
		}
	}
	store.RecordFailureClass(a, "unavailable")
	assertCollectionFailure(t, store.Read(), "org-alpha", "inventory", "unavailable")
	store.RecordFailureClass(b, "transient")
	assertCollectionFailure(t, store.Read(), "org-alpha", "inventory", "transient")
	store.RecordFailureClass(b, "denied")
	assertCollectionFailure(t, store.Read(), "org-alpha", "inventory", "denied")

	// Removing a partition forgets its class.
	store.RemovePartition(b)
	assertCollectionFailure(t, store.Read(), "org-alpha", "inventory", "unavailable")
}

func TestCollectionFailureClassReportedUnderNameResolvesToImmutableID(t *testing.T) {
	t0 := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	store, err := snapshot.NewStore(snapshot.WithClock(newFakeClock(t0).Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	byID := snapshot.PartitionKey{Product: "terraform", Host: "app.terraform.io", OrganizationID: "org-alpha", Collector: "stacks", Scope: telemetry.ScopeOrganization}
	byName := byID
	byName.OrganizationID = "alpha-name"
	if err := store.RecordFailure(byID, snapshot.CoverageUnavailable, time.Minute, t0, "404"); err != nil {
		t.Fatalf("RecordFailure: %v", err)
	}
	known := ""
	store.SetOrganizationIDResolver(func(name string) string {
		if name == "alpha-name" {
			return known
		}
		return ""
	})

	// ID not yet known: the class is not attributed and the name is never published.
	store.RecordFailureClass(byName, "unavailable")
	view := store.Read()
	assertCollectionFailure(t, view, "org-alpha", "stacks", "none")
	for _, g := range view.Gauges {
		if g.OrganizationID == "alpha-name" {
			t.Fatalf("name published as organisation ID: %+v", g)
		}
	}

	known = "org-alpha"
	assertCollectionFailure(t, store.Read(), "org-alpha", "stacks", "unavailable")
}

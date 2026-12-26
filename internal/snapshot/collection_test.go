package snapshot_test

import (
	"maps"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
)

func TestScheduledLastSuccessRollup(t *testing.T) {
	store, err := snapshot.NewStore(snapshot.WithScheduledCollections())
	if err != nil {
		t.Fatal(err)
	}
	at := time.Unix(1800000000, 0)
	a := snapshot.PartitionKey{Product: "terraform", Host: "a.invalid", OrganizationID: "org-alpha", Collector: "inventory", Scope: telemetry.ScopeOrganization}
	b := a
	b.Host = "b.invalid"
	for _, key := range []snapshot.PartitionKey{a, b} {
		if err := store.Publish(snapshot.PartitionUpdate{Key: key, Interval: time.Minute, Complete: true, CollectedAt: at, Coverage: snapshot.CoverageHealthy}); err != nil {
			t.Fatal(err)
		}
	}
	check := func(want time.Time) {
		t.Helper()
		obs, ok := findGauge(t, store.ReadAt(at.Add(time.Minute)), telemetry.MetricCollectionLastSuccess, a.Scope, a.OrganizationID, "",
			telemetry.Attribute{Key: telemetry.AttrCollector, Value: a.Collector})
		if ok != !want.IsZero() || ok && obs.Value != float64(want.Unix()) {
			t.Fatalf("last success = (%v, %v), want %v", obs.Value, ok, want)
		}
	}
	store.RecordJobSuccess(a, at.Add(time.Second))
	check(time.Time{}) // A publication alone is not a completed job.
	store.RecordJobSuccess(b, at.Add(2*time.Second))
	check(at.Add(time.Second))
	store.RecordJobSuccess(a, at.Add(3*time.Second))
	check(at.Add(2 * time.Second))
}

func TestRecordCollection(t *testing.T) {
	store, err := snapshot.NewStore()
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		org, class string
		errors     map[string]int
	}{
		{"org-alpha", "", nil},
		{"org-alpha", "", map[string]int{"denied": 2}},
		{"org-alpha", "transient", map[string]int{"transient": 1}},
		{"", "a class added later", map[string]int{"a class added later": 1}},
	} {
		if err := store.RecordCollection(c.org, "runs", c.class, 2*time.Second, c.errors); err != nil {
			t.Fatalf("RecordCollection(%+v): %v", c, err)
		}
	}

	type series struct {
		scope           telemetry.Scope
		org, name, kind string
	}
	key := func(scope telemetry.Scope, org string, attrs []telemetry.Attribute) series {
		k := series{scope: scope, org: org}
		for _, a := range attrs {
			switch a.Key {
			case "io.m7kni.exporter.collector.name":
				k.name = a.Value
			case "error.type":
				k.kind = a.Value
			}
		}
		return k
	}
	view := store.Read()
	durations, errs := map[series]uint64{}, map[series]float64{}
	for _, h := range view.Histograms {
		if h.Observation.Instrument == "io.m7kni.exporter.collector.duration" {
			durations[key(h.Observation.Scope, h.Observation.OrganizationID, h.Observation.Attributes)] = h.Observation.Histogram.Count
		}
	}
	for _, c := range view.Counters {
		if c.Observation.Instrument == "io.m7kni.exporter.collector.errors" {
			errs[key(c.Observation.Scope, c.Observation.OrganizationID, c.Observation.Attributes)] = c.Observation.Value
		}
	}
	org, global := telemetry.ScopeOrganization, telemetry.ScopeGlobal
	wantDurations := map[series]uint64{
		{org, "org-alpha", "runs", ""}:          2,
		{org, "org-alpha", "runs", "transient"}: 1,
		{global, "", "runs", "unknown"}:         1,
	}
	wantErrs := map[series]float64{
		{org, "org-alpha", "runs", "denied"}:    2,
		{org, "org-alpha", "runs", "transient"}: 1,
		{global, "", "runs", "unknown"}:         1,
	}
	if !maps.Equal(durations, wantDurations) {
		t.Errorf("durations = %v, want %v", durations, wantDurations)
	}
	if !maps.Equal(errs, wantErrs) {
		t.Errorf("errors = %v, want %v", errs, wantErrs)
	}
}

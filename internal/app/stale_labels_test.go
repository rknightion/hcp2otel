package app

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/checkpoint"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"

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

// TestRestoreSnapshotStateDropsNameLabelledSeriesOnce covers the wiring from the
// configured organisations through the persisted checkpoint into the store.
func TestRestoreSnapshotStateDropsNameLabelledSeriesOnce(t *testing.T) {
	cp, err := checkpoint.Open(t.TempDir(), nil)
	if err != nil {
		t.Fatalf("checkpoint.Open: %v", err)
	}
	t.Cleanup(func() { _ = cp.Close() })

	now := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	seed, err := snapshot.NewStore(snapshot.WithClock(func() time.Time { return now }))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	if err := seed.AddCounter(telemetry.NewCounter(
		telemetry.MetricRunCompleted, telemetry.ScopeOrganization, "example-org", 4,
		telemetry.Attribute{Key: telemetry.AttrOutcome, Value: "errored"},
		telemetry.Attribute{Key: telemetry.AttrOperation, Value: "plan_only"},
	)); err != nil {
		t.Fatalf("AddCounter: %v", err)
	}
	state := seed.ExportState()
	state.Version = 0 // written by a build older than the fix
	raw, err := json.Marshal(state)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	if _, err := cp.CommitPage(snapshotStateStreamKey, checkpoint.PageCommit{
		ActiveUpserts: []checkpoint.ActiveEntity{{ID: snapshotStateEntityID, LastSeen: now, Metadata: raw}},
	}); err != nil {
		t.Fatalf("CommitPage: %v", err)
	}

	fresh := func() *snapshot.Store {
		s, err := snapshot.NewStore(snapshot.WithClock(func() time.Time { return now }))
		if err != nil {
			t.Fatalf("NewStore: %v", err)
		}
		return s
	}
	store := fresh()
	orgs := []config.OrganizationConfig{{Name: "example-org"}}
	if err := restoreSnapshotState(cp, store, orgs, nil); err != nil {
		t.Fatalf("restoreSnapshotState: %v", err)
	}
	if got := store.Read().Counters; len(got) != 0 {
		t.Fatalf("name-labelled counters after restore = %+v, want none", got)
	}
}

// TestRestoreSnapshotStateKeepsCurrentFormatSeries proves the version marker
// survives the JSON checkpoint, so a name-only organisation whose resolved id
// equals its name keeps its counters across every restart.
func TestRestoreSnapshotStateKeepsCurrentFormatSeries(t *testing.T) {
	cp, err := checkpoint.Open(t.TempDir(), nil)
	if err != nil {
		t.Fatalf("checkpoint.Open: %v", err)
	}
	t.Cleanup(func() { _ = cp.Close() })

	now := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	seed, err := snapshot.NewStore(snapshot.WithClock(clock))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	if err := seed.AddCounter(telemetry.NewCounter(
		telemetry.MetricRunCompleted, telemetry.ScopeOrganization, "example-org", 4,
		telemetry.Attribute{Key: telemetry.AttrOutcome, Value: "errored"},
		telemetry.Attribute{Key: telemetry.AttrOperation, Value: "plan_only"},
	)); err != nil {
		t.Fatalf("AddCounter: %v", err)
	}
	raw, err := json.Marshal(seed.ExportState()) // current version, as PersistState writes it
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	if _, err := cp.CommitPage(snapshotStateStreamKey, checkpoint.PageCommit{
		ActiveUpserts: []checkpoint.ActiveEntity{{ID: snapshotStateEntityID, LastSeen: now, Metadata: raw}},
	}); err != nil {
		t.Fatalf("CommitPage: %v", err)
	}

	store, err := snapshot.NewStore(snapshot.WithClock(clock))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	orgs := []config.OrganizationConfig{{Name: "example-org"}}
	if err := restoreSnapshotState(cp, store, orgs, nil); err != nil {
		t.Fatalf("restoreSnapshotState: %v", err)
	}
	if got := store.Read().Counters; len(got) != 1 || got[0].Observation.Value != 4 {
		t.Fatalf("counters after restart = %+v, want the id-equals-name series (value 4) kept", got)
	}
}

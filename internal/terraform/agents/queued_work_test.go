package agents

import (
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
	"github.com/rknightion/hcp2otel/internal/terraform/runs"
)

type fakeActiveRuns struct {
	snap runs.ActiveSnapshot
	ok   bool
}

func (f fakeActiveRuns) ActiveSnapshot(string) (runs.ActiveSnapshot, bool) { return f.snap, f.ok }

type fakeInventory struct {
	inv inventory.OrgInventory
	ok  bool
}

func (f fakeInventory) Snapshot(string) (inventory.OrgInventory, bool) { return f.inv, f.ok }

func TestRunsQueuedWorkCountsAndWithholds(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	inv := inventory.OrgInventory{
		CollectedAt: now.Add(-time.Minute),
		Workspaces: map[string]inventory.WorkspaceRecord{
			"ws-a":   {ID: "ws-a", ExecutionMode: "agent", AgentPoolID: "apool-1"},
			"ws-b":   {ID: "ws-b", ExecutionMode: "agent", AgentPoolID: "apool-1"},
			"ws-rem": {ID: "ws-rem", ExecutionMode: "remote"},
		},
	}
	healthy := runs.ActiveSnapshot{
		CollectedAt: now.Add(-30 * time.Second),
		Coverage:    snapshot.CoverageHealthy,
		Runs: []runs.RunRecord{
			{ID: "r1", WorkspaceID: "ws-a", Status: "pending"},
			{ID: "r2", WorkspaceID: "ws-b", Status: "apply_queued"},
			{ID: "r3", WorkspaceID: "ws-a", Status: "planning"},
			{ID: "r4", WorkspaceID: "ws-rem", Status: "pending"},
		},
	}
	build := func(s runs.ActiveSnapshot, i inventory.OrgInventory) RunsQueuedWork {
		return RunsQueuedWork{
			Runs:      fakeActiveRuns{snap: s, ok: true},
			Inventory: fakeInventory{inv: i, ok: true},
			Clock:     func() time.Time { return now },
		}
	}

	got, ok := build(healthy, inv).QueuedRunsByPool("org")
	if !ok || got["apool-1"] != 2 || len(got) != 1 {
		t.Fatalf("QueuedRunsByPool = %v, %v; want {apool-1:2}, true", got, ok)
	}

	partial := healthy
	partial.Coverage = snapshot.CoveragePartial
	fallback := healthy
	fallback.UsedFallback = true
	staleRuns := healthy
	staleRuns.CollectedAt = now.Add(-time.Hour)
	unmapped := healthy
	unmapped.Runs = append(append([]runs.RunRecord{}, healthy.Runs...), runs.RunRecord{ID: "r5", WorkspaceID: "ws-gone", Status: "pending"})
	staleInv := inv
	staleInv.CollectedAt = now.Add(-time.Hour)

	for name, q := range map[string]RunsQueuedWork{
		"partial coverage":   build(partial, inv),
		"fallback scan":      build(fallback, inv),
		"stale runs":         build(staleRuns, inv),
		"unmapped workspace": build(unmapped, inv),
		"stale inventory":    build(healthy, staleInv),
		"runs unavailable":   {Runs: fakeActiveRuns{}, Inventory: fakeInventory{inv: inv, ok: true}, Clock: func() time.Time { return now }},
		"inventory missing":  {Runs: fakeActiveRuns{snap: healthy, ok: true}, Inventory: fakeInventory{}, Clock: func() time.Time { return now }},
	} {
		if got, ok := q.QueuedRunsByPool("org"); ok {
			t.Errorf("%s: QueuedRunsByPool = %v, true; want unknown", name, got)
		}
	}
}

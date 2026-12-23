package agents

import (
	"time"

	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
	"github.com/rknightion/hcp2otel/internal/terraform/runs"
)

// ActiveRunsProvider supplies the latest published active runs for an
// organization from memory. *runs.Collector implements it.
type ActiveRunsProvider interface {
	ActiveSnapshot(orgName string) (runs.ActiveSnapshot, bool)
}

// RunsQueuedWork is a QueuedWorkProvider that counts queued runs per agent
// pool by joining the runs collector's active-run snapshot to workspace pool
// assignments in the inventory snapshot. It reads published snapshots only and
// never calls HCP.
//
// Queued work is reported unknown (ok == false) rather than guessed when the
// runs read was partial or fallback-built, when either snapshot is older than
// its limit, or when a queued run cannot be mapped to a workspace.
type RunsQueuedWork struct {
	Runs      ActiveRunsProvider
	Inventory inventory.Provider
	// MaxAge bounds how old the runs snapshot may be
	// (defaults to DefaultInventoryMaxAge).
	MaxAge time.Duration
	// InventoryMaxAge bounds how old the inventory snapshot may be
	// (defaults to MaxAge).
	InventoryMaxAge time.Duration
	// Clock supplies the current time (defaults to time.Now).
	Clock func() time.Time
}

// QueuedRunsByPool implements QueuedWorkProvider.
func (q RunsQueuedWork) QueuedRunsByPool(orgName string) (map[string]int, bool) {
	if q.Runs == nil || q.Inventory == nil {
		return nil, false
	}
	maxAge := q.MaxAge
	if maxAge <= 0 {
		maxAge = DefaultInventoryMaxAge
	}
	inventoryMaxAge := q.InventoryMaxAge
	if inventoryMaxAge <= 0 {
		inventoryMaxAge = maxAge
	}
	now := time.Now()
	if q.Clock != nil {
		now = q.Clock()
	}

	active, ok := q.Runs.ActiveSnapshot(orgName)
	if !ok || active.Coverage != snapshot.CoverageHealthy || active.UsedFallback ||
		active.CollectedAt.IsZero() || now.Sub(active.CollectedAt) > maxAge {
		return nil, false
	}
	inv, ok := q.Inventory.Snapshot(orgName)
	if !ok || inv.CollectedAt.IsZero() || now.Sub(inv.CollectedAt) > inventoryMaxAge {
		return nil, false
	}

	byPool := make(map[string]int)
	for _, run := range active.Runs {
		if !isQueuedRunStatus(run.Status) {
			continue
		}
		ws, ok := inv.Workspaces[run.WorkspaceID]
		if !ok {
			return nil, false
		}
		if ws.ExecutionMode == "agent" && ws.AgentPoolID != "" {
			byPool[ws.AgentPoolID]++
		}
	}
	return byPool, true
}

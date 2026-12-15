package admin_test

import (
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/admin"
	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
)

// A name-only organisation's job is keyed by name until its ID is learned, but
// its partitions are published under the ID. The partition row must still pick
// up the job's failure class once the ID is known, and not before.
func TestBuildStatusReport_NameOnlyOrgJobClassJoinsPartition(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	const (
		orgName = "example-org"
		orgID   = "org-example-01"
	)
	snapStore, err := snapshot.NewStore(snapshot.WithClock(func() time.Time { return now }))
	if err != nil {
		t.Fatalf("snapshot.NewStore: %v", err)
	}
	key := snapshot.PartitionKey{
		Product:        "terraform",
		Host:           "app.terraform.io",
		OrganizationID: orgID,
		Collector:      "runs",
		Scope:          telemetry.ScopeOrganization,
	}
	if err := snapStore.Publish(snapshot.PartitionUpdate{
		Key:         key,
		Coverage:    snapshot.CoverageHealthy,
		CollectedAt: now.Add(-30 * time.Second),
		Interval:    5 * time.Minute,
		Complete:    true,
	}); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	jobKey := key
	jobKey.OrganizationID = scheduler.OrganizationPartitionID("", config.OrganizationConfig{Name: orgName})
	sched := staticSchedulerReader{stats: scheduler.SchedulerStats{
		Running: true,
		Jobs: []scheduler.JobStatus{{
			ID:             "job-1",
			Partition:      jobKey,
			Organization:   orgName,
			LastErrorClass: scheduler.ErrorPermanent,
		}},
	}}

	build := func(id string) admin.PartitionStatusView {
		report := admin.BuildStatusReport(admin.Config{
			SnapshotReader:  snapStore,
			SchedulerReader: sched,
			RuntimeProvider: func() admin.RuntimeState {
				return admin.RuntimeState{
					Started:       true,
					Organizations: []admin.OrganizationInfo{{Name: orgName, ID: id}},
				}
			},
		}, now)
		if len(report.Partitions) != 1 {
			t.Fatalf("partitions = %d, want 1", len(report.Partitions))
		}
		return report.Partitions[0]
	}

	if got := build("").FailureClass; got != admin.FailureNone {
		t.Errorf("ID unknown: FailureClass = %q, want %q", got, admin.FailureNone)
	}
	if got := build(orgID).FailureClass; got != admin.FailurePermanent {
		t.Errorf("ID learned: FailureClass = %q, want %q", got, admin.FailurePermanent)
	}
}

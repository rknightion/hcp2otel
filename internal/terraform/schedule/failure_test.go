package schedule_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/schedule"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

func TestRecordFailure(t *testing.T) {
	at := time.Unix(100, 0).UTC()
	interval := time.Minute
	key := snapshot.PartitionKey{
		Product: "terraform", Host: "api.example", OrganizationID: "org-example",
		Collector: "agents", Scope: telemetry.ScopeOrganization,
	}
	for _, tc := range []struct {
		name   string
		err    error
		format func(error) string
		want   snapshot.Coverage
		msg    string
	}{
		{"hidden", &transport.Error{Class: transport.ClassHidden}, func(error) string { return "access failed" }, snapshot.CoverageDenied, "access failed"},
		{"transient", errors.New("read failed"), error.Error, snapshot.CoverageUnavailable, "read failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, err := snapshot.NewStore()
			if err != nil {
				t.Fatal(err)
			}
			schedule.RecordFailure(t.Context(), store, key, interval, at, tc.err, tc.format)
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			schedule.RecordFailure(ctx, store, key, interval, at.Add(time.Second), context.Canceled, error.Error)

			parts := store.ReadAt(at.Add(time.Second)).Partitions
			if len(parts) != 1 {
				t.Fatalf("got %d partitions, want 1", len(parts))
			}
			got := parts[0]
			if got.Key != key || got.Coverage != tc.want || got.LastError != tc.msg || !got.LastAttemptAt.Equal(at) || got.Interval != interval {
				t.Fatalf("partition = %+v, want %v, message %q and attempt at %v with interval %v", got, tc.want, tc.msg, at, interval)
			}
		})
	}
}

type failureInventory map[string]string

func (i failureInventory) ResolvedOrganizationID(name string) string { return i[name] }

func TestFailurePartitionKey(t *testing.T) {
	org := config.OrganizationConfig{Name: "example", Alias: "alias"}
	want := snapshot.PartitionKey{
		Product: "terraform", Host: "api.example", OrganizationID: "org-example",
		Collector: "agents", Scope: telemetry.ScopeOrganization,
	}
	key, known := schedule.FailurePartitionKey("agents", "api.example", org, "", failureInventory{"alias": "org-example"})
	if !known || key != want {
		t.Fatalf("resolved key = %+v, known = %t; want %+v, true", key, known, want)
	}
	key, known = schedule.FailurePartitionKey("agents", "api.example", org, "", nil)
	if known || (key != snapshot.PartitionKey{}) {
		t.Fatalf("unresolved key = %+v, known = %t; want zero key, false", key, known)
	}
}

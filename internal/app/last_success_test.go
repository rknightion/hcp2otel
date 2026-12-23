package app_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/app"
	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/fixture"
)

func TestService_LastSuccessWithoutInventory(t *testing.T) {
	_, ts, err := fixture.StartTestServer(fixture.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer ts.Close()
	recv := newLocalOTLPReceiver(t)
	cfg := makeTwoOrgConfig(t, t.TempDir(), ts.URL, ts.URL, recv.URL(), true, true)
	cfg.Terraform.Organizations = cfg.Terraform.Organizations[:1]
	org := &cfg.Terraform.Organizations[0]
	id := org.ID
	org.ID = ""
	disabled := false
	org.Collectors = config.OrganizationCollectorsConfig{Inventory: &disabled, Agents: &disabled, Assessments: &disabled}
	org.Audit = config.OrganizationAuditConfig{Enabled: true, APIURL: ts.URL, Token: config.NewSecret("synthetic-audit")}
	clock := scheduler.NewFakeClock(time.Time{})
	svc, err := app.New(cfg, app.WithClock(clock), app.WithAdminListen("127.0.0.1:0"),
		app.WithPrometheusListen("127.0.0.1:0"), app.WithSchedulerInitialJitter(scheduler.NoJitter))
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer svc.Shutdown(context.Background())
	waitUntil(t, 5*time.Second, "runs and audit resolve the immutable ID without inventory", func() bool {
		fams, _ := scrapePrometheus(t, svc.PrometheusURL())
		seen := map[string]bool{}
		for _, m := range fams["io_m7kni_exporter_collector_last_success_timestamp_seconds"].GetMetric() {
			if promLabel(m, "hcp_organization_id") == id && m.GetGauge().GetValue() == float64(clock.Now().Unix()) {
				seen[promLabel(m, "io_m7kni_exporter_collector_name")] = true
			}
		}
		return seen["runs"] && seen["audit"]
	})
}

func TestService_LastSuccessfulJobCompletion(t *testing.T) {
	_, ts, err := fixture.StartTestServer(fixture.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer ts.Close()
	clock := scheduler.NewFakeClock(time.Time{})
	cfg := makeTwoOrgConfig(t, t.TempDir(), ts.URL, ts.URL, "", false, true)
	cfg.Terraform.Organizations = cfg.Terraform.Organizations[:1]
	org := &cfg.Terraform.Organizations[0]
	id := org.ID
	org.ID = ""
	svc, err := app.New(cfg, app.WithClock(clock), app.WithAdminListen("127.0.0.1:0"),
		app.WithPrometheusListen("127.0.0.1:0"), app.WithSchedulerInitialJitter(scheduler.NoJitter))
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer svc.Shutdown(context.Background())
	waitUntil(t, 5*time.Second, "inventory resolves the organisation", func() bool {
		return svc.InventoryCollector().ResolvedOrganizationID(org.Name) == id
	})

	// The scheduler keeps the configured name. The collector publishes under the learned ID.
	key := snapshot.PartitionKey{Product: "terraform", Host: "example.invalid", OrganizationID: org.Name,
		Collector: "stacks", Scope: telemetry.ScopeOrganization}
	published := key
	published.OrganizationID = id
	const interval = time.Minute
	start := clock.Now()
	err = svc.Scheduler().Register(scheduler.Job{Partition: key, Interval: interval,
		Run: func(context.Context, scheduler.RunContext) error {
			now := clock.Now()
			if err := svc.SnapshotStore().Publish(snapshot.PartitionUpdate{Key: published, Complete: true,
				Coverage: snapshot.CoverageHealthy, Interval: interval, CollectedAt: now.Add(-5 * time.Second)}); err != nil {
				t.Error(err)
				return err
			}
			if now.Equal(start.Add(interval)) {
				return errors.New("failure after publication")
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	for i, want := range []time.Time{start, start, start.Add(2 * interval)} {
		if i > 0 {
			clock.Advance(interval)
		}
		var got float64
		waitUntil(t, 5*time.Second, "scheduler result on /metrics", func() bool {
			fams, _ := scrapePrometheus(t, svc.PrometheusURL())
			var completed uint64
			got = 0
			for _, name := range []string{"io_m7kni_exporter_collector_duration_seconds", "io_m7kni_exporter_collector_last_success_timestamp_seconds"} {
				for _, m := range fams[name].GetMetric() {
					if promLabel(m, "hcp_organization_id") == id && promLabel(m, "io_m7kni_exporter_collector_name") == "stacks" {
						completed += m.GetHistogram().GetSampleCount()
						got += m.GetGauge().GetValue()
					}
				}
			}
			return completed == uint64(i+1)
		})
		if got != float64(want.Unix()) {
			t.Errorf("run %d: last success = %.0f, want completion %d", i+1, got, want.Unix())
		}
		var status snapshot.PartitionStatus
		for _, p := range svc.SnapshotReader().Read().Partitions {
			if p.Key == published {
				status = p
			}
		}
		publishedAt := clock.Now().Add(-5 * time.Second)
		if status.Age != 5*time.Second || !status.LastSuccessAt.Equal(publishedAt) || !status.ExpiresAt.Equal(publishedAt.Add(3*interval)) {
			t.Errorf("run %d: age and expiry must follow publication at %v, got %+v", i+1, publishedAt, status)
		}
	}
}

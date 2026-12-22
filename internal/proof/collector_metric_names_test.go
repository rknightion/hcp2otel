package proof

import (
	"context"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"

	"github.com/rknightion/hcp2otel/internal/app"
	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/scheduler"
)

// TestProof_InProcess_CollectorMetricNames runs the real service and reads the
// names it shares with other exporters from its scrape endpoint and OTLP output.
// The names are literals here because dashboards and alerts depend on them. The
// inventory collector succeeds. The stacks collector never does.
func TestProof_InProcess_CollectorMetricNames(t *testing.T) {
	const (
		lastSuccess = "io_m7kni_exporter_collector_last_success_timestamp_seconds"
		duration    = "io_m7kni_exporter_collector_duration_seconds"
		errorsTotal = "io_m7kni_exporter_collector_errors_total"
		orgID       = "org-proof-01"
	)
	canaries := NewCanarySet("collectornames")
	up := NewUpstream(t, UpstreamOptions{
		OrgName: "proof-org", OrgID: orgID,
		ProjectCount: 1, WorkspaceCount: 2, RunsPerPage: 5,
		Canaries: canaries,
	})
	up.SetFault("/api/v2/organizations/proof-org/stacks", &RouteFault{StatusCode: 404, Detail: "synthetic plan without stacks"})

	sink := NewOTLPReceiver(t)
	cfg := makeInProcConfig(t.TempDir(), up.URL(), sink.URL(), canaries)
	org := &cfg.Terraform.Organizations[0]
	org.Audit = config.OrganizationAuditConfig{}
	org.NativeMetrics = config.OrganizationNativeMetricsConfig{}
	org.Collectors = config.OrganizationCollectorsConfig{Stacks: true}
	cfg.Scheduler.StacksInterval = config.Duration(300 * time.Millisecond)

	started := time.Now()
	svc, err := app.New(cfg,
		app.WithAdminListen("127.0.0.1:0"),
		app.WithPrometheusListen("127.0.0.1:0"),
		app.WithOTLPMetricsInterval(200*time.Millisecond),
		app.WithSchedulerInitialJitter(scheduler.NoJitter),
	)
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = svc.Shutdown(context.Background()) }()

	var fams map[string]*dto.MetricFamily
	find := func(family, collector, errorType string) *dto.Metric {
		for _, m := range fams[family].GetMetric() {
			if PromLabel(m, "hcp_organization_id") == orgID && PromLabel(m, "io_m7kni_exporter_collector_name") == collector &&
				PromLabel(m, "error_type") == errorType {
				return m
			}
		}
		return nil
	}
	WaitUntil(t, 20*time.Second, "shared collector metric names on /metrics", func() bool {
		var err error
		fams, _, err = ScrapeProm(svc.PrometheusURL())
		return err == nil && find(lastSuccess, "inventory", "") != nil && find(duration, "inventory", "") != nil &&
			find(duration, "stacks", "unavailable") != nil && find(errorsTotal, "stacks", "unavailable") != nil
	})

	if at := find(lastSuccess, "inventory", "").GetGauge().GetValue(); at < float64(started.Unix()) || at > float64(time.Now().Unix()+1) {
		t.Errorf("inventory last success = %v, want a Unix time within this test", at)
	}
	if m := find(lastSuccess, "stacks", ""); m != nil {
		t.Errorf("stacks never succeeded but reports a last success: %v", m)
	}
	if m := find(duration, "stacks", ""); m != nil {
		t.Errorf("failed stacks collection has a duration without error_type: %v", m)
	}
	for _, m := range fams[errorsTotal].GetMetric() {
		if PromLabel(m, "io_m7kni_exporter_collector_name") == "inventory" {
			t.Errorf("successful inventory collection counted an error: %v", m)
		}
	}
	failed := find(duration, "stacks", "unavailable").GetHistogram().GetSampleCount()
	if n := find(errorsTotal, "stacks", "unavailable").GetCounter().GetValue(); n < 1 || n > float64(failed) {
		t.Errorf("stacks errors = %v over %d failed collections, want one for each", n, failed)
	}
	if fams["hcp2otel_collection_last_success_seconds"] != nil {
		t.Error("the replaced last success metric is still exported")
	}
	for _, name := range []string{"last_success.timestamp", "duration", "errors"} {
		name = "io.m7kni.exporter.collector." + name
		WaitUntil(t, 10*time.Second, name+" over OTLP", func() bool { return sink.HasMetric(name) })
	}
}

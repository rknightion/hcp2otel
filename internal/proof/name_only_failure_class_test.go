package proof

import (
	"context"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/app"
	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/scheduler"
)

// TestProof_InProcess_NameOnlyOrganisationFailureClassUsesImmutableID runs the
// real service with an organisation configured by name only and a plan that
// answers the stacks list with 404. Scheduler jobs are keyed by the name until
// the ID is known, but hcp2otel_collection_failure must be published under the
// immutable ID, or the alert join never matches and a stable unavailable
// capability keeps paging.
func TestProof_InProcess_NameOnlyOrganisationFailureClassUsesImmutableID(t *testing.T) {
	const orgName, orgID = "proof-org", "org-proof-02"
	canaries := NewCanarySet("failureclass")
	up := NewUpstream(t, UpstreamOptions{
		OrgName:        orgName,
		OrgID:          orgID,
		ProjectCount:   1,
		WorkspaceCount: 2,
		RunsPerPage:    5,
		Canaries:       canaries,
	})
	up.SetFault("/api/v2/organizations/"+orgName+"/stacks", &RouteFault{StatusCode: 404, Detail: "synthetic plan without stacks"})

	otlpRecv := NewOTLPReceiver(t)
	cfg := makeInProcConfig(t.TempDir(), up.URL(), otlpRecv.URL(), canaries)
	org := &cfg.Terraform.Organizations[0]
	org.ID = ""
	org.Audit = config.OrganizationAuditConfig{}
	org.NativeMetrics = config.OrganizationNativeMetricsConfig{}
	org.Collectors = config.OrganizationCollectorsConfig{Stacks: true}
	cfg.Scheduler.StacksInterval = config.Duration(300 * time.Millisecond)

	svc, err := app.New(cfg,
		app.WithAdminListen("127.0.0.1:0"),
		app.WithPrometheusListen("127.0.0.1:0"),
		app.WithSchedulerInitialJitter(scheduler.NoJitter),
	)
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = svc.Shutdown(context.Background()) }()

	WaitUntil(t, 30*time.Second, "stacks failure_class=unavailable under the immutable organisation ID", func() bool {
		fams, _, err := ScrapeProm(svc.PrometheusURL())
		if err != nil {
			return false
		}
		for _, m := range fams["hcp2otel_collection_failure"].GetMetric() {
			if PromLabel(m, "hcp_organization_id") == orgID && PromLabel(m, "io_m7kni_exporter_collector_name") == "stacks" &&
				PromLabel(m, "failure_class") == "unavailable" && m.GetGauge().GetValue() == 1 {
				return true
			}
		}
		return false
	})
}

package proof

import (
	"context"
	"strings"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"

	"github.com/rknightion/hcp2otel/internal/app"
	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/telemetry"
)

// TestProof_InProcess_RequestMetricUsesImmutableOrganizationID runs the real
// service against a local fake upstream with an organisation configured by
// name only (no id), the shape of a typical deployment. Every organisation
// scoped http_client_request_duration_seconds series must carry the immutable
// organisation ID, exactly like every other scoped family, and the
// configured organisation name must never appear as that label's value.
// Requests made before the ID is known (the organisation metadata fetch) are
// counted at global scope with no organisation label.
func TestProof_InProcess_RequestMetricUsesImmutableOrganizationID(t *testing.T) {
	canaries := NewCanarySet("reqcount")
	up := NewUpstream(t, UpstreamOptions{
		OrgName:        "proof-org",
		OrgID:          "org-proof-01",
		ProjectCount:   2,
		WorkspaceCount: 10,
		BusyRunPages:   1,
		RunsPerPage:    10,
		Canaries:       canaries,
	})
	otlpRecv := NewOTLPReceiver(t)
	cfg := makeInProcConfig(t.TempDir(), up.URL(), otlpRecv.URL(), canaries)
	org := &cfg.Terraform.Organizations[0]
	org.ID = ""
	org.Audit = config.OrganizationAuditConfig{}
	org.NativeMetrics = config.OrganizationNativeMetricsConfig{}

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

	var fams map[string]*dto.MetricFamily
	var raw string
	WaitUntil(t, 10*time.Second, "inventory published and request series recorded", func() bool {
		f, r, err := ScrapeProm(svc.PrometheusURL())
		if err != nil {
			return false
		}
		fams, raw = f, r
		_, inv := SumPromScope(f, "hcp_terraform_workspace_count", telemetry.ScopeOrganization, "org-proof-01")
		n, reqs := SumPromScope(f, "http_client_request_duration_seconds", telemetry.ScopeOrganization, "")
		return inv && reqs && n >= 3
	})

	mf := fams["http_client_request_duration_seconds"]
	for _, m := range mf.GetMetric() {
		scope := PromLabel(m, "scope")
		id := PromLabel(m, "hcp_organization_id")
		switch scope {
		case string(telemetry.ScopeOrganization):
			if id != "org-proof-01" {
				t.Errorf("organisation scoped request series has hcp_organization_id=%q, want the immutable ID org-proof-01 (route %q)",
					id, PromLabel(m, "route_template"))
			}
		case string(telemetry.ScopeGlobal):
			if id != "" {
				t.Errorf("global request series must carry no hcp_organization_id, got %q", id)
			}
		default:
			t.Errorf("unexpected scope %q on request series", scope)
		}
	}
	for _, l := range strings.Split(raw, "\n") {
		if strings.HasPrefix(l, "http_client_request_duration_seconds") && strings.Contains(l, "proof-org\"") {
			t.Errorf("the configured organisation name leaked into a request series: %s", l)
		}
	}
}

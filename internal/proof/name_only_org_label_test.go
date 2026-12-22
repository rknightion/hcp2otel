package proof

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"

	"github.com/rknightion/hcp2otel/internal/app"
	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/telemetry"
)

// nameOnlyCollectorFamilies lists every per-organisation collector family the
// service wires when all optional collectors are enabled. Each must publish
// nothing under the configured organisation name while the immutable ID is
// unknown.
var nameOnlyCollectorFamilies = []string{
	"inventory", "runs", "assessments", "agents", "policy", "cost",
	"run_details", "tokens", "stacks", "registry", "governance", "state",
	"subscription", "vcs", "module_usage",
}

// TestProof_InProcess_NameOnlyOrganisationNeverLeaksNameAsID runs the real
// service with an organisation configured by name only, all optional
// collectors enabled, and an upstream whose organisation metadata read fails.
// The first inventory scan therefore fails and no collector can learn the
// immutable ID. The configured name must not appear as any
// hcp_organization_id label value or as an organization_id field on /status.
// The failures stay visible through the global-scope request series and the
// scheduler job summaries, and after the upstream recovers every family
// publishes under the immutable ID.
func TestProof_InProcess_NameOnlyOrganisationNeverLeaksNameAsID(t *testing.T) {
	const orgName, orgID = "proof-org", "org-proof-01"
	canaries := NewCanarySet("nameonly")
	up := NewUpstream(t, UpstreamOptions{
		OrgName:        orgName,
		OrgID:          orgID,
		ProjectCount:   2,
		WorkspaceCount: 6,
		RunsPerPage:    5,
		Canaries:       canaries,
	})
	up.SetFault("/api/v2/organizations/"+orgName, &RouteFault{StatusCode: 500, Detail: "synthetic outage"})

	otlpRecv := NewOTLPReceiver(t)
	cfg := makeInProcConfig(t.TempDir(), up.URL(), otlpRecv.URL(), canaries)
	org := &cfg.Terraform.Organizations[0]
	org.ID = ""
	org.Audit = config.OrganizationAuditConfig{}
	org.NativeMetrics = config.OrganizationNativeMetricsConfig{}
	org.Collectors = config.OrganizationCollectorsConfig{
		Policies: true, CostEstimates: true, RunDetails: true, Tokens: true,
		Stacks: true, Registry: true, Governance: true, State: true,
		Subscriptions: true, VCS: true,
	}
	fast := config.Duration(300 * time.Millisecond)
	cfg.Scheduler.PoliciesInterval = fast
	cfg.Scheduler.CostEstimatesInterval = fast
	cfg.Scheduler.RunDetailsInterval = fast
	cfg.Scheduler.StacksInterval = fast
	cfg.Scheduler.RegistryInterval = fast
	cfg.Scheduler.GovernanceInterval = fast
	cfg.Scheduler.StateInterval = fast
	cfg.Scheduler.SubscriptionsInterval = fast
	cfg.Scheduler.VCSInterval = fast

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

	status := func() map[string]any {
		_, raw, err := HTTPGet(svc.AdminURL() + "/status")
		if err != nil {
			return nil
		}
		var doc map[string]any
		if json.Unmarshal(raw, &doc) != nil {
			return nil
		}
		return doc
	}
	jobFailures := func(doc map[string]any) map[string]float64 {
		out := map[string]float64{}
		jobs, _ := doc["scheduler"].(map[string]any)["Jobs"].([]any)
		for _, j := range jobs {
			jm, _ := j.(map[string]any)
			part, _ := jm["Partition"].(map[string]any)
			name, _ := part["Collector"].(string)
			runs, _ := jm["total_runs"].(float64)
			fails, _ := jm["total_failures"].(float64)
			if runs >= 1 {
				out[name] = fails
			}
		}
		return out
	}

	var doc map[string]any
	WaitUntil(t, 20*time.Second, "every collector family to run against the failing upstream", func() bool {
		doc = status()
		if doc == nil {
			return false
		}
		got := jobFailures(doc)
		for _, fam := range nameOnlyCollectorFamilies {
			if _, ok := got[fam]; !ok {
				return false
			}
		}
		return true
	})

	// Failures are visible through the scheduler's own job summaries.
	for fam, fails := range jobFailures(doc) {
		if fails == 0 {
			t.Errorf("collector %q reports no failed runs on /status although the first inventory scan fails", fam)
		}
	}

	fams, raw, err := ScrapeProm(svc.PrometheusURL())
	if err != nil {
		t.Fatal(err)
	}
	assertNameNeverAnID(t, orgName, fams, raw, doc)

	// ...and through the global-scope request series, which carry no
	// organisation label while the ID is unknown.
	var failedGlobal bool
	for _, m := range fams["http_client_request_duration_seconds"].GetMetric() {
		if PromLabel(m, "scope") == string(telemetry.ScopeGlobal) && strings.HasPrefix(PromLabel(m, "http_response_status_code"), "5") {
			failedGlobal = true
		}
	}
	if !failedGlobal {
		t.Errorf("no global-scope 5xx request series series: the failed organisation read is invisible\n%s", raw)
	}

	// Recovery: once the upstream answers, every family publishes under the
	// immutable ID and the name still never appears as an ID.
	up.ClearFaults()
	WaitUntil(t, 30*time.Second, "collectors to publish under the immutable organisation ID", func() bool {
		f, r, err := ScrapeProm(svc.PrometheusURL())
		if err != nil {
			return false
		}
		fams, raw = f, r
		seen := map[string]bool{}
		for _, m := range f["hcp2otel_collection_status"].GetMetric() {
			if PromLabel(m, "hcp_organization_id") == orgID {
				seen[PromLabel(m, "io_m7kni_exporter_collector_name")] = true
			}
		}
		for _, fam := range nameOnlyCollectorFamilies {
			if !seen[fam] {
				return false
			}
		}
		return true
	})
	assertNameNeverAnID(t, orgName, fams, raw, status())
}

func assertNameNeverAnID(t *testing.T, name string, fams map[string]*dto.MetricFamily, raw string, doc map[string]any) {
	t.Helper()
	for fam, mf := range fams {
		for _, m := range mf.GetMetric() {
			if id := PromLabel(m, "hcp_organization_id"); id == name {
				t.Errorf("family %s carries the configured organisation name as hcp_organization_id: %v", fam, m.GetLabel())
			}
		}
	}
	var walk func(path string, v any)
	walk = func(path string, v any) {
		switch x := v.(type) {
		case map[string]any:
			for k, c := range x {
				if s, ok := c.(string); ok && s == name &&
					strings.EqualFold(strings.ReplaceAll(k, "_", ""), "organizationid") {
					t.Errorf("/status %s.%s carries the configured organisation name as an ID", path, k)
				}
				walk(path+"."+k, c)
			}
		case []any:
			for i, c := range x {
				walk(path+"[]"+string(rune('0'+i%10)), c)
			}
		}
	}
	walk("$", doc)
}

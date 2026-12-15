package nativemetrics_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/nativemetrics"
)

// Family names, types and labels in these fixtures follow the HashiCorp
// "Organization metrics" page for HCP Terraform
// (https://developer.hashicorp.com/terraform/cloud-docs/users-teams-organizations/organizations/metrics).
// All identifiers are synthetic.

const (
	unmatchedInstrument = "hcp.terraform.native.families.unmatched"
	projectsInstrument  = "hcp.terraform.native.project.count"
)

// scrapeOnce runs one scrape and returns every published observation: gauges as
// read back from the store, plus the counter deltas of the scrape.
func scrapeOnce(t *testing.T, body string) map[string]float64 {
	t.Helper()
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	cat, err := nativemetrics.DefaultCatalogueWithExtra()
	if err != nil {
		t.Fatalf("DefaultCatalogueWithExtra: %v", err)
	}
	store, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(func() time.Time { return now }))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	collector, err := nativemetrics.NewCollector(nativemetrics.Config{
		Client:         &stubFetcher{origin: "https://api.cloud.hashicorp.com", org: "example-org", body: []byte(body)},
		OrganizationID: "org-example-01",
		Interval:       time.Minute,
		MaxSampleAge:   5 * time.Minute,
		OverlapPolicy:  nativemetrics.OverlapPreferAPI,
		Catalogue:      cat,
		Writer:         store,
		Clock:          func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}
	res, err := collector.CollectOnce(context.Background())
	if err != nil {
		t.Fatalf("CollectOnce: %v", err)
	}
	return observationIndex(append(append([]telemetry.Observation{}, store.ReadAt(now).Gauges...), res.CounterDeltas...))
}

// observationIndex keys every observation by instrument, scope, project,
// workspace and attributes so tests can assert exact values and series counts.
func observationIndex(obs []telemetry.Observation) map[string]float64 {
	out := make(map[string]float64)
	for _, o := range obs {
		key := fmt.Sprintf("%s|%s|p=%s|w=%s|%s", o.Instrument, o.Scope, o.ProjectID, o.WorkspaceID, attrSummary(o))
		out[key] += o.Value
	}
	return out
}

func countInstrument(idx map[string]float64, instrument string) int {
	n := 0
	for k := range idx {
		if strings.HasPrefix(k, instrument+"|") {
			n++
		}
	}
	return n
}

func TestDocumentedFamilyNamesAreAccepted(t *testing.T) {
	body := strings.Join([]string{
		"# TYPE terraform_run_phase_transitions_total counter",
		`terraform_run_phase_transitions_total{organization_id="org-example-01",workspace_id="ws-aaa",phase="planning"} 3`,
		`terraform_run_phase_transitions_total{organization_id="org-example-01",workspace_id="ws-bbb",phase="planning"} 4`,
		`terraform_run_phase_transitions_total{organization_id="org-example-01",workspace_id="ws-aaa",phase="applying"} 1`,
		"# TYPE terraform_run_status_total counter",
		`terraform_run_status_total{organization_id="org-example-01",workspace_id="ws-aaa",run_status="applied"} 2`,
		`terraform_run_status_total{organization_id="org-example-01",workspace_id="ws-bbb",run_status="applied"} 5`,
		`terraform_run_status_total{organization_id="org-example-01",workspace_id="ws-aaa",run_status="errored"} 1`,
		"# TYPE terraform_concurrent_remote_runs gauge",
		`terraform_concurrent_remote_runs{organization_id="org-example-01",project="prj-app-02"} 2`,
		"# TYPE terraform_workspace_resources gauge",
		`terraform_workspace_resources{organization_id="org-example-01",workspace_id="ws-aaa"} 42`,
		"# TYPE terraform_organization_team_token_age_days gauge",
		`terraform_organization_team_token_age_days{organization_id="org-example-01",age_bucket="30-60"} 3`,
		`terraform_organization_team_token_age_days{organization_id="org-example-01",age_bucket="60-90"} 1`,
		`terraform_organization_team_token_age_days{organization_id="org-example-01",age_bucket="365+"} 2`,
		"# TYPE terraform_projects gauge",
		`terraform_projects{organization_id="org-example-01"} 6`,
		"# TYPE terraform_workspace_current_run_status_count gauge",
		`terraform_workspace_current_run_status_count{organization_id="org-example-01",project_id="prj-app-02",status="applied"} 4`,
		"",
	}, "\n")

	idx := scrapeOnce(t, body)

	want := map[string]float64{
		"hcp.terraform.native.run.transitions|organization|p=|w=|phase=planning":                         7,
		"hcp.terraform.native.run.transitions|organization|p=|w=|phase=applying":                         1,
		"hcp.terraform.native.run.completed|organization|p=|w=|status=applied":                           7,
		"hcp.terraform.native.run.completed|organization|p=|w=|status=errored":                           1,
		"hcp.terraform.native.run.concurrent|project|p=prj-app-02|w=|":                                   2,
		"hcp.terraform.native.workspace.managed_resources|workspace|p=|w=ws-aaa|":                        42,
		"hcp.terraform.native.team_token.age.count|organization|p=|w=|age_bucket=30-90d":                 4,
		"hcp.terraform.native.team_token.age.count|organization|p=|w=|age_bucket=90d+":                   2,
		projectsInstrument + "|organization|p=|w=|":                                                      6,
		"hcp.terraform.native.workspace.current_run_status.count|project|p=prj-app-02|w=|status=applied": 4,
	}
	for k, v := range want {
		got, ok := idx[k]
		if !ok || got != v {
			t.Errorf("%s = (%v, %v), want %v", k, got, ok, v)
		}
	}
	// Per-workspace source series collapse: no workspace attribute on run counters.
	if n := countInstrument(idx, "hcp.terraform.native.run.transitions"); n != 2 {
		t.Errorf("run.transitions series = %d, want 2 (one per phase)", n)
	}
	if n := countInstrument(idx, "hcp.terraform.native.run.completed"); n != 2 {
		t.Errorf("run.completed series = %d, want 2 (one per status)", n)
	}
}

func TestDocumentedRunCounterCardinalityIsBoundedByEnums(t *testing.T) {
	lines := []string{"# TYPE terraform_run_status_total counter"}
	for i := range 200 {
		lines = append(lines, fmt.Sprintf(
			`terraform_run_status_total{organization_id="org-example-01",workspace_id="ws-%03d",run_status="applied"} 1`, i))
	}
	idx := scrapeOnce(t, strings.Join(lines, "\n")+"\n")
	if n := countInstrument(idx, "hcp.terraform.native.run.completed"); n != 1 {
		t.Fatalf("run.completed series = %d, want 1 for 200 workspaces", n)
	}
	if got := idx["hcp.terraform.native.run.completed|organization|p=|w=|status=applied"]; got != 200 {
		t.Fatalf("run.completed applied = %v, want 200", got)
	}
}

func TestLegacyAndDocumentedNamesInOnePayloadAreNotDoubleCounted(t *testing.T) {
	body := strings.Join([]string{
		"# TYPE terraform_run_transitions_total counter",
		`terraform_run_transitions_total{organization_id="org-example-01",phase="planning"} 5`,
		"# TYPE terraform_run_phase_transitions_total counter",
		`terraform_run_phase_transitions_total{organization_id="org-example-01",workspace_id="ws-aaa",phase="planning"} 5`,
		"",
	}, "\n")
	idx := scrapeOnce(t, body)
	if got := idx["hcp.terraform.native.run.transitions|organization|p=|w=|phase=planning"]; got != 5 {
		t.Fatalf("run.transitions planning = %v, want 5", got)
	}
}

func TestUnmatchedTerraformFamiliesAreCountedAndKnownOnesAreNot(t *testing.T) {
	body := strings.Join([]string{
		// Runtime metric: not a terraform_ family, ignored silently.
		"# TYPE go_goroutines gauge",
		"go_goroutines 42",
		// Documented but deliberately unmapped (unbounded or histogram): not a rename signal.
		"# TYPE terraform_workspace_current_run_status gauge",
		`terraform_workspace_current_run_status{organization_id="org-example-01",project_id="prj-app-02",workspace_id="ws-aaa",status="applied"} 1`,
		"# TYPE terraform_vcs_egress_request_duration_seconds histogram",
		`terraform_vcs_egress_request_duration_seconds_bucket{organization_id="org-example-01",le="+Inf"} 1`,
		`terraform_vcs_egress_request_duration_seconds_sum{organization_id="org-example-01"} 1`,
		`terraform_vcs_egress_request_duration_seconds_count{organization_id="org-example-01"} 1`,
		// Two families no mapping knows: a future rename.
		"# TYPE terraform_run_phase_changes_total counter",
		`terraform_run_phase_changes_total{organization_id="org-example-01",phase="planning"} 1`,
		"# TYPE terraform_team_token_ages gauge",
		`terraform_team_token_ages{organization_id="org-example-01"} 1`,
		"",
	}, "\n")
	idx := scrapeOnce(t, body)
	if got, ok := idx[unmatchedInstrument+"|organization|p=|w=|"]; !ok || got != 2 {
		t.Fatalf("unmatched gauge = (%v, %v), want 2", got, ok)
	}

	// A payload with only known families reports an explicit zero.
	idx = scrapeOnce(t, "# TYPE terraform_projects gauge\nterraform_projects{organization_id=\"org-example-01\"} 1\n")
	if got, ok := idx[unmatchedInstrument+"|organization|p=|w=|"]; !ok || got != 0 {
		t.Fatalf("unmatched gauge = (%v, %v), want explicit 0", got, ok)
	}
	// Absent families emit nothing (no fabricated zero for projects).
	idx = scrapeOnce(t, "# TYPE terraform_team_token_ages gauge\nterraform_team_token_ages{organization_id=\"org-example-01\"} 1\n")
	if countInstrument(idx, projectsInstrument) != 0 {
		t.Fatalf("projects gauge emitted without its family: %v", idx)
	}
}

package proof

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/app"
	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/scheduler"
)

// TestProof_InProcess_NameOnlyOrganisationJobsKeyedByConfigPosition runs the
// real service with two organisations: one configured with an immutable ID and,
// second in the configuration, one configured by name only with every optional
// collector and the audit trail enabled. Scheduler job IDs on /status must
// never embed the configured name: the name-only organisation's jobs are keyed
// by its configuration position (org#2) and the other organisation's by its
// ID. The key is fixed for the life of the process, so the job IDs do not
// change once the immutable ID is learned, and the job summaries then show
// that ID in their partition.
func TestProof_InProcess_NameOnlyOrganisationJobsKeyedByConfigPosition(t *testing.T) {
	const orgName, orgID = "proof-org", "org-proof-03"
	const otherName, otherID = "proof-other", "org-proof-09"
	canaries := NewCanarySet("jobkey")
	up := NewUpstream(t, UpstreamOptions{
		OrgName:        orgName,
		OrgID:          orgID,
		ProjectCount:   1,
		WorkspaceCount: 2,
		RunsPerPage:    5,
		Canaries:       canaries,
	})

	otlpRecv := NewOTLPReceiver(t)
	cfg := makeInProcConfig(t.TempDir(), up.URL(), otlpRecv.URL(), canaries)
	named := cfg.Terraform.Organizations[0]
	named.ID = ""
	named.NativeMetrics = config.OrganizationNativeMetricsConfig{}
	named.Collectors = config.OrganizationCollectorsConfig{
		Policies: true, CostEstimates: true, RunDetails: true, Tokens: true,
		Stacks: true, Registry: true, Governance: true, State: true,
		Subscriptions: true, VCS: true,
	}
	other := config.OrganizationConfig{
		Name:      otherName,
		ID:        otherID,
		Principal: named.Principal,
		Token:     config.NewSecret(canaries.APIToken),
	}
	cfg.Terraform.Organizations = []config.OrganizationConfig{other, named}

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

	type jobView struct {
		id, org, collector, partitionOrgID string
	}
	jobs := func() []jobView {
		_, raw, err := HTTPGet(svc.AdminURL() + "/status")
		if err != nil {
			return nil
		}
		var doc map[string]any
		if json.Unmarshal(raw, &doc) != nil {
			return nil
		}
		var out []jobView
		list, _ := doc["scheduler"].(map[string]any)["Jobs"].([]any)
		for _, j := range list {
			jm, _ := j.(map[string]any)
			part, _ := jm["Partition"].(map[string]any)
			v := jobView{}
			v.id, _ = jm["id"].(string)
			v.org, _ = jm["organization"].(string)
			v.collector, _ = part["Collector"].(string)
			v.partitionOrgID, _ = part["OrganizationID"].(string)
			out = append(out, v)
		}
		return out
	}

	var first []jobView
	WaitUntil(t, 10*time.Second, "/status to list the scheduler jobs", func() bool {
		first = jobs()
		return len(first) > 0
	})

	idsOf := func(js []jobView) map[string]bool {
		out := map[string]bool{}
		for _, j := range js {
			out[j.id] = true
		}
		return out
	}
	namedJobs := 0
	for _, j := range first {
		if strings.Contains(j.id, orgName) {
			t.Errorf("job %q (collector %q) embeds the configured organisation name in its ID", j.id, j.collector)
		}
		switch j.org {
		case orgName:
			namedJobs++
			if !strings.Contains(j.id, "/org#2/") {
				t.Errorf("name-only organisation job %q is not keyed by its configuration position org#2", j.id)
			}
		case otherName:
			if !strings.Contains(j.id, "/"+otherID+"/") {
				t.Errorf("job %q of the organisation configured with an ID is not keyed by that ID", j.id)
			}
		}
	}
	// Every collector family plus the lazy audit job.
	if want := len(nameOnlyCollectorFamilies) + 1; namedJobs != want {
		t.Errorf("name-only organisation has %d jobs on /status, want %d", namedJobs, want)
	}

	// Once inventory has learned the immutable ID the job summaries show it,
	// and no job has been re-keyed.
	var later []jobView
	WaitUntil(t, 20*time.Second, "the name-only organisation's job summaries to show the immutable ID", func() bool {
		later = jobs()
		for _, j := range later {
			if j.org == orgName && j.collector == "inventory" {
				return j.partitionOrgID == orgID
			}
		}
		return false
	})
	before, after := idsOf(first), idsOf(later)
	if len(before) != len(after) {
		t.Errorf("job count changed from %d to %d once the ID was learned", len(before), len(after))
	}
	for id := range before {
		if !after[id] {
			t.Errorf("job %q was re-keyed once the immutable ID was learned", id)
		}
	}
}

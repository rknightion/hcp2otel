package assessments_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/otlp"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/terraform/assessments"
	"github.com/rknightion/hcp2otel/internal/terraform/fixture"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
)

func TestWorkspaceSnapshotsBeyondMetricLimit(t *testing.T) {
	clk := scheduler.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	srv, ts, err := fixture.StartTestServer(fixture.Options{Clock: clk})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ts.Close)
	org := config.OrganizationConfig{Name: "example-org", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.Name, clk, 1)
	store, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatal(err)
	}
	workspaces, err := inventory.NewCollector(inventory.Config{Writer: store, Clock: clk.Now, WorkspaceLimit: new(int)})
	if err != nil {
		t.Fatal(err)
	}
	assessor, err := assessments.NewCollector(assessments.Config{
		Writer: store, Clock: clk.Now, WorkspaceLimit: new(int), Inventory: workspaces,
	})
	if err != nil {
		t.Fatal(err)
	}
	inv, err := workspaces.Collect(t.Context(), org, client)
	if err != nil {
		t.Fatal(err)
	}
	health, err := assessor.CollectAt(t.Context(), org, client, clk.Now(), time.Minute)
	if err != nil {
		t.Fatal(err)
	}

	byID := map[string]map[string]string{}
	for _, e := range assessments.WorkspaceSnapshots(inv, health, true, clk.Now()) {
		if e.EventName != "hcp.terraform.workspace.snapshot" || e.OrganizationID != "org-example-01" ||
			e.ProjectID != inv.Workspaces[e.WorkspaceID].ProjectID || byID[e.WorkspaceID] != nil {
			t.Fatalf("unexpected or duplicate event: %+v", e)
		}
		e.EventID = "example-snapshot"
		clean, err := otlp.SanitizeLogEvent(e, clk.Now())
		if err != nil {
			t.Fatal(err)
		}
		byID[e.WorkspaceID] = clean.Attributes
	}
	for _, id := range []string{"ws-ex-01", "ws-ex-02", "ws-ex-03", "ws-ex-04", "ws-ex-05"} {
		if byID[id] == nil {
			t.Errorf("missing snapshot for %s", id)
		}
	}
	for key, want := range map[string]string{
		"execution_mode": "remote", "locked": "false", "terraform_version": "1.9.8",
		"resource_count": "42", "current_rum_count": "42", "current_run_status": "applied",
		"assessment_result": "drifted", "resources_drifted": "2", "resources_undrifted": "40",
		"checks_passed": "4", "checks_failed": "0", "checks_errored": "0", "checks_unknown": "0",
		"run_failures": "2", "policy_check_failures": "1", "kpi_runs": "40", "vcs_provider": "none",
		"plan_duration_average_seconds": "45", "apply_duration_average_seconds": "120",
		"auto_apply": "false", "setting_global_remote_state_enabled": "false",
		"setting_project_remote_state_enabled": "true", "setting_allow_destroy_plan_enabled": "true",
		"latest_change_at": "2026-12-12T11:30:00Z",
	} {
		if got := byID["ws-ex-01"][key]; got != want {
			t.Errorf("snapshot %s = %q, want %q", key, got, want)
		}
	}
	if byID["ws-ex-03"]["resource_count"] != "0" || byID["ws-ex-03"]["assessment_result"] != "disabled" {
		t.Errorf("absent RUM should not hide the known total or health: %v", byID["ws-ex-03"])
	}
	for _, key := range []string{"current_rum_count", "run_failures", "checks_failed", "resources_drifted"} {
		if _, ok := byID["ws-ex-03"][key]; ok {
			t.Errorf("unknown %s reported on ws-ex-03", key)
		}
	}
	// A failed scan retains the last successful assessment for the same
	// window as the metric. Fresh inventory must not renew that window.
	for id := range inv.Workspaces {
		srv.AddFault(fixture.FaultRule{Route: "/api/v2/workspaces/" + id + "/current-assessment-result", Kind: fixture.FaultForbidden})
	}
	clk.Advance(snapshot.DefaultStaleMultiplier * time.Minute)
	if _, err := assessor.CollectAt(t.Context(), org, client, clk.Now(), time.Minute); err == nil {
		t.Fatal("expected all assessment reads to be denied")
	}
	cached, ok := assessor.Snapshot(org.Name)
	if !ok || !cached.CollectedAt.Equal(health.CollectedAt) {
		t.Fatal("expected previous successful assessment")
	}
	for _, step := range []time.Duration{0, time.Second} {
		clk.Advance(step)
		fresh, err := workspaces.Collect(t.Context(), org, client)
		if err != nil {
			t.Fatal(err)
		}
		rows := assessments.WorkspaceSnapshots(fresh, cached, true, clk.Now())
		if len(rows) != len(inv.Workspaces) || rows[0].Attributes["resource_count"] != "42" {
			t.Fatal("lost inventory after assessment denial")
		}
		for _, key := range []string{"assessment_result", "resources_drifted", "resources_undrifted", "checks_passed", "checks_failed"} {
			if _, present := rows[0].Attributes[key]; present != (step == 0) {
				t.Errorf("%s present=%v at expiry + %s", key, present, step)
			}
		}
	}
	// Successful assessments must not advance the inventory clock.
	srv.ClearFaults()
	clk.Set(inv.CollectedAt.Add(snapshot.DefaultStaleMultiplier * config.DefaultInventoryInterval))
	for _, step := range []time.Duration{0, time.Second} {
		clk.Advance(step)
		live, err := assessor.Collect(t.Context(), org, client)
		if err != nil {
			t.Fatal(err)
		}
		rows := assessments.WorkspaceSnapshots(inv, live, true, clk.Now())
		if step == 0 && len(rows) != len(inv.Workspaces) || step > 0 && len(rows) > 0 {
			t.Errorf("got %d workspace snapshots at inventory expiry + %s", len(rows), step)
		}
	}
}

func TestWorkspaceSnapshotAllowlistAndHealthOptOut(t *testing.T) {
	total, rum := 27, 14
	inv := inventory.OrgInventory{OrganizationID: "org-example", ExpiresAt: time.Unix(200, 0), Workspaces: map[string]inventory.WorkspaceRecord{
		"ws-safe": {
			Name: "canary-name", CurrentRunStatus: "plan_queued", TerraformVersion: "1.14.0-rc.2",
			HasVCSRepo: true, VCSProvider: "github", ResourceAllCount: &total, ResourceCount: &rum,
		},
		"ws-unsafe": {
			ExecutionMode: "canary-mode", CurrentRunStatus: "canary-status", TerraformVersion: "1.9.8, canary-version",
			HasVCSRepo: true, VCSProvider: "https://example.invalid/canary-url", Settings: map[string]bool{"canary-key": true},
		},
		"ws-constraint": {TerraformVersion: ">= 1.10, < 2"},
		"ws-secret":     {TerraformVersion: "1.2.3+atlas" + "v1.canary-test"},
	}}
	health := assessments.OrgAssessments{ExpiresAt: time.Unix(200, 0), OrganizationID: "org-example", Workspaces: map[string]assessments.WorkspaceAssessment{
		"ws-safe": {Result: assessments.ResultDrifted, ResourcesDrifted: &rum, ChecksPassed: &total},
	}}
	events := assessments.WorkspaceSnapshots(inv, health, false, time.Unix(100, 0))
	if len(events) != len(inv.Workspaces) {
		t.Fatalf("disabling health detail left %d of %d workspace snapshots", len(events), len(inv.Workspaces))
	}
	for _, e := range events {
		if strings.Contains(fmt.Sprint(e), "canary") {
			t.Errorf("unexpected raw field on %s", e.WorkspaceID)
		}
		for _, key := range []string{"assessment_result", "resources_drifted", "checks_passed", "locked", "auto_apply"} {
			if _, ok := e.Attributes[key]; ok {
				t.Errorf("disabled or unknown %s exported for %s", key, e.WorkspaceID)
			}
		}
		a := e.Attributes
		switch e.WorkspaceID {
		case "ws-safe":
			if a["resource_count"] != "27" || a["current_rum_count"] != "14" ||
				a["terraform_version"] != "1.14.0-rc.2" || a["current_run_status"] != "plan_queued" || a["vcs_provider"] != "github" {
				t.Errorf("incorrect detail: %v", a)
			}
		case "ws-constraint":
			if a["terraform_version"] != ">= 1.10, < 2" {
				t.Errorf("lost version constraint: %v", a)
			}
		}
	}
}

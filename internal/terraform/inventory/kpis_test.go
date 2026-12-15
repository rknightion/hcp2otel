package inventory_test

import (
	"context"
	"fmt"
	"math"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
)

const kpiOrgID = "org-synth-1"

func collectKPIs(t *testing.T, ws []syntheticWorkspace, limit *int, start time.Time) []telemetry.Observation {
	t.Helper()
	clk := scheduler.NewFakeClock(start)
	mock := newSyntheticInventoryServer()
	mock.workspaces = ws
	ts := httptest.NewServer(mock)
	t.Cleanup(ts.Close)

	store, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	coll, err := inventory.NewCollector(inventory.Config{Writer: store, Clock: clk.Now, WorkspaceLimit: limit})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}
	org := config.OrganizationConfig{Name: "synth-org", ID: kpiOrgID, APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk, 1)
	if _, err := coll.Collect(context.Background(), org, client); err != nil {
		t.Fatalf("Collect: %v", err)
	}
	return store.ReadAt(start).Gauges
}

func attrOf(o telemetry.Observation, key string) string {
	for _, a := range o.Attributes {
		if a.Key == key {
			return a.Value
		}
	}
	return ""
}

func wsValue(obs []telemetry.Observation, metric, wsID string) (float64, bool) {
	for _, o := range obs {
		if o.Instrument == metric && o.Scope == telemetry.ScopeWorkspace && o.WorkspaceID == wsID {
			return o.Value, true
		}
	}
	return 0, false
}

func countAt(obs []telemetry.Observation, metric string, scope telemetry.Scope, projectID string, attrs map[string]string) (float64, bool) {
	for _, o := range obs {
		if o.Instrument != metric || o.Scope != scope || o.ProjectID != projectID {
			continue
		}
		match := true
		for k, v := range attrs {
			if attrOf(o, k) != v {
				match = false
			}
		}
		if match {
			return o.Value, true
		}
	}
	return 0, false
}

func TestWorkspaceKPIGaugesConvertUnitsAndOmitNull(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	ws := []syntheticWorkspace{
		{ID: "ws-k1", ProjectID: "prj-a", ExecutionMode: "remote", Extra: map[string]any{
			"run-failures": 3, "policy-check-failures": 0, "workspace-kpis-runs-count": 12,
			"plan-duration-average": 90500, "apply-duration-average": 2500.5,
		}},
		{ID: "ws-k2", ProjectID: "prj-a", ExecutionMode: "remote", Extra: map[string]any{
			"run-failures": nil, "policy-check-failures": nil, "workspace-kpis-runs-count": nil,
			"plan-duration-average": nil, "apply-duration-average": nil,
		}},
		{ID: "ws-k3", ProjectID: "prj-b", ExecutionMode: "local"}, // attributes absent entirely
	}
	obs := collectKPIs(t, ws, nil, start)

	want := map[string]float64{
		telemetry.MetricWorkspaceRunFailures:  3,
		telemetry.MetricWorkspacePolicyFails:  0, // a reported zero is a real zero
		telemetry.MetricWorkspaceKPIRuns:      12,
		telemetry.MetricWorkspacePlanAverage:  90.5,
		telemetry.MetricWorkspaceApplyAverage: 2.5005,
	}
	for metric, v := range want {
		got, ok := wsValue(obs, metric, "ws-k1")
		if !ok || math.Abs(got-v) > 1e-9 {
			t.Errorf("%s ws-k1 = %v (present=%v), want %v", metric, got, ok, v)
		}
		for _, id := range []string{"ws-k2", "ws-k3"} {
			if _, ok := wsValue(obs, metric, id); ok {
				t.Errorf("%s emitted a point for %s whose upstream value is null or absent", metric, id)
			}
		}
	}
	// KPI families are workspace-scoped only: no organisation or project rollup.
	for _, o := range obs {
		if _, isKPI := want[o.Instrument]; isKPI && o.Scope != telemetry.ScopeWorkspace {
			t.Errorf("%s emitted at %s scope, want workspace only", o.Instrument, o.Scope)
		}
	}
}

func TestWorkspaceKPIGaugesRespectAdmissionCap(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	var ws []syntheticWorkspace
	for i := 0; i < 6; i++ {
		ws = append(ws, syntheticWorkspace{
			ID: fmt.Sprintf("ws-cap-%d", i), ProjectID: "prj-a", ExecutionMode: "remote",
			Extra: map[string]any{
				"run-failures": i, "policy-check-failures": i, "workspace-kpis-runs-count": i,
				"plan-duration-average": 1000, "apply-duration-average": 1000,
				"latest-change-at": "2026-12-11T12:00:00Z", "queue-all-runs": true,
			},
		})
	}
	limit := 2
	obs := collectKPIs(t, ws, &limit, start)

	for _, metric := range []string{
		telemetry.MetricWorkspaceRunFailures, telemetry.MetricWorkspacePolicyFails, telemetry.MetricWorkspaceKPIRuns,
		telemetry.MetricWorkspacePlanAverage, telemetry.MetricWorkspaceApplyAverage,
	} {
		n := 0
		for _, o := range obs {
			if o.Instrument == metric {
				n++
			}
		}
		if n != 2 {
			t.Errorf("%s emitted %d series with workspace limit 2, want 2", metric, n)
		}
	}
	// Posture rollups count every visible workspace regardless of admission.
	if v, ok := countAt(obs, telemetry.MetricWorkspaceIdleCount, telemetry.ScopeOrganization, "", map[string]string{"idle_band": "0-7d"}); !ok || v != 6 {
		t.Errorf("idle 0-7d org count = %v (present=%v), want 6 despite admission cap", v, ok)
	}
	if v, ok := countAt(obs, telemetry.MetricWorkspaceSettingCount, telemetry.ScopeOrganization, "", map[string]string{"setting": "queue_all_runs", "enabled": "true"}); !ok || v != 6 {
		t.Errorf("setting org count = %v (present=%v), want 6", v, ok)
	}
	for _, o := range obs {
		if (o.Instrument == telemetry.MetricWorkspaceIdleCount || o.Instrument == telemetry.MetricWorkspaceSettingCount) && o.Scope == telemetry.ScopeWorkspace {
			t.Errorf("%s emitted at workspace scope", o.Instrument)
		}
	}
}

func TestWorkspaceIdleBands(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	ago := func(d time.Duration) string { return start.Add(-d).Format(time.RFC3339) }
	day := 24 * time.Hour
	mk := func(id, project string, latest any) syntheticWorkspace {
		extra := map[string]any{}
		if latest != nil {
			extra["latest-change-at"] = latest
		}
		return syntheticWorkspace{ID: id, ProjectID: project, ExecutionMode: "remote", Extra: extra}
	}
	ws := []syntheticWorkspace{
		mk("ws-i1", "prj-a", ago(time.Hour)),
		mk("ws-i2", "prj-a", ago(7*day-time.Second)),
		mk("ws-i3", "prj-a", ago(7*day)),
		mk("ws-i4", "prj-b", ago(30*day)),
		mk("ws-i5", "prj-b", ago(90*day)),
		mk("ws-i6", "prj-b", nil),
		mk("ws-i7", "prj-b", start.Add(time.Hour).Format(time.RFC3339)), // clock skew: ahead of collection
	}
	obs := collectKPIs(t, ws, nil, start)

	type key struct {
		scope   telemetry.Scope
		project string
		band    string
	}
	want := map[key]float64{
		{telemetry.ScopeOrganization, "", "0-7d"}:    3,
		{telemetry.ScopeOrganization, "", "7-30d"}:   1,
		{telemetry.ScopeOrganization, "", "30-90d"}:  1,
		{telemetry.ScopeOrganization, "", "90d+"}:    1,
		{telemetry.ScopeOrganization, "", "unknown"}: 1,
		{telemetry.ScopeProject, "prj-a", "0-7d"}:    2,
		{telemetry.ScopeProject, "prj-a", "7-30d"}:   1,
		{telemetry.ScopeProject, "prj-b", "0-7d"}:    1,
		{telemetry.ScopeProject, "prj-b", "30-90d"}:  1,
		{telemetry.ScopeProject, "prj-b", "90d+"}:    1,
		{telemetry.ScopeProject, "prj-b", "unknown"}: 1,
	}
	got := map[key]float64{}
	for _, o := range obs {
		if o.Instrument == telemetry.MetricWorkspaceIdleCount {
			got[key{o.Scope, o.ProjectID, attrOf(o, "idle_band")}] = o.Value
		}
	}
	if len(got) != len(want) {
		t.Errorf("idle series = %v, want %v", got, want)
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("idle %+v = %v, want %v", k, got[k], v)
		}
	}
}

func TestWorkspaceSettingPosture(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	ws := []syntheticWorkspace{
		{ID: "ws-s1", ProjectID: "prj-a", ExecutionMode: "remote", Extra: map[string]any{
			"queue-all-runs": true, "global-remote-state": true, "allow-destroy-plan": false,
			"auto-destroy-at": "2027-01-01T00:00:00Z", "locked-reason": "do not export", "description": "do not export",
		}},
		{ID: "ws-s2", ProjectID: "prj-a", ExecutionMode: "remote", Extra: map[string]any{
			"queue-all-runs": false, "global-remote-state": nil, "auto-destroy-at": nil,
		}},
		{ID: "ws-s3", ProjectID: "prj-b", ExecutionMode: "remote"}, // nothing reported
	}
	obs := collectKPIs(t, ws, nil, start)

	check := func(scope telemetry.Scope, project, setting, enabled string, want float64) {
		t.Helper()
		got, ok := countAt(obs, telemetry.MetricWorkspaceSettingCount, scope, project, map[string]string{"setting": setting, "enabled": enabled})
		if want == 0 {
			if ok {
				t.Errorf("%s/%s %s=%s present (%v), want absent", scope, project, setting, enabled, got)
			}
			return
		}
		if !ok || got != want {
			t.Errorf("%s/%s %s=%s = %v (present=%v), want %v", scope, project, setting, enabled, got, ok, want)
		}
	}
	check(telemetry.ScopeOrganization, "", "queue_all_runs", "true", 1)
	check(telemetry.ScopeOrganization, "", "queue_all_runs", "false", 1)
	check(telemetry.ScopeProject, "prj-a", "queue_all_runs", "true", 1)
	check(telemetry.ScopeProject, "prj-a", "queue_all_runs", "false", 1)
	// A null setting is unknown and must not be counted as disabled.
	check(telemetry.ScopeOrganization, "", "global_remote_state", "true", 1)
	check(telemetry.ScopeOrganization, "", "global_remote_state", "false", 0)
	check(telemetry.ScopeOrganization, "", "allow_destroy_plan", "false", 1)
	check(telemetry.ScopeOrganization, "", "auto_destroy_scheduled", "true", 1)
	check(telemetry.ScopeOrganization, "", "auto_destroy_scheduled", "false", 1)
	// A workspace reporting nothing contributes to no setting series.
	check(telemetry.ScopeProject, "prj-b", "queue_all_runs", "true", 0)
	check(telemetry.ScopeProject, "prj-b", "queue_all_runs", "false", 0)
	for _, o := range obs {
		if o.Instrument == telemetry.MetricWorkspaceSettingCount && o.ProjectID == "prj-b" {
			t.Errorf("unexpected setting series for a workspace that reported no settings: %+v", o)
		}
	}
}

func TestEmptyOrganizationReportsZeroIdleCount(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	obs := collectKPIs(t, nil, nil, start)
	var idle []telemetry.Observation
	for _, o := range obs {
		if o.Instrument == telemetry.MetricWorkspaceIdleCount {
			idle = append(idle, o)
		}
	}
	if len(idle) != 1 || idle[0].Scope != telemetry.ScopeOrganization || idle[0].Value != 0 || attrOf(idle[0], "idle_band") != "unknown" {
		t.Fatalf("empty org idle observations = %+v, want one explicit zero", idle)
	}
}

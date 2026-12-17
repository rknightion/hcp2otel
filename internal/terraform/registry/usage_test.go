package registry_test

import (
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/otlp"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
	"github.com/rknightion/hcp2otel/internal/terraform/registry"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

// HashiCorp's Explorer reference lists the modules fields without a sample.
// The envelope and hyphenated keys are inferred from its workspaces example.
func moduleRow(id, source, version, names string, count int) map[string]any {
	return map[string]any{
		"type": "visibility-module", "id": id,
		"attributes": map[string]any{
			"name": "net", "source": source, "version": version,
			"workspaces": names, "workspace-count": count,
		},
	}
}

func TestModuleUsageByVersion(t *testing.T) {
	clk := scheduler.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	store, cat := newExtendedStore(t, clk)
	inv := &stubInventory{snapshots: map[string]inventory.OrgInventory{
		"example": {
			OrganizationID: "org-example", CollectedAt: clk.Now(),
			Workspaces: map[string]inventory.WorkspaceRecord{
				"ws-a": {Name: "a-blue", ProjectID: "prj-blue"},
				"ws-b": {Name: "b-green", ProjectID: "prj-green"},
				"ws-c": {Name: "c-blue", ProjectID: "prj-blue"},
				"ws-d": {Name: "d-green", ProjectID: "prj-green"},
			},
		},
	}}
	const private = "app.terraform.io/team/net/aws"
	var reads atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reads.Add(1)
		switch {
		case r.URL.Path == "/api/v2/organizations/example/explorer" && r.URL.Query().Get("type") == "modules":
			if r.URL.Query().Get("page[number]") == "2" {
				writeJSONAPIPage(w, []map[string]any{
					moduleRow("row-3", private+"//modules/subnet", "1.0.0", "a-blue", 1),
					moduleRow("row-4", private, "1.2.0", "d-green", 1),
				}, nil, 2, 2, nil)
				return
			}
			next := 2
			writeJSONAPIPage(w, []map[string]any{
				moduleRow("row-1", private, "1.0.0", "a-blue, a-blue, b-green", 2),
				moduleRow("row-2", private, "1.1.0+build.3", "c-blue", 1),
			}, nil, 1, 2, &next)
		case r.URL.Path == "/api/v2/organizations/example/registry-modules":
			writeJSONAPIPage(w, []map[string]any{{
				"type": "registry-modules", "id": "mod-net", "attributes": map[string]any{
					"namespace": "team", "name": "net", "provider": "aws", "registry-name": "private",
					"version-statuses": []map[string]string{
						{"version": "1.2.0", "status": "ok"},
						{"version": "2.0.0-rc.1", "status": "ok"},
						{"version": "2.1.0", "status": "failed"},
					},
				},
			}}, nil, 1, 20, nil)
		default:
			t.Errorf("unexpected module request %v", r.URL)
			http.NotFound(w, r)
		}
	}))
	defer ts.Close()

	var logs []otlp.LogEvent
	var snapshots int
	c, err := registry.NewCollector(registry.Config{
		Writer: store, Catalogue: cat, Inventory: inv, Clock: clk.Now,
		OnModuleSnapshot: func(org config.OrganizationConfig, at time.Time, events []otlp.LogEvent) {
			logs = append(logs, events...)
			snapshots++
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	org := config.OrganizationConfig{Name: "example", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.Name, clk)
	scan := func() map[string]float64 {
		t.Helper()
		logs = nil
		reads.Store(0)
		job := c.ModuleJob(org, client)
		if err := job.Run(t.Context(), scheduler.RunContext{}); err != nil {
			t.Fatal(err)
		}
		if got := reads.Load(); got != 3 {
			t.Fatalf("got %d requests, want two Explorer pages and one registry page", got)
		}
		view := store.ReadAt(clk.Now())
		if len(view.Partitions) != 1 || view.Partitions[0].Coverage != snapshot.CoverageHealthy {
			t.Fatalf("coverage: %+v", view.Partitions)
		}
		observed := map[string]float64{}
		for _, obs := range view.Gauges {
			attrs := map[string]string{}
			for _, attr := range obs.Attributes {
				attrs[attr.Key] = attr.Value
			}
			switch obs.Instrument {
			case registry.MetricModuleWorkspaceCount:
				key := strings.Join([]string{string(obs.Scope), obs.ProjectID, attrs["module"], attrs["module_version"], attrs["source_type"], attrs["version_status"]}, "|")
				observed[key] = obs.Value
			case registry.MetricModuleLatestVersionInfo:
				observed["latest|"+attrs["module"]+"|"+attrs["module_version"]] = obs.Value
			case telemetry.MetricCardinalityExcluded:
				observed["excluded|"+attrs["entity_type"]] = obs.Value
			}
		}
		return observed
	}
	checkLogs := func() {
		t.Helper()
		got := map[string]string{}
		for _, ev := range logs {
			if ev.EventName != "hcp.terraform.module.usage" || ev.OrganizationID != "org-example" || ev.Attributes["module"] != "team/net/aws" || ev.Attributes["source_type"] != "private" {
				t.Fatalf("unexpected usage log: %+v", ev)
			}
			got[ev.WorkspaceID] = ev.ProjectID + "|" + ev.Attributes["module_version"] + "|" + ev.Attributes["version_status"]
		}
		want := map[string]string{
			"ws-a": "prj-blue|1.0.0|outdated", "ws-b": "prj-green|1.0.0|outdated",
			"ws-c": "prj-blue|1.1.0+build.3|outdated", "ws-d": "prj-green|1.2.0|current",
		}
		if len(logs) != 4 || !maps.Equal(got, want) {
			t.Fatalf("usage log records: %+v", logs)
		}
	}

	full := map[string]float64{
		"organization||team/net/aws|1.0.0|private|outdated":            2,
		"project|prj-blue|team/net/aws|1.0.0|private|outdated":         1,
		"project|prj-green|team/net/aws|1.0.0|private|outdated":        1,
		"organization||team/net/aws|1.1.0+build.3|private|outdated":    1,
		"project|prj-blue|team/net/aws|1.1.0+build.3|private|outdated": 1,
		"organization||team/net/aws|1.2.0|private|current":             1,
		"project|prj-green|team/net/aws|1.2.0|private|current":         1,
		"latest|team/net/aws|1.2.0":                                    1,
		"excluded|module_version":                                      0,
	}
	if got := scan(); !maps.Equal(got, full) {
		t.Fatalf("full usage points = %v, want %v", got, full)
	}
	checkLogs()
	limit := 1
	org.Signals.ModuleUsage.Limit = &limit
	limited := map[string]float64{
		"organization||team/net/aws|1.0.0|private|outdated":     2,
		"project|prj-blue|team/net/aws|1.0.0|private|outdated":  1,
		"project|prj-green|team/net/aws|1.0.0|private|outdated": 1,
		"organization||other|other|unknown|unknown":             2,
		"project|prj-blue|other|other|unknown|unknown":          1,
		"project|prj-green|other|other|unknown|unknown":         1,
		"latest|team/net/aws|1.2.0":                             1,
		"excluded|module_version":                               2,
	}
	if got := scan(); !maps.Equal(got, limited) {
		t.Fatalf("limited usage points = %v, want %v", got, limited)
	}
	checkLogs()
	off := false
	org.Signals.ModuleUsage.Metrics = &off
	if got := scan(); len(got) != 0 {
		t.Fatalf("logs only still published %v", got)
	}
	checkLogs()
	org.Signals.ModuleUsage = config.ModuleUsageConfig{Logs: &off}
	if got := scan(); !maps.Equal(got, full) || len(logs) != 0 || snapshots != 3 {
		t.Fatalf("metrics only produced %v and %v", got, logs)
	}
	org.Signals.ModuleUsage = config.ModuleUsageConfig{Include: []string{"^absent/"}}
	if got := scan(); !maps.Equal(got, map[string]float64{"excluded|module_version": 0}) || len(logs) != 0 || snapshots != 4 {
		t.Fatalf("expected an empty snapshot and no prior module series, got %v and %v", got, logs)
	}
}

func TestModuleUsagePrivacyAndDeniedAccess(t *testing.T) {
	for _, code := range []int{403, 404} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			clk := scheduler.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
			store, cat := newExtendedStore(t, clk)
			inv := &stubInventory{snapshots: map[string]inventory.OrgInventory{
				"example": {
					OrganizationID: "org-example", CollectedAt: clk.Now(),
					Workspaces: map[string]inventory.WorkspaceRecord{"ws-one": {Name: "blue", ProjectID: "prj-test"}},
				},
			}}
			var denied atomic.Bool
			var reads atomic.Int32
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				reads.Add(1)
				if r.URL.Path == "/api/v2/organizations/example/registry-modules" {
					w.WriteHeader(http.StatusForbidden)
					return
				}
				if denied.Load() {
					w.WriteHeader(code)
					return
				}
				writeJSONAPIPage(w, []map[string]any{
					moduleRow("row-vcs", "git::https://canary.example/repo?key=canary", "canary", "blue", 1),
					moduleRow("row-query", "team/net/aws?key=canary", "canary", "blue", 1),
					moduleRow("row-public", "team/net/aws", "1.0.0", "blue", 1),
					moduleRow("row-excluded", "team/omitted/aws", "1.0.0", "blue", 1),
					{"id": "row-partial", "type": "visibility-module", "attributes": map[string]any{"source": "team/data/aws", "version": "2.0.0", "workspace_count": 3}},
				}, nil, 1, 20, nil)
			}))
			defer ts.Close()
			var logs []otlp.LogEvent
			var snapshots int
			c, err := registry.NewCollector(registry.Config{
				Writer: store, Catalogue: cat, Inventory: inv, Clock: clk.Now,
				OnModuleSnapshot: func(org config.OrganizationConfig, at time.Time, events []otlp.LogEvent) {
					logs = events
					snapshots++
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			org := config.OrganizationConfig{Name: "example", APIURL: ts.URL}
			org.Signals.ModuleUsage.Exclude = []string{"omitted"}
			job := c.ModuleJob(org, newTestClient(t, ts.URL, org.Name, clk))
			if err := job.Run(t.Context(), scheduler.RunContext{}); err != nil {
				t.Fatal(err)
			}
			view := store.ReadAt(clk.Now())
			if len(view.Partitions) != 1 || view.Partitions[0].Coverage != snapshot.CoveragePartial || len(logs) != 2 {
				t.Fatalf("expected partial coverage and two known uses, got %+v %+v", view.Partitions, logs)
			}
			if got := reads.Load(); got != 2 {
				t.Fatalf("single-page module scan made %d requests, want 2", got)
			}
			encoded, err := json.Marshal([]any{view.Gauges, logs})
			if err != nil {
				t.Fatal(err)
			}
			for _, canary := range []string{"canary", "://", "omitted"} {
				if strings.Contains(string(encoded), canary) {
					t.Fatal("private or excluded input reached usage metrics or logs")
				}
			}
			sources := map[string]string{}
			for _, ev := range logs {
				sources[ev.Attributes["module"]] = ev.Attributes["source_type"] + "|" + ev.Attributes["module_version"] + "|" + ev.Attributes["version_status"]
			}
			if !maps.Equal(sources, map[string]string{"team/net/aws": "public|1.0.0|unknown", "non_registry": "non_registry|unknown|unknown"}) {
				t.Fatalf("unexpected source/version metadata: %v", sources)
			}
			var opaque int
			for _, obs := range view.Gauges {
				if obs.Instrument == registry.MetricModuleLatestVersionInfo {
					t.Fatal("fabricated latest version without registry access")
				}
				if obs.Instrument == registry.MetricModuleWorkspaceCount && obs.Scope == telemetry.ScopeOrganization {
					for _, attr := range obs.Attributes {
						if attr.Key == "module" && attr.Value == "team/data/aws" {
							opaque = int(obs.Value)
						}
					}
				}
			}
			if opaque != 3 {
				t.Fatalf("workspace_count only row = %d, want 3", opaque)
			}
			denied.Store(true)
			for range 2 {
				if err := job.Run(t.Context(), scheduler.RunContext{}); !transport.IsDeniedOrHidden(err) {
					t.Fatalf("expected denied or hidden, got %v", err)
				}
			}
			view = store.ReadAt(clk.Now())
			if len(view.Partitions) != 1 || view.Partitions[0].Coverage != snapshot.CoverageDenied || snapshots != 1 || reads.Load() != 3 {
				t.Fatalf("access loss: partitions %+v, snapshots %d reads %d", view.Partitions, snapshots, reads.Load())
			}
			for _, obs := range view.Gauges {
				if strings.HasPrefix(obs.Instrument, "hcp.terraform.module.") || obs.Instrument == telemetry.MetricCardinalityExcluded {
					t.Fatalf("series survived permission loss: %v", obs)
				}
			}
		})
	}
}

func TestModuleAdoptionAllVersionsPerWorkspace(t *testing.T) {
	clk := scheduler.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	store, cat := newExtendedStore(t, clk)
	inv := &stubInventory{snapshots: map[string]inventory.OrgInventory{
		"example": {
			OrganizationID: "org-example", CollectedAt: clk.Now(),
			Workspaces: map[string]inventory.WorkspaceRecord{
				"ws-a": {Name: "a", ProjectID: "prj-red"},
				"ws-b": {Name: "b", ProjectID: "prj-red"},
				"ws-c": {Name: "c", ProjectID: "prj-blue"},
				"ws-d": {Name: "d", ProjectID: "prj-blue"},
			},
		},
	}}
	const private = "app.terraform.io/team/"
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/organizations/example/explorer":
			writeJSONAPIPage(w, []map[string]any{
				moduleRow("latest", private+"net/aws", "2.0.0", "a,b,c", 3),
				moduleRow("older", private+"net/aws", "1.0.0", "c,d", 2),
				moduleRow("unresolved", private+"partial/aws", "2.0.0", "a,missing", 2),
				moduleRow("known", private+"invalid/aws", "2.0.0", "b", 1),
				moduleRow("invalid", private+"invalid/aws", "not-semver", "b", 1),
				moduleRow("unknown", private+"nolatest/aws", "2.0.0", "c", 1),
				moduleRow("public", "team/net/aws", "1.0.0", "a", 1),
				moduleRow("vcs", "git::https://vcs.example/repo", "2.0.0", "b", 1),
			}, nil, 1, 20, nil)
		case "/api/v2/organizations/example/registry-modules":
			var modules []map[string]any
			for _, name := range []string{"net", "partial", "invalid"} {
				modules = append(modules, map[string]any{
					"id": name, "type": "registry-modules", "attributes": map[string]any{
						"namespace": "team", "name": name, "provider": "aws", "registry-name": "private",
						"version-statuses": []map[string]string{{"version": "2.0.0", "status": "ok"}},
					},
				})
			}
			writeJSONAPIPage(w, modules, nil, 1, 20, nil)
		default:
			http.NotFound(w, r)
		}
	}))
	defer ts.Close()
	c, err := registry.NewCollector(registry.Config{Writer: store, Catalogue: cat, Inventory: inv, Clock: clk.Now})
	if err != nil {
		t.Fatal(err)
	}
	org := config.OrganizationConfig{Name: "example", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.Name, clk)
	// The mixed workspace c counts exactly once as other. No uncertain or
	// public module may supply a zero or an extra workspace to the denominator.
	want := map[string]float64{
		"organization||latest": 2, "organization||other": 2,
		"project|prj-red|latest": 2, "project|prj-red|other": 0,
		"project|prj-blue|latest": 0, "project|prj-blue|other": 2,
	}
	for _, limit := range []int{20, 1, 0} {
		org.Signals.ModuleUsage.Limit = &limit
		if err := c.ModuleJob(org, client).Run(t.Context(), scheduler.RunContext{}); err != nil {
			t.Fatal(err)
		}
		got := map[string]float64{}
		for _, obs := range store.ReadAt(clk.Now()).Gauges {
			if obs.Instrument != "hcp.terraform.module.adoption.count" {
				continue
			}
			attrs := map[string]string{}
			for _, a := range obs.Attributes {
				attrs[a.Key] = a.Value
			}
			if attrs["module"] != "team/net/aws" {
				t.Fatalf("adoption for an unresolved module: %+v", obs)
			}
			got[string(obs.Scope)+"|"+obs.ProjectID+"|"+attrs["adoption"]] = obs.Value
		}
		if limit == 0 {
			if len(got) != 0 {
				t.Fatalf("no admitted modules, got adoption %v", got)
			}
		} else if !maps.Equal(got, want) {
			t.Fatalf("limit %d: adoption = %v, want %v", limit, got, want)
		}
	}
}

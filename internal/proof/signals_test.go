package proof

import (
	"fmt"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	logpb "go.opentelemetry.io/proto/otlp/logs/v1"

	"github.com/rknightion/hcp2otel/internal/telemetry"
)

const (
	workspaceEvent = "hcp.terraform.workspace.snapshot"
	moduleEvent    = "hcp.terraform.module.usage"
	healthEvent    = "hcp.terraform.assessment.health_transition"
)

type proofOutputs struct{ metrics, logs bool }

func (o proofOutputs) String() string {
	return fmt.Sprintf("{metrics: %t, logs: %t}", o.metrics, o.logs)
}

func startSignals(t *testing.T, bin string, up *Upstream, limit int, signals string) (*RunningProc, *OTLPReceiver, string) {
	t.Helper()
	dir := t.TempDir()
	sink := NewOTLPReceiver(t)
	promAddr := ReserveAddr(t)
	cfg := fmt.Sprintf(`
terraform:
  api_url: %q
  organizations:
    - name: proof-org
      id: org-proof-01
      token_file: %q
      collectors: {agents: false}
      %s
otlp:
  enabled: true
  endpoint: %q
  protocol: http/protobuf
  tls: {insecure: true}
prometheus:
  enabled: true
  listen: %q
cardinality:
  workspace_limit: %d
scheduler:
  requests_per_second: 200
  organization_runs_per_minute: 1000
  inventory_interval: 200ms
  runs_interval: 200ms
  assessments_interval: 200ms
  registry_interval: 200ms
checkpoint:
  directory: %q
admin:
  listen: %q
`, up.URL(), WriteSecretFile(t, dir, "reader", up.opts.Canaries.APIToken), signals,
		sink.URL(), promAddr, limit, filepath.Join(dir, "state"), ReserveAddr(t))
	file := filepath.Join(dir, "signals.yaml")
	if err := os.WriteFile(file, []byte(cfg), 0o600); err != nil {
		t.Fatal(err)
	}
	proc := StartBinary(t, bin, nil, "--config", file)
	t.Cleanup(func() {
		if t.Failed() {
			t.Log(proc.Stderr.String())
		}
	})
	return proc, sink, "http://" + promAddr + "/metrics"
}

func eventLogs(sink *OTLPReceiver, name string) []*logpb.LogRecord {
	var logs []*logpb.LogRecord
	for _, lr := range sink.AllLogs() {
		if lr.GetEventName() == name {
			logs = append(logs, lr)
		}
	}
	return logs
}

// Give each dataset all four combinations, mixed across a single organisation.
// A new run after inventory publication gives a log witness even when workspace
// snapshots are disabled. A failed assessment exercises the independent event.
func TestProof_CompiledBinary_SignalSwitches(t *testing.T) {
	bin := BuildBinary(t)
	both, neither := proofOutputs{true, true}, proofOutputs{}
	metrics, logs := proofOutputs{true, false}, proofOutputs{false, true}
	for _, tc := range []struct {
		label                      string
		names, ws, health, modules proofOutputs
	}{
		{"defaults", both, both, both, both},
		{"workspace_logs", metrics, logs, metrics, neither},
		{"health_logs", logs, neither, logs, metrics},
		{"module_logs", neither, metrics, neither, logs},
	} {
		t.Run(tc.label, func(t *testing.T) {
			up := NewUpstream(t, UpstreamOptions{Canaries: NewCanarySet("signals"),
				ProjectCount: 2, WorkspaceCount: 2, AssessmentActive: 2, BusyRunPages: 1, RunsPerPage: 2})
			var signals string
			if tc.label != "defaults" {
				signals = fmt.Sprintf(`signals:
        names: %s
        workspace_detail: %s
        assessment_detail: %s
        module_usage: %s`, tc.names, tc.ws, tc.health, tc.modules)
			}
			proc, sink, url := startSignals(t, bin, up, 2, signals)
			var fams map[string]*dto.MetricFamily
			assessmentCount := func(result string) float64 {
				var err error
				fams, _, err = ScrapeProm(url)
				if err == nil {
					for _, m := range fams["hcp_terraform_assessment_count"].GetMetric() {
						if PromLabel(m, "scope") == "organization" && PromLabel(m, "result") == result {
							return m.GetGauge().GetValue()
						}
					}
				}
				return -1
			}
			WaitUntil(t, 15*time.Second, "clean assessment and published outputs", func() bool {
				if tc.ws.logs && tc.health.logs && !slices.ContainsFunc(eventLogs(sink, workspaceEvent), func(lr *logpb.LogRecord) bool {
					return OTLPAttr(lr.Attributes, "assessment_result") == "clean"
				}) {
					return false
				}
				return assessmentCount("clean") == 1 && sink.HasMetric("hcp.terraform.assessment.count") &&
					(!tc.modules.metrics || sink.HasMetric("hcp.terraform.module.latest_version.info")) &&
					(!tc.modules.logs || len(eventLogs(sink, moduleEvent)) >= 2) &&
					(!tc.ws.logs || len(eventLogs(sink, workspaceEvent)) >= 2)
			})

			up.mu.Lock()
			asmt := up.assessments["asmt-proof-00001"]
			asmt.Attributes = maps.Clone(asmt.Attributes)
			asmt.Attributes["succeeded"] = false
			asmt.ID = "asmt-proof-new"
			up.assessments["asmt-proof-00001"] = asmt
			up.mu.Unlock()
			WaitUntil(t, 10*time.Second, "both assessments failed", func() bool {
				return assessmentCount("assessment_failed") == 2
			})
			up.AddRun("run-marker", "ws-proof-00001", "applied", time.Now().UTC())
			var marker *logpb.LogRecord
			WaitUntil(t, 10*time.Second, "run marker and enabled logs", func() bool {
				for _, lr := range sink.AllLogs() {
					if OTLPAttr(lr.Attributes, "event.id") == "run:run-marker:status:applied" {
						marker = lr
					}
				}
				return marker != nil && (!tc.health.logs || len(eventLogs(sink, healthEvent)) > 0)
			})
			proc.StopSIGTERM(t, 10*time.Second)
			for metric, want := range map[string]bool{
				"hcp.terraform.workspace.info":             tc.names.metrics,
				"hcp.terraform.project.info":               tc.names.metrics,
				"hcp.terraform.resource.all.count":         tc.ws.metrics,
				"hcp.terraform.assessment.resource.count":  tc.health.metrics,
				"hcp.terraform.module.workspace.count":     tc.modules.metrics,
				"hcp.terraform.module.adoption.count":      tc.modules.metrics,
				"hcp.terraform.module.latest_version.info": tc.modules.metrics,
				"hcp.terraform.resource.count":             true,
			} {
				prom := fams[strings.ReplaceAll(metric, ".", "_")] != nil
				if otlp := sink.HasMetric(metric); prom != want || otlp != want {
					t.Errorf("%s: Prometheus=%t OTLP=%t, want both %t", metric, prom, otlp, want)
				}
			}
			if tc.names.metrics {
				checkInfoNames(t, fams, sink)
			}
			if tc.modules == neither && (len(up.RequestTimestamps("/registry-modules")) > 0 ||
				slices.ContainsFunc(up.RequestTimestamps("/explorer"), func(req RequestLog) bool { return req.ExplorerType == "modules" })) {
				t.Error("module usage made upstream requests with both outputs disabled")
			}
			for name, want := range map[string]bool{workspaceEvent: tc.ws.logs, moduleEvent: tc.modules.logs, healthEvent: tc.health.logs} {
				if n := len(eventLogs(sink, name)); (n > 0) != want {
					t.Errorf("%s: %d logs, enabled=%t", name, n, want)
				}
			}
			if tc.health.logs {
				events := eventLogs(sink, healthEvent)
				if len(events) != 1 || OTLPAttr(events[0].Attributes, "previous_result") != "clean" ||
					OTLPAttr(events[0].Attributes, "current_result") != "assessment_failed" {
					t.Error("expected exactly one clean to assessment_failed event")
				}
			}
			if tc.modules.logs {
				var pairs []string
				for _, lr := range eventLogs(sink, moduleEvent) {
					if OTLPAttr(lr.Attributes, "action") != "module_usage" || OTLPAttr(lr.Attributes, telemetry.AttrWorkspaceID) != "ws-proof-00000" {
						t.Error("missing module action or workspace ID")
					}
					pairs = append(pairs, OTLPAttr(lr.Attributes, "module"))
				}
				slices.Sort(pairs)
				if !slices.Equal(pairs, []string{"example/network/aws", "non_registry"}) {
					t.Errorf("module records = %v", pairs)
				}
			}
			if tc.ws.logs {
				for _, lr := range eventLogs(sink, workspaceEvent) {
					if OTLPAttr(lr.Attributes, telemetry.AttrWorkspaceID) == "ws-proof-00001" &&
						(OTLPAttr(lr.Attributes, "resource_count") != "4" || OTLPAttr(lr.Attributes, "current_rum_count") != "2") {
						t.Error("workspace snapshot missing distinct total and RUM counts")
					}
					if !tc.health.logs && OTLPAttr(lr.Attributes, "assessment_result") != "" {
						t.Error("assessment detail present despite log opt-out")
					}
				}
			}
			for _, lr := range sink.AllLogs() {
				ws := OTLPAttr(lr.Attributes, "workspace_name")
				project := OTLPAttr(lr.Attributes, "project_name")
				if !tc.names.logs && (ws != "" || project != "") {
					t.Errorf("%s leaked a name after opt-out", lr.GetEventName())
				}
				if tc.names.logs && lr == marker && (ws != "island-00001" || project != "Projet été 01") {
					t.Errorf("run names = %q, %q", ws, project)
				}
				if tc.names.logs && (lr.GetEventName() == moduleEvent || lr.GetEventName() == healthEvent) && (ws == "" || project == "") {
					t.Errorf("missing workspace or project name on %s", lr.GetEventName())
				}
			}
		})
	}
}

func checkInfoNames(t *testing.T, fams map[string]*dto.MetricFamily, sink *OTLPReceiver) {
	t.Helper()
	for _, entity := range []struct{ kind, id, name string }{
		{"project", "prj-proof-01", "Projet été 01"},
		{"workspace", "ws-proof-00001", "island-00001"},
	} {
		metric := "hcp.terraform." + entity.kind + ".info"
		attr := entity.kind + "_name"
		var prom, otlp string
		for _, m := range fams[strings.ReplaceAll(metric, ".", "_")].GetMetric() {
			if PromLabel(m, "hcp_"+entity.kind+"_id") == entity.id && m.GetGauge().GetValue() == 1 {
				prom = PromLabel(m, attr)
			}
		}
		for _, rm := range sink.LatestMetrics().GetResourceMetrics() {
			for _, sm := range rm.ScopeMetrics {
				for _, m := range sm.Metrics {
					if m.GetName() != metric {
						continue
					}
					for _, p := range otlpNumberDataPoints(m) {
						if OTLPAttr(p.Attributes, "hcp."+entity.kind+".id") == entity.id && otlpNumberValue(p) == 1 {
							otlp = OTLPAttr(p.Attributes, attr)
						}
					}
				}
			}
		}
		if prom != entity.name || otlp != entity.name {
			t.Errorf("%s Prometheus=%q OTLP=%q, want %q", metric, prom, otlp, entity.name)
		}
	}
}

// With Explorer denied, only the workspace list can supply resource totals.
// Neither a zero metric limit nor an unavailable module view may stop snapshots.
func TestProof_CompiledBinary_SnapshotRefreshWithoutExplorer(t *testing.T) {
	bin := BuildBinary(t)
	up := NewUpstream(t, UpstreamOptions{Canaries: NewCanarySet("refresh"),
		ProjectCount: 2, WorkspaceCount: 2, BusyRunPages: 1, RunsPerPage: 2})
	up.SetFault("/explorer", &RouteFault{StatusCode: http.StatusForbidden})
	proc, sink, url := startSignals(t, bin, up, 0, `signals:
        snapshot_interval: 2s
        assessment_detail: {logs: false}`)
	WaitUntil(t, 15*time.Second, "first two snapshots", func() bool {
		return len(eventLogs(sink, workspaceEvent)) >= 2
	})
	first := eventLogs(sink, workspaceEvent)
	byID := map[string]*logpb.LogRecord{}
	for _, lr := range first {
		byID[OTLPAttr(lr.Attributes, telemetry.AttrWorkspaceID)] = lr
	}
	for i, want := range []string{"3", "4"} {
		lr := byID[fmt.Sprintf("ws-proof-%05d", i)]
		if lr == nil || OTLPAttr(lr.Attributes, "resource_count") != want || OTLPAttr(lr.Attributes, "current_rum_count") != "" {
			t.Fatalf("workspace %d should have total %s and no RUM: %v", i, want, lr)
		}
	}

	// Change one workspace only. A complete scan must not resend its neighbour.
	up.mu.Lock()
	up.workspaces = slices.Clone(up.workspaces)
	up.workspaces[1].Attributes = maps.Clone(up.workspaces[1].Attributes)
	up.workspaces[1].Attributes["resource-count"] = 17
	up.mu.Unlock()
	WaitUntil(t, 10*time.Second, "change and next periodic snapshot", func() bool {
		return len(eventLogs(sink, workspaceEvent)) >= 5
	})
	got := eventLogs(sink, workspaceEvent)
	if OTLPAttr(got[2].Attributes, telemetry.AttrWorkspaceID) != "ws-proof-00001" || OTLPAttr(got[2].Attributes, "resource_count") != "17" {
		t.Fatalf("first change should be workspace 1 with 17 resources, got %v", got[2])
	}
	for _, lr := range got[3:5] {
		id := OTLPAttr(lr.Attributes, telemetry.AttrWorkspaceID)
		prev := byID[id]
		if prev == nil || lr.ObservedTimeUnixNano < prev.ObservedTimeUnixNano+uint64(2*time.Second) ||
			OTLPAttr(lr.Attributes, "event.id") == OTLPAttr(prev.Attributes, "event.id") {
			t.Fatalf("premature, duplicate or unknown snapshot for %q, first=%v next=%v", id, prev, lr)
		}
		delete(byID, id)
	}

	// Module collection can back off on startup until inventory is ready.
	// Its schedule is independent of the first workspace refresh.
	var fams map[string]*dto.MetricFamily
	WaitUntil(t, 15*time.Second, "denied Explorer modules, denied coverage and published resource total", func() bool {
		if !sink.HasMetric("hcp.terraform.resource.all.count") || !slices.ContainsFunc(up.RequestTimestamps("/explorer"), func(req RequestLog) bool {
			return req.ExplorerType == "modules" && req.StatusCode == http.StatusForbidden
		}) {
			return false
		}
		var err error
		fams, _, err = ScrapeProm(url)
		return err == nil && slices.ContainsFunc(fams["hcp2otel_collection_status"].GetMetric(), func(m *dto.Metric) bool {
			return PromLabel(m, "io_m7kni_exporter_collector_name") == "module_usage" && PromLabel(m, "coverage") == "denied" && m.GetGauge().GetValue() == 1
		})
	})
	if n, ok := SumPromScope(fams, "hcp_terraform_resource_all_count", telemetry.ScopeOrganization, "org-proof-01"); !ok || n != 20 {
		t.Errorf("workspace totals after change = %v, want 20", n)
	}
	for _, metric := range []string{
		"hcp.terraform.resource.count", "hcp.terraform.module.workspace.count",
		"hcp.terraform.module.adoption.count", "hcp.terraform.module.latest_version.info",
	} {
		if fams[strings.ReplaceAll(metric, ".", "_")] != nil || sink.HasMetric(metric) {
			t.Errorf("%s emitted despite denied Explorer", metric)
		}
	}
	_, promIDs := CountPromSeries(fams)
	_, otlpIDs := CountOTLPDataPoints(sink.LatestMetrics())
	if len(promIDs)+len(otlpIDs) != 0 || len(eventLogs(sink, moduleEvent)) != 0 {
		t.Error("unexpected workspace metrics or module log")
	}
	proc.StopSIGTERM(t, 10*time.Second)
}

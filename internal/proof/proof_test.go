package proof

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"google.golang.org/protobuf/proto"

	"github.com/rknightion/hcp2otel/internal/app"
	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/promexporter"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/cost"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
	"github.com/rknightion/hcp2otel/internal/terraform/policy"
	"github.com/rknightion/hcp2otel/internal/terraform/rundetail"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

// proofSweepTimeout returns the 10,000-workspace sweep timeout. Under -race
// both the parent harness and child hcp2otel binary carry race instrumentation
// (~3x-4x CPU/memory overhead under load), so a 4x budget multiplier is applied
// only when proofRaceEnabled is true while keeping the strict 25s production
// budget for non-race runs.
func proofSweepTimeout() time.Duration {
	const base = 25 * time.Second
	if proofRaceEnabled {
		return 4 * base
	}
	return base
}

func TestProof_CompiledBinary_Scale10k_Cardinality_And_Privacy(t *testing.T) {
	canaries := NewCanarySet("scale10k")
	up := NewUpstream(t, UpstreamOptions{
		OrgName:          "proof-org",
		OrgID:            "org-proof-01",
		ProjectCount:     10,
		WorkspaceCount:   10000,
		AssessmentActive: 100,
		BusyRunPages:     3,
		RunsPerPage:      50,
		Canaries:         canaries,
	})
	otlpRecv := NewOTLPReceiver(t)
	binPath := BuildBinary(t)

	workDir := t.TempDir()
	stateDir := filepath.Join(workDir, "state")
	apiTokFile := WriteSecretFile(t, workDir, "api-token", canaries.APIToken)
	auditTokFile := WriteSecretFile(t, workDir, "audit-token", canaries.AuditToken)
	nmTokFile := WriteSecretFile(t, workDir, "nm-token", canaries.APIToken)
	whSecFile := WriteSecretFile(t, workDir, "wh-secret", canaries.WebhookSecret)

	adminAddr := ReserveAddr(t)
	promAddr := ReserveAddr(t)
	whAddr := ReserveAddr(t)

	cfgPath := filepath.Join(workDir, "proof-10k.yaml")
	cfgYAML := fmt.Sprintf(`
terraform:
  api_url: %q
  organizations:
    - name: proof-org
      id: org-proof-01
      principal: proof-reader
      token_file: %q
      collectors:
        tokens: true
        project_team_access: true
      audit:
        enabled: true
        token_file: %q
        interval: 500ms
        initial_lookback: 1h
      native_metrics:
        enabled: true
        api_url: %q
        token_file: %q
        interval: 500ms
      webhook:
        enabled: true
        path: /webhooks/terraform/proof-org
        secret_file: %q
otlp:
  enabled: true
  endpoint: %q
  protocol: http/protobuf
  timeout: 5s
  tls:
    insecure: true
prometheus:
  enabled: true
  listen: %q
  path: /metrics
cardinality:
  workspace_limit: 1000
scheduler:
  requests_per_second: 500
  organization_runs_per_minute: 1000
  workers: 4
  # Measure one cold sweep. Neither a replacement scan nor stale expiry
  # should interrupt its delivery within the 100s race-build budget.
  inventory_interval: 2m
  # This interval also controls full OTLP exports. Allow time for the
  # instrumented receiver to decode each one before starting another.
  runs_interval: 5s
  runs_initial_lookback: 24h
  assessments_interval: 2m
  agents_interval: 500ms
  tokens_interval: 500ms
checkpoint:
  directory: %q
admin:
  listen: %q
webhook:
  listen: %q
`, up.URL(), apiTokFile, auditTokFile, up.URL(), nmTokFile, whSecFile, otlpRecv.URL(), promAddr, stateDir, adminAddr, whAddr)

	if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
		t.Fatal(err)
	}

	sweepStart := time.Now()
	proc := StartBinary(t, binPath, nil, "--config", cfgPath)

	adminBase := "http://" + adminAddr
	promURL := "http://" + promAddr + "/metrics"

	WaitUntil(t, 10*time.Second, "/readyz 200 OK", func() bool {
		st, _, err := HTTPGet(adminBase + "/readyz")
		return err == nil && st == http.StatusOK
	})

	// Wait until all default + opt-in partitions have succeeded AND OTLP has received
	// the 10,000-workspace snapshot, logs, and self-tracing spans.
	var lastDiag string
	sweepDeadline := time.Now().Add(proofSweepTimeout())
	sweepReady := false
	seen := make(map[string]bool, 10000)
	var logIndex, logsN, snapshotBytes int
	for time.Now().Before(sweepDeadline) {
		// Inspect each batch once. Repeatedly scraping and parsing thousands
		// of time series during delivery competes with the instrumented child.
		logs, next := otlpRecv.logsSince(logIndex)
		logIndex = next
		logsN += len(logs)
		for _, lr := range logs {
			// Inventory and assessment jobs run independently. Measure one
			// complete record per workspace once both have published.
			if lr.GetEventName() != workspaceEvent || OTLPAttr(lr.Attributes, "assessment_result") == "" {
				continue
			}
			id := OTLPAttr(lr.Attributes, telemetry.AttrWorkspaceID)
			if _, ok := up.workspaceByID[id]; !ok {
				t.Fatalf("unexpected workspace snapshot ID %q", id)
			}
			if OTLPAttr(lr.Attributes, "action") != "workspace_snapshot" ||
				OTLPAttr(lr.Attributes, "workspace_name") == "" || OTLPAttr(lr.Attributes, "project_name") == "" {
				t.Fatalf("missing action or name on %s", id)
			}
			if !seen[id] {
				snapshotBytes += proto.Size(lr)
				seen[id] = true
			}
		}
		if len(seen) != 10000 {
			lastDiag = fmt.Sprintf("logs=%d unique_snapshots=%d", logsN, len(seen))
			time.Sleep(50 * time.Millisecond)
			continue
		}
		latest := otlpRecv.LatestMetrics()
		ws, ok := SumOTLPScope(latest, telemetry.MetricWorkspaceCount, telemetry.ScopeOrganization, "org-proof-01")
		oAsmt, oAOK := SumOTLPScope(latest, telemetry.MetricAssessmentCount, telemetry.ScopeOrganization, "org-proof-01")
		if !ok || ws != 10000 || !oAOK || oAsmt != 10000 {
			lastDiag = fmt.Sprintf("otlp_ws=(%v,%v) otlp_asmt=(%v,%v) logs=%d", ws, ok, oAsmt, oAOK, logsN)
			time.Sleep(50 * time.Millisecond)
			continue
		}
		spansN := len(otlpRecv.AllSpans())
		fams, _, pErr := ScrapeProm(promURL)
		if pErr != nil {
			lastDiag = fmt.Sprintf("otlp_ws=(%v,%v) otlp_asmt=(%v,%v) logs=%d spans=%d promErr=%v", ws, ok, oAsmt, oAOK, logsN, spansN, pErr)
			time.Sleep(50 * time.Millisecond)
			continue
		}
		pWS, pOK := SumPromScope(fams, "hcp_terraform_workspace_count", telemetry.ScopeOrganization, "org-proof-01")
		pAsmt, pAOK := SumPromScope(fams, "hcp_terraform_assessment_count", telemetry.ScopeOrganization, "org-proof-01")
		_, promWSIDs := CountPromSeries(fams)
		_, otlpWSIDs := CountOTLPDataPoints(latest)
		lastDiag = fmt.Sprintf("otlp_ws=(%v,%v) otlp_asmt=(%v,%v) logs=%d spans=%d prom_ws=(%v,%v) prom_asmt=(%v,%v) promWSIDs=%d otlpWSIDs=%d",
			ws, ok, oAsmt, oAOK, logsN, spansN, pWS, pOK, pAsmt, pAOK, len(promWSIDs), len(otlpWSIDs))
		if logsN >= 10000 && spansN > 0 &&
			pOK && pAOK && pWS == 10000 && pAsmt == 10000 &&
			len(promWSIDs) == 1000 && len(otlpWSIDs) == 1000 && otlpRecv.HasMetric("hcp.terraform.module.workspace.count") {
			t.Logf("MEASUREMENT complete_workspace_snapshots: unique=%d protobuf_log_record_bytes=%d", len(seen), snapshotBytes)
			sweepReady = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !sweepReady {
		t.Fatalf("timed out waiting for 10,000-workspace full sweep: %s\nstderr:\n%s", lastDiag, proc.Stderr.String())
	}
	sweepDuration := time.Since(sweepStart)

	// Send one signed webhook carrying canary free-text message, email, URL, and secret.
	whBody, whSig := up.SignWebhookPayload("run-proof-0000", "ws-proof-00000", "run:completed", "applied", time.Now().UTC())
	whReq, err := http.NewRequestWithContext(context.Background(), http.MethodPost, "http://"+whAddr+"/webhooks/terraform/proof-org", bytes.NewReader(whBody))
	if err != nil {
		t.Fatal(err)
	}
	whReq.Header.Set("Content-Type", "application/json")
	whReq.Header.Set("X-TFE-Notification-Signature", whSig)
	whResp, err := (&http.Client{Timeout: 3 * time.Second}).Do(whReq)
	if err != nil {
		t.Fatalf("post webhook: %v", err)
	}
	_ = whResp.Body.Close()
	if whResp.StatusCode != http.StatusAccepted && whResp.StatusCode != http.StatusOK {
		t.Fatalf("webhook status = %d, want 202 or 200", whResp.StatusCode)
	}

	// Verify exact org and project rollups and strict cardinality bounding.
	promFams, promRaw, err := ScrapeProm(promURL)
	if err != nil {
		t.Fatalf("scrape prom: %v", err)
	}
	otlpLatest := otlpRecv.LatestMetrics()

	// 1. Org-scope rollups sum all 10,000 workspaces and all resources.
	for _, tc := range []struct {
		otlp string
		prom string
		want float64
	}{
		{telemetry.MetricWorkspaceCount, "hcp_terraform_workspace_count", float64(up.ExpectedTotalWorkspaces)},
		{telemetry.MetricResourceCount, "hcp_terraform_resource_count", float64(up.ExpectedTotalResources)},
		{"hcp.terraform.resource.all.count", "hcp_terraform_resource_all_count", float64(up.ExpectedTotalResources + 2*up.ExpectedTotalWorkspaces)},
		{telemetry.MetricAssessmentCount, "hcp_terraform_assessment_count", float64(up.ExpectedTotalWorkspaces)},
		{telemetry.MetricCardinalityExcluded, "hcp2otel_cardinality_excluded", 9000},
	} {
		oVal, oOK := SumOTLPScope(otlpLatest, tc.otlp, telemetry.ScopeOrganization, "org-proof-01")
		pVal, pOK := SumPromScope(promFams, tc.prom, telemetry.ScopeOrganization, "org-proof-01")
		if !oOK || !pOK || oVal != tc.want || pVal != tc.want {
			t.Errorf("%s org rollup: otlp=(%v,%v) prom=(%v,%v) want=%v", tc.otlp, oVal, oOK, pVal, pOK, tc.want)
		}
	}

	// 2. Project-scope rollups across all 10 projects sum to all 10,000 workspaces and resources.
	projWS := SumPromByProject(promFams, "hcp_terraform_workspace_count", "org-proof-01")
	projRes := SumPromByProject(promFams, "hcp_terraform_resource_count", "org-proof-01")
	projAll := SumPromByProject(promFams, "hcp_terraform_resource_all_count", "org-proof-01")
	if len(projWS) != 10 || len(projRes) != 10 {
		t.Fatalf("expected 10 project rollups, got ws=%d res=%d", len(projWS), len(projRes))
	}
	for pid, wantCount := range up.ExpectedProjectCounts {
		if int(projWS[pid]) != wantCount {
			t.Errorf("project %s workspace_count = %v, want %d", pid, projWS[pid], wantCount)
		}
		if int(projRes[pid]) != up.ExpectedProjectResource[pid] {
			t.Errorf("project %s resource_count = %v, want %d", pid, projRes[pid], up.ExpectedProjectResource[pid])
		}
		if want := up.ExpectedProjectResource[pid] + 2*wantCount; int(projAll[pid]) != want {
			t.Errorf("project %s resource_all_count = %v, want %d", pid, projAll[pid], want)
		}
	}

	// 3. Workspace-scoped series are strictly bounded by workspace_limit: 1000.
	promSeriesTotal, promWSIDs := CountPromSeries(promFams)
	otlpPointsTotal, otlpWSIDs := CountOTLPDataPoints(otlpLatest)
	if len(promWSIDs) != 1000 {
		t.Fatalf("Prometheus admitted workspace IDs = %d, want 1000", len(promWSIDs))
	}
	if len(otlpWSIDs) != 1000 {
		t.Fatalf("OTLP admitted workspace IDs = %d, want 1000", len(otlpWSIDs))
	}
	if promSeriesTotal > 76754 {
		t.Fatalf("Prometheus series count %d exceeded the 76,754 series regression threshold", promSeriesTotal)
	}

	// Measure observed collection lag and process RSS while running.
	var maxCollectionAge float64
	if mf, ok := promFams["io_m7kni_exporter_collector_last_success_timestamp_seconds"]; ok {
		for _, m := range mf.GetMetric() {
			if v := time.Since(time.Unix(int64(m.GetGauge().GetValue()), 0)).Seconds(); v > maxCollectionAge {
				maxCollectionAge = v
			}
		}
	}
	rssBytes := ProcessRSSBytes(proc.PID())

	// Also capture admin output before and after an adversarial 403 error carrying raw error detail text.
	_, healthzRaw, _ := HTTPGet(adminBase + "/healthz")
	_, readyzRaw, _ := HTTPGet(adminBase + "/readyz")

	up.SetFault("/api/v2/organizations/proof-org/teams", &RouteFault{
		StatusCode:   http.StatusForbidden,
		InjectCanary: true,
	})
	up.SetFault("/api/v2/organizations/proof-org/team-tokens", &RouteFault{
		StatusCode:   http.StatusForbidden,
		InjectCanary: true,
	})
	WaitUntil(t, 8*time.Second, "teams+team-tokens 403 triggers denied status", func() bool {
		st, raw, err := HTTPGet(adminBase + "/status")
		if err != nil || st != http.StatusOK {
			return false
		}
		return strings.Contains(string(raw), `"collector":"tokens"`) && strings.Contains(string(raw), `"coverage":"denied"`)
	})
	_, statusRaw, _ := HTTPGet(adminBase + "/status")

	// Clean SIGTERM shutdown so we can inspect checkpoint.db on disk and measure DB size.
	batchesBeforeStop := otlpRecv.MetricsCount()
	stopStart := time.Now()
	proc.StopSIGTERM(t, 10*time.Second)
	batchesAfterStop := otlpRecv.MetricsCount()
	if batchesAfterStop <= batchesBeforeStop {
		t.Fatal("no metrics batch received during shutdown")
	}
	t.Logf("MEASUREMENT shutdown: elapsed=%s metrics_before=%d metrics_after=%d",
		time.Since(stopStart).Round(time.Millisecond), batchesBeforeStop, batchesAfterStop)

	dbSizeBytes, err := DBSizeBytes(stateDir)
	if err != nil {
		t.Fatalf("stat checkpoint.db: %v", err)
	}
	reqTotal, byStatus, _ := up.RequestStats()
	var modulePages int
	for _, req := range up.RequestTimestamps("/explorer") {
		if req.ExplorerType == "modules" {
			modulePages++
		}
	}
	registryPages := len(up.RequestTimestamps("/registry-modules"))
	if modulePages != 1 || registryPages != 1 || len(up.RequestTimestamps("/registry-providers")) > 0 {
		t.Fatalf("expected one default module scan with one page from each source and no provider reads, got Explorer=%d registry=%d", modulePages, registryPages)
	}
	t.Logf("MEASUREMENT default_module_scan: explorer_pages=%d registry_pages=%d", modulePages, registryPages)

	metricsRaw, logsRaw, tracesRaw := otlpRecv.RawPayloads()
	scanRes, err := ScanAllSurfaces(canaries, SurfaceData{
		ProcessStdout:    proc.Stdout.String(),
		ProcessStderr:    proc.Stderr.String(),
		OTLPLogsRaw:      logsRaw,
		PrometheusText:   promRaw,
		OTLPMetricsRaw:   metricsRaw,
		OTLPTracesRaw:    tracesRaw,
		AdminHealthz:     string(healthzRaw),
		AdminReadyz:      string(readyzRaw),
		AdminStatus:      string(statusRaw),
		CheckpointDBPath: CheckpointDBPath(stateDir),
	})
	if err != nil {
		t.Fatalf("ScanAllSurfaces: %v", err)
	}
	if !scanRes.Clean() {
		t.Fatalf("PRIVACY SCAN FAILED — detected leaks across surfaces: %+v", scanRes.Leaks)
	}

	t.Logf("MEASUREMENT scale_10k: sweep_duration=%s max_collection_age=%.3fs upstream_reqs=%d statuses=%v prom_series=%d otlp_datapoints=%d rss_mib=%.2f bbolt_bytes=%d canaries_checked=%d surfaces=%v",
		sweepDuration.Round(time.Millisecond),
		maxCollectionAge,
		reqTotal,
		byStatus,
		promSeriesTotal,
		otlpPointsTotal,
		float64(rssBytes)/(1024*1024),
		dbSizeBytes,
		scanRes.CanariesChecked,
		scanRes.SurfacesChecked,
	)
}

func TestProof_CompiledBinary_BusyRuns_Webhooks_And_RestartRecovery(t *testing.T) {
	canaries := NewCanarySet("restart")
	up := NewUpstream(t, UpstreamOptions{
		OrgName:          "proof-org",
		OrgID:            "org-proof-01",
		ProjectCount:     4,
		WorkspaceCount:   200,
		AssessmentActive: 10,
		BusyRunPages:     4,
		RunsPerPage:      50,
		Canaries:         canaries,
	})
	otlpRecv := NewOTLPReceiver(t)
	binPath := BuildBinary(t)

	workDir := t.TempDir()
	stateDir := filepath.Join(workDir, "state")
	apiTokFile := WriteSecretFile(t, workDir, "api-token", canaries.APIToken)
	whSecFile := WriteSecretFile(t, workDir, "wh-secret", canaries.WebhookSecret)

	adminAddr := ReserveAddr(t)
	promAddr := ReserveAddr(t)
	whAddr := ReserveAddr(t)

	cfgPath := filepath.Join(workDir, "restart.yaml")
	cfgYAML := fmt.Sprintf(`
terraform:
  api_url: %q
  organizations:
    - name: proof-org
      id: org-proof-01
      principal: proof-reader
      token_file: %q
      webhook:
        enabled: true
        path: /webhooks/terraform/proof-org
        secret_file: %q
otlp:
  enabled: true
  endpoint: %q
  protocol: http/protobuf
  timeout: 5s
  tls:
    insecure: true
prometheus:
  enabled: true
  listen: %q
cardinality:
  workspace_limit: 50
scheduler:
  requests_per_second: 300
  organization_runs_per_minute: 1000
  workers: 4
  inventory_interval: 500ms
  runs_interval: 300ms
  runs_initial_lookback: 24h
  assessments_interval: 500ms
  agents_interval: 500ms
checkpoint:
  directory: %q
admin:
  listen: %q
webhook:
  listen: %q
`, up.URL(), apiTokFile, whSecFile, otlpRecv.URL(), promAddr, stateDir, adminAddr, whAddr)

	if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
		t.Fatal(err)
	}

	proc1 := StartBinary(t, binPath, nil, "--config", cfgPath)
	adminBase := "http://" + adminAddr
	promURL := "http://" + promAddr + "/metrics"

	// 200 busy runs: r%10 == 0,1 are active (40 active), r%10 == 2..9 are terminal (160 terminal).
	WaitUntil(t, 12*time.Second, "proc1 initial busy runs sweep (160 completed, 40 active)", func() bool {
		latest := otlpRecv.LatestMetrics()
		comp, okC := SumOTLPScope(latest, telemetry.MetricRunCompleted, telemetry.ScopeOrganization, "org-proof-01")
		act, okA := SumOTLPScope(latest, telemetry.MetricRunActive, telemetry.ScopeOrganization, "org-proof-01")
		return okC && okA && comp == 160 && act == 40
	})

	// 1. Burst signed webhook hints for run-proof-0000 (active -> applied) and verify coalesced reconciliation.
	up.TransitionRun("run-proof-0000", "applied", time.Now().UTC())
	for i := range 5 {
		body, sig := up.SignWebhookPayload("run-proof-0000", "ws-proof-00000", "run:completed", "applied", time.Now().UTC().Add(time.Duration(i)*time.Millisecond))
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, "http://"+whAddr+"/webhooks/terraform/proof-org", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-TFE-Notification-Signature", sig)
		resp, reqErr := (&http.Client{Timeout: 3 * time.Second}).Do(req)
		if reqErr != nil {
			t.Fatalf("send burst webhook %d: %v", i, reqErr)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusAccepted && resp.StatusCode != http.StatusOK {
			t.Fatalf("burst webhook %d status = %d, want 202 or 200", i, resp.StatusCode)
		}
	}

	// 2. Lost notification: transition run-proof-0010 AND add run-proof-lost-01 WITHOUT sending any webhook!
	up.TransitionRun("run-proof-0010", "applied", time.Now().UTC())
	up.AddRun("run-proof-lost-01", "ws-proof-00001", "applied", time.Now().UTC())

	// Polling + webhook hints should bring completed to 163 and active to 38.
	WaitUntil(t, 10*time.Second, "webhook burst + polling repairs lost notifications (163 completed, 38 active)", func() bool {
		fams, _, err := ScrapeProm(promURL)
		if err != nil {
			return false
		}
		comp, okC := SumPromScope(fams, "hcp_terraform_run_completed_total", telemetry.ScopeOrganization, "org-proof-01")
		act, okA := SumPromScope(fams, "hcp_terraform_run_active", telemetry.ScopeOrganization, "org-proof-01")
		if !okC || !okA || comp != 163 || act != 38 {
			return false
		}
		oComp, oOK := SumOTLPScope(otlpRecv.LatestMetrics(), telemetry.MetricRunCompleted, telemetry.ScopeOrganization, "org-proof-01")
		return oOK && oComp == 163
	})

	promPre, _, err := ScrapeProm(promURL)
	if err != nil {
		t.Fatal(err)
	}
	preHistCount, preHistSum := sumPromHistogram(promPre, "hcp_terraform_run_duration_seconds", "org-proof-01")
	if preHistCount == 0 || preHistSum <= 0 {
		t.Fatalf("expected non-empty pre-restart duration histogram, got count=%d sum=%v", preHistCount, preHistSum)
	}

	// Clean SIGTERM shutdown of proc1.
	restartStart := time.Now()
	proc1.StopSIGTERM(t, 10*time.Second)

	// Restart compiled binary #2 against the EXACT SAME persistent bbolt state directory!
	otlpRecv.Reset()
	proc2 := StartBinary(t, binPath, nil, "--config", cfgPath)

	WaitUntil(t, 10*time.Second, "proc2 /readyz 200 OK", func() bool {
		st, _, err := HTTPGet(adminBase + "/readyz")
		return err == nil && st == http.StatusOK
	})
	restartReadyDuration := time.Since(restartStart)

	WaitUntil(t, 10*time.Second, "proc2 completes fresh runs ticks without double-counting", func() bool {
		if otlpRecv.MetricsCount() < 2 {
			return false
		}
		st, raw, err := HTTPGet(adminBase + "/status")
		if err != nil || st != http.StatusOK {
			return false
		}
		var status struct {
			Scheduler struct {
				Jobs []struct {
					Partition struct {
						Collector string `json:"collector"`
					} `json:"Partition"`
					TotalSuccesses uint64 `json:"TotalSuccesses"`
				} `json:"Jobs"`
			} `json:"scheduler"`
		}
		if json.Unmarshal(raw, &status) != nil {
			return false
		}
		for _, j := range status.Scheduler.Jobs {
			if j.Partition.Collector == "runs" && j.TotalSuccesses >= 3 {
				return true
			}
		}
		return false
	})

	promPost, promPostRaw, err := ScrapeProm(promURL)
	if err != nil {
		t.Fatal(err)
	}
	postComp, okC := SumPromScope(promPost, "hcp_terraform_run_completed_total", telemetry.ScopeOrganization, "org-proof-01")
	otlpPostComp, oOK := SumOTLPScope(otlpRecv.LatestMetrics(), telemetry.MetricRunCompleted, telemetry.ScopeOrganization, "org-proof-01")
	if !okC || !oOK || postComp != 163 || otlpPostComp != 163 {
		t.Fatalf("post-restart completed runs double-counted or lost: prom=(%v,%v) otlp=(%v,%v) want 163", postComp, okC, otlpPostComp, oOK)
	}
	postHistCount, postHistSum := sumPromHistogram(promPost, "hcp_terraform_run_duration_seconds", "org-proof-01")
	if postHistCount != preHistCount || postHistSum != preHistSum {
		t.Fatalf("post-restart histogram mismatch: got (%d, %v), want (%d, %v)", postHistCount, postHistSum, preHistCount, preHistSum)
	}

	// Add one terminal run post-restart -> cumulative total advances by +1 cleanly.
	up.AddRun("run-proof-post-01", "ws-proof-00002", "errored", time.Now().UTC())
	WaitUntil(t, 8*time.Second, "post-restart terminal run increments total to 164", func() bool {
		fams, _, err := ScrapeProm(promURL)
		if err != nil {
			return false
		}
		comp, ok := SumPromScope(fams, "hcp_terraform_run_completed_total", telemetry.ScopeOrganization, "org-proof-01")
		return ok && comp == 164
	})

	_, hRaw, _ := HTTPGet(adminBase + "/healthz")
	_, rRaw, _ := HTTPGet(adminBase + "/readyz")
	_, sRaw, _ := HTTPGet(adminBase + "/status")
	proc2.StopSIGTERM(t, 10*time.Second)

	mRaw, lRaw, tRaw := otlpRecv.RawPayloads()
	scanRes, err := ScanAllSurfaces(canaries, SurfaceData{
		ProcessStdout:    proc2.Stdout.String(),
		ProcessStderr:    proc2.Stderr.String(),
		OTLPLogsRaw:      lRaw,
		PrometheusText:   promPostRaw,
		OTLPMetricsRaw:   mRaw,
		OTLPTracesRaw:    tRaw,
		AdminHealthz:     string(hRaw),
		AdminReadyz:      string(rRaw),
		AdminStatus:      string(sRaw),
		CheckpointDBPath: CheckpointDBPath(stateDir),
	})
	if err != nil {
		t.Fatal(err)
	}
	if !scanRes.Clean() {
		t.Fatalf("PRIVACY SCAN FAILED after restart: %+v", scanRes.Leaks)
	}

	t.Logf("MEASUREMENT restart_recovery: sigterm_plus_ready_duration=%s preserved_completed=163 post_increment=164 histogram_count=%d",
		restartReadyDuration.Round(time.Millisecond),
		preHistCount,
	)
}

func TestProof_CompiledBinary_Throttling429_AuthRotation_And_BlockedOTLPOutbox(t *testing.T) {
	canaries := NewCanarySet("recovery")
	up := NewUpstream(t, UpstreamOptions{
		OrgName:          "proof-org",
		OrgID:            "org-proof-01",
		ProjectCount:     2,
		WorkspaceCount:   40,
		AssessmentActive: 5,
		BusyRunPages:     1,
		RunsPerPage:      10,
		Canaries:         canaries,
	})
	otlpRecv := NewOTLPReceiver(t)
	binPath := BuildBinary(t)

	workDir := t.TempDir()
	stateDir := filepath.Join(workDir, "state")
	apiTokFile := WriteSecretFile(t, workDir, "api-token", canaries.APIToken)
	auditTokFile := WriteSecretFile(t, workDir, "audit-token", canaries.AuditToken)

	adminAddr := ReserveAddr(t)
	promAddr := ReserveAddr(t)

	cfgPath := filepath.Join(workDir, "recovery.yaml")
	cfgYAML := fmt.Sprintf(`
terraform:
  api_url: %q
  organizations:
    - name: proof-org
      id: org-proof-01
      principal: proof-reader
      token_file: %q
      signals:
        snapshot_interval: 300ms
      audit:
        enabled: true
        token_file: %q
        interval: 300ms
        initial_lookback: 1h
otlp:
  enabled: true
  endpoint: %q
  protocol: http/protobuf
  timeout: 450ms
  tls:
    insecure: true
prometheus:
  enabled: true
  listen: %q
cardinality:
  workspace_limit: 40
scheduler:
  requests_per_second: 200
  organization_runs_per_minute: 1000
  workers: 4
  inventory_interval: 300ms
  runs_interval: 300ms
  runs_initial_lookback: 24h
  assessments_interval: 500ms
  agents_interval: 500ms
checkpoint:
  directory: %q
  max_outbox_bytes: 65536
admin:
  listen: %q
`, up.URL(), apiTokFile, auditTokFile, otlpRecv.URL(), promAddr, stateDir, adminAddr)

	if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
		t.Fatal(err)
	}

	proc1 := StartBinary(t, binPath, nil, "--config", cfgPath)
	adminBase := "http://" + adminAddr
	promURL := "http://" + promAddr + "/metrics"

	WaitUntil(t, 10*time.Second, "initial healthy state (40 workspaces and runs)", func() bool {
		fams, _, err := ScrapeProm(promURL)
		if err != nil {
			return false
		}
		ws, ok := SumPromScope(fams, "hcp_terraform_workspace_count", telemetry.ScopeOrganization, "org-proof-01")
		comp, okC := SumPromScope(fams, "hcp_terraform_run_completed_total", telemetry.ScopeOrganization, "org-proof-01")
		return ok && ws == 40 && okC && comp >= 8
	})

	// 1. Throttling: inject 429 Retry-After: 1s (Remaining: 1) on /runs and verify backoff without tight-loop retry storms.
	preRunsCount := len(up.RequestTimestamps("/api/v2/organizations/proof-org/runs"))
	throttleStart := time.Now()
	up.SetFault("/api/v2/organizations/proof-org/runs", &RouteFault{
		StatusCode:   http.StatusTooManyRequests,
		RetryAfter:   1 * time.Second,
		Remaining:    1,
		InjectCanary: true,
	})
	WaitUntil(t, 10*time.Second, "429 recorded and recovered cleanly", func() bool {
		reqs := up.RequestTimestamps("/api/v2/organizations/proof-org/runs")
		if len(reqs) < preRunsCount+2 {
			return false
		}
		var saw429, sawPost429OK bool
		for _, r := range reqs[preRunsCount:] {
			if r.StatusCode == http.StatusTooManyRequests {
				saw429 = true
			} else if saw429 && r.StatusCode == http.StatusOK {
				sawPost429OK = true
				break
			}
		}
		if !sawPost429OK {
			return false
		}
		fams, _, err := ScrapeProm(promURL)
		if err != nil {
			return false
		}
		mf, ok := fams["http_client_request_duration_seconds"]
		if !ok {
			return false
		}
		for _, m := range mf.GetMetric() {
			if PromLabel(m, "http_response_status_code") == "429" && m.GetHistogram().GetSampleCount() >= 1 {
				return true
			}
		}
		return false
	})
	throttleRecovery := time.Since(throttleStart)

	// Verify gap after the 429 request was >= 800ms (proving Retry-After respected, no tight-loop retry storm).
	runsReqs := up.RequestTimestamps("/api/v2/organizations/proof-org/runs")
	var found429Gap bool
	for i, r := range runsReqs {
		if r.StatusCode == http.StatusTooManyRequests && i+1 < len(runsReqs) {
			gap := runsReqs[i+1].Timestamp.Sub(r.Timestamp)
			if gap < 800*time.Millisecond {
				t.Fatalf("tight-loop retry after 429 Retry-After=1s: gap=%s (< 800ms)", gap)
			}
			found429Gap = true
			break
		}
	}
	if !found429Gap {
		t.Fatalf("did not observe 429 followed by recovery request in %d /runs requests", len(runsReqs))
	}

	// 2. Blocked OTLP sink (503 on /v1/logs) -> bounded durable outbox -> recovery with ordered zero-loss delivery.
	preOutboxFams, _, err := ScrapeProm(promURL)
	if err != nil {
		t.Fatal(err)
	}
	preOutboxCompleted, _ := SumPromScope(preOutboxFams, "hcp_terraform_run_completed_total", telemetry.ScopeOrganization, "org-proof-01")

	otlpRecv.Reset()
	otlpRecv.SetLogsStatus(http.StatusServiceUnavailable)
	sinkBlockStart := time.Now()
	WaitUntil(t, 8*time.Second, "workspace snapshots refused by the log receiver", func() bool {
		otlpRecv.mu.Lock()
		defer otlpRecv.mu.Unlock()
		return otlpRecv.failedSnapshots > 0
	})
	const blockedRuns, blockedAudits = 12, 160
	for i := range blockedRuns {
		up.AddRun(fmt.Sprintf("run-outbox-%02d", i), "ws-proof-00001", "applied", time.Now().UTC().Add(time.Duration(i)*time.Millisecond))
	}

	var lastComp float64
	var lastOutbox int64
	var lastOutboxRecords int64
	var lastStatusRaw string
	deadline := time.Now().Add(8 * time.Second)
	committedOutbox := false
	for time.Now().Before(deadline) {
		fams, _, pErr := ScrapeProm(promURL)
		if pErr == nil {
			comp, ok := SumPromScope(fams, "hcp_terraform_run_completed_total", telemetry.ScopeOrganization, "org-proof-01")
			lastComp = comp
			st, raw, err := HTTPGet(adminBase + "/status")
			if err == nil && st == http.StatusOK {
				lastStatusRaw = string(raw)
				var status struct {
					Ready bool `json:"ready"`
					Drops struct {
						OutboxRecords int64 `json:"outbox_records"`
						OutboxBytes   int64 `json:"outbox_bytes"`
					} `json:"drops"`
				}
				if json.Unmarshal(raw, &status) == nil {
					lastOutbox = status.Drops.OutboxBytes
					lastOutboxRecords = status.Drops.OutboxRecords
					if status.Drops.OutboxBytes > 65536 {
						t.Fatalf("outbox exceeded 65536 byte cap: %d", status.Drops.OutboxBytes)
					}
					if ok && comp >= preOutboxCompleted+blockedRuns && status.Ready && status.Drops.OutboxBytes > 0 && status.Drops.OutboxRecords > 0 {
						committedOutbox = true
						break
					}
				}
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !committedOutbox {
		t.Fatalf("timed out waiting for runs outbox commit: preComp=%v lastComp=%v lastOutbox=%d lastOutboxRecords=%d stderr=%s status=%s",
			preOutboxCompleted, lastComp, lastOutbox, lastOutboxRecords, proc1.Stderr.String(), lastStatusRaw)
	}

	// Now push enough audit events to hit the 64 KiB max_outbox_bytes cap and confirm bounded outbox.
	// Use full-length synthetic IDs so the first durable audit chunk alone
	// puts the outbox under pressure, even after all startup events drain.
	const auditID = "aud-outbox-synthetic-assessment-%03d"
	auditTime := time.Now().UTC().Add(-time.Second)
	for i := range blockedAudits {
		up.AddAuditEvent(fmt.Sprintf(auditID, i), auditTime.Add(time.Duration(i)*time.Millisecond), "apply")
	}
	WaitUntil(t, 8*time.Second, "outbox hits bounded cap <= 65536 bytes", func() bool {
		st, raw, err := HTTPGet(adminBase + "/status")
		if err != nil || st != http.StatusOK {
			return false
		}
		var status struct {
			Ready bool `json:"ready"`
			Drops struct {
				OutboxRecords int64 `json:"outbox_records"`
				OutboxBytes   int64 `json:"outbox_bytes"`
			} `json:"drops"`
		}
		if json.Unmarshal(raw, &status) != nil {
			return false
		}
		if status.Drops.OutboxBytes > 65536 {
			t.Fatalf("outbox exceeded 65536 byte cap: %d", status.Drops.OutboxBytes)
		}
		if lastOutbox != status.Drops.OutboxBytes {
			lastOutbox = status.Drops.OutboxBytes
			t.Logf("queued %d records (%d bytes)", status.Drops.OutboxRecords, lastOutbox)
		}
		return status.Ready && status.Drops.OutboxBytes > 40000 && status.Drops.OutboxRecords > 0
	})

	// Recover OTLP /v1/logs. Require every queued run and audit event by ID.
	otlpRecv.SetLogsStatus(0)
	var outboxRunOrder []int
	WaitUntil(t, 12*time.Second, "outbox drains completely to 0 bytes after OTLP sink recovery", func() bool {
		st, raw, err := HTTPGet(adminBase + "/status")
		if err != nil || st != http.StatusOK {
			return false
		}
		var status struct {
			Drops struct {
				OutboxRecords int64 `json:"outbox_records"`
				OutboxBytes   int64 `json:"outbox_bytes"`
			} `json:"drops"`
		}
		if json.Unmarshal(raw, &status) != nil {
			return false
		}
		if status.Drops.OutboxBytes != 0 || status.Drops.OutboxRecords != 0 {
			return false
		}
		logs := otlpRecv.AllLogs()
		var order []int
		seen := make(map[string]bool)
		for _, lr := range logs {
			evID := OTLPAttr(lr.Attributes, "event.id")
			if seen[evID] {
				continue
			}
			seen[evID] = true
			if strings.HasPrefix(evID, "run:run-outbox-") && strings.HasSuffix(evID, ":status:applied") {
				var idx int
				if _, scanErr := fmt.Sscanf(evID, "run:run-outbox-%02d:status:applied", &idx); scanErr == nil {
					order = append(order, idx)
				}
			}
		}
		for i := range blockedRuns {
			if !seen[fmt.Sprintf("run:run-outbox-%02d:status:applied", i)] {
				return false
			}
		}
		for i := range blockedAudits {
			if !seen[fmt.Sprintf(auditID, i)] {
				return false
			}
		}
		outboxRunOrder = order
		return len(order) >= blockedRuns
	})
	if !slices.IsSorted(outboxRunOrder) {
		t.Fatalf("outbox run events delivered out of order: %v", outboxRunOrder)
	}
	sinkRecovery := time.Since(sinkBlockStart)

	// 3. Denied audit surface isolation (403 on audit-trail leaves inventory/runs healthy without fabricating zeros).
	up.SetFault("/api/v2/organization/audit-trail", &RouteFault{
		StatusCode:   http.StatusForbidden,
		InjectCanary: true,
	})
	WaitUntil(t, 8*time.Second, "audit surface isolated as denied while inventory stays healthy", func() bool {
		st, raw, err := HTTPGet(adminBase + "/status")
		if err != nil || st != http.StatusOK {
			return false
		}
		return strings.Contains(string(raw), `"collector":"audit"`) && strings.Contains(string(raw), `"coverage":"denied"`)
	})
	up.ClearFaults()

	// 4. API credential rotation: reject old token with 401 -> degraded without fabricating zero workspace_count ->
	//    update token file and restart on same state dir -> immediate recovery to healthy!
	up.SetValidAPITokens(canaries.RotatedAPIToken)
	WaitUntil(t, 8*time.Second, "401 auth failure degrades coverage without fabricating zero workspaces", func() bool {
		st, raw, err := HTTPGet(adminBase + "/readyz")
		if err != nil || st != http.StatusOK {
			return false
		}
		if !strings.Contains(string(raw), `"degraded":true`) {
			return false
		}
		fams, _, sErr := ScrapeProm(promURL)
		if sErr != nil {
			return false
		}
		ws, ok := SumPromScope(fams, "hcp_terraform_workspace_count", telemetry.ScopeOrganization, "org-proof-01")
		return ok && ws == 40
	})

	_, sRaw1, _ := HTTPGet(adminBase + "/status")
	proc1.StopSIGTERM(t, 10*time.Second)

	preRotWSReqs := len(up.RequestTimestamps("/api/v2/organizations/proof-org/workspaces"))
	preRotRunsReqs := len(up.RequestTimestamps("/api/v2/organizations/proof-org/runs"))
	_, preRotByStatus, _ := up.RequestStats()
	preRot200s := preRotByStatus[http.StatusOK]

	WriteSecretFile(t, workDir, "api-token", canaries.RotatedAPIToken)
	rotStart := time.Now()
	proc2 := StartBinary(t, binPath, nil, "--config", cfgPath)
	WaitUntil(t, 12*time.Second, "post-rotation healthy recovery with live collection", func() bool {
		stR, rawR, errR := HTTPGet(adminBase + "/readyz")
		if errR != nil || stR != http.StatusOK {
			return false
		}
		var body struct {
			Ready    bool `json:"ready"`
			Degraded bool `json:"degraded"`
		}
		if json.Unmarshal(rawR, &body) != nil || !body.Ready || body.Degraded {
			return false
		}
		if len(up.RequestTimestamps("/api/v2/organizations/proof-org/workspaces")) <= preRotWSReqs ||
			len(up.RequestTimestamps("/api/v2/organizations/proof-org/runs")) <= preRotRunsReqs {
			return false
		}
		_, curByStatus, _ := up.RequestStats()
		if curByStatus[http.StatusOK] <= preRot200s {
			return false
		}
		stS, rawS, errS := HTTPGet(adminBase + "/status")
		if errS != nil || stS != http.StatusOK {
			return false
		}
		var statusBody struct {
			Scheduler struct {
				Jobs []struct {
					Partition struct {
						Collector string `json:"collector"`
					} `json:"Partition"`
					TotalSuccesses uint64 `json:"TotalSuccesses"`
				} `json:"Jobs"`
			} `json:"scheduler"`
		}
		if json.Unmarshal(rawS, &statusBody) != nil {
			return false
		}
		invOK, runsOK := false, false
		for _, j := range statusBody.Scheduler.Jobs {
			if j.Partition.Collector == "inventory" && j.TotalSuccesses >= 1 {
				invOK = true
			}
			if j.Partition.Collector == "runs" && j.TotalSuccesses >= 1 {
				runsOK = true
			}
		}
		if !invOK || !runsOK {
			return false
		}
		fams, _, pErr := ScrapeProm(promURL)
		if pErr != nil {
			return false
		}
		ws, okWS := SumPromScope(fams, "hcp_terraform_workspace_count", telemetry.ScopeOrganization, "org-proof-01")
		return okWS && ws == 40
	})
	authRecovery := time.Since(rotStart)

	_, promRaw, _ := ScrapeProm(promURL)
	_, hRaw, _ := HTTPGet(adminBase + "/healthz")
	_, rRaw, _ := HTTPGet(adminBase + "/readyz")
	_, sRaw2, _ := HTTPGet(adminBase + "/status")
	proc2.StopSIGTERM(t, 10*time.Second)

	mRaw, lRaw, tRaw := otlpRecv.RawPayloads()
	scanRes, err := ScanAllSurfaces(canaries, SurfaceData{
		ProcessStdout:    proc1.Stdout.String() + proc2.Stdout.String(),
		ProcessStderr:    proc1.Stderr.String() + proc2.Stderr.String(),
		OTLPLogsRaw:      lRaw,
		PrometheusText:   promRaw,
		OTLPMetricsRaw:   mRaw,
		OTLPTracesRaw:    tRaw,
		AdminHealthz:     string(hRaw),
		AdminReadyz:      string(rRaw),
		AdminStatus:      string(sRaw1) + string(sRaw2),
		CheckpointDBPath: CheckpointDBPath(stateDir),
	})
	if err != nil {
		t.Fatal(err)
	}
	if !scanRes.Clean() {
		t.Fatalf("PRIVACY SCAN FAILED in recovery proof: %+v", scanRes.Leaks)
	}

	t.Logf("MEASUREMENT recovery: throttle_429_recovery=%s otlp_sink_503_recovery=%s auth_rotation_recovery=%s",
		throttleRecovery.Round(time.Millisecond),
		sinkRecovery.Round(time.Millisecond),
		authRecovery.Round(time.Millisecond),
	)
}

func TestProof_InProcess_UnavailableTiers_AbruptRecovery_And_ScaleMemory(t *testing.T) {
	canaries := NewCanarySet("inproc")

	t.Run("unavailable_tiers_403_404_without_fabricated_zeros", func(t *testing.T) {
		up := NewUpstream(t, UpstreamOptions{
			OrgName:          "proof-org",
			OrgID:            "org-proof-01",
			ProjectCount:     2,
			WorkspaceCount:   10,
			AssessmentActive: 5,
			BusyRunPages:     1,
			RunsPerPage:      10,
			Canaries:         canaries,
		})
		// Inject 404/403 across tier-gated surfaces: Stacks (404), Assessments (403), Audit (403), Native Metrics (404).
		up.SetFault("/api/v2/organizations/proof-org/stacks", &RouteFault{StatusCode: http.StatusNotFound, InjectCanary: true})
		up.SetFault("/current-assessment-result", &RouteFault{StatusCode: http.StatusForbidden, InjectCanary: true})
		up.SetFault("/api/v2/organization/audit-trail", &RouteFault{StatusCode: http.StatusForbidden, InjectCanary: true})
		up.SetFault("/telemetry/hcpt/org-proof-01/metrics", &RouteFault{StatusCode: http.StatusNotFound, InjectCanary: true})

		otlpRecv := NewOTLPReceiver(t)
		cfg := makeInProcConfig(t.TempDir(), up.URL(), otlpRecv.URL(), canaries)

		svc, err := app.New(cfg,
			app.WithAdminListen("127.0.0.1:0"),
			app.WithPrometheusListen("127.0.0.1:0"),
			app.WithSchedulerInitialJitter(scheduler.NoJitter),
			app.WithOptionalCollectors(app.OptionalCollectors{
				Stacks:         true,
				StacksInterval: 200 * time.Millisecond,
				State:          true,
				StateInterval:  200 * time.Millisecond,
			}),
		)
		if err != nil {
			t.Fatal(err)
		}
		if err := svc.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = svc.Shutdown(context.Background()) }()

		WaitUntil(t, 8*time.Second, "tier-gated partitions degrade without fabricated zeros", func() bool {
			st := svc.Status()
			seen := make(map[string]snapshot.Coverage)
			for _, p := range st.Partitions {
				seen[p.Collector] = p.Coverage
			}
			return seen["inventory"] == snapshot.CoverageHealthy &&
				seen["stacks"] == snapshot.CoverageUnavailable &&
				seen["assessments"] == snapshot.CoverageDenied &&
				seen["audit"] == snapshot.CoverageDenied &&
				seen["native_metrics"] == snapshot.CoverageUnavailable
		})

		fams, promRaw, err := ScrapeProm(svc.PrometheusURL())
		if err != nil {
			t.Fatal(err)
		}
		// Ensure ZERO fabricated values for unavailable stacks or denied assessments clean count.
		if _, ok := fams["hcp_terraform_stack_count"]; ok {
			t.Fatalf("unavailable stacks must not fabricate hcp_terraform_stack_count")
		}
		if mf, ok := fams["hcp_terraform_assessment_count"]; ok {
			for _, m := range mf.GetMetric() {
				if PromLabel(m, "result") == "clean" && m.GetGauge().GetValue() == 0 {
					t.Fatalf("denied assessments must not fabricate clean=0")
				}
			}
		}

		_, hRaw, _ := HTTPGet(svc.AdminURL() + "/healthz")
		_, rRaw, _ := HTTPGet(svc.AdminURL() + "/readyz")
		_, sRaw, _ := HTTPGet(svc.AdminURL() + "/status")
		_ = svc.Shutdown(context.Background())

		mRaw, lRaw, tRaw := otlpRecv.RawPayloads()
		scanRes, err := ScanAllSurfaces(canaries, SurfaceData{
			OTLPLogsRaw:      lRaw,
			PrometheusText:   promRaw,
			OTLPMetricsRaw:   mRaw,
			OTLPTracesRaw:    tRaw,
			AdminHealthz:     string(hRaw),
			AdminReadyz:      string(rRaw),
			AdminStatus:      string(sRaw),
			CheckpointDBPath: CheckpointDBPath(cfg.Checkpoint.Directory),
		})
		if err != nil {
			t.Fatal(err)
		}
		if !scanRes.Clean() {
			t.Fatalf("PRIVACY SCAN FAILED on unavailable tiers: %+v", scanRes.Leaks)
		}
	})

	t.Run("abrupt_crash_recovery_and_optional_collectors_privacy", func(t *testing.T) {
		up := NewUpstream(t, UpstreamOptions{
			OrgName:          "proof-org",
			OrgID:            "org-proof-01",
			ProjectCount:     2,
			WorkspaceCount:   10,
			AssessmentActive: 5,
			BusyRunPages:     1,
			RunsPerPage:      12,
			Canaries:         canaries,
		})
		otlpRecv := NewOTLPReceiver(t)
		stateDir := t.TempDir()
		crashDir := t.TempDir()
		cfg1 := makeInProcConfig(stateDir, up.URL(), otlpRecv.URL(), canaries)

		extraInsts := slices.Concat(rundetail.ExtraInstruments(), policy.ExtraInstruments(), cost.ExtraInstruments())
		var rdCol *rundetail.Collector
		var polCol *policy.Collector
		var costCol *cost.Collector

		svc1, err := app.New(cfg1,
			app.WithAdminListen("127.0.0.1:0"),
			app.WithPrometheusListen("127.0.0.1:0"),
			app.WithSchedulerInitialJitter(scheduler.NoJitter),
			app.WithStatePersistInterval(1*time.Hour),
			app.WithExtraInstruments(extraInsts...),
			app.WithOptionalCollectors(app.OptionalCollectors{
				Stacks:             true,
				StacksInterval:     500 * time.Millisecond,
				Registry:           true,
				RegistryInterval:   500 * time.Millisecond,
				Governance:         true,
				GovernanceInterval: 500 * time.Millisecond,
				State:              true,
				StateInterval:      500 * time.Millisecond,
			}),
			app.WithExtraCollectors(func(deps app.CollectorDependencies) ([]scheduler.Job, error) {
				var cErr error
				rdCol, cErr = rundetail.NewCollector(rundetail.Config{
					Writer:      deps.Snapshot,
					Checkpoints: deps.Checkpoints,
					Inventory:   deps.Inventory,
					Catalogue:   deps.Catalogue,
					LogSink:     deps.OTLP,
					Interval:    500 * time.Millisecond,
				})
				if cErr != nil {
					return nil, cErr
				}
				polCol, cErr = policy.NewCollector(policy.Config{
					Writer:      deps.Snapshot,
					Checkpoints: deps.Checkpoints,
					Inventory:   deps.Inventory,
					Catalogue:   deps.Catalogue,
					Interval:    500 * time.Millisecond,
				})
				if cErr != nil {
					return nil, cErr
				}
				costCol, cErr = cost.NewCollector(cost.Config{
					Writer:                 deps.Snapshot,
					Checkpoints:            deps.Checkpoints,
					Inventory:              deps.Inventory,
					Catalogue:              deps.Catalogue,
					Interval:               500 * time.Millisecond,
					FinancialDetailEnabled: true,
				})
				if cErr != nil {
					return nil, cErr
				}
				deps.Runs.RegisterObserver(rdCol)
				deps.Runs.RegisterObserver(polCol)
				deps.Runs.RegisterObserver(costCol)
				org := deps.Config.Terraform.Organizations[0]
				cli := deps.OrgClients[org.EffectiveName()].API
				return []scheduler.Job{
					rdCol.Job(org, cli),
					polCol.Job(org, cli),
					costCol.Job(org, cli),
				}, nil
			}),
		)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = svc1.Shutdown(context.Background()) }()

		if err := svc1.Start(context.Background()); err != nil {
			t.Fatal(err)
		}

		expectedPromFamilies := []string{
			"hcp_terraform_cost_delta",
			"hcp_terraform_cost_estimate_count",
			"hcp_terraform_policy_count",
			"hcp_terraform_plan_count_total",
			"hcp_terraform_stack_count",
			"hcp_terraform_state_serial",
		}
		expectedOTLPMetrics := []string{
			telemetry.MetricCostDelta,
			cost.MetricCostEstimateCount,
			telemetry.MetricPolicyCount,
			rundetail.MetricPlanCount,
			"hcp.terraform.stack.count",
			"hcp.terraform.state.serial",
		}
		deadline := time.Now().Add(12 * time.Second)
		var missingProm, missingOTLP []string
		published := false
		for time.Now().Before(deadline) {
			missingProm = nil
			missingOTLP = nil
			comp, okC := sumViewOrgCounter(svc1.SnapshotReader().Read(), telemetry.MetricRunCompleted, "org-proof-01")
			fams, _, pErr := ScrapeProm(svc1.PrometheusURL())
			if pErr == nil {
				for _, fam := range expectedPromFamilies {
					if _, ok := fams[fam]; !ok {
						missingProm = append(missingProm, fam)
					}
				}
			} else {
				missingProm = append(missingProm, "scrape_err:"+pErr.Error())
			}
			for _, name := range expectedOTLPMetrics {
				if !otlpRecv.HasMetric(name) {
					missingOTLP = append(missingOTLP, name)
				}
			}
			if okC && comp == 8 && len(missingProm) == 0 && len(missingOTLP) == 0 {
				published = true
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
		if !published {
			t.Fatalf("timed out waiting for svc1 optional-collector metrics: missingProm=%v missingOTLP=%v", missingProm, missingOTLP)
		}

		preComp, okPre := sumViewOrgCounter(svc1.SnapshotReader().Read(), telemetry.MetricRunCompleted, "org-proof-01")
		if !okPre || preComp != 8 {
			t.Fatalf("pre-crash completed = (%v, %v), want 8", preComp, okPre)
		}
		fams1, prom1Raw, err := ScrapeProm(svc1.PrometheusURL())
		if err != nil {
			t.Fatalf("scrape svc1 prometheus: %v", err)
		}
		for _, fam := range expectedPromFamilies {
			if _, ok := fams1[fam]; !ok {
				t.Fatalf("missing optional-collector Prometheus family %s on svc1", fam)
			}
		}
		_, h1Raw, _ := HTTPGet(svc1.AdminURL() + "/healthz")
		_, r1Raw, _ := HTTPGet(svc1.AdminURL() + "/readyz")
		_, s1Raw, _ := HTTPGet(svc1.AdminURL() + "/status")

		// Capture bbolt backup BEFORE PersistState or Shutdown (abrupt SIGKILL simulation).
		if err := svc1.CheckpointStore().Backup(CheckpointDBPath(crashDir)); err != nil {
			t.Fatal(err)
		}
		_ = svc1.Shutdown(context.Background())

		cfg2 := makeInProcConfig(crashDir, up.URL(), otlpRecv.URL(), canaries)
		svc2, err := app.New(cfg2,
			app.WithAdminListen("127.0.0.1:0"),
			app.WithPrometheusListen("127.0.0.1:0"),
			app.WithSchedulerInitialJitter(scheduler.NoJitter),
			app.WithExtraInstruments(extraInsts...),
		)
		if err != nil {
			t.Fatal(err)
		}
		restoredComp, okRestored := sumViewOrgCounter(svc2.SnapshotReader().Read(), telemetry.MetricRunCompleted, "org-proof-01")
		if !okRestored || restoredComp != preComp {
			t.Fatalf("abrupt crash restored completed = (%v, %v), want %v", restoredComp, okRestored, preComp)
		}
		if err := svc2.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		WaitUntil(t, 6*time.Second, "svc2 completes runs ticks after crash backup", func() bool {
			for _, j := range svc2.Scheduler().Stats().Jobs {
				if j.Partition.Collector == "runs" && j.TotalSuccesses >= 2 {
					return true
				}
			}
			return false
		})
		afterComp, _ := sumViewOrgCounter(svc2.SnapshotReader().Read(), telemetry.MetricRunCompleted, "org-proof-01")
		if afterComp != preComp {
			t.Fatalf("post-crash double counting: got %v, want %v", afterComp, preComp)
		}

		_, prom2Raw, _ := ScrapeProm(svc2.PrometheusURL())
		_, h2Raw, _ := HTTPGet(svc2.AdminURL() + "/healthz")
		_, r2Raw, _ := HTTPGet(svc2.AdminURL() + "/readyz")
		_, s2Raw, _ := HTTPGet(svc2.AdminURL() + "/status")
		_ = svc2.Shutdown(context.Background())

		mRaw, lRaw, tRaw := otlpRecv.RawPayloads()
		scanRes, err := ScanAllSurfaces(canaries, SurfaceData{
			OTLPLogsRaw:      lRaw,
			PrometheusText:   prom1Raw + "\n" + prom2Raw,
			OTLPMetricsRaw:   mRaw,
			OTLPTracesRaw:    tRaw,
			AdminHealthz:     string(h1Raw) + string(h2Raw),
			AdminReadyz:      string(r1Raw) + string(r2Raw),
			AdminStatus:      string(s1Raw) + string(s2Raw),
			CheckpointDBPath: CheckpointDBPath(crashDir),
		})
		if err != nil {
			t.Fatal(err)
		}
		if !scanRes.Clean() {
			t.Fatalf("PRIVACY SCAN FAILED on optional collectors + crash backup: %+v", scanRes.Leaks)
		}
	})

	t.Run("scale_10k_cardinality_cap_vs_uncapped_memory_and_series", func(t *testing.T) {
		up := NewUpstream(t, UpstreamOptions{
			OrgName:        "proof-org",
			OrgID:          "org-proof-01",
			ProjectCount:   10,
			WorkspaceCount: 10000,
			Canaries:       canaries,
		})
		cli, err := transport.NewClient(transport.ClientConfig{
			Origin:       up.URL(),
			Organization: "proof-org",
			Principal:    "proof-reader",
			AuthScope:    transport.AuthScopeAPI,
			Token:        config.NewSecret(canaries.APIToken),
		})
		if err != nil {
			t.Fatal(err)
		}
		org := config.OrganizationConfig{
			Name:   "proof-org",
			ID:     "org-proof-01",
			APIURL: up.URL(),
		}

		measureCap := func(wsLimit int) (seriesCount int, heapAlloc, heapInuse, deltaAlloc uint64, sweepDur time.Duration) {
			runtime.GC()
			var before runtime.MemStats
			runtime.ReadMemStats(&before)

			store, err := snapshot.NewStore(snapshot.WithCatalogue(telemetry.DefaultCatalogue()))
			if err != nil {
				t.Fatal(err)
			}
			invCol, err := inventory.NewCollector(inventory.Config{
				Writer:         store,
				Catalogue:      telemetry.DefaultCatalogue(),
				WorkspaceLimit: &wsLimit,
			})
			if err != nil {
				t.Fatal(err)
			}

			start := time.Now()
			if _, err := invCol.Collect(context.Background(), org, cli); err != nil {
				t.Fatal(err)
			}
			sweepDur = time.Since(start)

			promCol, err := promexporter.NewCollector(store)
			if err != nil {
				t.Fatal(err)
			}
			reg := prometheus.NewRegistry()
			if err := reg.Register(promCol); err != nil {
				t.Fatal(err)
			}
			mfs, err := reg.Gather()
			if err != nil {
				t.Fatal(err)
			}
			famMap := make(map[string]*dto.MetricFamily, len(mfs))
			for _, mf := range mfs {
				famMap[mf.GetName()] = mf
			}
			seriesCount, _ = CountPromSeries(famMap)

			runtime.GC()
			var after runtime.MemStats
			runtime.ReadMemStats(&after)
			runtime.KeepAlive(store)
			runtime.KeepAlive(mfs)
			var delta uint64
			if after.HeapAlloc > before.HeapAlloc {
				delta = after.HeapAlloc - before.HeapAlloc
			}
			return seriesCount, after.HeapAlloc, after.HeapInuse, delta, sweepDur
		}

		cappedSeries, cappedAlloc, cappedInuse, cappedDelta, cappedDur := measureCap(1000)
		uncappedSeries, uncappedAlloc, uncappedInuse, uncappedDelta, uncappedDur := measureCap(10000)
		if cappedSeries >= uncappedSeries {
			t.Fatalf("expected capped series (%d) < uncapped series (%d)", cappedSeries, uncappedSeries)
		}
		t.Logf("MEASUREMENT cardinality_delta: capped_1000=(series=%d heap_alloc_mib=%.2f heap_inuse_mib=%.2f delta_mib=%.2f sweep=%s) uncapped_10000=(series=%d heap_alloc_mib=%.2f heap_inuse_mib=%.2f delta_mib=%.2f sweep=%s)",
			cappedSeries, float64(cappedAlloc)/(1024*1024), float64(cappedInuse)/(1024*1024), float64(cappedDelta)/(1024*1024), cappedDur.Round(time.Millisecond),
			uncappedSeries, float64(uncappedAlloc)/(1024*1024), float64(uncappedInuse)/(1024*1024), float64(uncappedDelta)/(1024*1024), uncappedDur.Round(time.Millisecond),
		)
	})
}

func makeInProcConfig(stateDir, upstreamURL, otlpURL string, canaries CanarySet) config.Config {
	otlpEnabled := true
	insecure := true
	return config.Config{
		Terraform: config.TerraformConfig{
			APIURL: upstreamURL,
			Organizations: []config.OrganizationConfig{
				{
					Name:      "proof-org",
					ID:        "org-proof-01",
					Principal: "proof-reader",
					Token:     config.NewSecret(canaries.APIToken),
					Collectors: config.OrganizationCollectorsConfig{
						Tokens: true,
					},
					Audit: config.OrganizationAuditConfig{
						Enabled:         true,
						Token:           config.NewSecret(canaries.AuditToken),
						Interval:        config.Duration(250 * time.Millisecond),
						InitialLookback: config.Duration(1 * time.Hour),
					},
					NativeMetrics: config.OrganizationNativeMetricsConfig{
						Enabled:  true,
						APIURL:   upstreamURL,
						Token:    config.NewSecret(canaries.APIToken),
						Interval: config.Duration(250 * time.Millisecond),
					},
				},
			},
		},
		OTLP: config.OTLPConfig{
			Enabled:  &otlpEnabled,
			Endpoint: otlpURL,
			Protocol: "http/protobuf",
			Timeout:  config.Duration(2 * time.Second),
			TLS:      config.OTLPTLSConfig{Insecure: &insecure},
		},
		Prometheus: config.PrometheusConfig{
			Enabled: true,
			Listen:  config.DefaultPrometheusListen,
			Path:    "/metrics",
		},
		Scheduler: config.SchedulerConfig{
			RequestsPerSecond:         500,
			OrganizationRunsPerMinute: 1000,
			Workers:                   4,
			InventoryInterval:         config.Duration(300 * time.Millisecond),
			RunsInterval:              config.Duration(300 * time.Millisecond),
			RunsInitialLookback:       config.Duration(24 * time.Hour),
			AssessmentsInterval:       config.Duration(300 * time.Millisecond),
			AgentsInterval:            config.Duration(300 * time.Millisecond),
			TokensInterval:            config.Duration(300 * time.Millisecond),
		},
		Checkpoint: config.CheckpointConfig{
			Directory: stateDir,
		},
		Admin: config.AdminConfig{
			Listen: config.DefaultAdminListen,
		},
	}
}

func sumViewOrgCounter(view *snapshot.ReadView, inst, orgID string) (float64, bool) {
	if view == nil {
		return 0, false
	}
	var sum float64
	found := false
	for _, cp := range view.Counters {
		if cp.Observation.Instrument == inst &&
			cp.Observation.Scope == telemetry.ScopeOrganization &&
			cp.Observation.OrganizationID == orgID {
			found = true
			sum += cp.Observation.Value
		}
	}
	return sum, found
}

func sumPromHistogram(fams map[string]*dto.MetricFamily, family, orgID string) (uint64, float64) {
	mf, ok := fams[family]
	if !ok {
		return 0, 0
	}
	var count uint64
	var sum float64
	for _, m := range mf.GetMetric() {
		if PromLabel(m, "scope") != string(telemetry.ScopeOrganization) || PromLabel(m, "hcp_organization_id") != orgID {
			continue
		}
		if h := m.GetHistogram(); h != nil {
			count += h.GetSampleCount()
			sum += h.GetSampleSum()
		}
	}
	return count, sum
}

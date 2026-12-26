package app_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/app"
	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/terraform/fixture"
)

// TestLogRecordsMatchTelemetryRegistry compares the log records the service
// sends, after the privacy filter, with telemetry/registry/events.yaml: nothing
// unlisted goes out, and everything listed does.
func TestLogRecordsMatchTelemetryRegistry(t *testing.T) {
	var doc struct {
		Groups []struct {
			Name       string `yaml:"name"`
			Attributes []struct {
				Ref   string `yaml:"ref"`
				Level string `yaml:"requirement_level"`
			} `yaml:"attributes"`
		} `yaml:"groups"`
	}
	readRegistry(t, "events.yaml", &doc)
	levels := map[string]map[string]string{}
	for _, g := range doc.Groups {
		levels[g.Name] = map[string]string{}
		for _, a := range g.Attributes {
			levels[g.Name][a.Ref] = a.Level
		}
	}

	var svc *app.Service
	ts := httptest.NewServer(newEveryEventUpstream(t, func() bool {
		_, ok := svc.InventoryCollector().Snapshot("example-org")
		return ok
	}))
	t.Cleanup(ts.Close)
	recv := newLocalOTLPReceiver(t)
	cfg := makeTwoOrgConfig(t, t.TempDir(), ts.URL, ts.URL, recv.URL(), true, false)
	const lookback = 10 * 365 * 24 * time.Hour
	fast := config.Duration(150 * time.Millisecond)
	cfg.Scheduler.RequestsPerSecond = 200
	cfg.Scheduler.OrganizationRunsPerMinute = 6000
	cfg.Scheduler.RunsInitialLookback = config.Duration(lookback)
	cfg.Scheduler.AssessmentsInterval = fast
	cfg.Scheduler.PoliciesInterval = fast
	cfg.Scheduler.RunDetailsInterval = fast
	org := &cfg.Terraform.Organizations[0]
	org.Collectors.RunDetails = true
	org.Collectors.Policies = true
	org.Collectors.ActorIDs = true
	org.Audit = config.OrganizationAuditConfig{
		Enabled: true, APIURL: ts.URL, Token: config.NewSecret("synthetic-audit-token"),
		Interval: fast, InitialLookback: config.Duration(lookback),
	}
	svc, err := app.New(cfg,
		app.WithAdminListen("127.0.0.1:0"),
		app.WithSchedulerInitialJitter(scheduler.NoJitter),
		app.WithOutboxDrainInterval(50*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("app.New: %v", err)
	}
	if err := svc.Start(context.Background()); err != nil {
		t.Fatalf("svc.Start: %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = svc.Shutdown(ctx)
	}()

	missing := func() []string {
		seen := map[string]bool{}
		for _, lr := range recv.allLogs() {
			for _, kv := range lr.GetAttributes() {
				seen[lr.GetEventName()+" "+kv.GetKey()] = true
			}
		}
		var out []string
		for event, attrs := range levels {
			for attr := range attrs {
				if !seen[event+" "+attr] {
					out = append(out, event+" "+attr)
				}
			}
		}
		slices.Sort(out)
		return out
	}
	deadline := time.NewTimer(12 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
awaitLogs:
	for len(missing()) > 0 {
		select {
		case <-ticker.C:
		case <-deadline.C:
			break awaitLogs
		}
	}
	for _, m := range missing() {
		t.Errorf("in the registry but never sent: %s", m)
	}
	reported := map[string]bool{}
	for _, lr := range recv.allLogs() {
		event := lr.GetEventName()
		sent := map[string]bool{}
		for _, kv := range lr.GetAttributes() {
			sent[kv.GetKey()] = true
			if key := event + " " + kv.GetKey(); levels[event][kv.GetKey()] == "" && !reported[key] {
				reported[key] = true
				t.Errorf("sent but not in the registry: %s", key)
			}
		}
		for attr, level := range levels[event] {
			if key := event + " " + attr; level == "required" && !sent[attr] && !reported[key] {
				reported[key] = true
				t.Errorf("required by the registry but left out of a record: %s", key)
			}
		}
	}
}

// newEveryEventUpstream adds to the fixture server what it lacks to cause every
// event with every attribute: a run task, a failed upload, an assessment that
// changes, and audit entries about a workspace and a project. The first run
// poll reaches the fixture before inventory can publish. Only expose runs and
// audit entries once published inventory can supply their project IDs and names.
func newEveryEventUpstream(t *testing.T, inventoryReady func() bool) http.Handler {
	t.Helper()
	fix, err := fixture.NewServer(fixture.Options{})
	if err != nil {
		t.Fatalf("fixture.NewServer: %v", err)
	}
	bodies := map[string]string{
		"/api/v2/organizations/example-org/policy-sets": `{"data":[]}`,
		"/api/v2/task-stages/ts-ex-01": `{"data":{"id":"ts-ex-01","type":"task-stages",
			"attributes":{"stage":"post_plan","status":"passed","created-at":"2026-12-12T11:21:16Z","updated-at":"2026-12-12T11:21:35Z"},
			"relationships":{"run":{"data":{"id":"run-ex-01","type":"runs"}},"task-results":{"data":[{"id":"taskrs-ex-01","type":"task-results"}]}}}}`,
		"/api/v2/task-results/taskrs-ex-01": `{"data":{"id":"taskrs-ex-01","type":"task-results",
			"attributes":{"status":"passed","stage":"post_plan","workspace-task-enforcement-level":"mandatory",
				"created-at":"2026-12-12T11:21:17Z","updated-at":"2026-12-12T11:21:30Z"},
			"relationships":{"task-stage":{"data":{"id":"ts-ex-01","type":"task-stages"}}}}}`,
		"/api/v2/task-results/taskrs-ex-01/outcomes": `{"data":[]}`,
		"/api/v2/configuration-versions/cv-ex-02": `{"data":{"id":"cv-ex-02","type":"configuration-versions",
			"attributes":{"status":"errored","source":"github","error":"timeout","auto-queue-runs":true,"speculative":false}}}`,
	}
	const (
		assessment = "/api/v2/workspaces/ws-ex-01/current-assessment-result"
		auditTrail = "/api/v2/organization/audit-trail"
		workspaces = "/api/v2/organizations/example-org/workspaces"
		runs       = "/api/v2/organizations/example-org/runs"
		auditPage  = `{"data":[
			{"id":"aud-ex-11","version":"0","type":"organization","timestamp":"2026-12-12T11:50:00Z","auth":{"accessor_id":"user-synth-01","type":"User"},
				"resource":{"id":"ws-ex-01","type":"workspace","action":"lock"}},
			{"id":"aud-ex-12","version":"0","type":"organization","timestamp":"2026-12-12T11:45:00Z","auth":{"accessor_id":"user-synth-01","type":"User"},
				"resource":{"id":"prj-platform-01","type":"project","action":"update"}}],
			"pagination":{"current_page":1,"prev_page":null,"next_page":null,"total_pages":1,"total_count":2}}`
	)
	// An assessment older than its schedule counts as stale, whatever it found.
	result := func(id string, drifted bool, resources int, age time.Duration) string {
		return fmt.Sprintf(`{"data":{"id":%q,"type":"assessment-results","attributes":{"succeeded":true,"all-checks-succeeded":true,
			"drifted":%t,"resources-drifted":%d,"resources-undrifted":40,"created-at":%q}}}`,
			id, drifted, resources, time.Now().Add(-age).UTC().Format(time.RFC3339))
	}
	drifted, clean := result("asmt-ex-08", true, 2, 2*time.Minute), result("asmt-ex-09", false, 0, time.Minute)
	firstRunPoll := make(chan struct{})
	var allowInventory sync.Once
	var assessmentReads, runReads atomic.Int32
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body := bodies[r.URL.Path]
		switch r.URL.Path {
		case assessment:
			body = drifted
			if assessmentReads.Add(1) > 1 {
				body = clean
			}
		case workspaces:
			select {
			case <-firstRunPoll:
			case <-r.Context().Done():
				return
			}
		case runs:
			allowInventory.Do(func() { close(firstRunPoll) })
			if !inventoryReady() {
				poll := time.NewTicker(10 * time.Millisecond)
				defer poll.Stop()
				for !inventoryReady() {
					select {
					case <-poll.C:
					case <-r.Context().Done():
						return
					}
				}
			}
			if runReads.Add(1) > 1 {
				list := httptest.NewRecorder()
				fix.ServeHTTP(list, r)
				body = strings.ReplaceAll(list.Body.String(), `"planning"`, `"planned"`)
			}
		case auditTrail:
			body = `{"data":[],"pagination":{"current_page":1,"prev_page":null,"next_page":null,"total_pages":1,"total_count":0}}`
			if inventoryReady() {
				body = auditPage
			}
		}
		if body == "" {
			fix.ServeHTTP(w, r)
			return
		}
		contentType := "application/vnd.api+json"
		if strings.HasPrefix(r.URL.Path, auditTrail) {
			contentType = "application/json"
		}
		w.Header().Set("Content-Type", contentType)
		_, _ = io.WriteString(w, body)
	})
}

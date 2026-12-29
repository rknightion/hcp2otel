package transport_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/fixture"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

type recordingObserver struct {
	mu     sync.Mutex
	events []transport.RequestEvent
}

func (o *recordingObserver) ObserveRequest(_ context.Context, ev transport.RequestEvent) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.events = append(o.events, ev)
}

func (o *recordingObserver) Events() []transport.RequestEvent {
	o.mu.Lock()
	defer o.mu.Unlock()
	out := make([]transport.RequestEvent, len(o.events))
	copy(out, o.events)
	return out
}

type recordingBudget struct {
	mu    sync.Mutex
	metas []transport.RequestMeta
	err   error
}

func (b *recordingBudget) Acquire(_ context.Context, meta transport.RequestMeta) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.metas = append(b.metas, meta)
	return b.err
}

func (b *recordingBudget) Metas() []transport.RequestMeta {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]transport.RequestMeta, len(b.metas))
	copy(out, b.metas)
	return out
}

func newFakeSleep(clk *fixture.FakeClock, delays *[]time.Duration) transport.SleepFunc {
	return func(ctx context.Context, d time.Duration) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if delays != nil {
			*delays = append(*delays, d)
		}
		if clk != nil && d > 0 {
			clk.Advance(d)
		}
		return nil
	}
}

func startFixture(t *testing.T, opts fixture.Options) (*fixture.Server, *httptest.Server, *fixture.FakeClock) {
	t.Helper()
	clk, ok := opts.Clock.(*fixture.FakeClock)
	if !ok || clk == nil {
		clk = fixture.NewFakeClock(fixture.DefaultClockTime)
		opts.Clock = clk
	}
	srv, ts, err := fixture.StartTestServer(opts)
	if err != nil {
		t.Fatalf("start fixture server: %v", err)
	}
	t.Cleanup(ts.Close)
	return srv, ts, clk
}

func TestFixtureIntegrationAllScopes(t *testing.T) {
	const (
		apiTok   = "synth-api-token-001"
		auditTok = "synth-audit-token-001"
		nmTok    = "synth-metrics-token-001"
	)

	srv, ts, clk := startFixture(t, fixture.Options{
		ValidTokens:     []string{apiTok, auditTok, nmTok},
		DefaultPageSize: 2,
	})
	obs := &recordingObserver{}
	budget := &recordingBudget{}

	orgCfg := config.OrganizationConfig{
		Name:      "example-org",
		ID:        "org-example-01",
		Principal: "reader-a",
		APIURL:    ts.URL,
		Token:     config.NewSecret(apiTok),
		Audit: config.OrganizationAuditConfig{
			Enabled: true,
			APIURL:  ts.URL,
			Token:   config.NewSecret(auditTok),
		},
		NativeMetrics: config.OrganizationNativeMetricsConfig{
			Enabled: true,
			APIURL:  ts.URL,
			Token:   config.NewSecret(nmTok),
		},
	}

	clients, err := transport.NewOrgClients(orgCfg, transport.OrgClientOptions{
		Version:    "0.9.0-test",
		Clock:      clk,
		Sleep:      newFakeSleep(clk, nil),
		BudgetHook: budget,
		Observer:   obs,
	})
	if err != nil {
		t.Fatalf("NewOrgClients: %v", err)
	}

	ctx := context.Background()

	// 1. Paginated JSON:API workspaces walk (5 workspaces, page size 2 -> 3 pages).
	var wsIDs []string
	var wsPages int
	err = clients.API.IterateJSONAPI(
		ctx,
		"/api/v2/organizations/example-org/workspaces",
		func(page *transport.JSONAPIPage) error {
			wsPages++
			for _, res := range page.Data {
				wsIDs = append(wsIDs, res.ID)
				var attrs struct {
					Name          string `json:"name"`
					ExecutionMode string `json:"execution-mode"`
				}
				if decErr := res.DecodeAttributes(&attrs); decErr != nil {
					return decErr
				}
				if attrs.Name == "" || attrs.ExecutionMode == "" {
					return fmt.Errorf("missing workspace attributes on %s", res.ID)
				}
			}
			return nil
		},
		transport.WithPage(1, 2),
		transport.WithInclude("project"),
	)
	if err != nil {
		t.Fatalf("IterateJSONAPI workspaces: %v", err)
	}
	if wsPages != 3 || len(wsIDs) != 5 {
		t.Fatalf("workspaces walk = %d pages, %d items; want 3 pages, 5 items", wsPages, len(wsIDs))
	}

	// 2. Single JSON:API resource + relationships.
	runDoc, err := clients.API.GetJSONAPIResource(ctx, "/api/v2/runs/run-ex-01", transport.WithInclude("workspace"))
	if err != nil {
		t.Fatalf("GetJSONAPIResource run: %v", err)
	}
	if runDoc.Data.ID != "run-ex-01" || runDoc.Data.Type != "runs" {
		t.Fatalf("unexpected run resource: %+v", runDoc.Data)
	}
	wsID, ok := runDoc.Data.RelationshipID("workspace")
	if !ok || wsID != "ws-ex-01" {
		t.Fatalf("run workspace relationship = (%q, %v), want (ws-ex-01, true)", wsID, ok)
	}
	if len(runDoc.Included) != 1 || runDoc.Included[0].ID != "ws-ex-01" {
		t.Fatalf("expected included workspace ws-ex-01, got %+v", runDoc.Included)
	}

	// 3. Organization runs (pagination without totals).
	var orgRuns []string
	err = clients.API.IterateJSONAPI(ctx, "/api/v2/organizations/example-org/runs", func(page *transport.JSONAPIPage) error {
		if page.Pagination.TotalPages != nil || page.Pagination.TotalCount != nil {
			t.Errorf("expected nil totals on org runs, got %+v", page.Pagination)
		}
		for _, r := range page.Data {
			orgRuns = append(orgRuns, r.ID)
		}
		return nil
	}, transport.WithPage(1, 2))
	if err != nil {
		t.Fatalf("IterateJSONAPI runs: %v", err)
	}
	if len(orgRuns) != 5 {
		t.Fatalf("org runs count = %d, want 5", len(orgRuns))
	}

	// 4. Explorer query with field projection and pagination.
	var expRows int
	err = clients.API.IterateExplorer(ctx, "example-org", transport.ExplorerQuery{
		Fields:   []string{"workspace_name", "current_rum_count", "drifted"},
		PageSize: 2,
	}, func(page *transport.JSONAPIPage) error {
		expRows += len(page.Data)
		return nil
	})
	if err != nil {
		t.Fatalf("IterateExplorer: %v", err)
	}
	if expRows != 5 {
		t.Fatalf("explorer rows = %d, want 5", expRows)
	}

	// 5. Audit trail walk with fixed exclusive since watermark.
	since := time.Date(2026, 12, 12, 11, 35, 0, 0, time.UTC)
	var auditIDs []string
	err = clients.Audit.IterateAuditTrail(ctx, transport.AuditQuery{
		Since:    since,
		PageSize: 2,
	}, func(page *transport.AuditTrailPage) error {
		for _, ev := range page.Data {
			auditIDs = append(auditIDs, ev.ID)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("IterateAuditTrail: %v", err)
	}
	if len(auditIDs) != 4 {
		t.Fatalf("audit events after since = %d (%v), want 4", len(auditIDs), auditIDs)
	}

	// 6. Native metrics scrape.
	nmResp, err := clients.NativeMetrics.GetNativeMetrics(ctx, "org-example-01")
	if err != nil {
		t.Fatalf("GetNativeMetrics: %v", err)
	}
	if !strings.Contains(string(nmResp.Body), "terraform_tfc_agents") {
		t.Fatalf("unexpected native metrics body: %q", string(nmResp.Body))
	}

	// 7. Verify exact request accounting matches fixture server and telemetry catalogue.
	events := obs.Events()
	if got, want := len(events), srv.Accounting().Total(); got != want {
		t.Fatalf("observer event count = %d, fixture accounting total = %d", got, want)
	}
	if got, want := len(budget.Metas()), srv.Accounting().Total(); got != want {
		t.Fatalf("budget acquire count = %d, fixture accounting total = %d", got, want)
	}

	cat := telemetry.DefaultCatalogue()
	for i, ev := range events {
		attrs := []telemetry.Attribute{
			{Key: telemetry.AttrRouteTemplate, Value: ev.RouteTemplate},
			{Key: telemetry.AttrRequestMethod, Value: ev.Method},
			{Key: telemetry.AttrServerAddress, Value: ev.ServerAddress},
			{Key: telemetry.AttrServerPort, Value: ev.ServerPort},
			{Key: telemetry.AttrResponseStatus, Value: telemetry.ResponseStatusCode(ev.StatusCode)},
		}
		h, err := telemetry.NewHistogramValue(telemetry.RequestDurationBuckets, 0.1)
		if err != nil {
			t.Fatal(err)
		}
		obsMetric := telemetry.NewHistogram(telemetry.MetricRequestDuration, telemetry.ScopeOrganization, "org-example-01", h, attrs...)
		if got := net.JoinHostPort(ev.ServerAddress, ev.ServerPort); got != strings.TrimPrefix(ts.URL, "http://") {
			t.Fatalf("event[%d] server = %q, want %q", i, got, ts.URL)
		}
		if err := cat.ValidateObservation(obsMetric); err != nil {
			t.Fatalf("event[%d] (%+v) failed telemetry catalogue validation: %v", i, ev, err)
		}
	}
}

func TestUserAgentHeaderAcrossScopes(t *testing.T) {
	var (
		mu         sync.Mutex
		userAgents []string
	)
	fixtureSrv, err := fixture.NewServer(fixture.Options{
		ValidTokens: []string{"tok-ua"},
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		userAgents = append(userAgents, r.Header.Get("User-Agent"))
		mu.Unlock()
		fixtureSrv.ServeHTTP(w, r)
	}))
	defer ts.Close()

	// Default User-Agent.
	cDefault, err := transport.NewClient(transport.ClientConfig{
		Origin: ts.URL,
		Token:  config.NewSecret("tok-ua"),
	})
	if err != nil {
		t.Fatalf("NewClient default: %v", err)
	}
	if _, err := cDefault.GetJSONAPIResource(context.Background(), "/api/v2/organizations/example-org"); err != nil {
		t.Fatalf("default UA request failed: %v", err)
	}

	// Version-derived User-Agent.
	cVersion, err := transport.NewAuditClient(transport.ClientConfig{
		Origin:  ts.URL,
		Token:   config.NewSecret("tok-ua"),
		Version: "1.2.3",
	})
	if err != nil {
		t.Fatalf("NewAuditClient version: %v", err)
	}
	if _, err := cVersion.GetAuditTrailPage(context.Background(), transport.AuditQuery{}); err != nil {
		t.Fatalf("version UA request failed: %v", err)
	}

	// Explicit User-Agent.
	cExplicit, err := transport.NewNativeMetricsClient(transport.ClientConfig{
		Origin:    ts.URL,
		Token:     config.NewSecret("tok-ua"),
		UserAgent: "hcp2otel-custom/9.9.9",
	})
	if err != nil {
		t.Fatalf("NewNativeMetricsClient explicit: %v", err)
	}
	if _, err := cExplicit.GetNativeMetrics(context.Background(), "org-example-01"); err != nil {
		t.Fatalf("explicit UA request failed: %v", err)
	}

	want := []string{transport.DefaultUserAgent, "hcp2otel/1.2.3", "hcp2otel-custom/9.9.9"}
	mu.Lock()
	defer mu.Unlock()
	if len(userAgents) != len(want) {
		t.Fatalf("recorded user-agents = %v, want %v", userAgents, want)
	}
	for i := range want {
		if userAgents[i] != want[i] {
			t.Errorf("userAgents[%d] = %q, want %q", i, userAgents[i], want[i])
		}
	}
}

func TestTokenIsolationAcrossOrgsAndScopes(t *testing.T) {
	const (
		orgAAPI   = "secret-orgA-api-only"
		orgAAudit = "secret-orgA-audit-only"
		orgANM    = "secret-orgA-metrics-only"
		orgBAPI   = "secret-orgB-api-only"
	)

	srv, ts, clk := startFixture(t, fixture.Options{
		ValidTokens: []string{orgAAPI, orgAAudit, orgANM, orgBAPI},
	})

	orgA, err := transport.NewOrgClients(config.OrganizationConfig{
		Name:      "example-org",
		ID:        "org-example-01",
		Principal: "principal-a",
		APIURL:    ts.URL,
		Token:     config.NewSecret(orgAAPI),
		Audit: config.OrganizationAuditConfig{
			Enabled: true,
			APIURL:  ts.URL,
			Token:   config.NewSecret(orgAAudit),
		},
		NativeMetrics: config.OrganizationNativeMetricsConfig{
			Enabled: true,
			APIURL:  ts.URL,
			Token:   config.NewSecret(orgANM),
		},
	}, transport.OrgClientOptions{Clock: clk})
	if err != nil {
		t.Fatalf("NewOrgClients A: %v", err)
	}

	orgB, err := transport.NewOrgClients(config.OrganizationConfig{
		Name:      "sandbox-org",
		Principal: "principal-b",
		APIURL:    ts.URL,
		Token:     config.NewSecret(orgBAPI),
	}, transport.OrgClientOptions{Clock: clk})
	if err != nil {
		t.Fatalf("NewOrgClients B: %v", err)
	}
	if orgB.Audit != nil || orgB.NativeMetrics != nil {
		t.Fatalf("expected disabled Audit and NativeMetrics to be nil for orgB")
	}

	ctx := context.Background()
	if _, err := orgA.API.GetJSONAPIPage(ctx, "/api/v2/organizations/example-org/workspaces"); err != nil {
		t.Fatalf("orgA API: %v", err)
	}
	if _, err := orgA.Audit.GetAuditTrailPage(ctx, transport.AuditQuery{}); err != nil {
		t.Fatalf("orgA Audit: %v", err)
	}
	if _, err := orgA.NativeMetrics.GetNativeMetrics(ctx, "org-example-01"); err != nil {
		t.Fatalf("orgA NativeMetrics: %v", err)
	}
	if _, err := orgB.API.GetJSONAPIPage(ctx, "/api/v2/organizations/sandbox-org/workspaces"); err != nil {
		t.Fatalf("orgB API: %v", err)
	}

	// API client must reject audit trail route before hitting the wire.
	if _, err := orgA.API.GetJSONAPIPage(ctx, "/api/v2/organization/audit-trail"); !transport.IsMalformed(err) {
		t.Fatalf("expected ClassMalformed when calling audit-trail on API client, got %v", err)
	}

	snap := srv.Accounting().Snapshot()
	if snap.Total != 4 {
		t.Fatalf("fixture total requests = %d, want 4", snap.Total)
	}
	for _, wantTok := range []string{orgAAPI, orgAAudit, orgANM, orgBAPI} {
		if got := srv.Accounting().TokenCount("Bearer " + wantTok); got != 1 {
			t.Errorf("TokenCount(%q) = %d, want 1", wantTok, got)
		}
	}

	// Verify no token ever appears in formatted client strings or errors.
	allSecrets := []string{orgAAPI, orgAAudit, orgANM, orgBAPI}
	formatted := []string{
		fmt.Sprint(orgA.API),
		fmt.Sprintf("%#v", orgA.API),
		fmt.Sprint(orgA.Audit),
		fmt.Sprintf("%#v", orgA.Audit),
		fmt.Sprint(orgA.NativeMetrics),
		fmt.Sprintf("%#v", orgA.NativeMetrics),
		fmt.Sprint(transport.ClientConfig{Origin: ts.URL, Token: config.NewSecret(orgAAPI)}),
	}
	for _, s := range formatted {
		for _, sec := range allSecrets {
			if strings.Contains(s, sec) {
				t.Fatalf("formatted output %q leaked secret %q", s, sec)
			}
		}
	}
}

func TestTokenScrubbedFromUpstreamErrorEcho(t *testing.T) {
	const secretTok = "canary-bearer-secret-999"
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.api+json")
		w.WriteHeader(http.StatusForbidden)
		// Adversarial upstream echoing Authorization header in error detail.
		_, _ = fmt.Fprintf(w, `{"errors":[{"status":"403","title":"Forbidden","detail":"rejected token %s"}]}`, secretTok)
	}))
	defer ts.Close()

	client, err := transport.NewClient(transport.ClientConfig{
		Origin: ts.URL,
		Token:  config.NewSecret(secretTok),
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	_, err = client.GetJSONAPIPage(context.Background(), "/api/v2/organizations/example-org/workspaces")
	if !transport.IsDenied(err) {
		t.Fatalf("expected ClassDenied, got %v", err)
	}
	if strings.Contains(err.Error(), secretTok) {
		t.Fatalf("error message leaked secret token: %q", err.Error())
	}
	if !strings.Contains(err.Error(), "[REDACTED]") {
		t.Fatalf("expected [REDACTED] in sanitized error message, got %q", err.Error())
	}
}

func TestRawJSONAPIDetailOmittedFromTransportError(t *testing.T) {
	const rawDetailCanary = "CANARY_RAW_UPSTREAM_DETAIL_999"
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.api+json")
		w.WriteHeader(http.StatusForbidden)
		_, _ = fmt.Fprintf(w, `{"errors":[{"status":"403","title":"Forbidden","detail":"internal policy note: %s"}]}`, rawDetailCanary)
	}))
	defer ts.Close()

	client, err := transport.NewClient(transport.ClientConfig{
		Origin: ts.URL,
		Token:  config.NewSecret("tok-safe-123"),
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	_, err = client.GetJSONAPIPage(context.Background(), "/api/v2/organizations/example-org/workspaces")
	if !transport.IsDenied(err) {
		t.Fatalf("expected ClassDenied, got %v", err)
	}
	if strings.Contains(err.Error(), rawDetailCanary) {
		t.Fatalf("transport error leaked raw JSON:API detail: %q", err.Error())
	}
}

func TestReadOnlyAndOriginEnforcementInRoundTripper(t *testing.T) {
	var hits atomic.Int32
	boundServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/vnd.api+json")
		_, _ = w.Write([]byte(`{"data":[]}`))
	}))
	defer boundServer.Close()

	var foreignHits atomic.Int32
	foreignServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		foreignHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer foreignServer.Close()

	rt, err := transport.NewReadOnlyRoundTripper(transport.ClientConfig{
		Origin:    boundServer.URL,
		AuthScope: transport.AuthScopeAPI,
		Token:     config.NewSecret("tok-rt-only"),
	})
	if err != nil {
		t.Fatalf("NewReadOnlyRoundTripper: %v", err)
	}

	// Non-GET methods must be rejected before hitting the wire.
	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete, http.MethodHead} {
		req, err := http.NewRequestWithContext(context.Background(), method, boundServer.URL+"/api/v2/organizations/example-org/workspaces", nil)
		if err != nil {
			t.Fatalf("NewRequest %s: %v", method, err)
		}
		if _, err := rt.RoundTrip(req); !transport.IsMalformed(err) {
			t.Errorf("method %s: got err %v, want ClassMalformed", method, err)
		}
	}

	// Cross-origin request must be rejected without sending credentials.
	foreignReq, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, foreignServer.URL+"/api/v2/organizations/example-org/workspaces", nil)
	if _, err := rt.RoundTrip(foreignReq); !transport.IsMalformed(err) {
		t.Fatalf("cross-origin request: got err %v, want ClassMalformed", err)
	}

	// Mismatched Host header must be rejected.
	spoofHostReq, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, boundServer.URL+"/api/v2/organizations/example-org/workspaces", nil)
	spoofHostReq.Host = "evil.example.invalid"
	if _, err := rt.RoundTrip(spoofHostReq); !transport.IsMalformed(err) {
		t.Fatalf("spoofed Host header: got err %v, want ClassMalformed", err)
	}

	// Unapproved/sensitive paths must be rejected before hitting the wire.
	blockedPaths := []string{
		"/api/v2/workspaces/ws-ex-01/vars",
		"/api/v2/workspaces/ws-ex-01/all-vars",
		"/api/v2/plans/plan-ex-01/json-output",
		"/api/v2/assessment-results/asmt-ex-01/log-output",
		"/api/v2/state-versions/sv-ex-01/outputs",
		"/api/v2/admin/general-settings",
		"/api/v2/organization/audit-trail",
		"/api/v2/organizations/example-org/../sandbox-org/workspaces",
		"/_fixture/redirect",
		"/webhooks/test-receiver",
	}
	for _, p := range blockedPaths {
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, boundServer.URL+p, nil)
		if _, err := rt.RoundTrip(req); !transport.IsMalformed(err) {
			t.Errorf("blocked path %q: got err %v, want ClassMalformed", p, err)
		}
	}

	if hits.Load() != 0 || foreignHits.Load() != 0 {
		t.Fatalf("blocked requests leaked onto wire: bound=%d foreign=%d", hits.Load(), foreignHits.Load())
	}
}

func TestReadOnlyRoundTripperRejectsOpaqueAndRawPathSmuggling(t *testing.T) {
	var hits atomic.Int32
	var receivedAuth atomic.Value
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		receivedAuth.Store(r.Header.Get("Authorization"))
		w.WriteHeader(http.StatusOK)
	}))
	defer ts.Close()

	parsedOrigin, err := url.Parse(ts.URL)
	if err != nil {
		t.Fatalf("parse server URL: %v", err)
	}

	rt, err := transport.NewReadOnlyRoundTripper(transport.ClientConfig{
		Origin:    ts.URL,
		AuthScope: transport.AuthScopeAPI,
		Token:     config.NewSecret("tok-opaque-guard"),
	})
	if err != nil {
		t.Fatalf("NewReadOnlyRoundTripper: %v", err)
	}

	cases := []struct {
		name   string
		mutate func(u *url.URL)
	}{
		{
			name: "opaque URL targeting sensitive vars endpoint",
			mutate: func(u *url.URL) {
				u.Path = "/api/v2/workspaces/ws-1"
				u.Opaque = "//" + parsedOrigin.Host + "/api/v2/workspaces/ws-1/vars"
			},
		},
		{
			name: "opaque relative path",
			mutate: func(u *url.URL) {
				u.Path = "/api/v2/workspaces/ws-1"
				u.Opaque = "/api/v2/workspaces/ws-1/vars"
			},
		},
		{
			name: "userinfo on request URL",
			mutate: func(u *url.URL) {
				u.Path = "/api/v2/workspaces/ws-1"
				u.User = url.User("alice")
			},
		},
		{
			name: "smuggled RawPath pointing to vars",
			mutate: func(u *url.URL) {
				u.Path = "/api/v2/workspaces/ws-1"
				u.RawPath = "/api/v2/workspaces/ws-1/vars"
			},
		},
		{
			name: "smuggled RawPath with encoded slash",
			mutate: func(u *url.URL) {
				u.Path = "/api/v2/workspaces/ws-1/vars"
				u.RawPath = "/api/v2/workspaces/ws-1%2Fvars"
			},
		},
		{
			name: "smuggled RawPath with encoded dot-dot traversal",
			mutate: func(u *url.URL) {
				u.Path = "/api/v2/workspaces/ws-1"
				u.RawPath = "/api/v2/workspaces/%2e%2e/workspaces/ws-1"
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, ts.URL+"/api/v2/workspaces/ws-1", nil)
			if err != nil {
				t.Fatalf("NewRequest: %v", err)
			}
			tc.mutate(req.URL)

			resp, err := rt.RoundTrip(req)
			if resp != nil && resp.Body != nil {
				_ = resp.Body.Close()
			}
			if !transport.IsMalformed(err) {
				t.Fatalf("expected ClassMalformed, got resp=%v err=%v", resp, err)
			}
		})
	}

	if hits.Load() != 0 {
		t.Fatalf("server received %d requests (auth=%v); MUST be 0", hits.Load(), receivedAuth.Load())
	}
}

func TestIncludeRelationAllowlistEnforcement(t *testing.T) {
	t.Run("unsafe includes blocked on Client and ReadOnlyRoundTripper before hitting wire", func(t *testing.T) {
		var hits atomic.Int32
		var receivedAuth atomic.Value
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			receivedAuth.Store(r.Header.Get("Authorization"))
			w.Header().Set("Content-Type", "application/vnd.api+json")
			_, _ = w.Write([]byte(`{"data":{"id":"sv-ex-01","type":"state-versions"}}`))
		}))
		defer ts.Close()

		client, err := transport.NewClient(transport.ClientConfig{
			Origin: ts.URL,
			Token:  config.NewSecret("tok-include-guard"),
		})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}

		clientCases := []struct {
			name     string
			path     string
			includes []string
		}{
			{"state-version outputs", "/api/v2/state-versions/sv-ex-01", []string{"outputs"}},
			{"current-state-version outputs", "/api/v2/workspaces/ws-ex-01/current-state-version", []string{"outputs"}},
			{"workspace nested current_state_version.outputs", "/api/v2/workspaces/ws-ex-01", []string{"current_state_version.outputs"}},
			{"workspace nested hyphenated current-state-version.outputs", "/api/v2/workspaces/ws-ex-01", []string{"current-state-version.outputs"}},
			{"workspace mixed safe and vars", "/api/v2/workspaces/ws-ex-01", []string{"project", "vars"}},
			{"run created_by PII", "/api/v2/runs/run-ex-01", []string{"created_by"}},
			{"configuration-version ingress_attributes", "/api/v2/configuration-versions/cv-ex-01", []string{"ingress_attributes"}},
		}
		for _, tc := range clientCases {
			t.Run(tc.name, func(t *testing.T) {
				if _, err := client.GetJSONAPIResource(context.Background(), tc.path, transport.WithInclude(tc.includes...)); !transport.IsMalformed(err) {
					t.Fatalf("expected ClassMalformed for %s include=%v, got %v", tc.path, tc.includes, err)
				}
			})
		}

		rt, err := transport.NewReadOnlyRoundTripper(transport.ClientConfig{
			Origin:    ts.URL,
			AuthScope: transport.AuthScopeAPI,
			Token:     config.NewSecret("tok-include-guard"),
		})
		if err != nil {
			t.Fatalf("NewReadOnlyRoundTripper: %v", err)
		}

		rtCases := []struct {
			name   string
			rawURL string
		}{
			{"direct state-version include=outputs", ts.URL + "/api/v2/state-versions/sv-ex-01?include=outputs"},
			{"uppercase INCLUDE=outputs", ts.URL + "/api/v2/state-versions/sv-ex-01?INCLUDE=outputs"},
			{"bracketed include[]=outputs", ts.URL + "/api/v2/state-versions/sv-ex-01?include[]=outputs"},
			{"second include param smuggling", ts.URL + "/api/v2/workspaces/ws-ex-01?include=project&include=current_state_version.outputs"},
			{"semicolon query smuggling", ts.URL + "/api/v2/workspaces/ws-ex-01?page[size]=10;include=outputs"},
		}
		for _, tc := range rtCases {
			t.Run(tc.name, func(t *testing.T) {
				req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, tc.rawURL, nil)
				if err != nil {
					t.Fatalf("NewRequest: %v", err)
				}
				resp, err := rt.RoundTrip(req)
				if resp != nil && resp.Body != nil {
					_ = resp.Body.Close()
				}
				if !transport.IsMalformed(err) {
					t.Fatalf("expected ClassMalformed for %q, got resp=%v err=%v", tc.rawURL, resp, err)
				}
			})
		}

		if hits.Load() != 0 {
			t.Fatalf("server received %d requests (auth=%v); MUST be 0", hits.Load(), receivedAuth.Load())
		}
	})

	t.Run("links.next injecting unsafe include is rejected", func(t *testing.T) {
		var hits atomic.Int32
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			w.Header().Set("Content-Type", "application/vnd.api+json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data":  []map[string]any{{"id": "ws-ex-01", "type": "workspaces"}},
				"meta":  map[string]any{"pagination": map[string]any{"current-page": 1, "page-size": 1, "next-page": 2}},
				"links": map[string]any{"next": "/api/v2/organizations/example-org/workspaces?page[number]=2&include=current_state_version.outputs"},
			})
		}))
		defer ts.Close()

		client, err := transport.NewClient(transport.ClientConfig{
			Origin: ts.URL,
			Token:  config.NewSecret("tok-next-include"),
		})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		err = client.IterateJSONAPI(context.Background(), "/api/v2/organizations/example-org/workspaces", func(*transport.JSONAPIPage) error {
			return nil
		})
		if !transport.IsMalformed(err) {
			t.Fatalf("expected ClassMalformed on links.next unsafe include, got %v", err)
		}
		if hits.Load() != 1 {
			t.Fatalf("expected only page 1 to be fetched before rejecting page 2 include, hits=%d", hits.Load())
		}
	})

	t.Run("approved safe includes succeed against fixture server", func(t *testing.T) {
		_, ts, clk := startFixture(t, fixture.Options{
			ValidTokens: []string{"tok-safe-inc"},
		})
		client, err := transport.NewClient(transport.ClientConfig{
			Origin: ts.URL,
			Token:  config.NewSecret("tok-safe-inc"),
			Clock:  clk,
		})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}

		wsPage, err := client.GetJSONAPIPage(
			context.Background(),
			"/api/v2/organizations/example-org/workspaces",
			transport.WithInclude("project", "current_run"),
		)
		if err != nil {
			t.Fatalf("workspaces safe include failed: %v", err)
		}
		if len(wsPage.Data) == 0 {
			t.Fatalf("expected workspace data")
		}

		runDoc, err := client.GetJSONAPIResource(
			context.Background(),
			"/api/v2/runs/run-ex-01",
			transport.WithInclude("plan", "apply", "cost_estimate"),
		)
		if err != nil {
			t.Fatalf("run safe include failed: %v", err)
		}
		if runDoc.Data.ID != "run-ex-01" {
			t.Fatalf("unexpected run ID %q", runDoc.Data.ID)
		}
	})
}

func TestRedirectsNeverFollowOrLeakCredentials(t *testing.T) {
	var redirectTargetHits atomic.Int32
	var leakedAuth atomic.Value
	redirectTarget := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		redirectTargetHits.Add(1)
		leakedAuth.Store(r.Header.Get("Authorization"))
		w.WriteHeader(http.StatusOK)
	}))
	defer redirectTarget.Close()

	srv, ts, clk := startFixture(t, fixture.Options{
		ValidTokens: []string{"tok-redirect-secret"},
	})
	srv.AddFault(fixture.FaultRule{
		Route:            "/api/v2/organizations/{organization_name}/workspaces",
		Kind:             fixture.FaultRedirect,
		RedirectLocation: redirectTarget.URL + "/steal-token",
	})

	obs := &recordingObserver{}
	client, err := transport.NewClient(transport.ClientConfig{
		Origin:   ts.URL,
		Token:    config.NewSecret("tok-redirect-secret"),
		Clock:    clk,
		Observer: obs,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	_, err = client.GetJSONAPIPage(context.Background(), "/api/v2/organizations/example-org/workspaces")
	if !transport.IsMalformed(err) {
		t.Fatalf("expected ClassMalformed on redirect, got %v", err)
	}
	var te *transport.Error
	if !errors.As(err, &te) || te.StatusCode != http.StatusFound {
		t.Fatalf("expected status 302 in transport.Error, got %+v", te)
	}
	if !strings.Contains(te.Message, "cross-origin") {
		t.Fatalf("expected cross-origin redirect message, got %q", te.Message)
	}
	if redirectTargetHits.Load() != 0 {
		t.Fatalf("redirect target received %d hits (auth=%v); MUST be 0", redirectTargetHits.Load(), leakedAuth.Load())
	}
	// Must not retry 3xx redirects.
	if srv.Accounting().Total() != 1 {
		t.Fatalf("fixture requests = %d, want 1 (no retry on redirect)", srv.Accounting().Total())
	}
	events := obs.Events()
	if len(events) != 1 || events[0].StatusClass != "3xx" || events[0].StatusCode != 302 {
		t.Fatalf("unexpected observer events for redirect: %+v", events)
	}

	// Same-origin redirect must also be refused.
	srv.ClearFaults()
	srv.AddFault(fixture.FaultRule{
		Route:            "/api/v2/organizations/{organization_name}/workspaces",
		Kind:             fixture.FaultRedirect,
		RedirectLocation: ts.URL + "/api/v2/organizations/example-org/projects",
	})
	_, err = client.GetJSONAPIPage(context.Background(), "/api/v2/organizations/example-org/workspaces")
	if !transport.IsMalformed(err) {
		t.Fatalf("expected ClassMalformed on same-origin redirect, got %v", err)
	}
	if srv.Accounting().RouteCount("/api/v2/organizations/{organization_name}/projects") != 0 {
		t.Fatalf("same-origin redirect was unexpectedly followed")
	}
}

func TestPaginationSameOriginCyclesAndMaxPages(t *testing.T) {
	t.Run("cross-origin links.next rejected without sending credentials", func(t *testing.T) {
		var foreignHits atomic.Int32
		foreign := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			foreignHits.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		defer foreign.Close()

		cases := []struct {
			name string
			next string
		}{
			{"different host", foreign.URL + "/api/v2/organizations/example-org/workspaces?page[number]=2"},
			{"protocol-relative", "//evil.example.invalid/api/v2/organizations/example-org/workspaces?page[number]=2"},
			{"userinfo in next", (&url.URL{
				Scheme:   "http",
				User:     url.User("alice"),
				Host:     "127.0.0.1",
				Path:     "/api/v2/organizations/example-org/workspaces",
				RawQuery: "page[number]=2",
			}).String()},
			{"diverged path", "/api/v2/workspaces/ws-ex-01/vars?page[number]=2"},
			{"path traversal", "/api/v2/organizations/example-org/../sandbox-org/workspaces?page[number]=2"},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("Content-Type", "application/vnd.api+json")
					_ = json.NewEncoder(w).Encode(map[string]any{
						"data":  []map[string]any{{"id": "ws-1", "type": "workspaces"}},
						"meta":  map[string]any{"pagination": map[string]any{"current-page": 1, "page-size": 1, "next-page": 2}},
						"links": map[string]any{"next": tc.next},
					})
				}))
				defer ts.Close()

				client, err := transport.NewClient(transport.ClientConfig{
					Origin: ts.URL,
					Token:  config.NewSecret("tok-next"),
				})
				if err != nil {
					t.Fatalf("NewClient: %v", err)
				}
				err = client.IterateJSONAPI(context.Background(), "/api/v2/organizations/example-org/workspaces", func(*transport.JSONAPIPage) error {
					return nil
				})
				if !transport.IsMalformed(err) {
					t.Fatalf("case %q: got err %v, want ClassMalformed", tc.name, err)
				}
			})
		}
		if foreignHits.Load() != 0 {
			t.Fatalf("foreign server received %d requests; want 0", foreignHits.Load())
		}
	})

	t.Run("links.next URL cycle detected", func(t *testing.T) {
		var reqs atomic.Int32
		var tsURL string
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := reqs.Add(1)
			w.Header().Set("Content-Type", "application/vnd.api+json")
			nextURL := tsURL + "/api/v2/organizations/example-org/workspaces?page[size]=1&page[number]=2"
			cur := 1
			next := 2
			if n >= 2 {
				// Cycle back to page 1 with reordered query params.
				nextURL = tsURL + "/api/v2/organizations/example-org/workspaces?page[number]=1&page[size]=1"
				cur = 2
				next = 1
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data":  []map[string]any{{"id": fmt.Sprintf("ws-%d", n), "type": "workspaces"}},
				"meta":  map[string]any{"pagination": map[string]any{"current-page": cur, "page-size": 1, "next-page": next}},
				"links": map[string]any{"next": nextURL},
			})
		}))
		tsURL = ts.URL
		defer ts.Close()

		client, err := transport.NewClient(transport.ClientConfig{
			Origin: ts.URL,
			Token:  config.NewSecret("tok-cycle"),
		})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		err = client.IterateJSONAPI(context.Background(), "/api/v2/organizations/example-org/workspaces", func(*transport.JSONAPIPage) error {
			return nil
		}, transport.WithPage(1, 1))
		if !transport.IsMalformed(err) || !strings.Contains(err.Error(), "cycle") {
			t.Fatalf("expected cycle ClassMalformed error, got %v", err)
		}
		if reqs.Load() != 2 {
			t.Fatalf("expected loop to break after 2 requests, got %d", reqs.Load())
		}
	})

	t.Run("audit trail page cycle detected", func(t *testing.T) {
		var reqs atomic.Int32
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			reqs.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": []map[string]any{{"id": "aud-1", "timestamp": "2026-12-12T11:55:00Z"}},
				"pagination": map[string]any{
					"current_page": 1,
					"page_size":    1,
					"next_page":    1, // Self-cycle.
				},
			})
		}))
		defer ts.Close()

		audit, err := transport.NewAuditClient(transport.ClientConfig{
			Origin: ts.URL,
			Token:  config.NewSecret("tok-audit-cycle"),
		})
		if err != nil {
			t.Fatalf("NewAuditClient: %v", err)
		}
		err = audit.IterateAuditTrail(context.Background(), transport.AuditQuery{}, func(*transport.AuditTrailPage) error {
			return nil
		})
		if !transport.IsMalformed(err) || !strings.Contains(err.Error(), "cycle") {
			t.Fatalf("expected audit cycle error, got %v", err)
		}
		if reqs.Load() != 1 {
			t.Fatalf("expected audit cycle break after 1 request, got %d", reqs.Load())
		}
	})

	t.Run("max pages cap enforced", func(t *testing.T) {
		var reqs atomic.Int32
		var tsURL string
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := int(reqs.Add(1))
			w.Header().Set("Content-Type", "application/vnd.api+json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data":  []map[string]any{{"id": fmt.Sprintf("ws-%d", n), "type": "workspaces"}},
				"meta":  map[string]any{"pagination": map[string]any{"current-page": n, "page-size": 1, "next-page": n + 1}},
				"links": map[string]any{"next": fmt.Sprintf("%s/api/v2/organizations/example-org/workspaces?page[number]=%d&page[size]=1", tsURL, n+1)},
			})
		}))
		tsURL = ts.URL
		defer ts.Close()

		client, err := transport.NewClient(transport.ClientConfig{
			Origin:   ts.URL,
			Token:    config.NewSecret("tok-maxpages"),
			MaxPages: 3,
		})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		var visited int
		err = client.IterateJSONAPI(context.Background(), "/api/v2/organizations/example-org/workspaces", func(*transport.JSONAPIPage) error {
			visited++
			return nil
		}, transport.WithPage(1, 1))
		if !transport.IsMalformed(err) || !strings.Contains(err.Error(), "limit") {
			t.Fatalf("expected max-pages ClassMalformed, got %v", err)
		}
		if visited != 3 || reqs.Load() != 3 {
			t.Fatalf("visited=%d reqs=%d, want 3", visited, reqs.Load())
		}
	})

	t.Run("fixture FaultRepeatPage with advancing page numbers completes", func(t *testing.T) {
		srv, ts, clk := startFixture(t, fixture.Options{
			ValidTokens:     []string{"tok-repeat"},
			DefaultPageSize: 2,
		})
		srv.AddFault(fixture.FaultRule{
			Route:      "/api/v2/organizations/{organization_name}/workspaces",
			Page:       2,
			Kind:       fixture.FaultRepeatPage,
			SourcePage: 1,
		})
		client, err := transport.NewClient(transport.ClientConfig{
			Origin: ts.URL,
			Token:  config.NewSecret("tok-repeat"),
			Clock:  clk,
		})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		var pages int
		err = client.IterateJSONAPI(context.Background(), "/api/v2/organizations/example-org/workspaces", func(*transport.JSONAPIPage) error {
			pages++
			return nil
		}, transport.WithPage(1, 2))
		if err != nil {
			t.Fatalf("FaultRepeatPage walk failed: %v", err)
		}
		if pages != 3 {
			t.Fatalf("pages = %d, want 3", pages)
		}
	})
}

func TestMalformedPagesContentTypeAndOversizedBody(t *testing.T) {
	cases := []struct {
		name        string
		contentType string
		body        string
		maxBytes    int64
	}{
		{"invalid JSON", "application/vnd.api+json", `{"data":[{`, 0},
		{"missing data field", "application/vnd.api+json", `{"meta":{}}`, 0},
		{"null data field", "application/vnd.api+json", `{"data":null}`, 0},
		{"data wrong type", "application/vnd.api+json", `{"data":{"id":"ws-1","type":"workspaces"}}`, 0},
		{"item missing id", "application/vnd.api+json", `{"data":[{"type":"workspaces"}]}`, 0},
		{"unexpected HTML content type", "text/html; charset=utf-8", `<html>login</html>`, 0},
		{"oversized response", "application/vnd.api+json", `{"data":[{"id":"ws-1","type":"workspaces","attributes":{"pad":"` + strings.Repeat("a", 2048) + `"}}]}`, 512},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var hits atomic.Int32
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				w.Header().Set("Content-Type", tc.contentType)
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer ts.Close()

			obs := &recordingObserver{}
			client, err := transport.NewClient(transport.ClientConfig{
				Origin:           ts.URL,
				Token:            config.NewSecret("tok-malformed"),
				MaxResponseBytes: tc.maxBytes,
				Observer:         obs,
			})
			if err != nil {
				t.Fatalf("NewClient: %v", err)
			}
			_, err = client.GetJSONAPIPage(context.Background(), "/api/v2/organizations/example-org/workspaces")
			if !transport.IsMalformed(err) {
				t.Fatalf("got err %v, want ClassMalformed", err)
			}
			// Malformed payloads must never be retried.
			if hits.Load() != 1 {
				t.Fatalf("hits = %d, want 1", hits.Load())
			}
			events := obs.Events()
			if len(events) != 1 || events[0].ErrorClass != transport.ClassMalformed || events[0].StatusClass != "2xx" {
				t.Fatalf("unexpected observer events: %+v", events)
			}
		})
	}
}

func TestRetryAfterHeaders(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name         string
		header       string
		wantDelay    time.Duration
		wantAttempts int
	}{
		{"duration overflow", "10000000000", math.MaxInt64, 1},
		{"integer overflow", "99999999999999999999", math.MaxInt64, 1},
		{"malformed overflowing prefix", "99999999999999999999oops", 9 * time.Second, 1},
		{"past HTTP date", now.Add(-time.Second).Format(http.TimeFormat), 0, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Retry-After", tc.header)
				w.Header().Set("X-RateLimit-Reset", fmt.Sprint(now.Add(9*time.Second).Unix()))
				w.WriteHeader(http.StatusTooManyRequests)
			}))
			t.Cleanup(srv.Close)
			clk := fixture.NewFakeClock(now)
			var delays []time.Duration
			client, err := transport.NewClient(transport.ClientConfig{
				Origin: srv.URL,
				Token:  config.NewSecret("tok-synthetic"),
				Clock:  clk,
				Sleep:  newFakeSleep(clk, &delays),
				Retry:  transport.RetryPolicy{MaxAttempts: 2, MaxRetryAfter: 2 * time.Second},
			})
			if err != nil {
				t.Fatalf("NewClient: %v", err)
			}
			_, err = client.GetJSONAPIPage(t.Context(), "/api/v2/organizations/example-org/projects")
			if !transport.IsRateLimited(err) {
				t.Fatalf("GetJSONAPIPage: %v, want a rate limit error", err)
			}
			if got, ok := transport.RetryAfterOf(err); got != tc.wantDelay || ok != (tc.wantDelay > 0) {
				t.Errorf("RetryAfterOf = (%v, %v), want (%v, %v)", got, ok, tc.wantDelay, tc.wantDelay > 0)
			}
			if want := tc.wantAttempts - 1; len(delays) != want {
				t.Errorf("inline sleeps = %v, want %d", delays, want)
			}
		})
	}
}

func TestErrorClassificationAndHiddenVsAbsent(t *testing.T) {
	srv, ts, clk := startFixture(t, fixture.Options{
		ValidTokens: []string{"tok-valid"},
	})
	var delays []time.Duration

	newClientWithToken := func(tok string, maxAttempts int) *transport.Client {
		t.Helper()
		c, err := transport.NewClient(transport.ClientConfig{
			Origin: ts.URL,
			Token:  config.NewSecret(tok),
			Clock:  clk,
			Sleep:  newFakeSleep(clk, &delays),
			Retry: transport.RetryPolicy{
				MaxAttempts:   maxAttempts,
				MaxRetryAfter: 10 * time.Second,
			},
		})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		return c
	}

	ctx := context.Background()

	// 401 Unauthorized -> ClassDenied (not retried).
	badClient := newClientWithToken("tok-invalid", 3)
	_, err := badClient.GetJSONAPIPage(ctx, "/api/v2/organizations/example-org/workspaces")
	if !transport.IsDenied(err) || !transport.IsDeniedOrHidden(err) || transport.MayBeHidden(err) {
		t.Fatalf("401 classification wrong: %v", err)
	}
	if srv.Accounting().StatusCount(http.StatusUnauthorized) != 1 {
		t.Fatalf("401 should not be retried, count=%d", srv.Accounting().StatusCount(http.StatusUnauthorized))
	}

	// 403 Forbidden (Explorer denied) -> ClassDenied.
	srv.SetExplorerDenied(true)
	goodClient := newClientWithToken("tok-valid", 3)
	_, err = goodClient.QueryExplorer(ctx, "example-org", transport.ExplorerQuery{})
	if !transport.IsDenied(err) || !transport.IsDeniedOrHidden(err) {
		t.Fatalf("403 Explorer classification wrong: %v", err)
	}
	srv.SetExplorerDenied(false)

	// 404 Not Found default -> ClassAbsent with MayBeHidden == true.
	_, err = goodClient.GetJSONAPIResource(ctx, "/api/v2/workspaces/ws-does-not-exist")
	if !transport.IsAbsent(err) || !transport.MayBeHidden(err) || transport.IsHidden(err) {
		t.Fatalf("404 default classification wrong: %v", err)
	}
	// Reclassify with AsHidden -> ClassHidden.
	hiddenErr := transport.AsHidden(err)
	if !transport.IsHidden(hiddenErr) || !transport.IsDeniedOrHidden(hiddenErr) || !transport.MayBeHidden(hiddenErr) {
		t.Fatalf("AsHidden reclassification wrong: %v", hiddenErr)
	}

	// 404 with WithNotFoundAsHidden -> ClassHidden directly.
	_, err = goodClient.GetJSONAPIPage(ctx, "/api/v2/organizations/missing-org/workspaces", transport.WithNotFoundAsHidden())
	if !transport.IsHidden(err) || !transport.IsDeniedOrHidden(err) || !transport.MayBeHidden(err) {
		t.Fatalf("404 WithNotFoundAsHidden classification wrong: %v", err)
	}

	// 429 Too Many Requests with integer Retry-After exceeding MaxRetryAfter -> returns immediately without sleeping.
	srv.AddFault(fixture.FaultRule{
		Route:      "/api/v2/organizations/{organization_name}/projects",
		Kind:       fixture.FaultTooManyRequests,
		RetryAfter: 45 * time.Second,
		Remaining:  1,
	})
	delays = nil
	_, err = goodClient.GetJSONAPIPage(ctx, "/api/v2/organizations/example-org/projects")
	if !transport.IsRateLimited(err) || !transport.IsRetryable(err) {
		t.Fatalf("429 classification wrong: %v", err)
	}
	ra, ok := transport.RetryAfterOf(err)
	if !ok || ra != 45*time.Second {
		t.Fatalf("RetryAfterOf = (%v, %v), want (45s, true)", ra, ok)
	}
	if len(delays) != 0 {
		t.Fatalf("expected no inline sleep when Retry-After > MaxRetryAfter, got %v", delays)
	}

	// 429 with HTTP-date Retry-After parsed relative to FakeClock.
	srv.AddFault(fixture.FaultRule{
		Route:              "/api/v2/organizations/{organization_name}/projects",
		Kind:               fixture.FaultTooManyRequests,
		RetryAfter:         6 * time.Second,
		RetryAfterHTTPDate: true,
		Remaining:          1,
	})
	noRetryClient := newClientWithToken("tok-valid", 1)
	_, err = noRetryClient.GetJSONAPIPage(ctx, "/api/v2/organizations/example-org/projects")
	if !transport.IsRateLimited(err) {
		t.Fatalf("429 HTTP-date classification wrong: %v", err)
	}
	ra, ok = transport.RetryAfterOf(err)
	if !ok || ra != 6*time.Second {
		t.Fatalf("HTTP-date RetryAfterOf = (%v, %v), want (6s, true)", ra, ok)
	}
	var te *transport.Error
	if !errors.As(err, &te) || te.RateLimitReset.IsZero() {
		t.Fatalf("expected X-RateLimit-Reset parsed on 429 error, got %+v", te)
	}

	// 500 Internal Server Error -> ClassTransient.
	srv.AddFault(fixture.FaultRule{
		Route:     "/api/v2/organizations/{organization_name}/projects",
		Kind:      fixture.FaultInternalError,
		Remaining: 1,
	})
	_, err = noRetryClient.GetJSONAPIPage(ctx, "/api/v2/organizations/example-org/projects")
	if !transport.IsTransient(err) || !transport.IsRetryable(err) {
		t.Fatalf("500 classification wrong: %v", err)
	}

	// Connection reset -> ClassTransient.
	srv.AddFault(fixture.FaultRule{
		Route:     "/api/v2/organizations/{organization_name}/projects",
		Kind:      fixture.FaultConnectionReset,
		Remaining: 2,
	})
	noKeepAliveTransport := &http.Transport{DisableKeepAlives: true}
	resetClient, err := transport.NewClient(transport.ClientConfig{
		Origin:        ts.URL,
		Token:         config.NewSecret("tok-valid"),
		Clock:         clk,
		BaseTransport: noKeepAliveTransport,
		Retry:         transport.RetryPolicy{MaxAttempts: 1},
	})
	if err != nil {
		t.Fatalf("NewClient reset: %v", err)
	}
	_, err = resetClient.GetJSONAPIPage(ctx, "/api/v2/organizations/example-org/projects")
	if !transport.IsTransient(err) {
		t.Fatalf("connection reset classification wrong: %v", err)
	}
	srv.ClearFaults()

	// 400 Bad Request -> ClassMalformed (not retried).
	_, err = goodClient.GetJSONAPIPage(ctx, "/api/v2/organizations/example-org/workspaces", transport.WithQuery(url.Values{"page[size]": {"9999"}}))
	if !transport.IsMalformed(err) {
		t.Fatalf("400 classification wrong: %v", err)
	}
}

func TestRequestAccountingIncludingRetriesAndPagination(t *testing.T) {
	srv, ts, clk := startFixture(t, fixture.Options{
		ValidTokens:     []string{"tok-retry-acct"},
		DefaultPageSize: 3,
	})
	// Page 1: attempt 1 -> 503 (Retry-After 2s), attempt 2 -> 429 (HTTP-date 3s), attempt 3 -> 200.
	// Page 2: attempt 1 -> 200.
	srv.AddFault(fixture.FaultRule{
		Route:      "/api/v2/organizations/{organization_name}/workspaces",
		Page:       1,
		Kind:       fixture.FaultServiceUnavailable,
		RetryAfter: 2 * time.Second,
		Remaining:  1,
	})
	srv.AddFault(fixture.FaultRule{
		Route:              "/api/v2/organizations/{organization_name}/workspaces",
		Page:               1,
		After:              1,
		Kind:               fixture.FaultTooManyRequests,
		RetryAfter:         3 * time.Second,
		RetryAfterHTTPDate: true,
		Remaining:          1,
	})

	obs := &recordingObserver{}
	budget := &recordingBudget{}
	var sleepDelays []time.Duration

	client, err := transport.NewClient(transport.ClientConfig{
		Origin:       ts.URL,
		Organization: "example-org",
		Principal:    "shared-reader",
		Token:        config.NewSecret("tok-retry-acct"),
		Clock:        clk,
		Sleep:        newFakeSleep(clk, &sleepDelays),
		BudgetHook:   budget,
		Observer:     obs,
		Retry: transport.RetryPolicy{
			MaxAttempts:    3,
			InitialBackoff: 100 * time.Millisecond,
			MaxBackoff:     1 * time.Second,
			MaxRetryAfter:  10 * time.Second,
		},
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	var totalItems int
	var pageAttempts []int
	err = client.IterateJSONAPI(context.Background(), "/api/v2/organizations/example-org/workspaces", func(p *transport.JSONAPIPage) error {
		totalItems += len(p.Data)
		pageAttempts = append(pageAttempts, p.ResponseMeta.Attempts)
		return nil
	}, transport.WithPage(1, 3))
	if err != nil {
		t.Fatalf("IterateJSONAPI with retries: %v", err)
	}

	if totalItems != 5 {
		t.Fatalf("totalItems = %d, want 5", totalItems)
	}
	if len(pageAttempts) != 2 || pageAttempts[0] != 3 || pageAttempts[1] != 1 {
		t.Fatalf("pageAttempts = %v, want [3 1]", pageAttempts)
	}
	if len(sleepDelays) != 2 || sleepDelays[0] != 2*time.Second || sleepDelays[1] != 3*time.Second {
		t.Fatalf("sleepDelays = %v, want [2s 3s]", sleepDelays)
	}

	// Exact parity between server accounting, budget acquisitions, and observer events.
	if srv.Accounting().Total() != 4 {
		t.Fatalf("fixture total = %d, want 4", srv.Accounting().Total())
	}
	metas := budget.Metas()
	events := obs.Events()
	if len(metas) != 4 || len(events) != 4 {
		t.Fatalf("metas=%d events=%d, want 4 each", len(metas), len(events))
	}

	wantStatuses := []struct {
		code  int
		class string
		ecls  transport.ErrorClass
		att   int
		page  int
	}{
		{503, "5xx", transport.ClassTransient, 1, 1},
		{429, "429", transport.ClassRateLimited, 2, 1},
		{200, "2xx", "", 3, 1},
		{200, "2xx", "", 1, 2},
	}
	for i, w := range wantStatuses {
		ev := events[i]
		if ev.Organization != "example-org" || ev.Principal != "shared-reader" || ev.AuthScope != transport.AuthScopeAPI {
			t.Errorf("event[%d] identity wrong: %+v", i, ev)
		}
		if ev.RouteTemplate != "organizations_workspaces" {
			t.Errorf("event[%d] route_template = %q, want organizations_workspaces", i, ev.RouteTemplate)
		}
		if ev.StatusCode != w.code || ev.StatusClass != w.class || ev.ErrorClass != w.ecls || ev.Attempt != w.att || ev.Page != w.page {
			t.Errorf("event[%d] = (code=%d class=%s ecls=%s att=%d page=%d), want %+v",
				i, ev.StatusCode, ev.StatusClass, ev.ErrorClass, ev.Attempt, ev.Page, w)
		}
		if metas[i].Attempt != w.att || metas[i].Page != w.page {
			t.Errorf("budget meta[%d] = (att=%d page=%d), want (att=%d page=%d)",
				i, metas[i].Attempt, metas[i].Page, w.att, w.page)
		}
	}
}

func TestCancellationAndPerRequestTimeouts(t *testing.T) {
	t.Run("context canceled before dispatch sends zero requests", func(t *testing.T) {
		srv, ts, clk := startFixture(t, fixture.Options{ValidTokens: []string{"tok-cancel"}})
		client, err := transport.NewClient(transport.ClientConfig{
			Origin: ts.URL,
			Token:  config.NewSecret("tok-cancel"),
			Clock:  clk,
		})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err = client.GetJSONAPIPage(ctx, "/api/v2/organizations/example-org/workspaces")
		if !transport.IsCanceled(err) {
			t.Fatalf("expected ClassCanceled, got %v", err)
		}
		if srv.Accounting().Total() != 0 {
			t.Fatalf("expected 0 wire requests on pre-canceled context, got %d", srv.Accounting().Total())
		}
	})

	t.Run("context canceled in-flight stops without retrying", func(t *testing.T) {
		started := make(chan struct{})
		release := make(chan struct{})
		var hits atomic.Int32
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			close(started)
			select {
			case <-r.Context().Done():
			case <-release:
			}
		}))
		defer func() {
			close(release)
			ts.Close()
		}()

		client, err := transport.NewClient(transport.ClientConfig{
			Origin: ts.URL,
			Token:  config.NewSecret("tok-inflight"),
			Retry:  transport.RetryPolicy{MaxAttempts: 3},
		})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		go func() {
			<-started
			cancel()
		}()

		_, err = client.GetJSONAPIPage(ctx, "/api/v2/organizations/example-org/workspaces")
		if !transport.IsCanceled(err) {
			t.Fatalf("expected ClassCanceled on in-flight cancel, got %v", err)
		}
		if hits.Load() != 1 {
			t.Fatalf("canceled request should not retry, hits=%d", hits.Load())
		}
	})

	t.Run("context canceled during retry backoff stops immediately", func(t *testing.T) {
		srv, ts, clk := startFixture(t, fixture.Options{ValidTokens: []string{"tok-backoff-cancel"}})
		srv.AddFault(fixture.FaultRule{
			Route: "/api/v2/organizations/{organization_name}/workspaces",
			Kind:  fixture.FaultServiceUnavailable,
		})
		ctx, cancel := context.WithCancel(context.Background())
		client, err := transport.NewClient(transport.ClientConfig{
			Origin: ts.URL,
			Token:  config.NewSecret("tok-backoff-cancel"),
			Clock:  clk,
			Sleep: func(c context.Context, _ time.Duration) error {
				cancel()
				return c.Err()
			},
			Retry: transport.RetryPolicy{MaxAttempts: 3},
		})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		_, err = client.GetJSONAPIPage(ctx, "/api/v2/organizations/example-org/workspaces")
		if !transport.IsCanceled(err) {
			t.Fatalf("expected ClassCanceled during backoff, got %v", err)
		}
		if srv.Accounting().Total() != 1 {
			t.Fatalf("expected 1 attempt before cancel during backoff, got %d", srv.Accounting().Total())
		}
	})

	t.Run("per-request timeout while parent ctx alive is ClassTransient and retries", func(t *testing.T) {
		var hits atomic.Int32
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := hits.Add(1)
			if n == 1 {
				select {
				case <-time.After(300 * time.Millisecond):
				case <-r.Context().Done():
					return
				}
			}
			w.Header().Set("Content-Type", "application/vnd.api+json")
			_, _ = w.Write([]byte(`{"data":[{"id":"ws-1","type":"workspaces"}]}`))
		}))
		defer ts.Close()

		obs := &recordingObserver{}
		client, err := transport.NewClient(transport.ClientConfig{
			Origin:         ts.URL,
			Token:          config.NewSecret("tok-timeout"),
			RequestTimeout: 50 * time.Millisecond,
			Sleep:          func(context.Context, time.Duration) error { return nil },
			Observer:       obs,
			Retry:          transport.RetryPolicy{MaxAttempts: 2},
		})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}

		page, err := client.GetJSONAPIPage(context.Background(), "/api/v2/organizations/example-org/workspaces")
		if err != nil {
			t.Fatalf("expected retry after per-request timeout to succeed, got %v", err)
		}
		if len(page.Data) != 1 || page.ResponseMeta.Attempts != 2 {
			t.Fatalf("unexpected page/attempts: len=%d attempts=%d", len(page.Data), page.ResponseMeta.Attempts)
		}
		events := obs.Events()
		if len(events) != 2 || events[0].ErrorClass != transport.ClassTransient || events[0].StatusClass != "error" || events[1].StatusClass != "2xx" {
			t.Fatalf("unexpected observer events: %+v", events)
		}
	})
}

func TestConcurrentOrgClientsRaceSafety(t *testing.T) {
	srv, ts, clk := startFixture(t, fixture.Options{
		ValidTokens: []string{"tok-race-a", "tok-race-b", "tok-race-audit"},
	})
	obs := &recordingObserver{}
	orgA, err := transport.NewOrgClients(config.OrganizationConfig{
		Name:   "example-org",
		APIURL: ts.URL,
		Token:  config.NewSecret("tok-race-a"),
		Audit: config.OrganizationAuditConfig{
			Enabled: true,
			APIURL:  ts.URL,
			Token:   config.NewSecret("tok-race-audit"),
		},
	}, transport.OrgClientOptions{Clock: clk, Observer: obs})
	if err != nil {
		t.Fatalf("NewOrgClients A: %v", err)
	}
	orgB, err := transport.NewOrgClients(config.OrganizationConfig{
		Name:   "sandbox-org",
		APIURL: ts.URL,
		Token:  config.NewSecret("tok-race-b"),
	}, transport.OrgClientOptions{Clock: clk, Observer: obs})
	if err != nil {
		t.Fatalf("NewOrgClients B: %v", err)
	}

	var wg sync.WaitGroup
	errs := make(chan error, 30)
	for range 10 {
		wg.Add(3)
		go func() {
			defer wg.Done()
			if _, err := orgA.API.GetJSONAPIPage(context.Background(), "/api/v2/organizations/example-org/workspaces"); err != nil {
				errs <- err
			}
		}()
		go func() {
			defer wg.Done()
			if _, err := orgA.Audit.GetAuditTrailPage(context.Background(), transport.AuditQuery{}); err != nil {
				errs <- err
			}
		}()
		go func() {
			defer wg.Done()
			if _, err := orgB.API.GetJSONAPIPage(context.Background(), "/api/v2/organizations/sandbox-org/workspaces"); err != nil {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent request failed: %v", err)
	}
	if srv.Accounting().TokenCount("Bearer tok-race-a") != 10 ||
		srv.Accounting().TokenCount("Bearer tok-race-audit") != 10 ||
		srv.Accounting().TokenCount("Bearer tok-race-b") != 10 {
		t.Fatalf("unexpected token counts: %+v", srv.Accounting().Snapshot().ByToken)
	}
}

func TestCursorPaginationAndAuditNativeMetricsEdgeCases(t *testing.T) {
	t.Run("cursor-based links.next walks pages without page[number] and breaks on cursor cycle", func(t *testing.T) {
		var calls int
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls++
			w.Header().Set("Content-Type", "application/vnd.api+json")
			cursor := r.URL.Query().Get("page[after]")
			var next any
			switch cursor {
			case "":
				next = "/api/v2/organizations/example-org/workspaces?page[after]=cur-2"
			case "cur-2":
				next = "/api/v2/organizations/example-org/workspaces?page[after]=cur-3"
			default:
				next = nil
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data":  []map[string]any{{"id": fmt.Sprintf("ws-%d", calls), "type": "workspaces"}},
				"links": map[string]any{"next": next},
			})
		}))
		defer ts.Close()

		client, err := transport.NewClient(transport.ClientConfig{
			Origin: ts.URL,
			Token:  config.NewSecret("tok-cursor"),
		})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		var ids []string
		err = client.IterateJSONAPI(context.Background(), "/api/v2/organizations/example-org/workspaces", func(p *transport.JSONAPIPage) error {
			for _, res := range p.Data {
				ids = append(ids, res.ID)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("cursor IterateJSONAPI failed: %v", err)
		}
		if len(ids) != 3 {
			t.Fatalf("ids = %v, want 3 items", ids)
		}
	})

	t.Run("audit trail keeps since fixed across pages and rejects malformed payload", func(t *testing.T) {
		var seenSince []string
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			seenSince = append(seenSince, r.URL.Query().Get("since"))
			w.Header().Set("Content-Type", "application/json")
			page := r.URL.Query().Get("page[number]")
			if page == "" || page == "1" {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"data":       []map[string]any{{"id": "aud-1", "timestamp": "2026-12-12T11:55:00Z"}},
					"pagination": map[string]any{"current_page": 1, "page_size": 1, "next_page": 2},
				})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data":       []map[string]any{{"id": "aud-2", "timestamp": "2026-12-12T11:50:00Z"}},
				"pagination": map[string]any{"current_page": 2, "page_size": 1, "next_page": nil},
			})
		}))
		defer ts.Close()

		audit, err := transport.NewAuditClient(transport.ClientConfig{
			Origin: ts.URL,
			Token:  config.NewSecret("tok-audit"),
		})
		if err != nil {
			t.Fatalf("NewAuditClient: %v", err)
		}
		since := time.Date(2026, 12, 12, 11, 0, 0, 0, time.UTC)
		var count int
		err = audit.IterateAuditTrail(context.Background(), transport.AuditQuery{Since: since, PageSize: 1}, func(p *transport.AuditTrailPage) error {
			count += len(p.Data)
			return nil
		})
		if err != nil {
			t.Fatalf("IterateAuditTrail: %v", err)
		}
		if count != 2 || len(seenSince) != 2 || seenSince[0] != seenSince[1] || seenSince[0] == "" {
			t.Fatalf("expected identical non-empty since across 2 pages, got count=%d seenSince=%v", count, seenSince)
		}

		// Malformed audit response (missing pagination).
		badTS := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"data":[{"id":"aud-1","timestamp":"2026-12-12T11:55:00Z"}]}`))
		}))
		defer badTS.Close()
		badAudit, err := transport.NewAuditClient(transport.ClientConfig{
			Origin: badTS.URL,
			Token:  config.NewSecret("tok-audit"),
		})
		if err != nil {
			t.Fatalf("NewAuditClient bad: %v", err)
		}
		if _, err := badAudit.GetAuditTrailPage(context.Background(), transport.AuditQuery{}); !transport.IsMalformed(err) {
			t.Fatalf("expected ClassMalformed on missing audit pagination, got %v", err)
		}
	})

	t.Run("native metrics rejects non-text content type, oversized body and traversal orgID", func(t *testing.T) {
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.Contains(r.URL.Path, "html") {
				w.Header().Set("Content-Type", "text/html")
				_, _ = w.Write([]byte("<html>oops</html>"))
				return
			}
			w.Header().Set("Content-Type", "text/plain; version=0.0.4")
			_, _ = w.Write([]byte(strings.Repeat("metric_a 1\n", 100)))
		}))
		defer ts.Close()

		nm, err := transport.NewNativeMetricsClient(transport.ClientConfig{
			Origin:           ts.URL,
			Token:            config.NewSecret("tok-nm"),
			MaxResponseBytes: 128,
		})
		if err != nil {
			t.Fatalf("NewNativeMetricsClient: %v", err)
		}
		if _, err := nm.GetNativeMetrics(context.Background(), "org-html"); !transport.IsMalformed(err) {
			t.Fatalf("expected ClassMalformed on HTML content-type, got %v", err)
		}
		if _, err := nm.GetNativeMetrics(context.Background(), "org-big"); !transport.IsMalformed(err) {
			t.Fatalf("expected ClassMalformed on oversized metrics body, got %v", err)
		}
		if _, err := nm.GetNativeMetrics(context.Background(), "../escape"); !transport.IsMalformed(err) {
			t.Fatalf("expected ClassMalformed on traversal orgID, got %v", err)
		}
	})

	t.Run("config validation, budget abort, X-RateLimit-Reset fallback and hidden 404 hint", func(t *testing.T) {
		originWithUserinfo := (&url.URL{
			Scheme: "https",
			User:   url.User("alice"),
			Host:   "example.invalid",
		}).String()
		for _, badOrigin := range []string{"", "ftp://example.invalid", originWithUserinfo, "https://app.terraform.io/api/v2", "https://app.terraform.io?x=1"} {
			if _, err := transport.NewClient(transport.ClientConfig{
				Origin: badOrigin,
				Token:  config.NewSecret("tok"),
			}); err == nil {
				t.Errorf("expected origin %q to fail validation", badOrigin)
			}
		}
		if _, err := transport.NewClient(transport.ClientConfig{Origin: "https://app.terraform.io"}); err == nil {
			t.Errorf("expected missing token to fail validation")
		}

		clk := fixture.NewFakeClock(fixture.DefaultClockTime)
		var hits atomic.Int32
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			switch r.URL.Path {
			case "/api/v2/organizations/rate-reset/projects":
				w.Header().Set("X-RateLimit-Reset", fmt.Sprintf("%d", clk.Now().Add(9*time.Second).Unix()))
				w.Header().Set("Content-Type", "application/vnd.api+json")
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = w.Write([]byte(`{"errors":[{"status":"429","title":"Too Many Requests"}]}`))
			default:
				w.Header().Set("Content-Type", "application/vnd.api+json")
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`{"errors":[{"status":"404","title":"Not Found","detail":"unauthorized access to resource"}]}`))
			}
		}))
		defer ts.Close()

		// BudgetHook failure prevents wire traffic.
		blockedClient, err := transport.NewClient(transport.ClientConfig{
			Origin: ts.URL,
			Token:  config.NewSecret("tok"),
			Clock:  clk,
			BudgetHook: transport.BudgetHookFunc(func(context.Context, transport.RequestMeta) error {
				return context.DeadlineExceeded
			}),
		})
		if err != nil {
			t.Fatalf("NewClient blocked: %v", err)
		}
		if _, err := blockedClient.GetJSONAPIPage(context.Background(), "/api/v2/organizations/example-org/projects"); !transport.IsCanceled(err) {
			t.Fatalf("expected ClassCanceled on budget DeadlineExceeded, got %v", err)
		}
		if hits.Load() != 0 {
			t.Fatalf("expected 0 wire requests after budget hook rejection, got %d", hits.Load())
		}

		// X-RateLimit-Reset fallback when Retry-After is absent.
		c, err := transport.NewClient(transport.ClientConfig{
			Origin: ts.URL,
			Token:  config.NewSecret("tok"),
			Clock:  clk,
			Retry:  transport.RetryPolicy{MaxAttempts: 1},
		})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		_, err = c.GetJSONAPIPage(context.Background(), "/api/v2/organizations/rate-reset/projects")
		if !transport.IsRateLimited(err) {
			t.Fatalf("expected ClassRateLimited, got %v", err)
		}
		if ra, ok := transport.RetryAfterOf(err); !ok || ra != 9*time.Second {
			t.Fatalf("X-RateLimit-Reset fallback = (%v, %v), want (9s, true)", ra, ok)
		}

		// 404 with unauthorized detail automatically classifies as ClassHidden.
		_, err = c.GetJSONAPIPage(context.Background(), "/api/v2/organizations/secret-org/projects")
		if !transport.IsHidden(err) || !transport.IsDeniedOrHidden(err) {
			t.Fatalf("expected ClassHidden on 404 with unauthorized detail, got %v", err)
		}

		// QueryExplorer rejects traversal org name before hitting wire.
		if _, err := c.QueryExplorer(context.Background(), "../bad", transport.ExplorerQuery{}); !transport.IsMalformed(err) {
			t.Fatalf("expected ClassMalformed on traversal explorer org, got %v", err)
		}
	})
}

func TestFollowUpCollectorApprovedRoutesAndSensitiveRejections(t *testing.T) {
	approved := []string{
		"/api/v2/organizations/example-org/feature-sets",
		"/api/v2/subscriptions/sub-example01",
		"/api/v2/organizations/example-org/vcs-events",
		"/api/v2/organizations/example-org/oauth-clients",
		"/api/v2/organizations/example-org/github-app-installations",
		"/api/v2/policy-evaluations/polseteval-1/policy-set-outcomes",
		"/api/v2/policy-set-outcomes/polsetout-1",
		"/api/v2/tf-policy-evaluations/tfpoleval-1/tf-policy-set-outcomes",
		"/api/v2/tf-policy-set-outcomes/tfpolout-1",
		"/api/v2/task-results/taskres-1/outcomes",
		"/api/v2/organizations/example-org/token-ttl-policies",
		"/api/v2/organizations/example-org/authentication-token",
		"/api/v2/agent-pools/apool-1/authentication-tokens",
		"/api/v2/stacks/st-1/stack-deployments",
		"/api/v2/stacks/st-1/stack-deployments/prod/stack-deployment-runs",
		"/api/v2/organizations/example-org/recoverable-items",
		"/api/v2/workspace-transfers",
		"/api/v2/organizations/example-org/hyok-configurations",
		"/api/v2/hyok-configurations/hyok-1/hyok-customer-key-versions",
	}
	for _, p := range approved {
		if _, ok := transport.MatchApprovedRoute(transport.AuthScopeAPI, p); !ok {
			t.Errorf("expected AuthScopeAPI to approve %q", p)
		}
		if _, ok := transport.MatchApprovedRoute(transport.AuthScopeAudit, p); ok {
			t.Errorf("expected AuthScopeAudit to reject %q", p)
		}
		if _, ok := transport.MatchApprovedRoute(transport.AuthScopeNativeMetrics, p); ok {
			t.Errorf("expected AuthScopeNativeMetrics to reject %q", p)
		}
	}

	// Sensitive sibling routes must remain strictly rejected.
	rejected := []string{
		"/api/v2/task-results/taskres-1/body",
		"/api/v2/policy-sets/polset-1/parameters",
		"/api/v2/oauth-clients/oc-1/oauth-tokens",
		"/api/v2/hyok-encrypted-data-keys/edk-1",
		"/api/v2/authentication-tokens/at-1",
		"/api/v2/users/user-1/authentication-tokens",
		"/api/v2/feature-sets",
		"/api/v2/github-app-installations/123/repos",
	}
	for _, p := range rejected {
		if _, ok := transport.MatchApprovedRoute(transport.AuthScopeAPI, p); ok {
			t.Errorf("expected sensitive/excluded route %q to remain rejected", p)
		}
	}
}

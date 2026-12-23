package fixture_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/terraform/fixture"
)

func newLoopbackOnlyClient() *http.Client {
	dialer := &net.Dialer{Timeout: 2 * time.Second}
	return &http.Client{
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
				host, _, err := net.SplitHostPort(addr)
				if err != nil {
					return nil, err
				}
				ip := net.ParseIP(host)
				if host != "localhost" && (ip == nil || !ip.IsLoopback()) {
					return nil, errors.New("non-loopback dial blocked in offline test")
				}
				return dialer.DialContext(ctx, network, addr)
			},
		},
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

func TestCatalogueMatchesPinnedSpecAndReadsInventory(t *testing.T) {
	cat, err := fixture.LoadCatalogue()
	if err != nil {
		t.Fatalf("LoadCatalogue: %v", err)
	}
	if cat.OpenAPIRevision != fixture.PinnedOpenAPIRevision {
		t.Fatalf("OpenAPIRevision = %q, want %q", cat.OpenAPIRevision, fixture.PinnedOpenAPIRevision)
	}
	if cat.TotalSpecGETOperations != 248 || len(cat.Operations) != 248 {
		t.Fatalf("got total=%d len=%d, want 248", cat.TotalSpecGETOperations, len(cat.Operations))
	}

	readsPath := filepath.Join("..", "..", "..", "reference", "reads.md")
	rawReads, err := os.ReadFile(readsPath)
	if err != nil {
		t.Fatalf("read %s: %v", readsPath, err)
	}
	rowRE := regexp.MustCompile("(?m)^\\|\\s*[^|]+?\\s*\\|\\s*`([^`]+)`\\s*\\|$")
	matches := rowRE.FindAllStringSubmatch(string(rawReads), -1)
	if len(matches) != len(cat.Operations) {
		t.Fatalf("reference/reads.md rows = %d, catalogue operations = %d", len(matches), len(cat.Operations))
	}

	inReads := make(map[string]bool, len(matches))
	for _, m := range matches {
		inReads[m[1]] = true
	}
	for _, op := range cat.Operations {
		if !inReads[op.Path] {
			t.Errorf("catalogue path %q missing from reference/reads.md", op.Path)
		}
		if !op.InSpec {
			t.Errorf("spec operation %q has InSpec=false", op.Path)
		}
	}

	wantGaps := []string{
		"/organizations/{organization_name}/explorer",
		"/telemetry/hcpt/{organization_id}/metrics",
		"/webhooks/test-receiver",
	}
	for _, gapPath := range wantGaps {
		found := false
		for _, g := range cat.DocumentedGaps {
			if g.Path == gapPath && !g.InSpec && g.GapReason != "" {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("documented gap %q missing or incomplete in catalogue", gapPath)
		}
	}
}

func TestMethodAndDestinationRejection(t *testing.T) {
	srv, ts, err := fixture.StartTestServer(fixture.Options{
		AllowedOrigin:         "https://trusted.example.invalid",
		EnableWebhookReceiver: true,
		WebhookSecret:         "synth-webhook-secret",
	})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	defer ts.Close()

	client := newLoopbackOnlyClient()

	// Unexpected HTTP methods on API endpoints must return 405 with Allow: GET, HEAD.
	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete} {
		req, err := http.NewRequest(method, ts.URL+"/api/v2/organizations/example-org/workspaces", nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("%s request error: %v", method, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusMethodNotAllowed {
			t.Errorf("%s status = %d, want 405", method, resp.StatusCode)
		}
		if allow := resp.Header.Get("Allow"); allow != "GET, HEAD" {
			t.Errorf("%s Allow = %q, want %q", method, allow, "GET, HEAD")
		}
	}

	// HEAD must succeed with empty body.
	headReq, _ := http.NewRequest(http.MethodHead, ts.URL+"/api/v2/organizations/example-org", nil)
	headResp, err := client.Do(headReq)
	if err != nil {
		t.Fatalf("HEAD error: %v", err)
	}
	headBody, _ := io.ReadAll(headResp.Body)
	headResp.Body.Close()
	if headResp.StatusCode != http.StatusOK || len(headBody) != 0 {
		t.Fatalf("HEAD status=%d bodyLen=%d, want 200 and empty body", headResp.StatusCode, len(headBody))
	}

	// GET on webhook receiver must return 405 with Allow: POST.
	whGet, _ := client.Get(ts.URL + "/webhooks/test-receiver")
	whGet.Body.Close()
	if whGet.StatusCode != http.StatusMethodNotAllowed || whGet.Header.Get("Allow") != "POST" {
		t.Fatalf("GET /webhooks/test-receiver status=%d allow=%q, want 405 POST", whGet.StatusCode, whGet.Header.Get("Allow"))
	}

	// Unexpected Host header must be rejected with 421 Misdirected Request.
	badHostReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/api/v2/organizations", nil)
	badHostReq.Host = "evil.example.invalid"
	badHostResp, err := client.Do(badHostReq)
	if err != nil {
		t.Fatalf("bad host request error: %v", err)
	}
	badHostResp.Body.Close()
	if badHostResp.StatusCode != http.StatusMisdirectedRequest {
		t.Fatalf("bad host status = %d, want 421", badHostResp.StatusCode)
	}

	// Mismatched Origin header must be rejected with 403 Forbidden.
	badOriginReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/api/v2/organizations", nil)
	badOriginReq.Header.Set("Origin", "https://evil.example.invalid")
	badOriginResp, err := client.Do(badOriginReq)
	if err != nil {
		t.Fatalf("bad origin request error: %v", err)
	}
	badOriginResp.Body.Close()
	if badOriginResp.StatusCode != http.StatusForbidden {
		t.Fatalf("bad origin status = %d, want 403", badOriginResp.StatusCode)
	}

	// Unknown route must return 404 Not Found.
	unknownResp, err := client.Get(ts.URL + "/api/v2/does-not-exist")
	if err != nil {
		t.Fatalf("unknown path error: %v", err)
	}
	unknownResp.Body.Close()
	if unknownResp.StatusCode != http.StatusNotFound {
		t.Fatalf("unknown path status = %d, want 404", unknownResp.StatusCode)
	}

	// Redirect endpoint points outside allowed destination; client stops before following.
	redirResp, err := client.Get(ts.URL + "/_fixture/redirect")
	if err != nil {
		t.Fatalf("redirect endpoint error: %v", err)
	}
	redirResp.Body.Close()
	if redirResp.StatusCode != http.StatusFound || redirResp.Header.Get("Location") != "https://unexpected.example.invalid/outside" {
		t.Fatalf("redirect status=%d location=%q", redirResp.StatusCode, redirResp.Header.Get("Location"))
	}

	if got := srv.Accounting().RouteCount("__rejected_host__"); got != 1 {
		t.Fatalf("rejected host count = %d, want 1", got)
	}
	if got := srv.Accounting().RouteCount("__rejected_origin__"); got != 1 {
		t.Fatalf("rejected origin count = %d, want 1", got)
	}
	if got := srv.Accounting().RouteCount("__unmatched__"); got != 1 {
		t.Fatalf("unmatched route count = %d, want 1", got)
	}
}

func TestPaginationWithoutTotalsAndMissingOptionalFields(t *testing.T) {
	srv, ts, err := fixture.StartTestServer(fixture.Options{
		DefaultPageSize: 2,
	})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	defer ts.Close()

	client := newLoopbackOnlyClient()

	// Walk all workspace pages using links.next (5 workspaces at page[size]=2 -> 3 pages).
	nextURL := ts.URL + "/api/v2/organizations/example-org/workspaces?include=project,current-assessment-result"
	var ids []string
	pages := 0
	for nextURL != "" {
		resp, err := client.Get(nextURL)
		if err != nil {
			t.Fatalf("get workspaces page %d: %v", pages+1, err)
		}
		if ct := resp.Header.Get("Content-Type"); ct != "application/vnd.api+json" {
			t.Fatalf("Content-Type = %q, want application/vnd.api+json", ct)
		}
		var doc struct {
			Data     []fixture.Resource `json:"data"`
			Included []fixture.Resource `json:"included"`
			Meta     struct {
				Pagination map[string]any `json:"pagination"`
			} `json:"meta"`
			Links map[string]*string `json:"links"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&doc); err != nil {
			resp.Body.Close()
			t.Fatalf("decode workspaces: %v", err)
		}
		resp.Body.Close()
		pages++
		for _, item := range doc.Data {
			ids = append(ids, item.ID)
		}
		if pages == 1 && len(doc.Included) == 0 {
			t.Fatalf("expected included resources on page 1")
		}
		if doc.Links["next"] != nil {
			nextURL = *doc.Links["next"]
		} else {
			nextURL = ""
		}
	}
	if pages != 3 || len(ids) != 5 {
		t.Fatalf("walked pages=%d ids=%v, want 3 pages and 5 workspaces", pages, ids)
	}

	// /organizations/{org}/runs uses pagination-without-totals (no total-pages/total-count).
	runsResp, err := client.Get(ts.URL + "/api/v2/organizations/example-org/runs")
	if err != nil {
		t.Fatalf("get org runs: %v", err)
	}
	var runsDoc struct {
		Data []fixture.Resource `json:"data"`
		Meta struct {
			Pagination map[string]any `json:"pagination"`
		} `json:"meta"`
		Links map[string]any `json:"links"`
	}
	if err := json.NewDecoder(runsResp.Body).Decode(&runsDoc); err != nil {
		runsResp.Body.Close()
		t.Fatal(err)
	}
	runsResp.Body.Close()
	if _, hasTotal := runsDoc.Meta.Pagination["total-pages"]; hasTotal {
		t.Fatalf("org runs pagination unexpectedly contained total-pages")
	}
	if _, hasLast := runsDoc.Links["last"]; hasLast {
		t.Fatalf("org runs links unexpectedly contained last")
	}

	// Missing/null optional fields mode strips optional attributes and relationships.
	srv.SetMissingOptionalFields(true)
	wsResp, err := client.Get(ts.URL + "/api/v2/workspaces/ws-ex-01")
	if err != nil {
		t.Fatal(err)
	}
	var wsDoc struct {
		Data fixture.Resource `json:"data"`
	}
	if err := json.NewDecoder(wsResp.Body).Decode(&wsDoc); err != nil {
		wsResp.Body.Close()
		t.Fatal(err)
	}
	wsResp.Body.Close()
	if _, ok := wsDoc.Data.Attributes["resource-count"]; ok {
		t.Fatalf("expected resource-count to be omitted when MissingOptionalFields=true")
	}
	if _, ok := wsDoc.Data.Relationships["current-assessment-result"]; ok {
		t.Fatalf("expected current-assessment-result relationship to be omitted")
	}
}

func TestFaultInjectionRepeatOverlap403404429OutagesAndClock(t *testing.T) {
	clk := fixture.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	srv, ts, err := fixture.StartTestServer(fixture.Options{
		Clock:           clk,
		RequireAuth:     true,
		ValidTokens:     []string{"tok-a", "tok-b"},
		DefaultPageSize: 2,
	})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	defer ts.Close()

	client := newLoopbackOnlyClient()
	doReq := func(path, token string) (*http.Response, error) {
		req, _ := http.NewRequest(http.MethodGet, ts.URL+path, nil)
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		return client.Do(req)
	}

	// Missing auth -> 401.
	unauth, err := doReq("/api/v2/organizations", "")
	if err != nil {
		t.Fatal(err)
	}
	unauth.Body.Close()
	if unauth.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauth status = %d, want 401", unauth.StatusCode)
	}

	// Deterministic Date header controlled by FakeClock.
	okResp, err := doReq("/api/v2/organizations", "tok-a")
	if err != nil {
		t.Fatal(err)
	}
	okResp.Body.Close()
	if got := okResp.Header.Get("Date"); got != "Sat, 12 Dec 2026 12:00:00 GMT" {
		t.Fatalf("Date = %q, want Sat, 12 Dec 2026 12:00:00 GMT", got)
	}
	clk.Advance(30 * time.Second)

	// 429 with HTTP-date Retry-After derived from FakeClock.
	srv.AddFault(fixture.FaultRule{
		Route:              "/api/v2/organizations/{organization_name}/workspaces",
		Remaining:          1,
		Kind:               fixture.FaultTooManyRequests,
		RetryAfter:         15 * time.Second,
		RetryAfterHTTPDate: true,
	})
	rlResp, err := doReq("/api/v2/organizations/example-org/workspaces", "tok-a")
	if err != nil {
		t.Fatal(err)
	}
	rlResp.Body.Close()
	if rlResp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want 429", rlResp.StatusCode)
	}
	if got := rlResp.Header.Get("Retry-After"); got != "Sat, 12 Dec 2026 12:00:45 GMT" {
		t.Fatalf("Retry-After = %q, want Sat, 12 Dec 2026 12:00:45 GMT", got)
	}

	// 429 with integer seconds Retry-After, then 503 outage, then 403, then 404.
	srv.AddFault(fixture.FaultRule{Route: "/api/v2/plans/{id}", Remaining: 1, Kind: fixture.FaultTooManyRequests, RetryAfter: 7 * time.Second})
	srv.AddFault(fixture.FaultRule{Route: "/api/v2/plans/{id}", After: 1, Remaining: 1, Kind: fixture.FaultServiceUnavailable, RetryAfter: 3 * time.Second})
	srv.AddFault(fixture.FaultRule{Route: "/api/v2/applies/{id}", Remaining: 1, Kind: fixture.FaultForbidden})
	srv.AddFault(fixture.FaultRule{Route: "/api/v2/cost-estimates/{id}", Remaining: 1, Kind: fixture.FaultNotFound})

	r1, _ := doReq("/api/v2/plans/plan-ex-01", "tok-b")
	r1.Body.Close()
	if r1.StatusCode != 429 || r1.Header.Get("Retry-After") != "7" {
		t.Fatalf("plan r1 status=%d retry-after=%q", r1.StatusCode, r1.Header.Get("Retry-After"))
	}
	r2, _ := doReq("/api/v2/plans/plan-ex-01", "tok-b")
	r2.Body.Close()
	if r2.StatusCode != 503 || r2.Header.Get("Retry-After") != "3" {
		t.Fatalf("plan r2 status=%d retry-after=%q", r2.StatusCode, r2.Header.Get("Retry-After"))
	}
	r3, _ := doReq("/api/v2/applies/apply-ex-01", "tok-a")
	r3.Body.Close()
	if r3.StatusCode != 403 {
		t.Fatalf("apply status=%d, want 403", r3.StatusCode)
	}
	r4, _ := doReq("/api/v2/cost-estimates/ce-ex-01", "tok-a")
	r4.Body.Close()
	if r4.StatusCode != 404 {
		t.Fatalf("cost estimate status=%d, want 404", r4.StatusCode)
	}

	// Abrupt connection reset outage followed by recovery on retry.
	// Use a fresh loopback client so net/http does not mask the first reset behind a reused keep-alive retry.
	srv.AddFault(fixture.FaultRule{Route: "/api/v2/teams/{team_id}", Remaining: 1, Kind: fixture.FaultConnectionReset})
	resetClient := newLoopbackOnlyClient()
	resetReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/api/v2/teams/team-owners-01", nil)
	resetReq.Header.Set("Authorization", "Bearer tok-a")
	_, resetErr := resetClient.Do(resetReq)
	if resetErr == nil {
		t.Fatalf("expected transport error on connection reset")
	}
	recovered, err := doReq("/api/v2/teams/team-owners-01", "tok-a")
	if err != nil {
		t.Fatalf("retry after connection reset failed: %v", err)
	}
	recovered.Body.Close()
	if recovered.StatusCode != http.StatusOK {
		t.Fatalf("retry status = %d, want 200", recovered.StatusCode)
	}

	// Repeat page fault: page 2 replays page 1 items.
	srv.ClearFaults()
	srv.AddFault(fixture.FaultRule{
		Route:      "/api/v2/organizations/{organization_name}/workspaces",
		Page:       2,
		Remaining:  1,
		Kind:       fixture.FaultRepeatPage,
		SourcePage: 1,
	})
	repResp, err := doReq("/api/v2/organizations/example-org/workspaces?page[number]=2&page[size]=2", "tok-a")
	if err != nil {
		t.Fatal(err)
	}
	var repDoc struct {
		Data []fixture.Resource `json:"data"`
	}
	_ = json.NewDecoder(repResp.Body).Decode(&repDoc)
	repResp.Body.Close()
	if len(repDoc.Data) != 2 || repDoc.Data[0].ID != "ws-ex-01" || repDoc.Data[1].ID != "ws-ex-02" {
		t.Fatalf("repeat page returned %+v, want ws-ex-01 and ws-ex-02", repDoc.Data)
	}

	// Overlap page fault: page 2 prepends last item of page 1.
	srv.AddFault(fixture.FaultRule{
		Route:     "/api/v2/organizations/{organization_name}/workspaces",
		Page:      2,
		Remaining: 1,
		Kind:      fixture.FaultOverlapPage,
	})
	ovResp, err := doReq("/api/v2/organizations/example-org/workspaces?page[number]=2&page[size]=2", "tok-a")
	if err != nil {
		t.Fatal(err)
	}
	var ovDoc struct {
		Data []fixture.Resource `json:"data"`
	}
	_ = json.NewDecoder(ovResp.Body).Decode(&ovDoc)
	ovResp.Body.Close()
	if len(ovDoc.Data) != 3 || ovDoc.Data[0].ID != "ws-ex-02" || ovDoc.Data[1].ID != "ws-ex-03" {
		t.Fatalf("overlap page returned %+v, want ws-ex-02 prepended before ws-ex-03", ovDoc.Data)
	}

	// Verify per-token, per-method, per-route accounting without leaking raw token in history.
	acct := srv.Accounting()
	if acct.TokenCount("Bearer tok-a") == 0 || acct.TokenCount("Bearer tok-b") != 2 {
		t.Fatalf("unexpected token counts: tok-a=%d tok-b=%d", acct.TokenCount("Bearer tok-a"), acct.TokenCount("Bearer tok-b"))
	}
	if acct.MethodCount(http.MethodGet) != acct.Total() {
		t.Fatalf("GET count %d != total %d", acct.MethodCount(http.MethodGet), acct.Total())
	}
	for _, rec := range acct.Snapshot().History {
		if strings.Contains(rec.TokenFingerprint, "tok-a") || strings.Contains(rec.TokenFingerprint, "tok-b") {
			t.Fatalf("history leaked raw token in fingerprint: %q", rec.TokenFingerprint)
		}
	}
}

func TestExplorerAuditNativeMetricsJSONAPIAndWebhooks(t *testing.T) {
	srv, ts, err := fixture.StartTestServer(fixture.Options{
		EnableWebhookReceiver: true,
		WebhookSecret:         "synth-webhook-secret",
	})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	defer ts.Close()
	client := newLoopbackOnlyClient()

	// 1. Core JSON:API surface checks.
	jsonapiEndpoints := []string{
		"/api/v2/organizations/example-org/projects",
		"/api/v2/workspaces/ws-ex-01/current-assessment-result",
		"/api/v2/assessment-results/asmt-ex-01",
		"/api/v2/organizations/example-org/agent-pools",
		"/api/v2/agent-pools/apool-ex-01/agents",
		"/api/v2/organizations/example-org/teams",
		"/api/v2/organizations/example-org/team-tokens",
		"/api/v2/organizations/example-org/metrics-tokens",
		"/api/v2/organizations/example-org/policies",
		"/api/v2/runs/run-ex-01/policy-checks",
		"/api/v2/runs/run-ex-01/tf-policy-evaluations",
		"/api/v2/cost-estimates/ce-ex-01",
		"/api/v2/runs/run-ex-01/plan",
		"/api/v2/applies/apply-ex-01",
		"/api/v2/runs/run-ex-01/configuration-version",
		"/api/v2/runs/run-ex-01/task-stages",
		"/api/v2/workspaces/ws-ex-01/current-state-version",
		"/api/v2/organizations/example-org/stacks",
		"/api/v2/workspaces/ws-ex-01/notification-configurations",
	}
	for _, ep := range jsonapiEndpoints {
		resp, err := client.Get(ts.URL + ep)
		if err != nil {
			t.Fatalf("GET %s: %v", ep, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Errorf("GET %s status = %d, want 200", ep, resp.StatusCode)
		}
		if ct := resp.Header.Get("Content-Type"); ct != "application/vnd.api+json" {
			t.Errorf("GET %s Content-Type = %q", ep, ct)
		}
	}

	// 2. Explorer endpoint + denied toggle.
	expResp, err := client.Get(ts.URL + "/api/v2/organizations/example-org/explorer?type=workspaces&fields=workspace_name,current_rum_count")
	if err != nil {
		t.Fatal(err)
	}
	var expDoc struct {
		Data []fixture.Resource `json:"data"`
	}
	_ = json.NewDecoder(expResp.Body).Decode(&expDoc)
	expResp.Body.Close()
	if expResp.StatusCode != http.StatusOK || len(expDoc.Data) != 5 {
		t.Fatalf("explorer status=%d count=%d, want 200 and 5", expResp.StatusCode, len(expDoc.Data))
	}
	if _, hasTags := expDoc.Data[0].Attributes["tags"]; hasTags {
		t.Fatalf("expected sparse fields projection to omit tags")
	}
	srv.SetExplorerDenied(true)
	expDenied, err := client.Get(ts.URL + "/api/v2/organizations/example-org/explorer?type=workspaces")
	if err != nil {
		t.Fatal(err)
	}
	expDenied.Body.Close()
	if expDenied.StatusCode != http.StatusForbidden {
		t.Fatalf("denied explorer status = %d, want 403", expDenied.StatusCode)
	}

	// 3. Audit trail: since exclusive filtering + overlapping timestamps.
	audResp, err := client.Get(ts.URL + "/api/v2/organization/audit-trail?since=2026-12-12T11:45:00Z&page[size]=2")
	if err != nil {
		t.Fatal(err)
	}
	var audDoc struct {
		Data       []fixture.AuditEvent `json:"data"`
		Pagination map[string]any       `json:"pagination"`
	}
	_ = json.NewDecoder(audResp.Body).Decode(&audDoc)
	audResp.Body.Close()
	if audResp.StatusCode != http.StatusOK || audResp.Header.Get("Content-Type") != "application/json" {
		t.Fatalf("audit status=%d content-type=%q", audResp.StatusCode, audResp.Header.Get("Content-Type"))
	}
	if len(audDoc.Data) != 2 || audDoc.Pagination["total_count"] != float64(3) {
		t.Fatalf("audit data=%d pagination=%+v, want 2 items and total_count=3", len(audDoc.Data), audDoc.Pagination)
	}

	// 4. Native metrics endpoint (strict Prometheus 0.0.4 text exposition parsing).
	metResp, err := client.Get(ts.URL + "/telemetry/hcpt/org-example-01/metrics")
	if err != nil {
		t.Fatal(err)
	}
	metBytes, _ := io.ReadAll(metResp.Body)
	metResp.Body.Close()
	if metResp.StatusCode != http.StatusOK || !strings.HasPrefix(metResp.Header.Get("Content-Type"), "text/plain") {
		t.Fatalf("metrics status=%d ct=%q", metResp.StatusCode, metResp.Header.Get("Content-Type"))
	}
	parsedFamilies, err := parsePrometheusExposition(string(metBytes))
	if err != nil {
		t.Fatalf("native metrics failed Prometheus exposition validation: %v", err)
	}
	for _, wantFamily := range []string{
		"terraform_tfc_agents",
		"terraform_runs_completed_total",
		"terraform_vcs_ingress_request_total",
		"terraform_vcs_egress_request_total",
	} {
		if parsedFamilies[wantFamily] == 0 {
			t.Fatalf("native metrics missing parsed samples for %q", wantFamily)
		}
	}
	// Prove the parser rejects unquoted dotted label names such as vcs.provider.
	if _, err := parsePrometheusExposition("terraform_vcs_ingress_request_total{vcs.provider=\"github\"} 1\n"); err == nil {
		t.Fatalf("expected exposition parser to reject unquoted dotted label name")
	}

	// 5. Webhook fixtures and HMAC-SHA512 signing / verification.
	payload, err := fixture.LoadWebhookFixture("run_errored")
	if err != nil {
		t.Fatal(err)
	}
	req, err := fixture.NewSignedWebhookRequest(ts.URL+"/webhooks/test-receiver", "synth-webhook-secret", payload)
	if err != nil {
		t.Fatal(err)
	}
	whResp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	whResp.Body.Close()
	if whResp.StatusCode != http.StatusAccepted {
		t.Fatalf("valid signed webhook status = %d, want 202", whResp.StatusCode)
	}

	badSigReq, _ := fixture.NewSignedWebhookRequest(ts.URL+"/webhooks/test-receiver", "wrong-secret", payload)
	badSigResp, err := client.Do(badSigReq)
	if err != nil {
		t.Fatal(err)
	}
	badSigResp.Body.Close()
	if badSigResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("bad webhook signature status = %d, want 401", badSigResp.StatusCode)
	}

	if deliveries := srv.ReceivedWebhooks(); len(deliveries) != 2 || !deliveries[0].SignatureValid || deliveries[1].SignatureValid {
		t.Fatalf("unexpected webhook delivery log: %+v", deliveries)
	}
	for _, wf := range []string{"run_applied", "verification"} {
		body, err := fixture.LoadWebhookFixture(wf)
		if err != nil {
			t.Fatalf("LoadWebhookFixture(%q): %v", wf, err)
		}
		sig := fixture.SignWebhookPayload("synth-webhook-secret", body)
		if !fixture.VerifyWebhookSignature("synth-webhook-secret", body, sig) {
			t.Fatalf("signature verify failed for %q", wf)
		}
		tampered := append([]byte(nil), body...)
		tampered[0] = ' '
		if fixture.VerifyWebhookSignature("synth-webhook-secret", tampered, sig) {
			t.Fatalf("expected modified body verification to fail for %q", wf)
		}
	}
}

func TestCustomAllowedHostsInvalidPaginationAnd500s(t *testing.T) {
	srv, ts, err := fixture.StartTestServer(fixture.Options{
		AllowedHosts: []string{"app.terraform.io", "api.cloud.hashicorp.com"},
	})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	defer ts.Close()
	client := newLoopbackOnlyClient()

	// Loopback host must be rejected when AllowedHosts is restricted.
	badResp, err := client.Get(ts.URL + "/api/v2/organizations")
	if err != nil {
		t.Fatal(err)
	}
	badResp.Body.Close()
	if badResp.StatusCode != http.StatusMisdirectedRequest {
		t.Fatalf("loopback host status = %d, want 421", badResp.StatusCode)
	}

	// Configured allowed host passes.
	req, _ := http.NewRequest(http.MethodGet, ts.URL+"/api/v2/organizations", nil)
	req.Host = "app.terraform.io"
	okResp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	okResp.Body.Close()
	if okResp.StatusCode != http.StatusOK {
		t.Fatalf("allowed host status = %d, want 200", okResp.StatusCode)
	}

	// Native metrics host passes.
	mReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/telemetry/hcpt/org-example-01/metrics", nil)
	mReq.Host = "api.cloud.hashicorp.com"
	mResp, err := client.Do(mReq)
	if err != nil {
		t.Fatal(err)
	}
	mResp.Body.Close()
	if mResp.StatusCode != http.StatusOK {
		t.Fatalf("allowed metrics host status = %d, want 200", mResp.StatusCode)
	}

	// Invalid page parameters return 400 Bad Request.
	for _, q := range []string{"?page[number]=0", "?page[size]=101"} {
		pReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/api/v2/organizations/example-org/workspaces"+q, nil)
		pReq.Host = "app.terraform.io"
		pResp, err := client.Do(pReq)
		if err != nil {
			t.Fatal(err)
		}
		pResp.Body.Close()
		if pResp.StatusCode != http.StatusBadRequest {
			t.Fatalf("%s status = %d, want 400", q, pResp.StatusCode)
		}
	}

	// 500, 502, and FaultRedirect rules.
	srv.AddFault(fixture.FaultRule{Route: "/api/v2/organizations", Remaining: 1, Kind: fixture.FaultInternalError})
	srv.AddFault(fixture.FaultRule{Route: "/api/v2/organizations", After: 1, Remaining: 1, Kind: fixture.FaultBadGateway})
	srv.AddFault(fixture.FaultRule{Route: "/api/v2/organizations", After: 2, Remaining: 1, Kind: fixture.FaultRedirect, RedirectLocation: "https://other.example.invalid/bad"})

	for _, want := range []int{500, 502, 302} {
		fReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/api/v2/organizations", nil)
		fReq.Host = "app.terraform.io"
		fResp, err := client.Do(fReq)
		if err != nil {
			t.Fatal(err)
		}
		fResp.Body.Close()
		if fResp.StatusCode != want {
			t.Fatalf("fault sequence status = %d, want %d", fResp.StatusCode, want)
		}
	}

	srv.Accounting().Reset()
	if srv.Accounting().Total() != 0 {
		t.Fatalf("expected Accounting().Total() == 0 after Reset")
	}
}

func TestAuditPageSizeAllowsUpTo1000(t *testing.T) {
	_, ts, err := fixture.StartTestServer(fixture.Options{})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	defer ts.Close()
	client := newLoopbackOnlyClient()

	// Audit trail accepts page[size]=1000 per reference/events.md.
	resp, err := client.Get(ts.URL + "/api/v2/organization/audit-trail?page[size]=1000")
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Data       []fixture.AuditEvent `json:"data"`
		Pagination map[string]any       `json:"pagination"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&doc); err != nil {
		resp.Body.Close()
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("audit page[size]=1000 status = %d, want 200", resp.StatusCode)
	}
	if doc.Pagination["page_size"] != float64(1000) || len(doc.Data) != 5 {
		t.Fatalf("audit page[size]=1000 pagination=%+v count=%d", doc.Pagination, len(doc.Data))
	}

	// Audit trail rejects page[size]=1001.
	overAudit, err := client.Get(ts.URL + "/api/v2/organization/audit-trail?page[size]=1001")
	if err != nil {
		t.Fatal(err)
	}
	overAudit.Body.Close()
	if overAudit.StatusCode != http.StatusBadRequest {
		t.Fatalf("audit page[size]=1001 status = %d, want 400", overAudit.StatusCode)
	}

	// Standard JSON:API lists still reject page[size]=101.
	overList, err := client.Get(ts.URL + "/api/v2/organizations/example-org/workspaces?page[size]=101")
	if err != nil {
		t.Fatal(err)
	}
	overList.Body.Close()
	if overList.StatusCode != http.StatusBadRequest {
		t.Fatalf("workspaces page[size]=101 status = %d, want 400", overList.StatusCode)
	}
}

func TestQueuedShortCircuitFaultsPreserveAllowance(t *testing.T) {
	srv, ts, err := fixture.StartTestServer(fixture.Options{})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	defer ts.Close()
	client := newLoopbackOnlyClient()

	// Register two consecutive one-shot short-circuit faults without After;
	// the second must not consume its Remaining budget while the first is selected.
	srv.AddFault(fixture.FaultRule{
		Route:      "/api/v2/plans/{id}",
		Remaining:  1,
		Kind:       fixture.FaultTooManyRequests,
		RetryAfter: 2 * time.Second,
	})
	srv.AddFault(fixture.FaultRule{
		Route:     "/api/v2/plans/{id}",
		Remaining: 1,
		Kind:      fixture.FaultServiceUnavailable,
	})

	for i, want := range []int{http.StatusTooManyRequests, http.StatusServiceUnavailable, http.StatusOK} {
		resp, err := client.Get(ts.URL + "/api/v2/plans/plan-ex-01")
		if err != nil {
			t.Fatalf("request %d: %v", i+1, err)
		}
		resp.Body.Close()
		if resp.StatusCode != want {
			t.Fatalf("request %d status = %d, want %d", i+1, resp.StatusCode, want)
		}
	}

	// Register a one-shot shaping rule alongside a one-shot 429;
	// the 429 must not consume the shaping rule's Remaining budget.
	srv.AddFault(fixture.FaultRule{
		Route:     "/api/v2/workspaces/{workspace_id}",
		Remaining: 1,
		Kind:      fixture.FaultTooManyRequests,
	})
	srv.AddFault(fixture.FaultRule{
		Route:     "/api/v2/workspaces/{workspace_id}",
		Remaining: 1,
		Kind:      fixture.FaultMissingOptionalFields,
	})

	r1, err := client.Get(ts.URL + "/api/v2/workspaces/ws-ex-01")
	if err != nil {
		t.Fatal(err)
	}
	r1.Body.Close()
	if r1.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("ws r1 status = %d, want 429", r1.StatusCode)
	}

	r2, err := client.Get(ts.URL + "/api/v2/workspaces/ws-ex-01")
	if err != nil {
		t.Fatal(err)
	}
	var doc2 struct {
		Data fixture.Resource `json:"data"`
	}
	_ = json.NewDecoder(r2.Body).Decode(&doc2)
	r2.Body.Close()
	if r2.StatusCode != http.StatusOK {
		t.Fatalf("ws r2 status = %d, want 200", r2.StatusCode)
	}
	if _, ok := doc2.Data.Attributes["resource-count"]; ok {
		t.Fatalf("expected shaping rule to strip resource-count on r2")
	}

	r3, err := client.Get(ts.URL + "/api/v2/workspaces/ws-ex-01")
	if err != nil {
		t.Fatal(err)
	}
	var doc3 struct {
		Data fixture.Resource `json:"data"`
	}
	_ = json.NewDecoder(r3.Body).Decode(&doc3)
	r3.Body.Close()
	if r3.StatusCode != http.StatusOK {
		t.Fatalf("ws r3 status = %d, want 200", r3.StatusCode)
	}
	if _, ok := doc3.Data.Attributes["resource-count"]; !ok {
		t.Fatalf("expected resource-count restored on r3 after one-shot shaping rule completed")
	}
}

var (
	promMetricNameRE = regexp.MustCompile(`^[a-zA-Z_:][a-zA-Z0-9_:]*$`)
	promLabelNameRE  = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)
)

// parsePrometheusExposition validates a complete Prometheus 0.0.4 text exposition payload
// and returns the sample count per metric name.
func parsePrometheusExposition(body string) (map[string]int, error) {
	samples := make(map[string]int)
	types := make(map[string]string)

	for idx, rawLine := range strings.Split(strings.TrimSuffix(body, "\n"), "\n") {
		lineNum := idx + 1
		line := strings.TrimSpace(rawLine)
		if line == "" {
			continue
		}
		if strings.HasPrefix(line, "#") {
			fields := strings.Fields(line)
			if len(fields) >= 3 && fields[1] == "HELP" {
				if !promMetricNameRE.MatchString(fields[2]) {
					return nil, errors.New("invalid HELP metric name on line " + strconv.Itoa(lineNum))
				}
				continue
			}
			if len(fields) == 4 && fields[1] == "TYPE" {
				if !promMetricNameRE.MatchString(fields[2]) {
					return nil, errors.New("invalid TYPE metric name on line " + strconv.Itoa(lineNum))
				}
				switch fields[3] {
				case "counter", "gauge", "histogram", "summary", "untyped":
					types[fields[2]] = fields[3]
				default:
					return nil, errors.New("invalid TYPE value on line " + strconv.Itoa(lineNum))
				}
				continue
			}
			return nil, errors.New("invalid comment line " + strconv.Itoa(lineNum))
		}

		metricName, rest, err := parsePrometheusMetricAndLabels(line)
		if err != nil {
			return nil, errors.New("line " + strconv.Itoa(lineNum) + ": " + err.Error())
		}
		valueFields := strings.Fields(rest)
		if len(valueFields) < 1 || len(valueFields) > 2 {
			return nil, errors.New("line " + strconv.Itoa(lineNum) + ": expected value and optional timestamp")
		}
		if _, err := strconv.ParseFloat(valueFields[0], 64); err != nil {
			return nil, errors.New("line " + strconv.Itoa(lineNum) + ": invalid sample float: " + err.Error())
		}
		if len(valueFields) == 2 {
			if _, err := strconv.ParseInt(valueFields[1], 10, 64); err != nil {
				return nil, errors.New("line " + strconv.Itoa(lineNum) + ": invalid timestamp: " + err.Error())
			}
		}
		if _, hasType := types[metricName]; !hasType && len(types) > 0 {
			return nil, errors.New("line " + strconv.Itoa(lineNum) + ": missing # TYPE for " + metricName)
		}
		samples[metricName]++
	}
	if len(samples) == 0 {
		return nil, errors.New("no metric samples parsed")
	}
	return samples, nil
}

func parsePrometheusMetricAndLabels(line string) (string, string, error) {
	braceIdx := strings.IndexByte(line, '{')
	spaceIdx := strings.IndexAny(line, " \t")
	if braceIdx == -1 || (spaceIdx != -1 && spaceIdx < braceIdx) {
		if spaceIdx == -1 {
			return "", "", errors.New("missing sample value")
		}
		name := line[:spaceIdx]
		if !promMetricNameRE.MatchString(name) {
			return "", "", errors.New("invalid metric name " + name)
		}
		return name, line[spaceIdx:], nil
	}

	name := line[:braceIdx]
	if !promMetricNameRE.MatchString(name) {
		return "", "", errors.New("invalid metric name " + name)
	}
	i := braceIdx + 1
	seenLabels := make(map[string]bool)
	for i < len(line) {
		for i < len(line) && (line[i] == ' ' || line[i] == '\t') {
			i++
		}
		if i < len(line) && line[i] == '}' {
			i++
			if i >= len(line) || (line[i] != ' ' && line[i] != '\t') {
				return "", "", errors.New("missing whitespace after closing brace")
			}
			return name, line[i:], nil
		}
		eqIdx := strings.IndexByte(line[i:], '=')
		if eqIdx <= 0 {
			return "", "", errors.New("expected label=value pair")
		}
		labelName := strings.TrimSpace(line[i : i+eqIdx])
		if !promLabelNameRE.MatchString(labelName) {
			return "", "", errors.New("invalid label name " + labelName)
		}
		if seenLabels[labelName] {
			return "", "", errors.New("duplicate label name " + labelName)
		}
		seenLabels[labelName] = true
		i += eqIdx + 1
		for i < len(line) && (line[i] == ' ' || line[i] == '\t') {
			i++
		}
		if i >= len(line) || line[i] != '"' {
			return "", "", errors.New("expected quoted label value")
		}
		i++
		escaped := false
		closed := false
		for i < len(line) {
			ch := line[i]
			i++
			if escaped {
				escaped = false
				continue
			}
			if ch == '\\' {
				escaped = true
				continue
			}
			if ch == '"' {
				closed = true
				break
			}
		}
		if !closed {
			return "", "", errors.New("unterminated label value")
		}
		for i < len(line) && (line[i] == ' ' || line[i] == '\t') {
			i++
		}
		if i < len(line) && line[i] == ',' {
			i++
			continue
		}
		if i < len(line) && line[i] == '}' {
			continue
		}
		return "", "", errors.New("expected ',' or '}' after label value")
	}
	return "", "", errors.New("unterminated label set")
}

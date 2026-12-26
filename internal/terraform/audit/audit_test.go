package audit_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	collectorlogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	logpb "go.opentelemetry.io/proto/otlp/logs/v1"
	"google.golang.org/protobuf/proto"

	"github.com/rknightion/hcp2otel/internal/checkpoint"
	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/otlp"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/audit"
	"github.com/rknightion/hcp2otel/internal/terraform/fixture"
	"github.com/rknightion/hcp2otel/internal/terraform/schedule"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

// localLogReceiver is a real local OTLP HTTP/protobuf receiver capturing raw
// wire payloads and decoded ExportLogsServiceRequest messages.
type localLogReceiver struct {
	mu       sync.Mutex
	calls    int
	rawReqs  [][]byte
	reqs     []*collectorlogspb.ExportLogsServiceRequest
	behavior func(call int, req *collectorlogspb.ExportLogsServiceRequest) logReceiverBehavior
	server   *httptest.Server
}

type logReceiverBehavior struct {
	httpStatus      int
	httpBody        string
	partialRejected int64
	partialMessage  string
}

func newLocalLogReceiver(t *testing.T) *localLogReceiver {
	t.Helper()
	r := &localLogReceiver{}
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/logs", r.handleLogs)
	r.server = httptest.NewServer(mux)
	t.Cleanup(r.server.Close)
	return r
}

func (r *localLogReceiver) URL() string { return r.server.URL }

func (r *localLogReceiver) SetBehavior(fn func(call int, req *collectorlogspb.ExportLogsServiceRequest) logReceiverBehavior) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.behavior = fn
}

func (r *localLogReceiver) Calls() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls
}

func (r *localLogReceiver) AllRecords() []*logpb.LogRecord {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []*logpb.LogRecord
	for _, req := range r.reqs {
		for _, rl := range req.GetResourceLogs() {
			for _, sl := range rl.GetScopeLogs() {
				out = append(out, sl.GetLogRecords()...)
			}
		}
	}
	return out
}

func (r *localLogReceiver) RawPayloads() [][]byte {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([][]byte, len(r.rawReqs))
	for i, b := range r.rawReqs {
		out[i] = append([]byte(nil), b...)
	}
	return out
}

func (r *localLogReceiver) handleLogs(w http.ResponseWriter, req *http.Request) {
	raw, err := io.ReadAll(req.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	var pbReq collectorlogspb.ExportLogsServiceRequest
	if err := proto.Unmarshal(raw, &pbReq); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	r.mu.Lock()
	r.calls++
	call := r.calls
	behFn := r.behavior
	r.mu.Unlock()

	var beh logReceiverBehavior
	if behFn != nil {
		beh = behFn(call, &pbReq)
	}
	if beh.httpStatus >= 400 {
		w.WriteHeader(beh.httpStatus)
		_, _ = w.Write([]byte(beh.httpBody))
		return
	}

	r.mu.Lock()
	r.rawReqs = append(r.rawReqs, raw)
	r.reqs = append(r.reqs, &pbReq)
	r.mu.Unlock()

	resp := &collectorlogspb.ExportLogsServiceResponse{}
	if beh.partialRejected > 0 || beh.partialMessage != "" {
		resp.PartialSuccess = &collectorlogspb.ExportLogsPartialSuccess{
			RejectedLogRecords: beh.partialRejected,
			ErrorMessage:       beh.partialMessage,
		}
	}
	body, _ := proto.Marshal(resp)
	w.Header().Set("Content-Type", "application/x-protobuf")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(body)
}

func newTestLogExporter(t *testing.T, receiverURL string, snap *snapshot.Store, clk func() time.Time) *otlp.LogExporter {
	t.Helper()
	res := telemetry.Resource{
		ServiceName:       "hcp2otel",
		ServiceVersion:    "test",
		ServiceInstanceID: "inst-audit-test",
	}
	sig := config.ResolvedOTLPSignal{
		Enabled:     true,
		Endpoint:    receiverURL,
		Protocol:    "http/protobuf",
		Timeout:     2 * time.Second,
		Compression: "none",
		Insecure:    true,
	}
	exp, err := otlp.NewLogExporter(
		context.Background(),
		sig,
		false,
		res,
		otlp.WithCounterWriter(snap),
		otlp.WithClock(clk),
		otlp.WithRetryPolicy(otlp.RetryPolicy{Enabled: false}),
	)
	if err != nil {
		t.Fatalf("NewLogExporter: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = exp.Shutdown(ctx)
	})
	return exp
}

func newTestAuditClient(t *testing.T, origin, token string, clk transport.Clock, opts ...func(*transport.ClientConfig)) *transport.AuditClient {
	t.Helper()
	cfg := transport.ClientConfig{
		Origin:       origin,
		Organization: "example-org",
		Principal:    "audit-principal",
		AuthScope:    transport.AuthScopeAudit,
		Token:        config.NewSecret(token),
		Clock:        clk,
		Retry:        transport.RetryPolicy{MaxAttempts: 1},
	}
	for _, fn := range opts {
		fn(&cfg)
	}
	client, err := transport.NewAuditClient(cfg)
	if err != nil {
		t.Fatalf("NewAuditClient: %v", err)
	}
	return client
}

func logRecordAttrs(rec *logpb.LogRecord) map[string]string {
	out := make(map[string]string, len(rec.GetAttributes()))
	for _, kv := range rec.GetAttributes() {
		out[kv.GetKey()] = kv.GetValue().GetStringValue()
	}
	return out
}

func partitionStatus(t *testing.T, snap *snapshot.Store, key snapshot.PartitionKey) snapshot.PartitionStatus {
	t.Helper()
	rv := snap.Read()
	for _, p := range rv.Partitions {
		if p.Key == key {
			return p
		}
	}
	t.Fatalf("partition %+v not found in snapshot store", key)
	return snapshot.PartitionStatus{}
}

// programmableAuditServer serves synthetic audit events over the HCP Terraform
// /api/v2/organization/audit-trail JSON envelope with query recording and fault
// injection for pagination, same-second, retention, and redaction tests.
type programmableAuditServer struct {
	mu                sync.Mutex
	events            []map[string]any
	queries           []recordedAuditQuery
	requiredToken     string
	failPage          map[int]int // pageNumber -> remaining HTTP 500 failures
	truncateAfterPage int         // when > 0, sets next_page=nil at this page while keeping total_pages > page
	overlapPage2      bool        // prepends last item of page 1 onto page 2 to simulate page churn
	server            *httptest.Server
}

type recordedAuditQuery struct {
	Since      string
	PageNumber int
	PageSize   int
	AuthHeader string
}

func newProgrammableAuditServer(t *testing.T, events []map[string]any) *programmableAuditServer {
	t.Helper()
	s := &programmableAuditServer{
		events:   slices.Clone(events),
		failPage: make(map[int]int),
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v2/organization/audit-trail", s.handleAuditTrail)
	s.server = httptest.NewServer(mux)
	t.Cleanup(s.server.Close)
	return s
}

func (s *programmableAuditServer) URL() string { return s.server.URL }

func (s *programmableAuditServer) SetEvents(events []map[string]any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = slices.Clone(events)
}

func (s *programmableAuditServer) AddEvents(events ...map[string]any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(slices.Clone(events), s.events...)
}

func (s *programmableAuditServer) Queries() []recordedAuditQuery {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.queries)
}

func (s *programmableAuditServer) handleAuditTrail(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	reqToken := s.requiredToken
	if reqToken != "" && r.Header.Get("Authorization") != "Bearer "+reqToken {
		s.mu.Unlock()
		w.Header().Set("Content-Type", "application/vnd.api+json")
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"errors":[{"status":"401","title":"Unauthorized","detail":"invalid audit token"}]}`))
		return
	}

	pageNum := 1
	if raw := r.URL.Query().Get("page[number]"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			pageNum = n
		}
	}
	pageSize := 1000
	if raw := r.URL.Query().Get("page[size]"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			pageSize = n
		}
	}
	rawSince := strings.TrimSpace(r.URL.Query().Get("since"))
	s.queries = append(s.queries, recordedAuditQuery{
		Since:      rawSince,
		PageNumber: pageNum,
		PageSize:   pageSize,
		AuthHeader: r.Header.Get("Authorization"),
	})

	if rem := s.failPage[pageNum]; rem > 0 {
		s.failPage[pageNum] = rem - 1
		s.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"errors":[{"status":"500","title":"Internal Server Error","detail":"injected page failure"}]}`))
		return
	}

	allEvents := slices.Clone(s.events)
	truncateAfter := s.truncateAfterPage
	overlapPage2 := s.overlapPage2
	s.mu.Unlock()

	filtered := allEvents
	if rawSince != "" {
		since, err := time.Parse(time.RFC3339Nano, rawSince)
		if err != nil {
			http.Error(w, "invalid since", http.StatusBadRequest)
			return
		}
		filtered = make([]map[string]any, 0, len(allEvents))
		for _, ev := range allEvents {
			tsStr, _ := ev["timestamp"].(string)
			ts, err := time.Parse(time.RFC3339Nano, tsStr)
			if err != nil || ts.After(since) {
				filtered = append(filtered, ev)
			}
		}
	}

	total := len(filtered)
	totalPages := 0
	if total > 0 {
		totalPages = (total + pageSize - 1) / pageSize
	}

	start := (pageNum - 1) * pageSize
	var pageItems []map[string]any
	if start < total {
		end := min(start+pageSize, total)
		pageItems = slices.Clone(filtered[start:end])
	} else {
		pageItems = []map[string]any{}
	}

	if overlapPage2 && pageNum == 2 && start > 0 && start-1 < total {
		pageItems = append([]map[string]any{filtered[start-1]}, pageItems...)
	}

	var prevPage any
	if pageNum > 1 {
		prevPage = min(pageNum-1, totalPages)
	}
	var nextPage any
	if pageNum < totalPages {
		nextPage = pageNum + 1
	}
	if truncateAfter > 0 && pageNum >= truncateAfter {
		nextPage = nil
	}

	resp := map[string]any{
		"data": pageItems,
		"pagination": map[string]any{
			"current_page": pageNum,
			"page_size":    pageSize,
			"prev_page":    prevPage,
			"next_page":    nextPage,
			"total_pages":  totalPages,
			"total_count":  total,
		},
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

func makeAuditEvent(id string, ts time.Time, resType, resID, action, accessorID string) map[string]any {
	return map[string]any{
		"id":        id,
		"version":   "0",
		"type":      "organization",
		"timestamp": ts.UTC().Format(time.RFC3339Nano),
		"auth": map[string]any{
			"accessor_id":     accessorID,
			"description":     "Synthetic Token Description",
			"type":            "User",
			"impersonator_id": nil,
			"organization_id": "org-example-01",
		},
		"request": map[string]any{
			"id": "req-" + id,
		},
		"resource": map[string]any{
			"id":     resID,
			"type":   resType,
			"action": action,
			"meta":   map[string]any{"note": "synthetic meta"},
		},
	}
}

func TestAuditStream_FixtureEndToEndDedicatedAuthAndIsolatedBudget(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)

	const (
		apiToken   = "org-api-token-must-not-be-used"
		auditToken = "audit-only-dedicated-token"
	)

	fixSrv, ts, err := fixture.StartTestServer(fixture.Options{
		Clock:       fixture.NewFakeClock(now),
		ValidTokens: []string{auditToken},
	})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	defer ts.Close()

	snap, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	cpStore, err := checkpoint.Open(t.TempDir(), &checkpoint.Options{Clock: clk.Now})
	if err != nil {
		t.Fatalf("checkpoint.Open: %v", err)
	}
	defer func() { _ = cpStore.Close() }()

	budget, err := schedule.NewBudgetFromConfig(
		config.SchedulerConfig{RequestsPerSecond: 5, OrganizationRunsPerMinute: 10},
		schedule.WithBudgetClock(clk),
		schedule.WithRequestRecorder(snap),
		schedule.WithExtraOverrides(audit.DefaultBudgetOverride()),
	)
	if err != nil {
		t.Fatalf("NewBudgetFromConfig: %v", err)
	}
	adapter := schedule.NewTransportAdapter(budget, schedule.WithOrganizationIDs(map[string]string{
		"example-org": "org-example-01",
	}))

	// Pause the core API principal bucket via a 429 on AuthScopeAPI and prove the
	// isolated audit client is NOT blocked by core API rate-limit pauses.
	adapter.ObserveRequest(context.Background(), transport.RequestEvent{
		Organization:  "example-org",
		Principal:     "shared-reader",
		AuthScope:     transport.AuthScopeAPI,
		RouteTemplate: "organizations_workspaces",
		StatusClass:   "429",
		StatusCode:    http.StatusTooManyRequests,
		ErrorClass:    transport.ClassRateLimited,
		RetryAfter:    30 * time.Second,
	})

	orgCfg := config.OrganizationConfig{
		Name:      "example-org",
		ID:        "org-example-01",
		Principal: "shared-reader",
		APIURL:    ts.URL,
		Token:     config.NewSecret(apiToken),
		Audit: config.OrganizationAuditConfig{
			Enabled:         true,
			APIURL:          ts.URL,
			Token:           config.NewSecret(auditToken),
			Interval:        config.Duration(time.Minute),
			InitialLookback: config.Duration(time.Hour),
		},
	}
	clients, err := transport.NewOrgClients(orgCfg, transport.OrgClientOptions{
		Clock:      clk,
		BudgetHook: adapter,
		Observer:   adapter,
		Retry:      transport.RetryPolicy{MaxAttempts: 1},
	})
	if err != nil {
		t.Fatalf("NewOrgClients: %v", err)
	}

	otlpRecv := newLocalLogReceiver(t)
	logExp := newTestLogExporter(t, otlpRecv.URL(), snap, clk.Now)

	colCfg := audit.FromOrganizationConfig(orgCfg, orgCfg.ID, clients.Audit, cpStore, logExp, snap)
	colCfg.Clock = clk.Now
	col, err := audit.NewCollector(colCfg)
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	res1, err := col.Collect(ctx)
	if err != nil {
		t.Fatalf("Collect #1: %v", err)
	}
	if res1.EventsFetched != 5 || res1.EventsApplied != 5 || res1.EventsDuplicate != 0 {
		t.Fatalf("unexpected Collect #1 counts: %+v", res1)
	}
	if res1.Delivery.AckedRecords != 5 || res1.Delivery.Remaining != 0 {
		t.Fatalf("unexpected Collect #1 delivery: %+v", res1.Delivery)
	}
	wantHWM := time.Date(2026, 12, 12, 11, 55, 0, 0, time.UTC)
	if !res1.HighWaterMark.Equal(wantHWM) {
		t.Fatalf("HighWaterMark = %v, want %v", res1.HighWaterMark, wantHWM)
	}

	// Verify only the dedicated audit token was sent (never apiToken).
	if got := fixSrv.Accounting().Total(); got != 1 {
		t.Fatalf("expected 1 fixture request, got %d", got)
	}
	if got := fixSrv.Accounting().RouteCount("/api/v2/organization/audit-trail"); got != 1 {
		t.Fatalf("expected 1 audit-trail request, got %d", got)
	}
	if got := fixSrv.Accounting().TokenCount("Bearer " + auditToken); got != 1 {
		t.Fatalf("expected 1 request using dedicated audit token, got %d", got)
	}
	if got := fixSrv.Accounting().TokenCount("Bearer " + apiToken); got != 0 {
		t.Fatalf("core API token must never be sent to audit endpoint, got %d", got)
	}

	// Verify chronological ordering and allowlisted OTLP fields.
	records := otlpRecv.AllRecords()
	if len(records) != 5 {
		t.Fatalf("captured %d OTLP log records, want 5", len(records))
	}
	gotIDs := make([]string, len(records))
	for i, rec := range records {
		attrs := logRecordAttrs(rec)
		gotIDs[i] = attrs["event.id"]
		if rec.GetEventName() != audit.EventName {
			t.Errorf("record[%d] event_name = %q, want %q", i, rec.GetEventName(), audit.EventName)
		}
		if attrs[telemetry.AttrOrganizationID] != "org-example-01" {
			t.Errorf("record[%d] org = %q, want org-example-01", i, attrs[telemetry.AttrOrganizationID])
		}
		if _, hasActor := attrs["actor_id"]; hasActor {
			t.Errorf("record[%d] leaked actor_id when AllowActorIDs=false", i)
		}
		if attrs["event.id"] == "aud-ex-004" && attrs[telemetry.AttrWorkspaceID] != "ws-ex-02" {
			t.Errorf("workspace event missing hcp.workspace.id: %+v", attrs)
		}
	}
	wantIDs := []string{"aud-ex-001", "aud-ex-002", "aud-ex-003", "aud-ex-004", "aud-ex-005"}
	if !slices.Equal(gotIDs, wantIDs) {
		t.Fatalf("delivered event IDs = %v, want chronological %v", gotIDs, wantIDs)
	}

	// Verify healthy snapshot coverage.
	st := partitionStatus(t, snap, col.PartitionKey())
	if st.Coverage != snapshot.CoverageHealthy {
		t.Fatalf("coverage = %q, want healthy", st.Coverage)
	}

	// Re-poll one minute later: overlapping window re-reads recent events but
	// deduplicates every one without re-delivering to OTLP.
	clk.Advance(time.Minute)
	res2, err := col.Collect(ctx)
	if err != nil {
		t.Fatalf("Collect #2: %v", err)
	}
	if res2.EventsApplied != 0 || res2.EventsDuplicate == 0 {
		t.Fatalf("expected duplicates only on overlapping re-poll, got %+v", res2)
	}
	if len(otlpRecv.AllRecords()) != 5 {
		t.Fatalf("overlapping re-poll delivered duplicate records: got %d total, want 5", len(otlpRecv.AllRecords()))
	}
}

func TestAuditStream_SameSecondEventsAcrossPagesOverlapZeroAndRestart(t *testing.T) {
	baseTime := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	sameSec := time.Date(2026, 12, 12, 11, 55, 0, 0, time.UTC)
	olderSec := time.Date(2026, 12, 12, 11, 50, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(baseTime)

	// 5 events sharing the exact same second (11:55:00Z) plus 1 older event,
	// served with page size 2 so the same second spans 3 pages AND page 2 churns.
	srv := newProgrammableAuditServer(t, []map[string]any{
		makeAuditEvent("aud-ss-5", sameSec, "run", "run-5", "apply", "user-1"),
		makeAuditEvent("aud-ss-4", sameSec, "run", "run-4", "apply", "user-1"),
		makeAuditEvent("aud-ss-3", sameSec, "run", "run-3", "apply", "user-1"),
		makeAuditEvent("aud-ss-2", sameSec, "run", "run-2", "apply", "user-1"),
		makeAuditEvent("aud-ss-1", sameSec, "run", "run-1", "apply", "user-1"),
		makeAuditEvent("aud-old-0", olderSec, "workspace", "ws-0", "lock", "user-1"),
	})
	srv.overlapPage2 = true
	srv.failPage[2] = 1 // Fail page 2 on the very first attempt!

	cpDir := t.TempDir()
	cpStore, err := checkpoint.Open(cpDir, &checkpoint.Options{Clock: clk.Now})
	if err != nil {
		t.Fatalf("checkpoint.Open: %v", err)
	}
	snap, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	otlpRecv := newLocalLogReceiver(t)
	logExp := newTestLogExporter(t, otlpRecv.URL(), snap, clk.Now)
	client := newTestAuditClient(t, srv.URL(), "audit-tok", clk)

	zeroOverlap := time.Duration(0)
	col, err := audit.NewCollector(audit.Config{
		OrganizationID: "org-same-sec",
		Client:         client,
		Checkpoints:    cpStore,
		Logs:           logExp,
		Snapshot:       snap,
		Clock:          clk.Now,
		PageSize:       2,
		Overlap:        &zeroOverlap,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	ctx := context.Background()

	// Attempt 1 fails on page 2 -> cursor must NOT advance and nothing committed.
	if _, err := col.Collect(ctx); err == nil {
		t.Fatal("expected Collect #1 to fail on injected page 2 error")
	}
	if _, ok, err := cpStore.Cursor(col.StreamKey()); err != nil || ok {
		t.Fatalf("cursor must not exist after failed page 2: ok=%v err=%v", ok, err)
	}
	if len(otlpRecv.AllRecords()) != 0 {
		t.Fatalf("expected 0 delivered records after failed page 2, got %d", len(otlpRecv.AllRecords()))
	}
	if st := partitionStatus(t, snap, col.PartitionKey()); st.Coverage != snapshot.CoverageUnavailable {
		t.Fatalf("coverage after failed page 2 = %q, want unavailable", st.Coverage)
	}

	// Attempt 2 succeeds across all 3 pages (keeping since identical across pages).
	res, err := col.Collect(ctx)
	if err != nil {
		t.Fatalf("Collect #2: %v", err)
	}
	if res.PagesFetched != 3 || res.EventsFetched != 6 || res.EventsApplied != 6 {
		t.Fatalf("unexpected Collect #2 result: %+v", res)
	}
	queries := srv.Queries()
	// Last 3 queries belong to Collect #2; verify identical since across all 3 pages.
	last3 := queries[len(queries)-3:]
	if last3[0].Since == "" || last3[0].Since != last3[1].Since || last3[1].Since != last3[2].Since {
		t.Fatalf("since changed during pagination: %+v", last3)
	}

	// Simulate restart (close and reopen checkpoint.Store) and add 2 MORE events
	// at the EXACT SAME SECOND (11:55:00Z) plus 1 new event at 11:56:00Z.
	if err := cpStore.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}
	cpStore, err = checkpoint.Open(cpDir, &checkpoint.Options{Clock: clk.Now})
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	defer func() { _ = cpStore.Close() }()

	col, err = audit.NewCollector(audit.Config{
		OrganizationID: "org-same-sec",
		Client:         client,
		Checkpoints:    cpStore,
		Logs:           logExp,
		Snapshot:       snap,
		Clock:          clk.Now,
		PageSize:       2,
		Overlap:        &zeroOverlap,
	})
	if err != nil {
		t.Fatalf("recreate collector: %v", err)
	}

	nextSec := sameSec.Add(time.Minute)
	srv.AddEvents(
		makeAuditEvent("aud-next-1", nextSec, "run", "run-next", "create", "user-2"),
		makeAuditEvent("aud-ss-7", sameSec, "run", "run-7", "apply", "user-2"),
		makeAuditEvent("aud-ss-6", sameSec, "run", "run-6", "apply", "user-2"),
	)

	clk.Advance(time.Minute)
	res3, err := col.Collect(ctx)
	if err != nil {
		t.Fatalf("Collect #3 after restart: %v", err)
	}
	// With explicit 0s overlap, aud-old-0 (11:50:00Z) is NOT re-fetched, while
	// all 7 events at 11:55:00Z plus aud-next-1 ARE fetched (5 duplicates + 3 new).
	if res3.EventsApplied != 3 || res3.EventsDuplicate != 5 {
		t.Fatalf("expected 3 new + 5 dup same-second events with 0s overlap, got %+v", res3)
	}
	if !res3.HighWaterMark.Equal(nextSec) {
		t.Fatalf("HighWaterMark = %v, want %v", res3.HighWaterMark, nextSec)
	}

	// Verify every single event (all 9 unique IDs) was delivered exactly once.
	seenDelivered := make(map[string]int)
	for _, rec := range otlpRecv.AllRecords() {
		id := logRecordAttrs(rec)["event.id"]
		seenDelivered[id]++
	}
	wantAll := []string{
		"aud-old-0",
		"aud-ss-1", "aud-ss-2", "aud-ss-3", "aud-ss-4", "aud-ss-5", "aud-ss-6", "aud-ss-7",
		"aud-next-1",
	}
	if len(seenDelivered) != len(wantAll) {
		t.Fatalf("delivered unique events = %d (%v), want %d", len(seenDelivered), seenDelivered, len(wantAll))
	}
	for _, id := range wantAll {
		if seenDelivered[id] != 1 {
			t.Errorf("event %q delivered %d times, want 1", id, seenDelivered[id])
		}
	}
}

type crashAfterExportSink struct {
	inner   otlp.LogSink
	onAfter func()
	fired   bool
}

func (s *crashAfterExportSink) ExportLogs(ctx context.Context, events []otlp.LogEvent) (otlp.LogExportResult, error) {
	res, err := s.inner.ExportLogs(ctx, events)
	if err == nil && !s.fired && s.onAfter != nil {
		s.fired = true
		s.onAfter()
	}
	return res, err
}

func (s *crashAfterExportSink) Flush(ctx context.Context) error    { return s.inner.Flush(ctx) }
func (s *crashAfterExportSink) Shutdown(ctx context.Context) error { return s.inner.Shutdown(ctx) }

func TestAuditStream_CrashDuringDeliveryAndRestartRecovery(t *testing.T) {
	t.Run("crash_after_commit_before_export", func(t *testing.T) {
		now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
		clk := scheduler.NewFakeClock(now)

		srv := newProgrammableAuditServer(t, []map[string]any{
			makeAuditEvent("aud-c1-2", now.Add(-2*time.Minute), "run", "run-c2", "apply", "user-1"),
			makeAuditEvent("aud-c1-1", now.Add(-3*time.Minute), "run", "run-c1", "create", "user-1"),
		})

		cpDir := t.TempDir()
		simCrash := errors.New("simulated crash right after CommitPage")
		cpStore, err := checkpoint.Open(cpDir, &checkpoint.Options{
			Clock: clk.Now,
			FaultHooks: &checkpoint.FaultHooks{
				AfterCommit: func() error { return simCrash },
			},
		})
		if err != nil {
			t.Fatalf("checkpoint.Open: %v", err)
		}

		otlpRecv := newLocalLogReceiver(t)
		snap, _ := snapshot.NewStore(snapshot.WithClock(clk.Now))
		logExp := newTestLogExporter(t, otlpRecv.URL(), snap, clk.Now)
		client := newTestAuditClient(t, srv.URL(), "audit-tok", clk)

		col, err := audit.NewCollector(audit.Config{
			OrganizationID: "org-crash-1",
			Client:         client,
			Checkpoints:    cpStore,
			Logs:           logExp,
			Snapshot:       snap,
			Clock:          clk.Now,
		})
		if err != nil {
			t.Fatalf("NewCollector: %v", err)
		}

		// CommitPage succeeds on disk, then AfterCommit simulates process death before ExportLogs.
		if _, err := col.Collect(context.Background()); !errors.Is(err, simCrash) {
			t.Fatalf("expected simulated crash error, got %v", err)
		}
		if len(otlpRecv.AllRecords()) != 0 {
			t.Fatalf("expected 0 delivered records before restart, got %d", len(otlpRecv.AllRecords()))
		}
		_ = cpStore.Close()

		// Restart: reopen checkpoint store without fault hooks.
		cpStore, err = checkpoint.Open(cpDir, &checkpoint.Options{Clock: clk.Now})
		if err != nil {
			t.Fatalf("reopen checkpoint.Store: %v", err)
		}
		defer func() { _ = cpStore.Close() }()

		pending, err := cpStore.PeekOutbox(col.StreamKey(), 0)
		if err != nil || len(pending) != 2 {
			t.Fatalf("expected 2 pending outbox records after crash, got %d (err=%v)", len(pending), err)
		}

		col2, err := audit.NewCollector(audit.Config{
			OrganizationID: "org-crash-1",
			Client:         client,
			Checkpoints:    cpStore,
			Logs:           logExp,
			Snapshot:       snap,
			Clock:          clk.Now,
		})
		if err != nil {
			t.Fatalf("NewCollector #2: %v", err)
		}

		res, err := col2.Collect(context.Background())
		if err != nil {
			t.Fatalf("Collect after restart: %v", err)
		}
		if res.Delivery.AckedRecords != 2 || res.Delivery.Remaining != 0 {
			t.Fatalf("unexpected delivery after restart: %+v", res.Delivery)
		}
		if res.EventsApplied != 0 || res.EventsDuplicate != 2 {
			t.Fatalf("expected persisted events to deduplicate on restart poll: %+v", res)
		}
		records := otlpRecv.AllRecords()
		if len(records) != 2 {
			t.Fatalf("got %d OTLP records, want 2", len(records))
		}
		if logRecordAttrs(records[0])["event.id"] != "aud-c1-1" || logRecordAttrs(records[1])["event.id"] != "aud-c1-2" {
			t.Fatalf("unexpected event IDs after recovery: %v, %v", logRecordAttrs(records[0]), logRecordAttrs(records[1]))
		}
	})

	t.Run("crash_after_wire_export_before_ack", func(t *testing.T) {
		now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
		clk := scheduler.NewFakeClock(now)

		srv := newProgrammableAuditServer(t, []map[string]any{
			makeAuditEvent("aud-c2-2", now.Add(-2*time.Minute), "workspace", "ws-c2", "update", "user-1"),
			makeAuditEvent("aud-c2-1", now.Add(-3*time.Minute), "workspace", "ws-c1", "create", "user-1"),
		})

		cpDir := t.TempDir()
		cpStore, err := checkpoint.Open(cpDir, &checkpoint.Options{Clock: clk.Now})
		if err != nil {
			t.Fatalf("checkpoint.Open: %v", err)
		}
		otlpRecv := newLocalLogReceiver(t)
		snap, _ := snapshot.NewStore(snapshot.WithClock(clk.Now))
		logExp := newTestLogExporter(t, otlpRecv.URL(), snap, clk.Now)
		client := newTestAuditClient(t, srv.URL(), "audit-tok", clk)

		// Close checkpoint.Store right after ExportLogs succeeds on the wire so
		// AckOutbox fails with ErrClosed, simulating a crash before retirement.
		crashingSink := &crashAfterExportSink{
			inner:   logExp,
			onAfter: func() { _ = cpStore.Close() },
		}

		col, err := audit.NewCollector(audit.Config{
			OrganizationID: "org-crash-2",
			Client:         client,
			Checkpoints:    cpStore,
			Logs:           crashingSink,
			Snapshot:       snap,
			Clock:          clk.Now,
		})
		if err != nil {
			t.Fatalf("NewCollector: %v", err)
		}

		if _, err := col.Collect(context.Background()); !errors.Is(err, checkpoint.ErrClosed) {
			t.Fatalf("expected ErrClosed from AckOutbox crash simulation, got %v", err)
		}
		if len(otlpRecv.AllRecords()) != 2 {
			t.Fatalf("expected 2 records delivered on wire before crash, got %d", len(otlpRecv.AllRecords()))
		}

		// Reopen store and add a new event aud-c2-3.
		cpStore, err = checkpoint.Open(cpDir, &checkpoint.Options{Clock: clk.Now})
		if err != nil {
			t.Fatalf("reopen store: %v", err)
		}
		defer func() { _ = cpStore.Close() }()

		srv.AddEvents(makeAuditEvent("aud-c2-3", now.Add(-time.Minute), "workspace", "ws-c3", "lock", "user-1"))

		col2, err := audit.NewCollector(audit.Config{
			OrganizationID: "org-crash-2",
			Client:         client,
			Checkpoints:    cpStore,
			Logs:           logExp,
			Snapshot:       snap,
			Clock:          clk.Now,
		})
		if err != nil {
			t.Fatalf("NewCollector #2: %v", err)
		}

		res, err := col2.Collect(context.Background())
		if err != nil {
			t.Fatalf("Collect after restart: %v", err)
		}
		// Pending aud-c2-1 and aud-c2-2 replay with identical stable event IDs,
		// and aud-c2-3 is newly applied and delivered.
		if res.Delivery.AckedRecords != 3 || res.Delivery.Remaining != 0 || res.EventsApplied != 1 {
			t.Fatalf("unexpected recovery result: %+v", res)
		}

		allRecs := otlpRecv.AllRecords()
		if len(allRecs) != 5 {
			t.Fatalf("expected 5 total wire records (2 pre-crash + 2 replay + 1 new), got %d", len(allRecs))
		}
		// Replay IDs must match original stable event IDs exactly for downstream dedup.
		if logRecordAttrs(allRecs[0])["event.id"] != logRecordAttrs(allRecs[2])["event.id"] ||
			logRecordAttrs(allRecs[1])["event.id"] != logRecordAttrs(allRecs[3])["event.id"] {
			t.Fatalf("replayed event IDs did not preserve stable IDs")
		}
		if logRecordAttrs(allRecs[4])["event.id"] != "aud-c2-3" {
			t.Fatalf("expected new event aud-c2-3, got %v", logRecordAttrs(allRecs[4]))
		}
	})
}

func TestAuditStream_DrainDuringStalledPage(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)
	event := func(n int) map[string]any {
		return makeAuditEvent(fmt.Sprintf("aud-%d", n), now.Add(time.Duration(n-6)*time.Minute), "run", "run-example", "apply", "user-1")
	}
	srv := newProgrammableAuditServer(t, []map[string]any{event(2), event(1)})
	recv := newLocalLogReceiver(t)
	recv.SetBehavior(func(int, *collectorlogspb.ExportLogsServiceRequest) logReceiverBehavior {
		return logReceiverBehavior{httpStatus: http.StatusServiceUnavailable}
	})
	snap, _ := snapshot.NewStore(snapshot.WithClock(clk.Now))
	logs := newTestLogExporter(t, recv.URL(), snap, clk.Now)
	dir := t.TempDir()
	stall := make(chan struct{}, 1)
	waiting := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("page[number]") == "2" {
			select {
			case <-stall:
				close(waiting)
				<-r.Context().Done()
				return
			default:
			}
		}
		srv.handleAuditTrail(w, r)
	}))
	defer upstream.Close()
	open := func() (*audit.Collector, *checkpoint.Store) {
		t.Helper()
		// Two pending records and three new ones cannot fit together.
		store, err := checkpoint.Open(dir, &checkpoint.Options{Clock: clk.Now, MaxOutboxBytes: 1800})
		if err != nil {
			t.Fatal(err)
		}
		col, err := audit.NewCollector(audit.Config{
			OrganizationID: "org-example", Client: newTestAuditClient(t, upstream.URL, "audit-tok", clk),
			Checkpoints: store, Logs: logs, Snapshot: snap, Clock: clk.Now, PageSize: 2, DeliveryBatchSize: 1,
		})
		if err != nil {
			t.Fatal(err)
		}
		return col, store
	}
	ctx := t.Context()
	first, db := open()
	if res, err := first.Collect(ctx); err == nil || res.Delivery.Remaining != 2 {
		t.Fatalf("buffer events: %+v, %v", res, err)
	}
	srv.SetEvents([]map[string]any{event(5), event(4), event(3), event(2), event(1)})
	if _, err := first.Collect(ctx); !errors.Is(err, checkpoint.ErrOutboxFull) || !first.OutboxPaused() {
		t.Fatalf("expected full outbox and paused poll, got %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// Restart with pending records. The initial drain still fails, then the
	// sink recovers while the second page is waiting on the upstream.
	stall <- struct{}{}
	col, store := open()
	defer store.Close()
	pollCtx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	polled := make(chan error, 1)
	wg.Go(func() {
		_, err := col.Collect(pollCtx)
		polled <- err
	})
	select {
	case <-waiting:
	case err := <-polled:
		t.Fatalf("poll ended before page two: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("page two never started")
	}
	recv.SetBehavior(nil)
	drained := make(chan int, 2)
	for range 2 {
		wg.Go(func() {
			res, err := col.Deliver(ctx)
			if err != nil || res.Remaining != 0 || col.OutboxPaused() {
				t.Errorf("drain during poll: %+v, %v", res, err)
			}
			drained <- res.AckedRecords
		})
	}
	acked := 0
	for range 2 {
		select {
		case n := <-drained:
			acked += n
		case <-time.After(3 * time.Second):
			t.Fatal("outbox drain blocked by stalled audit page")
		}
	}
	cancel()
	if err := <-polled; !transport.IsCanceled(err) && !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled poll: %v", err)
	}
	cur, ok, err := store.Cursor(col.StreamKey())
	if acked != 2 || err != nil || !ok || !cur.HighWaterMark.Equal(now.Add(-4*time.Minute)) {
		t.Fatalf("after cancellation: acked=%d cursor=%+v err=%v", acked, cur, err)
	}
	res, err := col.Collect(ctx)
	if err != nil || res.EventsApplied != 3 || res.Delivery.AckedRecords != 3 {
		t.Fatalf("resume: %+v, %v", res, err)
	}
	var ids []string
	for _, rec := range recv.AllRecords() {
		ids = append(ids, logRecordAttrs(rec)["event.id"])
	}
	if !slices.Equal(ids, []string{"aud-1", "aud-2", "aud-3", "aud-4", "aud-5"}) {
		t.Fatalf("delivery order across restart: %v", ids)
	}
}

func TestAuditStream_StalledSinkOutboxFullPauseAndRecovery(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)

	t1 := now.Add(-5 * time.Minute)
	t2 := now.Add(-4 * time.Minute)
	t3 := now.Add(-3 * time.Minute)
	t4 := now.Add(-2 * time.Minute)
	t5 := now.Add(-1 * time.Minute)

	srv := newProgrammableAuditServer(t, []map[string]any{
		makeAuditEvent("aud-stall-2", t2, "run", "run-s2", "apply", "user-1"),
		makeAuditEvent("aud-stall-1", t1, "run", "run-s1", "create", "user-1"),
	})

	// Size MaxOutboxBytes tightly so the first 2 records (~940 B) fit and 3 new
	// records (~1410 B) fit once drained, while holding all 5 (~2350 B) exceeds
	// the cap and triggers checkpoint.ErrOutboxFull.
	cpStore, err := checkpoint.Open(t.TempDir(), &checkpoint.Options{
		Clock:          clk.Now,
		MaxOutboxBytes: 1800,
	})
	if err != nil {
		t.Fatalf("checkpoint.Open: %v", err)
	}
	defer func() { _ = cpStore.Close() }()

	snap, _ := snapshot.NewStore(snapshot.WithClock(clk.Now))
	otlpRecv := newLocalLogReceiver(t)
	stalled := true
	otlpRecv.SetBehavior(func(_ int, _ *collectorlogspb.ExportLogsServiceRequest) logReceiverBehavior {
		if stalled {
			return logReceiverBehavior{httpStatus: http.StatusServiceUnavailable, httpBody: "sink stalled"}
		}
		return logReceiverBehavior{}
	})
	logExp := newTestLogExporter(t, otlpRecv.URL(), snap, clk.Now)
	client := newTestAuditClient(t, srv.URL(), "audit-tok", clk)

	col, err := audit.NewCollector(audit.Config{
		OrganizationID: "org-stall",
		Client:         client,
		Checkpoints:    cpStore,
		Logs:           logExp,
		Snapshot:       snap,
		Clock:          clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	ctx := context.Background()

	// Tick 1: sink is stalled, outbox has space -> buffers aud-stall-1..2, advances cursor to t2.
	res1, err := col.Collect(ctx)
	if err == nil {
		t.Fatal("expected Collect #1 to report stalled sink delivery error")
	}
	if res1.EventsApplied != 2 || res1.Delivery.Remaining != 2 {
		t.Fatalf("expected 2 buffered records in outbox, got %+v", res1)
	}
	cur1, ok, err := cpStore.Cursor(col.StreamKey())
	if err != nil || !ok || !cur1.HighWaterMark.Equal(t2) {
		t.Fatalf("cursor after tick 1 = (%+v, %v, %v), want HWM=%v", cur1, ok, err, t2)
	}

	// Tick 2: add 3 more events that exceed MaxOutboxBytes while sink stays stalled.
	srv.AddEvents(
		makeAuditEvent("aud-stall-5", t5, "run", "run-s5", "apply", "user-1"),
		makeAuditEvent("aud-stall-4", t4, "run", "run-s4", "apply", "user-1"),
		makeAuditEvent("aud-stall-3", t3, "run", "run-s3", "apply", "user-1"),
	)
	clk.Advance(time.Minute)

	res2, err := col.Collect(ctx)
	if !errors.Is(err, checkpoint.ErrOutboxFull) {
		t.Fatalf("expected ErrOutboxFull on tick 2, got %v", err)
	}
	if !res2.OutboxPaused || !col.OutboxPaused() {
		t.Fatalf("expected collector to pause polling on ErrOutboxFull: res=%+v paused=%v", res2, col.OutboxPaused())
	}
	// Cursor MUST NOT advance past t2, and unpersisted aud-stall-3..5 MUST NOT be in dedup.
	cur2, ok, err := cpStore.Cursor(col.StreamKey())
	if err != nil || !ok || !cur2.HighWaterMark.Equal(t2) {
		t.Fatalf("cursor advanced despite ErrOutboxFull: got %v, want %v", cur2.HighWaterMark, t2)
	}
	for _, unpersisted := range []string{"aud-stall-3", "aud-stall-4", "aud-stall-5"} {
		has, err := cpStore.HasDedup(col.StreamKey(), unpersisted)
		if err != nil || has {
			t.Fatalf("unpersisted event %q must not be in dedup set (has=%v err=%v)", unpersisted, has, err)
		}
	}
	if st := partitionStatus(t, snap, col.PartitionKey()); st.Coverage != snapshot.CoverageUnavailable {
		t.Fatalf("coverage while outbox paused = %q, want unavailable", st.Coverage)
	}

	// Tick 3: while paused and sink still stalled, upstream audit API must NOT be queried.
	queriesBeforePauseTick := len(srv.Queries())
	clk.Advance(time.Minute)
	res3, err := col.Collect(ctx)
	if !errors.Is(err, checkpoint.ErrOutboxFull) || !res3.OutboxPaused {
		t.Fatalf("expected paused ErrOutboxFull on tick 3, got res=%+v err=%v", res3, err)
	}
	if len(srv.Queries()) != queriesBeforePauseTick {
		t.Fatalf("upstream API was queried while outbox paused: before=%d after=%d", queriesBeforePauseTick, len(srv.Queries()))
	}

	// Tick 4: sink recovers -> pending outbox drains, pause clears, polling resumes
	// from t2, commits aud-stall-3..5, and delivers all 5 events cleanly!
	stalled = false
	clk.Advance(time.Minute)
	res4, err := col.Collect(ctx)
	if err != nil {
		t.Fatalf("Collect #4 after sink recovery: %v", err)
	}
	if col.OutboxPaused() || res4.OutboxPaused {
		t.Fatalf("outbox should no longer be paused after recovery")
	}
	if res4.EventsApplied != 3 || res4.Delivery.AckedRecords != 5 || res4.Delivery.Remaining != 0 {
		t.Fatalf("unexpected recovery counts: %+v", res4)
	}
	cur4, ok, err := cpStore.Cursor(col.StreamKey())
	if err != nil || !ok || !cur4.HighWaterMark.Equal(t5) {
		t.Fatalf("cursor after recovery = %v, want %v", cur4.HighWaterMark, t5)
	}
	if st := partitionStatus(t, snap, col.PartitionKey()); st.Coverage != snapshot.CoverageHealthy {
		t.Fatalf("coverage after recovery = %q, want healthy", st.Coverage)
	}

	gotIDs := make([]string, 0, 5)
	for _, rec := range otlpRecv.AllRecords() {
		gotIDs = append(gotIDs, logRecordAttrs(rec)["event.id"])
	}
	wantIDs := []string{"aud-stall-1", "aud-stall-2", "aud-stall-3", "aud-stall-4", "aud-stall-5"}
	if !slices.Equal(gotIDs, wantIDs) {
		t.Fatalf("delivered IDs after recovery = %v, want %v", gotIDs, wantIDs)
	}
}

func TestAuditStream_PartialRejectionParksBatchAndPreservesCursor(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)

	t1 := now.Add(-5 * time.Minute)
	t2 := now.Add(-4 * time.Minute)
	t3 := now.Add(-3 * time.Minute)
	t4 := now.Add(-2 * time.Minute)
	t5 := now.Add(-1 * time.Minute)

	srv := newProgrammableAuditServer(t, []map[string]any{
		makeAuditEvent("aud-pr-4", t4, "run", "run-pr4", "apply", "user-1"),
		makeAuditEvent("aud-pr-3", t3, "run", "run-pr3", "apply", "user-1"),
		makeAuditEvent("aud-pr-2", t2, "run", "run-pr2", "create", "user-1"),
		makeAuditEvent("aud-pr-1", t1, "run", "run-pr1", "create", "user-1"),
	})

	cpStore, err := checkpoint.Open(t.TempDir(), &checkpoint.Options{Clock: clk.Now})
	if err != nil {
		t.Fatalf("checkpoint.Open: %v", err)
	}
	defer func() { _ = cpStore.Close() }()

	snap, _ := snapshot.NewStore(snapshot.WithClock(clk.Now))
	otlpRecv := newLocalLogReceiver(t)
	otlpRecv.SetBehavior(func(call int, _ *collectorlogspb.ExportLogsServiceRequest) logReceiverBehavior {
		if call == 1 {
			return logReceiverBehavior{
				partialRejected: 1,
				partialMessage:  "receiver rejected 1 record in batch",
			}
		}
		return logReceiverBehavior{}
	})
	logExp := newTestLogExporter(t, otlpRecv.URL(), snap, clk.Now)
	client := newTestAuditClient(t, srv.URL(), "audit-tok", clk)

	// DeliveryBatchSize=2 splits the 4 events into 2 batches:
	// batch 1 ([aud-pr-1, aud-pr-2]) gets PartialSuccess rejection -> parked!
	// batch 2 ([aud-pr-3, aud-pr-4]) succeeds -> acknowledged!
	col, err := audit.NewCollector(audit.Config{
		OrganizationID:    "org-partial",
		Client:            client,
		Checkpoints:       cpStore,
		Logs:              logExp,
		Snapshot:          snap,
		Clock:             clk.Now,
		DeliveryBatchSize: 2,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	ctx := context.Background()
	res1, err := col.Collect(ctx)
	if err != nil {
		t.Fatalf("Collect #1: %v", err)
	}
	if res1.Delivery.ParkedBatches != 1 || res1.Delivery.ParkedRecords != 2 {
		t.Fatalf("expected 1 parked batch (2 records), got %+v", res1.Delivery)
	}
	if res1.Delivery.AckedRecords != 2 || res1.Delivery.Remaining != 0 {
		t.Fatalf("expected batch 2 (2 records) to drain cleanly after parking batch 1, got %+v", res1.Delivery)
	}

	// Verify parked batch is durably inspectable in checkpoint.Store.
	parked, err := cpStore.ListParkedBatches(col.StreamKey())
	if err != nil || len(parked) != 1 {
		t.Fatalf("ListParkedBatches = (%d, %v), want 1", len(parked), err)
	}
	if len(parked[0].Records) != 2 ||
		parked[0].Records[0].Payload.EventID != "aud-pr-1" ||
		parked[0].Records[1].Payload.EventID != "aud-pr-2" {
		t.Fatalf("unexpected parked batch records: %+v", parked[0].Records)
	}
	if !strings.Contains(parked[0].Reason, "partial_rejection") {
		t.Fatalf("expected partial_rejection reason, got %q", parked[0].Reason)
	}

	// Verify cursor position is safely persisted at t4 (not rolled back or wedged).
	cur, ok, err := cpStore.Cursor(col.StreamKey())
	if err != nil || !ok || !cur.HighWaterMark.Equal(t4) {
		t.Fatalf("cursor after partial rejection = (%+v, %v, %v), want HWM=%v", cur, ok, err, t4)
	}
	if st := partitionStatus(t, snap, col.PartitionKey()); st.Coverage != snapshot.CoveragePartial {
		t.Fatalf("coverage after partial rejection = %q, want partial", st.Coverage)
	}

	// The refused records must count as failed exports.
	rv := snap.Read()
	foundDrop := false
	for _, c := range rv.Counters {
		if c.Observation.Instrument == telemetry.MetricLogsExported && c.Observation.Value >= 1 &&
			slices.Contains(c.Observation.Attributes, telemetry.Attribute{Key: telemetry.AttrErrorType, Value: "partial_rejection"}) {
			foundDrop = true
		}
	}
	if !foundDrop {
		t.Fatalf("expected a partial_rejection in the exported log records")
	}

	// Subsequent healthy tick advances cursor cleanly without re-sending parked events.
	srv.AddEvents(makeAuditEvent("aud-pr-5", t5, "run", "run-pr5", "apply", "user-1"))
	clk.Advance(time.Minute)
	res2, err := col.Collect(ctx)
	if err != nil {
		t.Fatalf("Collect #2: %v", err)
	}
	if res2.EventsApplied != 1 || res2.Delivery.AckedRecords != 1 || res2.Delivery.ParkedBatches != 0 {
		t.Fatalf("unexpected Collect #2 result: %+v", res2)
	}
	cur2, _, _ := cpStore.Cursor(col.StreamKey())
	if !cur2.HighWaterMark.Equal(t5) {
		t.Fatalf("cursor after healthy tick = %v, want %v", cur2.HighWaterMark, t5)
	}
	if st := partitionStatus(t, snap, col.PartitionKey()); st.Coverage != snapshot.CoverageHealthy {
		t.Fatalf("coverage after healthy recovery = %q, want healthy", st.Coverage)
	}
}

func TestAuditStream_RetentionOverrunAndQuietOrgNoFalsePositive(t *testing.T) {
	t0 := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(t0)

	srv := newProgrammableAuditServer(t, []map[string]any{
		makeAuditEvent("aud-ret-1", t0.Add(-5*time.Minute), "run", "run-r1", "apply", "user-1"),
	})

	cpStore, err := checkpoint.Open(t.TempDir(), &checkpoint.Options{Clock: clk.Now})
	if err != nil {
		t.Fatalf("checkpoint.Open: %v", err)
	}
	defer func() { _ = cpStore.Close() }()

	snap, _ := snapshot.NewStore(snapshot.WithClock(clk.Now))
	otlpRecv := newLocalLogReceiver(t)
	logExp := newTestLogExporter(t, otlpRecv.URL(), snap, clk.Now)
	client := newTestAuditClient(t, srv.URL(), "audit-tok", clk)

	col, err := audit.NewCollector(audit.Config{
		OrganizationID: "org-retention",
		Client:         client,
		Checkpoints:    cpStore,
		Logs:           logExp,
		Snapshot:       snap,
		Clock:          clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	ctx := context.Background()
	res1, err := col.Collect(ctx)
	if err != nil {
		t.Fatalf("Collect #1: %v", err)
	}
	if res1.RetentionGap {
		t.Fatal("initial poll should not report retention gap")
	}

	// Simulate 15 days of downtime (> 14-day HCP Terraform audit retention window).
	clk.Advance(15 * 24 * time.Hour)
	t15 := clk.Now()
	postRetEventTime := t15.Add(-2 * time.Hour)
	srv.SetEvents([]map[string]any{
		makeAuditEvent("aud-ret-2", postRetEventTime, "workspace", "ws-r2", "lock", "user-1"),
	})

	res2, err := col.Collect(ctx)
	if err != nil {
		t.Fatalf("Collect #2 after 15d outage: %v", err)
	}
	if !res2.RetentionGap || res2.RetentionDetail == "" {
		t.Fatalf("expected retention overrun to be flagged, got %+v", res2)
	}
	wantSince := t15.Add(-audit.DefaultRetentionWindow)
	if !res2.Since.Equal(wantSince) {
		t.Fatalf("since during retention recovery = %v, want %v", res2.Since, wantSince)
	}
	if res2.EventsApplied != 1 || res2.Delivery.AckedRecords != 1 {
		t.Fatalf("expected post-retention event to be recovered and delivered, got %+v", res2)
	}

	cur, ok, err := cpStore.Cursor(col.StreamKey())
	if err != nil || !ok || !cur.RetentionGap || cur.RetentionGapDetail == "" {
		t.Fatalf("persisted cursor missing RetentionGap: cur=%+v ok=%v err=%v", cur, ok, err)
	}
	st := partitionStatus(t, snap, col.PartitionKey())
	if st.Coverage != snapshot.CoveragePartial || !strings.Contains(st.LastError, "retention") {
		t.Fatalf("snapshot status should report partial coverage with retention detail: %+v", st)
	}

	// Next normal tick clears retention gap and returns to healthy coverage.
	clk.Advance(time.Minute)
	res3, err := col.Collect(ctx)
	if err != nil {
		t.Fatalf("Collect #3: %v", err)
	}
	if res3.RetentionGap {
		t.Fatalf("expected retention gap to clear once caught up, got %+v", res3)
	}
	if st := partitionStatus(t, snap, col.PartitionKey()); st.Coverage != snapshot.CoverageHealthy {
		t.Fatalf("coverage after recovery = %q, want healthy", st.Coverage)
	}

	// Quiet online organisation polling regularly over 15 days with zero new events
	// must NOT false-trigger retention overrun.
	for range 20 {
		clk.Advance(24 * time.Hour)
		resQuiet, err := col.Collect(ctx)
		if err != nil {
			t.Fatalf("quiet poll failed: %v", err)
		}
		if resQuiet.RetentionGap {
			t.Fatalf("quiet online organisation falsely flagged retention gap: %+v", resQuiet)
		}
	}
}

func TestAuditStream_StrictFieldAllowlistAndPrivacyRedaction(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)

	// Construct synthetic canary strings dynamically so test source files hold
	// no literal email, IP, or credential patterns.
	canaryEmail := strings.Join([]string{"canary-audit", "example.invalid"}, "@")
	canaryIPv4 := strings.Join([]string{"198", "51", "100", "77"}, ".")
	canaryIPv6 := strings.Join([]string{"2001", "db8", "cafe", "", "42"}, ":")
	canaryBearer := "Bearer " + "CANARY_AUDIT_BEARER_SECRET_999"
	canaryHCPToken := "atlasv1." + "CANARY_AUDIT_HCP_TOKEN_999"
	canaryTFEToken := "tfe-" + "CANARY_AUDIT_TFE_TOKEN_999"
	canaryDescription := "CANARY_AUTH_DESCRIPTION_SECRET"
	canaryImpersonator := "user-impersonator-canary-01"
	canaryReqBody := "CANARY_RAW_REQUEST_BODY_VAR_SECRET"
	canaryMetaSecret := "CANARY_RESOURCE_META_STATE_SECRET"
	canaryActorDefault := "user-actor-hidden-default-01"
	canaryActorOptIn := "user-actor-optin-02"

	hostileEvents := []map[string]any{
		{
			"id":        "aud-priv-1",
			"version":   "0",
			"type":      "organization",
			"timestamp": now.Add(-2 * time.Minute).Format(time.RFC3339Nano),
			"auth": map[string]any{
				"accessor_id":     canaryActorDefault,
				"description":     canaryDescription + " " + canaryEmail,
				"type":            "User",
				"impersonator_id": canaryImpersonator,
				"organization_id": "org-priv-01",
				"email":           canaryEmail,
				"ip_address":      canaryIPv4,
				"token":           canaryHCPToken,
			},
			"request": map[string]any{
				"id":            "req-priv-1",
				"ip":            canaryIPv4,
				"ipv6":          canaryIPv6,
				"authorization": canaryBearer,
				"body":          canaryReqBody,
				"headers":       map[string]any{"Authorization": canaryBearer, "X-Forwarded-For": canaryIPv4},
			},
			"resource": map[string]any{
				"id":     "ws-priv-01",
				"type":   "workspace",
				"action": "update",
				"meta": map[string]any{
					"variable_value": canaryMetaSecret,
					"state_content":  canaryReqBody,
					"email":          canaryEmail,
					"token":          canaryTFEToken,
				},
			},
		},
		{
			// Hostile canaries stuffed directly inside allowlisted resource.id / type / action / actor_id.
			"id":        "aud-priv-2",
			"version":   "0",
			"type":      "organization",
			"timestamp": now.Add(-1 * time.Minute).Format(time.RFC3339Nano),
			"auth": map[string]any{
				"accessor_id": canaryEmail,
				"description": canaryDescription,
				"type":        canaryBearer,
			},
			"request": map[string]any{
				"raw": canaryReqBody,
			},
			"resource": map[string]any{
				"id":     canaryIPv4,
				"type":   "https://" + "evil.invalid/ws",
				"action": canaryTFEToken,
			},
		},
	}

	allForbiddenCanaries := []string{
		canaryEmail,
		canaryIPv4,
		canaryIPv6,
		canaryBearer,
		canaryHCPToken,
		canaryTFEToken,
		canaryDescription,
		canaryImpersonator,
		canaryReqBody,
		canaryMetaSecret,
	}

	// --- Case 1: Default (AllowActorIDs: false) ---
	srv := newProgrammableAuditServer(t, hostileEvents)
	cpDir1 := t.TempDir()
	cpStore1, err := checkpoint.Open(cpDir1, &checkpoint.Options{Clock: clk.Now})
	if err != nil {
		t.Fatalf("checkpoint.Open: %v", err)
	}
	snap1, _ := snapshot.NewStore(snapshot.WithClock(clk.Now))
	otlpRecv1 := newLocalLogReceiver(t)
	logExp1 := newTestLogExporter(t, otlpRecv1.URL(), snap1, clk.Now)
	client1 := newTestAuditClient(t, srv.URL(), "audit-tok", clk)

	// Stall first delivery so we can inspect checkpoint.Store outbox records directly before retirement.
	stallFirst := true
	otlpRecv1.SetBehavior(func(_ int, _ *collectorlogspb.ExportLogsServiceRequest) logReceiverBehavior {
		if stallFirst {
			return logReceiverBehavior{httpStatus: http.StatusServiceUnavailable}
		}
		return logReceiverBehavior{}
	})

	col1, err := audit.NewCollector(audit.Config{
		OrganizationID: "org-priv-01",
		Client:         client1,
		Checkpoints:    cpStore1,
		Logs:           logExp1,
		Snapshot:       snap1,
		Clock:          clk.Now,
		AllowActorIDs:  false,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	_, _ = col1.Collect(context.Background())

	// Inspect persisted outbox records in checkpoint.Store BEFORE delivery!
	outboxRecs, err := cpStore1.PeekOutbox(col1.StreamKey(), 0)
	if err != nil || len(outboxRecs) != 2 {
		t.Fatalf("expected 2 persisted outbox records, got %d (err=%v)", len(outboxRecs), err)
	}
	outboxJSON, _ := json.Marshal(outboxRecs)
	dbBytes, err := os.ReadFile(cpStore1.Path())
	if err != nil {
		t.Fatalf("read checkpoint.db: %v", err)
	}
	for _, canary := range append(slices.Clone(allForbiddenCanaries), canaryActorDefault) {
		if bytes.Contains(outboxJSON, []byte(canary)) {
			t.Errorf("canary %q leaked into checkpoint outbox JSON: %s", canary, string(outboxJSON))
		}
		if bytes.Contains(dbBytes, []byte(canary)) {
			t.Errorf("canary %q leaked into raw checkpoint.db file", canary)
		}
	}

	// Now allow delivery and inspect raw OTLP protobuf wire bytes!
	stallFirst = false
	if _, err := col1.Collect(context.Background()); err != nil {
		t.Fatalf("Collect delivery pass: %v", err)
	}
	_ = cpStore1.Close()

	wirePayloads1 := otlpRecv1.RawPayloads()
	if len(wirePayloads1) == 0 {
		t.Fatal("expected captured OTLP protobuf payload")
	}
	combinedWire1 := bytes.Join(wirePayloads1, nil)
	for _, canary := range append(slices.Clone(allForbiddenCanaries), canaryActorDefault) {
		if bytes.Contains(combinedWire1, []byte(canary)) {
			t.Errorf("canary %q leaked into OTLP protobuf payload when AllowActorIDs=false", canary)
		}
	}

	recs1 := otlpRecv1.AllRecords()
	if len(recs1) != 2 {
		t.Fatalf("expected 2 OTLP log records, got %d", len(recs1))
	}
	attrs1 := logRecordAttrs(recs1[0])
	if attrs1["event.id"] != "aud-priv-1" || attrs1[telemetry.AttrWorkspaceID] != "ws-priv-01" || attrs1["action"] != "update" {
		t.Fatalf("expected allowlisted fields preserved on aud-priv-1, got %+v", attrs1)
	}
	attrs2 := logRecordAttrs(recs1[1])
	if attrs2["event.id"] != "aud-priv-2" || attrs2["resource.type"] != telemetry.ValueUnknown || attrs2["action"] != telemetry.ValueUnknown {
		t.Fatalf("expected hostile resource fields sanitized to unknown on aud-priv-2, got %+v", attrs2)
	}
	if _, hasResID := attrs2["resource.id"]; hasResID {
		t.Fatalf("hostile IP resource.id must be omitted, got %+v", attrs2)
	}

	// --- Case 2: Explicit Opt-In (AllowActorIDs: true) ---
	optInEvents := []map[string]any{
		{
			"id":        "aud-optin-1",
			"version":   "0",
			"type":      "organization",
			"timestamp": now.Add(-2 * time.Minute).Format(time.RFC3339Nano),
			"auth": map[string]any{
				"accessor_id":     canaryActorOptIn,
				"description":     canaryDescription,
				"type":            "User",
				"impersonator_id": canaryImpersonator,
			},
			"request":  map[string]any{"ip": canaryIPv4, "authorization": canaryBearer},
			"resource": map[string]any{"id": "run-optin-1", "type": "run", "action": "apply", "meta": map[string]any{"secret": canaryMetaSecret}},
		},
		{
			// Even with AllowActorIDs=true, an email/token stuffed into accessor_id MUST be dropped!
			"id":        "aud-optin-2",
			"version":   "0",
			"type":      "organization",
			"timestamp": now.Add(-1 * time.Minute).Format(time.RFC3339Nano),
			"auth": map[string]any{
				"accessor_id": canaryEmail,
				"type":        "User",
			},
			"resource": map[string]any{"id": "run-optin-2", "type": "run", "action": "create"},
		},
	}

	srv2 := newProgrammableAuditServer(t, optInEvents)
	cpDir2 := t.TempDir()
	cpStore2, err := checkpoint.Open(cpDir2, &checkpoint.Options{Clock: clk.Now})
	if err != nil {
		t.Fatalf("checkpoint.Open #2: %v", err)
	}
	defer func() { _ = cpStore2.Close() }()

	snap2, _ := snapshot.NewStore(snapshot.WithClock(clk.Now))
	otlpRecv2 := newLocalLogReceiver(t)
	logExp2 := newTestLogExporter(t, otlpRecv2.URL(), snap2, clk.Now)
	client2 := newTestAuditClient(t, srv2.URL(), "audit-tok", clk)

	col2, err := audit.NewCollector(audit.Config{
		OrganizationID: "org-priv-02",
		Client:         client2,
		Checkpoints:    cpStore2,
		Logs:           logExp2,
		Snapshot:       snap2,
		Clock:          clk.Now,
		AllowActorIDs:  true,
	})
	if err != nil {
		t.Fatalf("NewCollector #2: %v", err)
	}

	if _, err := col2.Collect(context.Background()); err != nil {
		t.Fatalf("Collect opt-in: %v", err)
	}

	combinedWire2 := bytes.Join(otlpRecv2.RawPayloads(), nil)
	for _, canary := range allForbiddenCanaries {
		if bytes.Contains(combinedWire2, []byte(canary)) {
			t.Errorf("canary %q leaked into OTLP protobuf payload when AllowActorIDs=true", canary)
		}
	}

	recs2 := otlpRecv2.AllRecords()
	if len(recs2) != 2 {
		t.Fatalf("expected 2 OTLP records for opt-in test, got %d", len(recs2))
	}
	if got := logRecordAttrs(recs2[0])["actor_id"]; got != canaryActorOptIn {
		t.Fatalf("expected opt-in actor_id %q, got %q", canaryActorOptIn, got)
	}
	if got, exists := logRecordAttrs(recs2[1])["actor_id"]; exists {
		t.Fatalf("expected email-shaped actor_id to be rejected even with AllowActorIDs=true, got %q", got)
	}

	// --- Case 3: Restart downgrade from AllowActorIDs=true to AllowActorIDs=false ---
	cpDir3 := t.TempDir()
	cpStore3, err := checkpoint.Open(cpDir3, &checkpoint.Options{Clock: clk.Now})
	if err != nil {
		t.Fatalf("checkpoint.Open #3: %v", err)
	}
	otlpRecv3 := newLocalLogReceiver(t)
	otlpRecv3.SetBehavior(func(_ int, _ *collectorlogspb.ExportLogsServiceRequest) logReceiverBehavior {
		return logReceiverBehavior{httpStatus: http.StatusServiceUnavailable}
	})
	logExp3 := newTestLogExporter(t, otlpRecv3.URL(), snap2, clk.Now)

	col3A, err := audit.NewCollector(audit.Config{
		OrganizationID: "org-priv-03",
		Client:         client2,
		Checkpoints:    cpStore3,
		Logs:           logExp3,
		Clock:          clk.Now,
		AllowActorIDs:  true,
	})
	if err != nil {
		t.Fatalf("NewCollector #3A: %v", err)
	}
	_, _ = col3A.Collect(context.Background()) // commits with actor_id into outbox, delivery fails
	_ = cpStore3.Close()

	cpStore3, err = checkpoint.Open(cpDir3, &checkpoint.Options{Clock: clk.Now})
	if err != nil {
		t.Fatalf("reopen #3: %v", err)
	}
	defer func() { _ = cpStore3.Close() }()
	otlpRecv3.SetBehavior(nil)

	col3B, err := audit.NewCollector(audit.Config{
		OrganizationID: "org-priv-03",
		Client:         client2,
		Checkpoints:    cpStore3,
		Logs:           logExp3,
		Clock:          clk.Now,
		AllowActorIDs:  false, // downgraded on restart
	})
	if err != nil {
		t.Fatalf("NewCollector #3B: %v", err)
	}
	if _, err := col3B.Deliver(context.Background()); err != nil {
		t.Fatalf("Deliver after downgrade: %v", err)
	}
	if bytes.Contains(bytes.Join(otlpRecv3.RawPayloads(), nil), []byte(canaryActorOptIn)) {
		t.Fatal("actor_id leaked on OTLP wire after restarting with AllowActorIDs=false")
	}
}

func TestAuditStream_SchedulerJobDeniedSuspensionAndValidation(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)

	fixSrv, ts, err := fixture.StartTestServer(fixture.Options{
		Clock:       fixture.NewFakeClock(now),
		ValidTokens: []string{"audit-sched-tok"},
	})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	defer ts.Close()

	cpStore, err := checkpoint.Open(t.TempDir(), &checkpoint.Options{Clock: clk.Now})
	if err != nil {
		t.Fatalf("checkpoint.Open: %v", err)
	}
	defer func() { _ = cpStore.Close() }()

	snap, _ := snapshot.NewStore(snapshot.WithClock(clk.Now))
	otlpRecv := newLocalLogReceiver(t)
	logExp := newTestLogExporter(t, otlpRecv.URL(), snap, clk.Now)
	client := newTestAuditClient(t, ts.URL, "audit-sched-tok", clk)

	col, err := audit.NewCollector(audit.Config{
		OrganizationID: "org-sched",
		Client:         client,
		Checkpoints:    cpStore,
		Logs:           logExp,
		Snapshot:       snap,
		Clock:          clk.Now,
		Interval:       time.Minute,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	job := col.Job()
	if job.Class != scheduler.ClassEvent {
		t.Fatalf("job.Class = %q, want %q", job.Class, scheduler.ClassEvent)
	}
	job.MaxJitter = scheduler.NoJitter

	sched, err := scheduler.New(scheduler.Config{
		Workers:                   2,
		InitialJitter:             scheduler.NoJitter,
		Clock:                     clk,
		ClassifyError:             schedule.ClassifyError,
		CapabilityRecheckInterval: 30 * time.Minute,
	})
	if err != nil {
		t.Fatalf("scheduler.New: %v", err)
	}
	if err := sched.Register(job); err != nil {
		t.Fatalf("sched.Register: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Run 1 succeeds via Scheduler.
	if err := sched.Start(ctx); err != nil {
		t.Fatalf("sched.Start: %v", err)
	}
	defer sched.Stop()

	waitForCondition(t, ctx, func() bool {
		return len(otlpRecv.AllRecords()) == 5
	}, "initial scheduled audit poll to deliver 5 records")

	// Inject 403 Forbidden -> next scheduled tick suspends job and marks CoverageDenied.
	fixSrv.AddFault(fixture.FaultRule{
		Route: "/api/v2/organization/audit-trail",
		Kind:  fixture.FaultForbidden,
	})
	clk.Advance(time.Minute)

	waitForCondition(t, ctx, func() bool {
		st := sched.Stats()
		return len(st.Jobs) == 1 && st.Jobs[0].State == scheduler.JobStateSuspended
	}, "audit job to transition to JobStateSuspended on 403")

	if st := partitionStatus(t, snap, col.PartitionKey()); st.Coverage != snapshot.CoverageDenied {
		t.Fatalf("coverage after 403 = %q, want denied", st.Coverage)
	}

	// Truncated pagination must error without advancing cursor.
	truncSrv := newProgrammableAuditServer(t, []map[string]any{
		makeAuditEvent("aud-tr-3", now.Add(-1*time.Minute), "run", "run-3", "apply", "user-1"),
		makeAuditEvent("aud-tr-2", now.Add(-2*time.Minute), "run", "run-2", "apply", "user-1"),
		makeAuditEvent("aud-tr-1", now.Add(-3*time.Minute), "run", "run-1", "apply", "user-1"),
	})
	truncSrv.truncateAfterPage = 1
	truncClient := newTestAuditClient(t, truncSrv.URL(), "audit-tok", clk)
	truncCol, err := audit.NewCollector(audit.Config{
		OrganizationID: "org-trunc",
		Client:         truncClient,
		Checkpoints:    cpStore,
		Logs:           logExp,
		Snapshot:       snap,
		Clock:          clk.Now,
		PageSize:       1,
	})
	if err != nil {
		t.Fatalf("NewCollector trunc: %v", err)
	}
	if _, err := truncCol.Collect(ctx); !errors.Is(err, audit.ErrTruncatedPagination) {
		t.Fatalf("expected ErrTruncatedPagination, got %v", err)
	}
	if _, ok, _ := cpStore.Cursor(truncCol.StreamKey()); ok {
		t.Fatal("cursor must not be committed on truncated pagination")
	}

	// Late-arriving event older than HighWaterMark (within 5m overlap) is captured
	// without regressing HighWaterMark, and project resources map to hcp.project.id.
	headTime := now.Add(-2 * time.Minute)
	lateTime := now.Add(-4 * time.Minute)
	lateSrv := newProgrammableAuditServer(t, []map[string]any{
		makeAuditEvent("aud-late-head", headTime, "run", "run-head", "apply", "user-1"),
	})
	lateClient := newTestAuditClient(t, lateSrv.URL(), "audit-tok", clk)
	lateCol, err := audit.NewCollector(audit.Config{
		OrganizationID: "org-late",
		Client:         lateClient,
		Checkpoints:    cpStore,
		Logs:           logExp,
		Snapshot:       snap,
		Clock:          clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector late: %v", err)
	}
	if _, err := lateCol.Collect(ctx); err != nil {
		t.Fatalf("late Collect #1: %v", err)
	}
	// Replace dataset with ONLY a late-arriving project event older than headTime.
	lateSrv.SetEvents([]map[string]any{
		makeAuditEvent("aud-late-arrived", lateTime, "project", "prj-ex-01", "update", "user-1"),
	})
	resLate, err := lateCol.Collect(ctx)
	if err != nil {
		t.Fatalf("late Collect #2: %v", err)
	}
	if resLate.EventsApplied != 1 {
		t.Fatalf("expected late-arriving event inside 5m overlap to be applied, got %+v", resLate)
	}
	if !resLate.HighWaterMark.Equal(headTime) {
		t.Fatalf("HighWaterMark regressed on late arrival: got %v, want %v", resLate.HighWaterMark, headTime)
	}
	var foundProj bool
	for _, rec := range otlpRecv.AllRecords() {
		attrs := logRecordAttrs(rec)
		if attrs["event.id"] == "aud-late-arrived" && attrs[telemetry.AttrProjectID] == "prj-ex-01" {
			foundProj = true
		}
	}
	if !foundProj {
		t.Fatal("late-arriving project audit event did not export hcp.project.id=prj-ex-01")
	}

	// Malformed audit event (unparseable timestamp) must fail without committing cursor.
	badSrv := newProgrammableAuditServer(t, []map[string]any{
		{
			"id":        "aud-bad-ts",
			"version":   "0",
			"type":      "organization",
			"timestamp": "not-a-valid-timestamp",
		},
	})
	badClient := newTestAuditClient(t, badSrv.URL(), "audit-tok", clk)
	badCol, err := audit.NewCollector(audit.Config{
		OrganizationID: "org-bad-ev",
		Client:         badClient,
		Checkpoints:    cpStore,
		Logs:           logExp,
		Snapshot:       snap,
		Clock:          clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector bad: %v", err)
	}
	if _, err := badCol.Collect(ctx); !errors.Is(err, audit.ErrMalformedEvent) {
		t.Fatalf("expected ErrMalformedEvent on bad timestamp, got %v", err)
	}
	if _, ok, _ := cpStore.Cursor(badCol.StreamKey()); ok {
		t.Fatal("cursor must not be committed on malformed event")
	}

	// Config validation edge cases.
	badCases := []struct {
		name string
		cfg  audit.Config
	}{
		{"missing_org", audit.Config{Client: client, Checkpoints: cpStore, Logs: logExp}},
		{"missing_client", audit.Config{OrganizationID: "org-1", Checkpoints: cpStore, Logs: logExp}},
		{"missing_checkpoints", audit.Config{OrganizationID: "org-1", Client: client, Logs: logExp}},
		{"missing_logs", audit.Config{OrganizationID: "org-1", Client: client, Checkpoints: cpStore}},
		{"bad_page_size", audit.Config{OrganizationID: "org-1", Client: client, Checkpoints: cpStore, Logs: logExp, PageSize: 1001}},
		{"negative_overlap", func() audit.Config {
			neg := -time.Second
			return audit.Config{OrganizationID: "org-1", Client: client, Checkpoints: cpStore, Logs: logExp, Overlap: &neg}
		}()},
	}
	for _, tc := range badCases {
		if _, err := audit.NewCollector(tc.cfg); !errors.Is(err, audit.ErrInvalidConfig) {
			t.Errorf("%s: expected ErrInvalidConfig, got %v", tc.name, err)
		}
	}
}

func TestAuditStream_OversizedIntervalDrainsInBoundedChunks(t *testing.T) {
	t.Run("healthy_sink_oversized_backfill", func(t *testing.T) {
		now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
		clk := scheduler.NewFakeClock(now)

		// 8 unseen events (~3760 bytes total) against a 1200-byte outbox cap
		// (holds at most 2 records at once) across 2 pages.
		var rawEvents []map[string]any
		var wantIDs []string
		for i := 8; i >= 1; i-- {
			ts := now.Add(-time.Duration(9-i) * time.Minute)
			id := fmt.Sprintf("aud-big-%d", i)
			rawEvents = append(rawEvents, makeAuditEvent(id, ts, "run", fmt.Sprintf("run-big-%d", i), "apply", "user-1"))
		}
		for i := 1; i <= 8; i++ {
			wantIDs = append(wantIDs, fmt.Sprintf("aud-big-%d", i))
		}
		wantHWM := now.Add(-1 * time.Minute)

		srv := newProgrammableAuditServer(t, rawEvents)
		cpStore, err := checkpoint.Open(t.TempDir(), &checkpoint.Options{
			Clock:          clk.Now,
			MaxOutboxBytes: 1200,
		})
		if err != nil {
			t.Fatalf("checkpoint.Open: %v", err)
		}
		defer func() { _ = cpStore.Close() }()

		snap, _ := snapshot.NewStore(snapshot.WithClock(clk.Now))
		otlpRecv := newLocalLogReceiver(t)
		logExp := newTestLogExporter(t, otlpRecv.URL(), snap, clk.Now)
		client := newTestAuditClient(t, srv.URL(), "audit-tok", clk)

		col, err := audit.NewCollector(audit.Config{
			OrganizationID: "org-oversized",
			Client:         client,
			Checkpoints:    cpStore,
			Logs:           logExp,
			Snapshot:       snap,
			Clock:          clk.Now,
			PageSize:       4,
		})
		if err != nil {
			t.Fatalf("NewCollector: %v", err)
		}

		res, err := col.Collect(context.Background())
		if err != nil {
			t.Fatalf("Collect oversized interval with healthy sink failed: %v", err)
		}
		if res.PagesFetched != 2 || res.EventsFetched != 8 || res.EventsApplied != 8 {
			t.Fatalf("unexpected counts: %+v", res)
		}
		if res.Delivery.AckedRecords != 8 || res.Delivery.Remaining != 0 || res.OutboxPaused {
			t.Fatalf("unexpected delivery state: %+v", res)
		}
		cur, ok, err := cpStore.Cursor(col.StreamKey())
		if err != nil || !ok || !cur.HighWaterMark.Equal(wantHWM) {
			t.Fatalf("cursor = (%+v, %v, %v), want HWM=%v", cur, ok, err, wantHWM)
		}
		if st := partitionStatus(t, snap, col.PartitionKey()); st.Coverage != snapshot.CoverageHealthy {
			t.Fatalf("coverage = %q, want healthy", st.Coverage)
		}

		var gotIDs []string
		for _, rec := range otlpRecv.AllRecords() {
			gotIDs = append(gotIDs, logRecordAttrs(rec)["event.id"])
		}
		if !slices.Equal(gotIDs, wantIDs) {
			t.Fatalf("delivered IDs = %v, want ordered %v", gotIDs, wantIDs)
		}
	})

	t.Run("mid_interval_sink_stall_withholds_cursor_and_recovers", func(t *testing.T) {
		now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
		clk := scheduler.NewFakeClock(now)

		var rawEvents []map[string]any
		var wantIDs []string
		for i := 6; i >= 1; i-- {
			ts := now.Add(-time.Duration(7-i) * time.Minute)
			rawEvents = append(rawEvents, makeAuditEvent(fmt.Sprintf("aud-mid-%d", i), ts, "run", fmt.Sprintf("run-mid-%d", i), "apply", "user-1"))
		}
		for i := 1; i <= 6; i++ {
			wantIDs = append(wantIDs, fmt.Sprintf("aud-mid-%d", i))
		}
		wantHWM := now.Add(-1 * time.Minute)

		srv := newProgrammableAuditServer(t, rawEvents)
		cpStore, err := checkpoint.Open(t.TempDir(), &checkpoint.Options{
			Clock:          clk.Now,
			MaxOutboxBytes: 1200,
		})
		if err != nil {
			t.Fatalf("checkpoint.Open: %v", err)
		}
		defer func() { _ = cpStore.Close() }()

		snap, _ := snapshot.NewStore(snapshot.WithClock(clk.Now))
		otlpRecv := newLocalLogReceiver(t)
		failAfterFirst := true
		otlpRecv.SetBehavior(func(call int, _ *collectorlogspb.ExportLogsServiceRequest) logReceiverBehavior {
			if failAfterFirst && call >= 2 {
				return logReceiverBehavior{httpStatus: http.StatusServiceUnavailable, httpBody: "mid-interval stall"}
			}
			return logReceiverBehavior{}
		})
		logExp := newTestLogExporter(t, otlpRecv.URL(), snap, clk.Now)
		client := newTestAuditClient(t, srv.URL(), "audit-tok", clk)

		col, err := audit.NewCollector(audit.Config{
			OrganizationID: "org-mid-stall",
			Client:         client,
			Checkpoints:    cpStore,
			Logs:           logExp,
			Snapshot:       snap,
			Clock:          clk.Now,
		})
		if err != nil {
			t.Fatalf("NewCollector: %v", err)
		}

		// Tick 1: chunk 1 delivers, chunk 2 stalls -> HighWaterMark MUST remain
		// withheld (zero) while the cold-start replay boundary token is persisted.
		if _, err := col.Collect(context.Background()); err == nil {
			t.Fatal("expected mid-interval sink stall to return error")
		}
		if cur, ok, err := cpStore.Cursor(col.StreamKey()); err != nil || !ok || !cur.HighWaterMark.IsZero() || cur.Token == "" {
			t.Fatalf("expected persisted replay boundary with withheld HighWaterMark: cur=%+v ok=%v err=%v", cur, ok, err)
		}
		if st := partitionStatus(t, snap, col.PartitionKey()); st.Coverage != snapshot.CoverageUnavailable {
			t.Fatalf("coverage during mid-interval stall = %q, want unavailable", st.Coverage)
		}
		if len(otlpRecv.AllRecords()) == 0 {
			t.Fatal("expected first chunk to have delivered before mid-interval stall")
		}

		// Tick 2: sink recovers -> pending chunk drains, remaining chunks persist and
		// drain, cursor advances cleanly to wantHWM, zero duplicates!
		failAfterFirst = false
		clk.Advance(time.Minute)
		res2, err := col.Collect(context.Background())
		if err != nil {
			t.Fatalf("Collect #2 after recovery: %v", err)
		}
		if res2.Delivery.Remaining != 0 || res2.OutboxPaused {
			t.Fatalf("unexpected state after recovery: %+v", res2)
		}
		cur, ok, err := cpStore.Cursor(col.StreamKey())
		if err != nil || !ok || !cur.HighWaterMark.Equal(wantHWM) {
			t.Fatalf("cursor after recovery = (%+v, %v, %v), want HWM=%v", cur, ok, err, wantHWM)
		}
		if st := partitionStatus(t, snap, col.PartitionKey()); st.Coverage != snapshot.CoverageHealthy {
			t.Fatalf("coverage after recovery = %q, want healthy", st.Coverage)
		}

		var gotIDs []string
		for _, rec := range otlpRecv.AllRecords() {
			gotIDs = append(gotIDs, logRecordAttrs(rec)["event.id"])
		}
		if !slices.Equal(gotIDs, wantIDs) {
			t.Fatalf("delivered IDs across mid-interval stall = %v, want exact deduplicated %v", gotIDs, wantIDs)
		}
	})

	t.Run("post_outage_oversized_recovery", func(t *testing.T) {
		now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
		clk := scheduler.NewFakeClock(now)

		t1 := now.Add(-8 * time.Minute)
		t2 := now.Add(-7 * time.Minute)
		srv := newProgrammableAuditServer(t, []map[string]any{
			makeAuditEvent("aud-po-2", t2, "run", "run-po2", "apply", "user-1"),
			makeAuditEvent("aud-po-1", t1, "run", "run-po1", "create", "user-1"),
		})

		// 1200 bytes fits 2 events (~940 B), but NOT 6 events (~2820 B).
		cpStore, err := checkpoint.Open(t.TempDir(), &checkpoint.Options{
			Clock:          clk.Now,
			MaxOutboxBytes: 1200,
		})
		if err != nil {
			t.Fatalf("checkpoint.Open: %v", err)
		}
		defer func() { _ = cpStore.Close() }()

		snap, _ := snapshot.NewStore(snapshot.WithClock(clk.Now))
		otlpRecv := newLocalLogReceiver(t)
		stalled := true
		otlpRecv.SetBehavior(func(_ int, _ *collectorlogspb.ExportLogsServiceRequest) logReceiverBehavior {
			if stalled {
				return logReceiverBehavior{httpStatus: http.StatusServiceUnavailable}
			}
			return logReceiverBehavior{}
		})
		logExp := newTestLogExporter(t, otlpRecv.URL(), snap, clk.Now)
		client := newTestAuditClient(t, srv.URL(), "audit-tok", clk)

		col, err := audit.NewCollector(audit.Config{
			OrganizationID: "org-post-outage",
			Client:         client,
			Checkpoints:    cpStore,
			Logs:           logExp,
			Snapshot:       snap,
			Clock:          clk.Now,
		})
		if err != nil {
			t.Fatalf("NewCollector: %v", err)
		}

		// Tick 1: sink down -> buffers aud-po-1..2, cursor advances to t2.
		if _, err := col.Collect(context.Background()); err == nil {
			t.Fatal("expected delivery failure while sink stalled")
		}

		// 6 more events accumulate during prolonged sink outage (> MaxOutboxBytes even alone!).
		for i := 3; i <= 8; i++ {
			ts := now.Add(-time.Duration(9-i) * time.Minute)
			srv.AddEvents(makeAuditEvent(fmt.Sprintf("aud-po-%d", i), ts, "run", fmt.Sprintf("run-po%d", i), "apply", "user-1"))
		}
		clk.Advance(time.Minute)
		if _, err := col.Collect(context.Background()); !errors.Is(err, checkpoint.ErrOutboxFull) {
			t.Fatalf("expected ErrOutboxFull while sink stalled, got %v", err)
		}

		// Sink recovers: pending 2 drain, then oversized 6-event catch-up drains in chunks!
		stalled = false
		clk.Advance(time.Minute)
		res, err := col.Collect(context.Background())
		if err != nil {
			t.Fatalf("post-outage oversized recovery failed: %v", err)
		}
		if res.OutboxPaused || col.OutboxPaused() || res.Delivery.Remaining != 0 {
			t.Fatalf("expected clean recovery, got %+v", res)
		}
		wantHWM := now.Add(-1 * time.Minute)
		cur, ok, err := cpStore.Cursor(col.StreamKey())
		if err != nil || !ok || !cur.HighWaterMark.Equal(wantHWM) {
			t.Fatalf("cursor = (%+v, %v, %v), want HWM=%v", cur, ok, err, wantHWM)
		}
		var gotIDs []string
		for _, rec := range otlpRecv.AllRecords() {
			gotIDs = append(gotIDs, logRecordAttrs(rec)["event.id"])
		}
		wantIDs := []string{"aud-po-1", "aud-po-2", "aud-po-3", "aud-po-4", "aud-po-5", "aud-po-6", "aud-po-7", "aud-po-8"}
		if !slices.Equal(gotIDs, wantIDs) {
			t.Fatalf("delivered IDs = %v, want %v", gotIDs, wantIDs)
		}
	})
	t.Run("cold_start_stall_reuses_replay_boundary_after_2h_restart", func(t *testing.T) {
		t0 := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
		clk := scheduler.NewFakeClock(t0)

		// Cold-start InitialLookback is 1h (since = 11:00:00Z). Seed 6 events
		// at 11:10..11:15 so that after a 2-hour outage (clock at 14:00:00Z),
		// recomputing now - 1h (13:00:00Z) would skip ALL remaining backfill events!
		var rawEvents []map[string]any
		var wantIDs []string
		for i := 6; i >= 1; i-- {
			ts := time.Date(2026, 12, 12, 11, 9+i, 0, 0, time.UTC)
			rawEvents = append(rawEvents, makeAuditEvent(fmt.Sprintf("aud-cs-%d", i), ts, "run", fmt.Sprintf("run-cs-%d", i), "apply", "user-1"))
		}
		for i := 1; i <= 6; i++ {
			wantIDs = append(wantIDs, fmt.Sprintf("aud-cs-%d", i))
		}

		srv := newProgrammableAuditServer(t, rawEvents)
		cpDir := t.TempDir()
		cpStore, err := checkpoint.Open(cpDir, &checkpoint.Options{
			Clock:          clk.Now,
			MaxOutboxBytes: 1200,
		})
		if err != nil {
			t.Fatalf("checkpoint.Open: %v", err)
		}

		snap, _ := snapshot.NewStore(snapshot.WithClock(clk.Now))
		otlpRecv := newLocalLogReceiver(t)
		stalledAfterFirst := true
		otlpRecv.SetBehavior(func(call int, _ *collectorlogspb.ExportLogsServiceRequest) logReceiverBehavior {
			if stalledAfterFirst && call >= 2 {
				return logReceiverBehavior{httpStatus: http.StatusServiceUnavailable, httpBody: "2h sink outage"}
			}
			return logReceiverBehavior{}
		})
		logExp := newTestLogExporter(t, otlpRecv.URL(), snap, clk.Now)
		client := newTestAuditClient(t, srv.URL(), "audit-tok", clk)

		col1, err := audit.NewCollector(audit.Config{
			OrganizationID:  "org-cold-replay",
			Client:          client,
			Checkpoints:     cpStore,
			Logs:            logExp,
			Snapshot:        snap,
			Clock:           clk.Now,
			InitialLookback: time.Hour,
		})
		if err != nil {
			t.Fatalf("NewCollector #1: %v", err)
		}

		// Tick 1 at 12:00:00Z: chunk 1 commits + delivers, chunk 2 stalls on 503.
		if _, err := col1.Collect(context.Background()); err == nil {
			t.Fatal("expected cold-start chunked backfill to fail when sink stalls")
		}
		if err := cpStore.Close(); err != nil {
			t.Fatalf("close checkpoint store: %v", err)
		}

		// Simulate 2-hour outage (past 1h InitialLookback) AND process restart.
		clk.Advance(2 * time.Hour) // now = 14:00:00Z (now - 1h = 13:00:00Z)
		stalledAfterFirst = false

		cpStore2, err := checkpoint.Open(cpDir, &checkpoint.Options{
			Clock:          clk.Now,
			MaxOutboxBytes: 1200,
		})
		if err != nil {
			t.Fatalf("reopen checkpoint store: %v", err)
		}
		defer func() { _ = cpStore2.Close() }()

		snap2, _ := snapshot.NewStore(snapshot.WithClock(clk.Now))
		logExp2 := newTestLogExporter(t, otlpRecv.URL(), snap2, clk.Now)
		col2, err := audit.NewCollector(audit.Config{
			OrganizationID:  "org-cold-replay",
			Client:          client,
			Checkpoints:     cpStore2,
			Logs:            logExp2,
			Snapshot:        snap2,
			Clock:           clk.Now,
			InitialLookback: time.Hour,
		})
		if err != nil {
			t.Fatalf("NewCollector #2: %v", err)
		}

		// Tick 2 at 14:00:00Z: MUST reuse the original 11:00:00Z replay boundary
		// instead of recomputing 13:00:00Z, delivering all 6 events with zero skips
		// and zero duplicates.
		res2, err := col2.Collect(context.Background())
		if err != nil {
			t.Fatalf("Collect #2 after 2h restart failed: %v", err)
		}
		wantSince := time.Date(2026, 12, 12, 11, 0, 0, 0, time.UTC)
		if !res2.Since.Equal(wantSince) {
			t.Fatalf("recovery since = %v, want original replay boundary %v", res2.Since, wantSince)
		}
		if res2.Delivery.Remaining != 0 || res2.OutboxPaused {
			t.Fatalf("expected clean drain after recovery, got %+v", res2)
		}

		// Completed cursor must now hold a non-zero HighWaterMark and cleared replay token.
		cur, ok, err := cpStore2.Cursor(col2.StreamKey())
		if err != nil || !ok || cur.HighWaterMark.IsZero() || cur.Token != "" {
			t.Fatalf("completed cursor = (%+v, %v, %v), want non-zero HighWaterMark and empty Token", cur, ok, err)
		}
		if st := partitionStatus(t, snap2, col2.PartitionKey()); st.Coverage != snapshot.CoverageHealthy {
			t.Fatalf("coverage after recovery = %q, want healthy", st.Coverage)
		}

		var gotIDs []string
		for _, rec := range otlpRecv.AllRecords() {
			gotIDs = append(gotIDs, logRecordAttrs(rec)["event.id"])
		}
		if !slices.Equal(gotIDs, wantIDs) {
			t.Fatalf("delivered IDs = %v, want all 6 ordered events %v", gotIDs, wantIDs)
		}
	})
}

func TestAuditStream_MalformedTimestampRedactsRawValue(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)

	// Arbitrary sensitive text that does NOT match email/IP/token regex patterns
	// so SanitizeErrorMessage alone would not remove it if time.Parse's error were wrapped.
	canaryRawTimestamp := "CANARY_OPAQUE_SECRET_IN_TIMESTAMP_FIELD_42"

	srv := newProgrammableAuditServer(t, []map[string]any{
		{
			"id":        "aud-bad-ts-canary",
			"version":   "0",
			"type":      "organization",
			"timestamp": canaryRawTimestamp,
		},
	})
	cpStore, err := checkpoint.Open(t.TempDir(), &checkpoint.Options{Clock: clk.Now})
	if err != nil {
		t.Fatalf("checkpoint.Open: %v", err)
	}
	defer func() { _ = cpStore.Close() }()

	snap, _ := snapshot.NewStore(snapshot.WithClock(clk.Now))
	otlpRecv := newLocalLogReceiver(t)
	logExp := newTestLogExporter(t, otlpRecv.URL(), snap, clk.Now)
	client := newTestAuditClient(t, srv.URL(), "audit-tok", clk)

	col, err := audit.NewCollector(audit.Config{
		OrganizationID: "org-ts-redact",
		Client:         client,
		Checkpoints:    cpStore,
		Logs:           logExp,
		Snapshot:       snap,
		Clock:          clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	_, collectErr := col.Collect(context.Background())
	if !errors.Is(collectErr, audit.ErrMalformedEvent) {
		t.Fatalf("expected ErrMalformedEvent, got %v", collectErr)
	}
	if strings.Contains(collectErr.Error(), canaryRawTimestamp) {
		t.Fatalf("raw malformed timestamp leaked into returned error: %q", collectErr.Error())
	}
	st := partitionStatus(t, snap, col.PartitionKey())
	if strings.Contains(st.LastError, canaryRawTimestamp) {
		t.Fatalf("raw malformed timestamp leaked into snapshot LastError: %q", st.LastError)
	}
	if _, ok, _ := cpStore.Cursor(col.StreamKey()); ok {
		t.Fatal("cursor must not advance on malformed timestamp event")
	}
}

func waitForCondition(t *testing.T, ctx context.Context, pred func() bool, desc string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if pred() {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %s: %v", desc, ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func Example_isolatedBudgetOverride() {
	ov := audit.DefaultBudgetOverride()
	fmt.Printf("name=%s source=%s isolated=%v\n", ov.Name, ov.Source, ov.Isolated)
	// Output: name=audit source=audit isolated=true
}

package schedule

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

func TestClassifyErrorMapsAllTransportClasses(t *testing.T) {
	cases := []struct {
		name           string
		err            error
		wantKind       scheduler.ErrorKind
		wantRetryAfter time.Duration
	}{
		{"nil", nil, scheduler.ErrorNone, 0},
		{"denied", &transport.Error{Class: transport.ClassDenied, StatusCode: 403}, scheduler.ErrorDenied, 0},
		{"hidden", &transport.Error{Class: transport.ClassHidden, StatusCode: 404}, scheduler.ErrorDenied, 0},
		{"rate_limited", &transport.Error{Class: transport.ClassRateLimited, StatusCode: 429, RetryAfter: 7 * time.Second}, scheduler.ErrorRateLimited, 7 * time.Second},
		{"transient", &transport.Error{Class: transport.ClassTransient, StatusCode: 503}, scheduler.ErrorTransient, 0},
		{"canceled", &transport.Error{Class: transport.ClassCanceled}, scheduler.ErrorCanceled, 0},
		{"malformed", &transport.Error{Class: transport.ClassMalformed, StatusCode: 400}, scheduler.ErrorPermanent, 0},
		{"absent", &transport.Error{Class: transport.ClassAbsent, StatusCode: 404}, scheduler.ErrorPermanent, 0},
		{"absent_marked_unavailable", scheduler.AsUnavailable(&transport.Error{Class: transport.ClassAbsent, StatusCode: 404}), scheduler.ErrorUnavailable, 0},
		{"non_transport", errors.New("other"), scheduler.ErrorNone, 0},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := ClassifyError(tc.err)
			if got.Kind != tc.wantKind || got.RetryAfter != tc.wantRetryAfter {
				t.Fatalf("ClassifyError(%v) = %+v, want {%q, %v}", tc.err, got, tc.wantKind, tc.wantRetryAfter)
			}
		})
	}
}

func TestTransportAdapterBudgetAndMetrics(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)
	store, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	budget, err := NewBudgetFromConfig(
		config.SchedulerConfig{
			RequestsPerSecond:         5,
			OrganizationRunsPerMinute: 2,
		},
		WithBudgetClock(clk),
		WithRequestRecorder(store),
		WithExtraOverrides(scheduler.BudgetOverride{
			Name:     "audit",
			Source:   SourceAudit,
			Scope:    scheduler.BucketScopeOrganization,
			Limit:    scheduler.RateLimit{Limit: 1, Window: time.Second},
			Isolated: true,
		}),
	)
	if err != nil {
		t.Fatalf("NewBudgetFromConfig: %v", err)
	}

	adapter := NewTransportAdapter(budget, WithOrganizationIDs(map[string]string{
		"example-org": "org-example-01",
		"sandbox-org": "org-sandbox-02",
	}))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Acquire 2 runs requests for example-org (saturates the 2/min org runs bucket).
	for i := range 2 {
		if err := adapter.Acquire(ctx, transport.RequestMeta{
			Organization:  "example-org",
			Principal:     "shared-reader",
			AuthScope:     transport.AuthScopeAPI,
			RouteTemplate: RouteOrganizationRuns,
			Attempt:       1,
			Page:          i + 1,
		}); err != nil {
			t.Fatalf("Acquire %d: %v", i, err)
		}
	}

	// 3rd runs request for example-org must wait until t+60s.
	run3Done := make(chan time.Time, 1)
	go func() {
		if err := adapter.Acquire(ctx, transport.RequestMeta{
			Organization:  "example-org",
			Principal:     "shared-reader",
			AuthScope:     transport.AuthScopeAPI,
			RouteTemplate: RouteOrganizationRuns,
		}); err == nil {
			run3Done <- clk.Now()
		}
	}()
	if err := clk.WaitForWaiters(ctx, 1); err != nil {
		t.Fatalf("WaitForWaiters: %v", err)
	}

	// Observe a 429 on example-org API -> pauses shared-reader for 4s.
	adapter.ObserveRequest(ctx, transport.RequestEvent{
		Organization:  "example-org",
		Principal:     "shared-reader",
		AuthScope:     transport.AuthScopeAPI,
		RouteTemplate: "organizations_workspaces",
		StatusClass:   "429",
		StatusCode:    http.StatusTooManyRequests,
		ErrorClass:    transport.ClassRateLimited,
		RetryAfter:    4 * time.Second,
		Method:        http.MethodGet,
		ServerAddress: "api.example",
		ServerPort:    "443",
		Duration:      2 * time.Second,
	})

	// sandbox-org sharing shared-reader must pause for 4s.
	sandboxDone := make(chan time.Time, 1)
	go func() {
		if err := adapter.Acquire(ctx, transport.RequestMeta{
			Organization:  "sandbox-org",
			Principal:     "shared-reader",
			AuthScope:     transport.AuthScopeAPI,
			RouteTemplate: "organizations_workspaces",
		}); err == nil {
			sandboxDone <- clk.Now()
		}
	}()
	if err := clk.WaitForWaiters(ctx, 2); err != nil {
		t.Fatalf("WaitForWaiters(2): %v", err)
	}

	clk.Advance(4 * time.Second)
	select {
	case ts := <-sandboxDone:
		if !ts.Equal(start.Add(4 * time.Second)) {
			t.Fatalf("sandbox unblocked at %v, want %v", ts, start.Add(4*time.Second))
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for sandbox-org after Retry-After")
	}

	// Complete the 1-minute window for run3.
	clk.Advance(56 * time.Second)
	select {
	case ts := <-run3Done:
		if !ts.Equal(start.Add(time.Minute)) {
			t.Fatalf("run3 unblocked at %v, want %v", ts, start.Add(time.Minute))
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for run3 after 1m")
	}

	// The attempt is recorded once, under the mapped organisation ID.
	rv := store.Read()
	if len(rv.Histograms) != 1 {
		t.Fatalf("got %d request series, want 1", len(rv.Histograms))
	}
	obs := rv.Histograms[0].Observation
	if obs.Instrument != telemetry.MetricRequestDuration || obs.OrganizationID != "org-example-01" ||
		obs.Histogram.Count != 1 || obs.Histogram.Sum != 2 {
		t.Fatalf("unexpected request series: %+v", obs)
	}
	want := []telemetry.Attribute{
		{Key: "error.type", Value: "429"},
		{Key: "http.request.method", Value: "GET"},
		{Key: "http.response.status_code", Value: "429"},
		{Key: "route_template", Value: "organizations_workspaces"},
		{Key: "server.address", Value: "api.example"},
		{Key: "server.port", Value: "443"},
	}
	if !slices.Equal(obs.Attributes, want) {
		t.Fatalf("request attributes = %+v, want %+v", obs.Attributes, want)
	}
}

// The HTTP metric conventions want the status code as error.type for an error
// response, a failure class when a request failed without one, and no error.type
// on success.
func TestRequestErrorType(t *testing.T) {
	for _, tc := range []struct {
		name  string
		event transport.RequestEvent
		want  string
	}{
		{"success", transport.RequestEvent{StatusCode: 200}, ""},
		{"not found", transport.RequestEvent{StatusCode: 404, ErrorClass: transport.ClassAbsent}, "404"},
		{"unregistered code", transport.RequestEvent{StatusCode: 599, ErrorClass: transport.ClassTransient}, "500"},
		{"no response", transport.RequestEvent{ErrorClass: transport.ClassTransient}, "transient"},
		{"unreadable body", transport.RequestEvent{StatusCode: 200, ErrorClass: transport.ClassMalformed}, "malformed"},
	} {
		if got := requestErrorType(tc.event); got != tc.want {
			t.Errorf("%s: error type = %q, want %q", tc.name, got, tc.want)
		}
	}
}

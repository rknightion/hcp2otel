package schedule

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

func TestRetryAfterKeptWhen429BodyIsUnusable(t *testing.T) {
	for name, tc := range map[string]struct {
		contentLength string
		body          string
	}{
		// The server promises more bytes than it sends, so the read fails.
		"unreadable": {contentLength: "100", body: "{"},
		"oversized":  {body: strings.Repeat("a", 128)},
	} {
		t.Run(name, func(t *testing.T) {
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if tc.contentLength != "" {
					w.Header().Set("Content-Length", tc.contentLength)
				}
				w.Header().Set("Retry-After", "4")
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer ts.Close()

			start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
			clk := scheduler.NewFakeClock(start)
			budget, err := NewBudgetFromConfig(config.SchedulerConfig{RequestsPerSecond: 5}, WithBudgetClock(clk))
			if err != nil {
				t.Fatalf("NewBudgetFromConfig: %v", err)
			}
			adapter := NewTransportAdapter(budget)
			client, err := transport.NewClient(transport.ClientConfig{
				Origin:           ts.URL,
				Token:            config.NewSecret("synthetic-token"),
				MaxResponseBytes: 64,
				Retry:            transport.RetryPolicy{MaxAttempts: 1},
				Clock:            clk,
				BudgetHook:       adapter,
				Observer:         adapter,
			})
			if err != nil {
				t.Fatalf("NewClient: %v", err)
			}
			_, err = client.GetJSONAPIPage(context.Background(), "/api/v2/organizations/example-org/workspaces")
			if err == nil {
				t.Fatal("expected the 429 to fail the read")
			}
			if got := ClassifyError(err); got.Kind != scheduler.ErrorRateLimited || got.RetryAfter != 4*time.Second {
				t.Errorf("scheduler sees {%q, %v}, want {%q, 4s}", got.Kind, got.RetryAfter, scheduler.ErrorRateLimited)
			}

			buckets := budget.Stats().Buckets
			if len(buckets) == 0 {
				t.Fatal("no budget bucket recorded the request")
			}
			for _, b := range buckets {
				if got := b.BlockedUntil.Sub(start); got != 4*time.Second {
					t.Errorf("bucket %s paused for %v, want 4s", b.ID, got)
				}
			}
		})
	}
}

func TestUnusableBodyKeepsTheClassOfOtherStatuses(t *testing.T) {
	for name, tc := range map[string]struct {
		status        int
		contentLength string
		body          string
		want          scheduler.ErrorKind
	}{
		"200 unreadable": {status: http.StatusOK, contentLength: "100", body: "{", want: scheduler.ErrorTransient},
		"200 oversized":  {status: http.StatusOK, body: strings.Repeat("a", 128), want: scheduler.ErrorPermanent},
		"503 unreadable": {status: http.StatusServiceUnavailable, contentLength: "100", body: "{", want: scheduler.ErrorTransient},
		"503 oversized":  {status: http.StatusServiceUnavailable, body: strings.Repeat("a", 128), want: scheduler.ErrorPermanent},
	} {
		t.Run(name, func(t *testing.T) {
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if tc.contentLength != "" {
					w.Header().Set("Content-Length", tc.contentLength)
				}
				w.Header().Set("Content-Type", "application/vnd.api+json")
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer ts.Close()

			client, err := transport.NewClient(transport.ClientConfig{
				Origin:           ts.URL,
				Token:            config.NewSecret("synthetic-token"),
				MaxResponseBytes: 64,
				Retry:            transport.RetryPolicy{MaxAttempts: 1},
			})
			if err != nil {
				t.Fatalf("NewClient: %v", err)
			}
			_, err = client.GetJSONAPIPage(context.Background(), "/api/v2/organizations/example-org/workspaces")
			if got := ClassifyError(err).Kind; got != tc.want {
				t.Fatalf("scheduler sees %q for %v, want %q", got, err, tc.want)
			}
		})
	}
}

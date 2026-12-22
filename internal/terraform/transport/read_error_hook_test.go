package transport_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

func TestReadErrorHookSeesOnlyFinalFailures(t *testing.T) {
	for name, tc := range map[string]struct {
		failures int
		want     int
	}{
		"cleared by a retry": {failures: 1, want: 0},
		"never cleared":      {failures: 100, want: 1},
	} {
		t.Run(name, func(t *testing.T) {
			requests := 0
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				requests++
				if requests <= tc.failures {
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				w.Header().Set("Content-Type", "application/vnd.api+json")
				_, _ = w.Write([]byte(`{"data":{"id":"run-ex-01","type":"runs"}}`))
			}))
			defer ts.Close()

			var got []error
			clients, err := transport.NewOrgClients(config.OrganizationConfig{
				Name: "example-org", ID: "org-example-01", APIURL: ts.URL, Token: config.NewSecret("synthetic-token"),
			}, transport.OrgClientOptions{
				Sleep:         func(context.Context, time.Duration) error { return nil },
				ReadErrorHook: func(_ context.Context, err error) { got = append(got, err) },
			})
			if err != nil {
				t.Fatal(err)
			}
			_, err = clients.API.GetJSONAPIResource(context.Background(), "/api/v2/runs/run-ex-01")
			if (err != nil) != (tc.want == 1) || requests < 2 {
				t.Fatalf("err = %v after %d requests", err, requests)
			}
			if len(got) != tc.want {
				t.Fatalf("hook saw %v, want %d final failures", got, tc.want)
			}
		})
	}
}

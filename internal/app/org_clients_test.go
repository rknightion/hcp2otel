package app_test

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"

	"github.com/rknightion/hcp2otel/internal/app"
	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/fixture"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

func TestService_OrgClientsTracingParity(t *testing.T) {
	const (
		apiToken    = "CANARY_EXAMPLE_TOKEN_111"
		auditToken  = "synthetic-audit-token"
		nativeToken = "synthetic-native-token"
		orgID       = "org-example-01"
	)
	for name, traced := range map[string]bool{"untraced": false, "traced": true} {
		t.Run(name, func(t *testing.T) {
			upstream, ts, err := fixture.StartTestServer(fixture.Options{ValidTokens: []string{apiToken, auditToken}})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(ts.Close)
			native, nativeServer, err := fixture.StartTestServer(fixture.Options{ValidTokens: []string{nativeToken}})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(nativeServer.Close)
			native.AddFault(fixture.FaultRule{Kind: fixture.FaultServiceUnavailable})
			receiver := newLocalOTLPReceiver(t)

			cfg := makeTwoOrgConfig(t, t.TempDir(), ts.URL, ts.URL, receiver.URL(), true, false)
			cfg.OTLP.Traces.Enabled = &traced
			org := &cfg.Terraform.Organizations[0]
			org.Audit = config.OrganizationAuditConfig{Enabled: true, Token: config.NewSecret(auditToken)}
			org.NativeMetrics = config.OrganizationNativeMetricsConfig{
				Enabled: true, APIURL: nativeServer.URL, Token: config.NewSecret(nativeToken),
			}
			svc, err := app.New(cfg, app.WithAdminListen("127.0.0.1:0"),
				app.WithTransportRetry(transport.RetryPolicy{MaxAttempts: 1}))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := svc.Shutdown(context.Background()); err != nil {
					t.Error(err)
				}
			})

			// Use the clients given to collectors, without starting background polls.
			clients := svc.OrgClients()[org.EffectiveName()]
			if clients == nil || clients.API == nil || clients.Audit == nil || clients.NativeMetrics == nil {
				t.Fatal("missing client for an enabled scope")
			}
			ctx := t.Context()
			err = clients.API.IterateJSONAPI(ctx, "/api/v2/organizations/example-org/workspaces",
				func(*transport.JSONAPIPage) error { return nil }, transport.WithPage(1, 1), transport.WithMaxPages(1))
			checkOrgClientPageLimit(t, transport.AuthScopeAPI, err)
			err = clients.Audit.IterateAuditTrail(ctx, transport.AuditQuery{PageSize: 1},
				func(*transport.AuditTrailPage) error { return nil }, transport.WithMaxPages(1))
			checkOrgClientPageLimit(t, transport.AuthScopeAudit, err)
			_, err = clients.NativeMetrics.GetNativeMetrics(ctx, orgID)
			var failure *transport.Error
			if !errors.As(err, &failure) || failure.AuthScope != transport.AuthScopeNativeMetrics ||
				failure.Class != transport.ClassTransient || failure.StatusCode != http.StatusServiceUnavailable || failure.Attempts != 1 {
				t.Fatalf("native metrics error = %v, want scoped 503 after one attempt", err)
			}
			if upstream.Accounting().TokenCount("Bearer "+apiToken) != 1 ||
				upstream.Accounting().TokenCount("Bearer "+auditToken) != 1 ||
				native.Accounting().TokenCount("Bearer "+nativeToken) != 1 {
				t.Fatal("want exactly one request with each scoped bearer at its origin")
			}

			var observed uint64
			for _, point := range svc.SnapshotReader().Read().Histograms {
				obs := point.Observation
				if obs.Instrument == telemetry.MetricRequestDuration && obs.OrganizationID == orgID {
					observed += obs.Histogram.Count
				}
			}
			if observed != 3 {
				t.Errorf("request observer recorded %d attempts, want all three", observed)
			}

			if err := svc.OTLPPipeline().ForceFlush(ctx); err != nil {
				t.Fatal(err)
			}
			receiver.mu.Lock()
			defer receiver.mu.Unlock()
			spans := 0
			for _, req := range receiver.traceRequests {
				for _, res := range req.GetResourceSpans() {
					for _, scope := range res.GetScopeSpans() {
						spans += len(scope.GetSpans())
					}
				}
			}
			wantSpans := 0
			if traced {
				wantSpans = 3
			}
			if spans != wantSpans {
				t.Errorf("receiver got %d HTTP spans, want %d", spans, wantSpans)
			}
		})
	}
}

func checkOrgClientPageLimit(t *testing.T, scope transport.AuthScope, err error) {
	t.Helper()
	var failure *transport.Error
	if !errors.As(err, &failure) || failure.AuthScope != scope ||
		failure.Class != transport.ClassMalformed || !strings.Contains(failure.Message, "exceeded 1 page limit") {
		t.Fatalf("%s pagination error = %v, want a scoped one-page limit error", scope, err)
	}
}

package app_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha512"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"io"
	"log"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/app"
	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/proof"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/fixture"
	"github.com/rknightion/hcp2otel/internal/terraform/webhooks"
)

func signWebhookBody(secret string, body []byte) string {
	mac := hmac.New(sha512.New, []byte(secret))
	_, _ = mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}

func makeTestTLSConfigs(t *testing.T) (*tls.Config, *tls.Config) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "webhooks.example.invalid"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:              []string{"localhost"},
		IsCA:                  true,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatalf("create cert: %v", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		t.Fatalf("marshal key: %v", err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatalf("X509KeyPair: %v", err)
	}
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(certPEM)
	return &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{pair}},
		&tls.Config{MinVersion: tls.VersionTLS12, RootCAs: pool}
}

func reserveFreeLoopbackAddr(t *testing.T) string {
	t.Helper()
	ln, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen ephemeral: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func TestBuildCatalogue_IncludesWebhookInstruments(t *testing.T) {
	cat, err := app.BuildCatalogue()
	if err != nil {
		t.Fatalf("BuildCatalogue: %v", err)
	}
	for _, inst := range webhooks.ExtraInstruments() {
		if _, ok := cat.Lookup(inst.Name); !ok {
			t.Errorf("BuildCatalogue missing webhook instrument %q", inst.Name)
		}
		if _, ok := cat.Prometheus(inst.Name); !ok {
			t.Errorf("BuildCatalogue missing Prometheus translation for %q", inst.Name)
		}
	}
}

func TestService_WebhooksDisabledByDefault(t *testing.T) {
	_, ts, err := fixture.StartTestServer(fixture.Options{
		RequireAuth: true,
		ValidTokens: []string{"CANARY_EXAMPLE_TOKEN_111"},
	})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	t.Cleanup(ts.Close)

	unusedAddr := reserveFreeLoopbackAddr(t)
	otlpEnabled := false
	cfg := config.Config{
		Terraform: config.TerraformConfig{
			APIURL: ts.URL,
			Organizations: []config.OrganizationConfig{
				{
					Name:   "example-org",
					ID:     "org-ex-01",
					APIURL: ts.URL,
					Token:  config.NewSecret("CANARY_EXAMPLE_TOKEN_111"),
				},
			},
		},
		OTLP: config.OTLPConfig{Enabled: &otlpEnabled},
		Prometheus: config.PrometheusConfig{
			Enabled: true,
			Listen:  config.DefaultPrometheusListen,
			Path:    config.DefaultPrometheusPath,
		},
		Checkpoint: config.CheckpointConfig{Directory: t.TempDir()},
		Admin:      config.AdminConfig{Listen: config.DefaultAdminListen},
		Webhook:    config.WebhookConfig{Listen: unusedAddr},
	}

	svc, err := app.New(cfg,
		app.WithAdminListen("127.0.0.1:0"),
		app.WithPrometheusListen("127.0.0.1:0"),
		app.WithSchedulerInitialJitter(scheduler.NoJitter),
	)
	if err != nil {
		t.Fatalf("app.New: %v", err)
	}
	if err := svc.Start(context.Background()); err != nil {
		t.Fatalf("svc.Start: %v", err)
	}
	t.Cleanup(func() { _ = svc.Shutdown(context.Background()) })

	// Webhook listener must NOT be bound when no organisation enables webhooks.
	conn, dialErr := net.DialTimeout("tcp", unusedAddr, 200*time.Millisecond)
	if dialErr == nil {
		_ = conn.Close()
		t.Fatalf("expected webhook listen address %q to remain unbound when webhooks are disabled", unusedAddr)
	}
}

func TestService_AutoWiresIsolatedWebhookIngress(t *testing.T) {
	_, ts, err := fixture.StartTestServer(fixture.Options{
		RequireAuth: true,
		ValidTokens: []string{"CANARY_EXAMPLE_TOKEN_111"},
	})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	t.Cleanup(ts.Close)

	const webhookSecret = "CANARY_APP_WIRE_SECRET_333"
	serverTLS, clientTLS := makeTestTLSConfigs(t)
	otlpRecv := newLocalOTLPReceiver(t)
	var diagnostics proof.SyncedBuffer
	logger := slog.New(slog.NewJSONHandler(&diagnostics, &slog.HandlerOptions{Level: slog.LevelDebug}))

	otlpEnabled, insecure := true, true
	invDisabled := false
	assessDisabled := false
	agentsDisabled := false
	cfg := config.Config{
		Terraform: config.TerraformConfig{
			APIURL: ts.URL,
			Organizations: []config.OrganizationConfig{
				{
					Name:   "example-org",
					ID:     "org-ex-01",
					APIURL: ts.URL,
					Token:  config.NewSecret("CANARY_EXAMPLE_TOKEN_111"),
					Collectors: config.OrganizationCollectorsConfig{
						Inventory:   &invDisabled,
						Assessments: &assessDisabled,
						Agents:      &agentsDisabled,
					},
					Webhook: config.OrganizationWebhookConfig{
						Enabled: true,
						Path:    "/webhooks/terraform/example-org",
						Secret:  config.NewSecret(webhookSecret),
					},
				},
			},
		},
		OTLP: config.OTLPConfig{
			Enabled:  &otlpEnabled,
			Endpoint: otlpRecv.URL(),
			Protocol: "http/protobuf",
			TLS:      config.OTLPTLSConfig{Insecure: &insecure},
		},
		Prometheus: config.PrometheusConfig{
			Enabled: true,
			Listen:  config.DefaultPrometheusListen,
			Path:    config.DefaultPrometheusPath,
		},
		Scheduler: config.SchedulerConfig{
			// Long polling interval so the initial run-ex-01 reconciliation
			// is visibly driven by the signed HTTPS webhook hint.
			RunsInterval: config.Duration(10 * time.Minute),
		},
		Checkpoint: config.CheckpointConfig{Directory: t.TempDir()},
		Admin:      config.AdminConfig{Listen: config.DefaultAdminListen},
		Webhook:    config.WebhookConfig{Listen: config.DefaultWebhookListen},
	}

	hook := app.NewWebhookHook(
		webhooks.WithListen("127.0.0.1:0"),
		webhooks.WithTLSConfig(serverTLS),
	)
	svc, err := app.New(cfg,
		app.WithAdminListen("127.0.0.1:0"),
		app.WithPrometheusListen("127.0.0.1:0"),
		app.WithSchedulerInitialJitter(5*time.Minute),
		app.WithLogger(logger),
		app.WithOutboxDrainInterval(50*time.Millisecond),
		app.WithWebhookHooks(hook),
	)
	if err != nil {
		t.Fatalf("app.New: %v", err)
	}
	if err := svc.Start(context.Background()); err != nil {
		t.Fatalf("svc.Start: %v", err)
	}
	t.Cleanup(func() { _ = svc.Shutdown(context.Background()) })

	if hook.Addr() == nil || hook.URL() == "" {
		t.Fatal("expected webhook hook to bind an isolated HTTPS listener")
	}
	if hook.Addr().String() == svc.AdminAddr().String() || hook.Addr().String() == svc.PrometheusAddr().String() {
		t.Fatalf("webhook listener %q must be isolated from admin %q and prometheus %q",
			hook.Addr(), svc.AdminAddr(), svc.PrometheusAddr())
	}

	httpsClient := &http.Client{
		Timeout:   5 * time.Second,
		Transport: &http.Transport{TLSClientConfig: clientTLS},
	}

	// Verify admin/metrics routes are NOT exposed on the webhook listener.
	for _, forbiddenPath := range []string{"/healthz", "/readyz", "/status", "/metrics"} {
		resp, err := httpsClient.Get(hook.URL() + forbiddenPath)
		if err != nil {
			t.Fatalf("GET %s on webhook listener: %v", forbiddenPath, err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode == http.StatusOK {
			t.Fatalf("webhook listener unexpectedly served %s with 200 OK", forbiddenPath)
		}
	}

	// Verify webhook path is NOT exposed on admin or Prometheus listeners.
	adminPost, err := http.Post(svc.AdminURL()+"/webhooks/terraform/example-org", "application/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatalf("POST webhook path on admin listener: %v", err)
	}
	_, _ = io.Copy(io.Discard, adminPost.Body)
	_ = adminPost.Body.Close()
	if adminPost.StatusCode != http.StatusNotFound && adminPost.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("admin listener served webhook path with status %d, want 404 or 405", adminPost.StatusCode)
	}

	// Send real signed HTTPS verification request.
	verifyBody, err := fixture.LoadWebhookFixture("verification")
	if err != nil {
		t.Fatalf("LoadWebhookFixture(verification): %v", err)
	}
	vReq, _ := http.NewRequest(http.MethodPost, hook.URL()+"/webhooks/terraform/example-org", bytes.NewReader(verifyBody))
	vReq.Header.Set("Content-Type", "application/json")
	vReq.Header.Set(webhooks.SignatureHeader, signWebhookBody(webhookSecret, verifyBody))
	vResp, err := httpsClient.Do(vReq)
	if err != nil {
		t.Fatalf("POST verification: %v", err)
	}
	_, _ = io.Copy(io.Discard, vResp.Body)
	_ = vResp.Body.Close()
	if vResp.StatusCode != http.StatusOK {
		t.Fatalf("verification status = %d, want 200", vResp.StatusCode)
	}

	// Send real signed HTTPS run_applied notification -> triggers ReconcileRun and updates Prometheus /metrics!
	runBody, err := fixture.LoadWebhookFixture("run_applied")
	if err != nil {
		t.Fatalf("LoadWebhookFixture(run_applied): %v", err)
	}
	rReq, _ := http.NewRequest(http.MethodPost, hook.URL()+"/webhooks/terraform/example-org", bytes.NewReader(runBody))
	rReq.Header.Set("Content-Type", "application/json")
	rReq.Header.Set(webhooks.SignatureHeader, signWebhookBody(webhookSecret, runBody))
	rResp, err := httpsClient.Do(rReq)
	if err != nil {
		t.Fatalf("POST run_applied: %v", err)
	}
	_, _ = io.Copy(io.Discard, rResp.Body)
	_ = rResp.Body.Close()
	if rResp.StatusCode != http.StatusAccepted {
		t.Fatalf("run_applied status = %d, want 202", rResp.StatusCode)
	}

	// Poll Prometheus /metrics until the webhook-triggered ReconcileRun publishes
	// hcp_terraform_run_completed_total and hcp2otel_webhook_* counters.
	waitUntil(t, 5*time.Second, "Prometheus exposes webhook and reconciled run metrics", func() bool {
		st, body := httpGetBytes(t, svc.PrometheusURL())
		if st != http.StatusOK {
			return false
		}
		text := string(body)
		return strings.Contains(text, "hcp2otel_webhook_delivery_count_total") &&
			strings.Contains(text, "hcp2otel_webhook_reconcile_count_total") &&
			strings.Contains(text, `hcp_terraform_run_completed_total`) &&
			strings.Contains(text, `outcome="applied"`)
	})

	// Daemon diagnostics do not change the run event sent to OTLP.
	waitUntil(t, 5*time.Second, "webhook run transition exported to OTLP", func() bool {
		for _, record := range otlpRecv.allLogs() {
			if record.GetEventName() != "hcp.terraform.run.transition" || otlpAttr(record.Attributes, telemetry.AttrRunID) != "run-ex-01" {
				continue
			}
			if record.GetBody().GetStringValue() != "terraform run transition: applied" || record.GetSeverityText() != "INFO" ||
				otlpAttr(record.Attributes, telemetry.AttrOrganizationID) != "org-ex-01" ||
				otlpAttr(record.Attributes, telemetry.AttrOutcome) != "applied" || otlpAttr(record.Attributes, "event.id") == "" {
				t.Fatalf("unexpected OTLP run transition: %v", record)
			}
			return true
		}
		return false
	})

	// Confirm secret never leaks onto Prometheus metrics or admin /status.
	_, promBody := httpGetBytes(t, svc.PrometheusURL())
	_, statusBody := httpGetBytes(t, svc.AdminURL()+"/status")
	if strings.Contains(string(promBody), webhookSecret) || strings.Contains(string(statusBody), webhookSecret) {
		t.Fatal("webhook secret leaked into Prometheus metrics or admin status")
	}

	// Also prove automatic attachment when app.New(cfg) is called with NO explicit WithWebhookHooks!
	autoAddr := reserveFreeLoopbackAddr(t)
	autoCfg := cfg
	// app.New applies defaults in place, while the first service still reads its organisations.
	autoCfg.Terraform.Organizations = slices.Clone(cfg.Terraform.Organizations)
	disabled := false
	autoCfg.OTLP = config.OTLPConfig{Enabled: &disabled}
	autoCfg.Checkpoint = config.CheckpointConfig{Directory: t.TempDir()}
	autoCfg.Webhook = config.WebhookConfig{Listen: autoAddr}

	autoSvc, err := app.New(autoCfg,
		app.WithAdminListen("127.0.0.1:0"),
		app.WithPrometheusListen("127.0.0.1:0"),
		app.WithSchedulerInitialJitter(5*time.Minute),
	)
	if err != nil {
		t.Fatalf("app.New(auto): %v", err)
	}
	if err := autoSvc.Start(context.Background()); err != nil {
		t.Fatalf("autoSvc.Start: %v", err)
	}
	t.Cleanup(func() { _ = autoSvc.Shutdown(context.Background()) })

	autoReq, _ := http.NewRequest(http.MethodPost, "http://"+autoAddr+"/webhooks/terraform/example-org", bytes.NewReader(verifyBody))
	autoReq.Header.Set("Content-Type", "application/json")
	autoReq.Header.Set(webhooks.SignatureHeader, signWebhookBody(webhookSecret, verifyBody))
	autoResp, err := http.DefaultClient.Do(autoReq)
	if err != nil {
		t.Fatalf("POST auto-wired webhook listener: %v", err)
	}
	_, _ = io.ReadAll(autoResp.Body)
	_ = autoResp.Body.Close()
	if autoResp.StatusCode != http.StatusOK {
		t.Fatalf("auto-wired verification status = %d, want 200", autoResp.StatusCode)
	}

	if err := autoSvc.Shutdown(context.Background()); err != nil {
		t.Fatalf("autoSvc.Shutdown: %v", err)
	}
	t.Run("daemon_logger", func(t *testing.T) {
		triggerWebhookTLSDiagnostic(t, hook.Addr())
		waitUntil(t, 2*time.Second, "JSON DEBUG webhook ingress diagnostic", func() bool {
			for line := range strings.Lines(diagnostics.String()) {
				var record struct{ Level, Msg string }
				if err := json.Unmarshal([]byte(line), &record); err != nil {
					t.Fatalf("parse JSON daemon diagnostic: %v", err)
				}
				if record.Level == "DEBUG" && record.Msg == "webhook http server diagnostic" {
					return true
				}
			}
			return false
		})
	})
	if err := svc.Shutdown(context.Background()); err != nil {
		t.Fatalf("svc.Shutdown: %v", err)
	}

	t.Run("standalone_default_logger", func(t *testing.T) {
		var diagnostics proof.SyncedBuffer
		previous, output, flags := slog.Default(), log.Writer(), log.Flags()
		t.Cleanup(func() {
			slog.SetDefault(previous)
			log.SetOutput(output)
			log.SetFlags(flags)
		})
		slog.SetDefault(slog.New(slog.NewTextHandler(&diagnostics, &slog.HandlerOptions{Level: slog.LevelDebug})))
		srv, err := webhooks.NewServer(webhooks.ServerConfig{
			Listen:    "127.0.0.1:0",
			TLSConfig: serverTLS,
			Sources: []webhooks.SourceConfig{{
				Organization: "example-org",
				Path:         "/webhook",
				Secret:       config.NewSecret(webhookSecret),
			}},
		}, webhooks.ReconcilerFunc(func(context.Context, webhooks.Hint) error { return nil }))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = srv.Shutdown(context.Background()) })
		if err := srv.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		triggerWebhookTLSDiagnostic(t, srv.Addr())
		waitUntil(t, 2*time.Second, "standalone text DEBUG webhook ingress diagnostic", func() bool {
			return strings.Contains(diagnostics.String(), `level=DEBUG msg="webhook http server diagnostic"`)
		})
	})
}

func triggerWebhookTLSDiagnostic(t *testing.T, addr net.Addr) {
	t.Helper()
	// A plain HTTP request to the local TLS listener exercises net/http's diagnostic path.
	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get("http://" + addr.String())
	if err != nil {
		t.Fatalf("request to TLS listener: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("plain HTTP on TLS listener returned %d, want 400", resp.StatusCode)
	}
}

func TestService_AssessmentWebhookPrioritizesNotifiedAssessment(t *testing.T) {
	fixtureSrv, ts, err := fixture.StartTestServer(fixture.Options{
		RequireAuth: true,
		ValidTokens: []string{"CANARY_EXAMPLE_TOKEN_111"},
	})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	t.Cleanup(ts.Close)

	const webhookSecret = "CANARY_ASSESSMENT_WEBHOOK_SECRET_444"
	serverTLS, clientTLS := makeTestTLSConfigs(t)

	otlpEnabled := false
	runsDisabled := false
	agentsDisabled := false
	cfg := config.Config{
		Terraform: config.TerraformConfig{
			APIURL: ts.URL,
			Organizations: []config.OrganizationConfig{
				{
					Name:   "example-org",
					Alias:  "example-eu",
					ID:     "org-example-01",
					APIURL: ts.URL,
					Token:  config.NewSecret("CANARY_EXAMPLE_TOKEN_111"),
					Collectors: config.OrganizationCollectorsConfig{
						Runs:   &runsDisabled,
						Agents: &agentsDisabled,
					},
					Webhook: config.OrganizationWebhookConfig{
						Enabled: true,
						Path:    "/webhooks/terraform/example-eu",
						Secret:  config.NewSecret(webhookSecret),
					},
				},
			},
		},
		OTLP: config.OTLPConfig{Enabled: &otlpEnabled},
		Prometheus: config.PrometheusConfig{
			Enabled: true,
			Listen:  config.DefaultPrometheusListen,
			Path:    config.DefaultPrometheusPath,
		},
		Scheduler: config.SchedulerConfig{
			InventoryInterval:   config.Duration(10 * time.Minute),
			AssessmentsInterval: config.Duration(10 * time.Minute),
		},
		Checkpoint: config.CheckpointConfig{Directory: t.TempDir()},
		Admin:      config.AdminConfig{Listen: config.DefaultAdminListen},
		Webhook:    config.WebhookConfig{Listen: config.DefaultWebhookListen},
	}

	hook := app.NewWebhookHook(
		webhooks.WithListen("127.0.0.1:0"),
		webhooks.WithTLSConfig(serverTLS),
	)
	svc, err := app.New(cfg,
		app.WithAdminListen("127.0.0.1:0"),
		app.WithPrometheusListen("127.0.0.1:0"),
		app.WithSchedulerInitialJitter(scheduler.NoJitter),
		app.WithWebhookHooks(hook),
	)
	if err != nil {
		t.Fatalf("app.New: %v", err)
	}
	if _, err := svc.InventoryCollector().Collect(
		context.Background(),
		cfg.Terraform.Organizations[0],
		svc.OrgClients()["example-eu"].API,
	); err != nil {
		t.Fatalf("seed inventory: %v", err)
	}
	if err := svc.Start(context.Background()); err != nil {
		t.Fatalf("svc.Start: %v", err)
	}
	t.Cleanup(func() { _ = svc.Shutdown(context.Background()) })

	// Wait for initial inventory and initial assessments tick to finish so the
	// assessments job is idle and waiting for its next 10m scheduled interval.
	waitUntil(t, 5*time.Second, "initial inventory and assessments ticks complete", func() bool {
		if _, ok := svc.InventoryCollector().Snapshot("example-eu"); !ok {
			return false
		}
		for _, job := range svc.Scheduler().Stats().Jobs {
			if job.Partition.Collector == "assessments" && job.TotalSuccesses >= 1 && job.State == scheduler.JobStateIdle {
				return true
			}
		}
		return false
	})

	// Confirm the direct assessment-result endpoint has not been fetched yet.
	hasDirectAssessmentFetch := func() bool {
		for _, rec := range fixtureSrv.Accounting().Snapshot().History {
			if rec.Method == http.MethodGet && rec.Path == "/api/v2/assessment-results/asmt-ex-01" {
				return true
			}
		}
		return false
	}
	if hasDirectAssessmentFetch() {
		t.Fatal("unexpected direct /api/v2/assessment-results/asmt-ex-01 fetch before webhook hint")
	}

	// Send a signed HTTPS v2 assessment:drifted webhook with workspace_id + details.id.
	asmtBody := []byte(`{"payload_version":"2","trigger":"assessment:drifted","workspace_id":"ws-ex-01","organizational_name":"example-org","details":{"id":"asmt-ex-01","created_at":"2026-12-12T12:05:00Z"}}`)
	httpsClient := &http.Client{
		Timeout:   5 * time.Second,
		Transport: &http.Transport{TLSClientConfig: clientTLS},
	}
	req, err := http.NewRequest(http.MethodPost, hook.URL()+"/webhooks/terraform/example-eu", bytes.NewReader(asmtBody))
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(webhooks.SignatureHeader, signWebhookBody(webhookSecret, asmtBody))
	resp, err := httpsClient.Do(req)
	if err != nil {
		t.Fatalf("POST assessment webhook: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("assessment webhook status = %d, want 202", resp.StatusCode)
	}

	// Wait for the triggered assessments tick to complete, then assert it
	// directly fetched /api/v2/assessment-results/asmt-ex-01 via HintAssessment.
	waitUntil(t, 5*time.Second, "triggered assessments tick completes", func() bool {
		for _, job := range svc.Scheduler().Stats().Jobs {
			if job.Partition.Collector == "assessments" && job.TotalSuccesses >= 2 && job.State == scheduler.JobStateIdle {
				return true
			}
		}
		return false
	})
	if !hasDirectAssessmentFetch() {
		t.Fatal("triggered assessments tick did not directly fetch hinted /api/v2/assessment-results/asmt-ex-01")
	}
}

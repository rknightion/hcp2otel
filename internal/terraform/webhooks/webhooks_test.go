package webhooks_test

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
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/checkpoint"
	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/fixture"
	"github.com/rknightion/hcp2otel/internal/terraform/runs"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
	"github.com/rknightion/hcp2otel/internal/terraform/webhooks"
)

func signHMACSHA512(secret string, body []byte) string {
	mac := hmac.New(sha512.New, []byte(secret))
	_, _ = mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}

func generateTestTLS(t *testing.T) (serverTLS *tls.Config, clientTLS *tls.Config, certFile, keyFile string) {
	t.Helper()

	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate ECDSA key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "webhooks.example.invalid"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:              []string{"localhost", "webhooks.example.invalid"},
		IsCA:                  true,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatalf("create self-signed cert: %v", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		t.Fatalf("marshal private key: %v", err)
	}

	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})

	dir := t.TempDir()
	certFile = filepath.Join(dir, "server.crt")
	keyFile = filepath.Join(dir, "server.key")
	if err := os.WriteFile(certFile, certPEM, 0o600); err != nil {
		t.Fatalf("write cert: %v", err)
	}
	if err := os.WriteFile(keyFile, keyPEM, 0o600); err != nil {
		t.Fatalf("write key: %v", err)
	}

	tlsCert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatalf("load keypair: %v", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(certPEM) {
		t.Fatal("append cert to pool failed")
	}

	serverTLS = &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{tlsCert},
	}
	clientTLS = &tls.Config{
		MinVersion: tls.VersionTLS12,
		RootCAs:    pool,
	}
	return serverTLS, clientTLS, certFile, keyFile
}

func newHTTPSClient(clientTLS *tls.Config) *http.Client {
	return &http.Client{
		Timeout: 10 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig: clientTLS,
		},
	}
}

func postSigned(t *testing.T, client *http.Client, targetURL string, body []byte, sig string) (int, string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, targetURL, bytes.NewReader(body))
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if sig != "" {
		req.Header.Set(webhooks.SignatureHeader, sig)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("POST %s: %v", targetURL, err)
	}
	defer func() { _ = resp.Body.Close() }()
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response body: %v", err)
	}
	return resp.StatusCode, string(respBody)
}

func waitUntil(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func newWebhookSnapshotStore(t *testing.T, clk func() time.Time) (*snapshot.Store, *telemetry.Catalogue) {
	t.Helper()
	cat, err := webhooks.ExtendCatalogue(nil)
	if err != nil {
		t.Fatalf("ExtendCatalogue: %v", err)
	}
	store, err := snapshot.NewStore(
		snapshot.WithCatalogue(cat),
		snapshot.WithClock(clk),
	)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	return store, cat
}

func counterSum(view *snapshot.ReadView, instrument string, matchAttrs map[string]string) float64 {
	var total float64
	for _, cp := range view.Counters {
		if cp.Observation.Instrument != instrument {
			continue
		}
		matched := true
		for k, want := range matchAttrs {
			found := false
			for _, a := range cp.Observation.Attributes {
				if a.Key == k && a.Value == want {
					found = true
					break
				}
			}
			if !found {
				matched = false
				break
			}
		}
		if matched {
			total += cp.Observation.Value
		}
	}
	return total
}

func TestExtraInstruments_ValidCatalogueAndPrometheus(t *testing.T) {
	cat, err := webhooks.ExtendCatalogue(nil)
	if err != nil {
		t.Fatalf("ExtendCatalogue: %v", err)
	}
	for _, inst := range webhooks.ExtraInstruments() {
		if _, ok := cat.Lookup(inst.Name); !ok {
			t.Fatalf("missing instrument %q in catalogue", inst.Name)
		}
		if _, ok := cat.Prometheus(inst.Name); !ok {
			t.Fatalf("missing Prometheus translation for %q", inst.Name)
		}
		if inst.Collector != webhooks.CollectorName {
			t.Errorf("instrument %q collector = %q, want %q", inst.Name, inst.Collector, webhooks.CollectorName)
		}
	}
}

func TestTLSMinVersionAndVerificationRequests(t *testing.T) {
	_, clientTLS, certFile, keyFile := generateTestTLS(t)
	store, cat := newWebhookSnapshotStore(t, time.Now)

	var reconcileCalls atomic.Int32
	secret := "CANARY_VERIFY_SECRET_001"

	srv, err := webhooks.NewServer(webhooks.ServerConfig{
		Listen: "127.0.0.1:0",
		Sources: []webhooks.SourceConfig{
			{
				SourceID:         "example-org",
				Organization:     "example-org",
				OrganizationName: "example-org",
				OrganizationID:   "org-ex-01",
				Path:             "/webhooks/terraform/example-org",
				Secret:           config.NewSecret(secret),
			},
		},
		Writer:    store,
		Catalogue: cat,
	}, webhooks.ReconcilerFunc(func(_ context.Context, _ webhooks.Hint) error {
		reconcileCalls.Add(1)
		return nil
	}), webhooks.WithTLSFiles(certFile, keyFile))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if srv.Scheme() != "https" {
		t.Fatalf("Scheme = %q, want https", srv.Scheme())
	}
	if err := srv.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.Shutdown(ctx); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
	})

	// Verify TLS < 1.2 is rejected.
	oldTLSClient := &http.Client{
		Timeout: 3 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{
				RootCAs:    clientTLS.RootCAs,
				MaxVersion: tls.VersionTLS11, //nolint:gosec // intentionally testing rejection of deprecated TLS 1.1
			},
		},
	}
	if _, err := oldTLSClient.Post(srv.URL()+"/webhooks/terraform/example-org", "application/json", strings.NewReader(`{}`)); err == nil {
		t.Fatal("expected TLS 1.1 handshake to be rejected by TLS 1.2+ server")
	}

	client := newHTTPSClient(clientTLS)
	verifyBody, err := fixture.LoadWebhookFixture("verification")
	if err != nil {
		t.Fatalf("LoadWebhookFixture(verification): %v", err)
	}
	endpoint := srv.URL() + "/webhooks/terraform/example-org"

	// 1. Missing signature on verification payload -> 401.
	status, respBody := postSigned(t, client, endpoint, verifyBody, "")
	if status != http.StatusUnauthorized {
		t.Fatalf("unsigned verification status = %d, want 401 (body=%q)", status, respBody)
	}

	// 2. Invalid signature on verification payload -> 401.
	status, respBody = postSigned(t, client, endpoint, verifyBody, signHMACSHA512("wrong-secret", verifyBody))
	if status != http.StatusUnauthorized {
		t.Fatalf("bad-sig verification status = %d, want 401 (body=%q)", status, respBody)
	}

	// 3. Valid signature on verification payload -> 200 OK, zero reconciliations.
	status, respBody = postSigned(t, client, endpoint, verifyBody, signHMACSHA512(secret, verifyBody))
	if status != http.StatusOK || !strings.Contains(respBody, `"verified"`) {
		t.Fatalf("valid verification = (%d, %q), want (200, verified)", status, respBody)
	}

	if got := reconcileCalls.Load(); got != 0 {
		t.Fatalf("reconcileCalls = %d after verification requests, want 0", got)
	}

	view := store.Read()
	if got := counterSum(view, webhooks.MetricWebhookDeliveryCount, map[string]string{
		telemetry.AttrOutcome: webhooks.OutcomeVerified,
		telemetry.AttrReason:  webhooks.ReasonVerification,
	}); got != 1 {
		t.Fatalf("verified counter = %v, want 1", got)
	}
	if got := counterSum(view, webhooks.MetricWebhookDeliveryCount, map[string]string{
		telemetry.AttrOutcome: webhooks.OutcomeRejected,
		telemetry.AttrReason:  webhooks.ReasonMissingSignature,
	}); got != 1 {
		t.Fatalf("missing_signature counter = %v, want 1", got)
	}
	if got := counterSum(view, webhooks.MetricWebhookDeliveryCount, map[string]string{
		telemetry.AttrOutcome: webhooks.OutcomeRejected,
		telemetry.AttrReason:  webhooks.ReasonInvalidSignature,
	}); got != 1 {
		t.Fatalf("invalid_signature counter = %v, want 1", got)
	}
}

func TestPerSourceSecretIsolationAndMethodPathChecks(t *testing.T) {
	serverTLS, clientTLS, _, _ := generateTestTLS(t)
	store, cat := newWebhookSnapshotStore(t, time.Now)

	const (
		secretA = "CANARY_SOURCE_A_SECRET_111"
		secretB = "CANARY_SOURCE_B_SECRET_222"
	)

	var (
		mu       sync.Mutex
		received []webhooks.Hint
	)
	srv, err := webhooks.NewServer(webhooks.ServerConfig{
		Listen:    "127.0.0.1:0",
		TLSConfig: serverTLS,
		Sources: []webhooks.SourceConfig{
			{
				SourceID:         "org-a",
				Organization:     "example-org",
				OrganizationName: "example-org",
				OrganizationID:   "org-ex-01",
				Path:             "/webhooks/terraform/org-a",
				Secret:           config.NewSecret(secretA),
			},
			{
				SourceID:         "org-b",
				Organization:     "sandbox-org",
				OrganizationName: "sandbox-org",
				OrganizationID:   "org-sb-02",
				Path:             "/webhooks/terraform/org-b",
				Secret:           config.NewSecret(secretB),
			},
		},
		Writer:    store,
		Catalogue: cat,
	}, webhooks.ReconcilerFunc(func(_ context.Context, h webhooks.Hint) error {
		mu.Lock()
		received = append(received, h)
		mu.Unlock()
		return nil
	}))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if err := srv.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = srv.Shutdown(context.Background()) })

	client := newHTTPSClient(clientTLS)
	bodyA := []byte(`{"payload_version":1,"run_id":"run-a-01","workspace_id":"ws-a-01","organization_name":"example-org","notifications":[{"trigger":"run:completed","run_status":"applied","run_updated_at":"2026-12-12T11:30:00Z"}]}`)
	bodyB := []byte(`{"payload_version":1,"run_id":"run-b-01","workspace_id":"ws-b-01","organization_name":"sandbox-org","notifications":[{"trigger":"run:completed","run_status":"applied","run_updated_at":"2026-12-12T11:30:00Z"}]}`)

	// Cross-source secret must fail with 401!
	if status, _ := postSigned(t, client, srv.URL()+"/webhooks/terraform/org-b", bodyB, signHMACSHA512(secretA, bodyB)); status != http.StatusUnauthorized {
		t.Fatalf("secretA on org-b status = %d, want 401", status)
	}
	if status, _ := postSigned(t, client, srv.URL()+"/webhooks/terraform/org-a", bodyA, signHMACSHA512(secretB, bodyA)); status != http.StatusUnauthorized {
		t.Fatalf("secretB on org-a status = %d, want 401", status)
	}

	// Non-hex, short, and duplicate signature headers -> 401.
	if status, _ := postSigned(t, client, srv.URL()+"/webhooks/terraform/org-a", bodyA, "not-hex-at-all"); status != http.StatusUnauthorized {
		t.Fatalf("non-hex sig status = %d, want 401", status)
	}
	if status, _ := postSigned(t, client, srv.URL()+"/webhooks/terraform/org-a", bodyA, strings.Repeat("ab", 32)); status != http.StatusUnauthorized {
		t.Fatalf("short sig status = %d, want 401", status)
	}
	dupReq, _ := http.NewRequest(http.MethodPost, srv.URL()+"/webhooks/terraform/org-a", bytes.NewReader(bodyA))
	dupReq.Header.Add(webhooks.SignatureHeader, signHMACSHA512(secretA, bodyA))
	dupReq.Header.Add(webhooks.SignatureHeader, signHMACSHA512(secretA, bodyA))
	dupResp, err := client.Do(dupReq)
	if err != nil {
		t.Fatalf("dup header POST: %v", err)
	}
	_, _ = io.Copy(io.Discard, dupResp.Body)
	_ = dupResp.Body.Close()
	if dupResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("duplicate signature header status = %d, want 401", dupResp.StatusCode)
	}

	// Cross-org organization_name signed with secretA -> 403 Forbidden.
	if status, _ := postSigned(t, client, srv.URL()+"/webhooks/terraform/org-a", bodyB, signHMACSHA512(secretA, bodyB)); status != http.StatusForbidden {
		t.Fatalf("org mismatch status = %d, want 403", status)
	}

	// Method check (GET -> 405) and unknown path (404).
	getResp, err := client.Get(srv.URL() + "/webhooks/terraform/org-a")
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	_, _ = io.Copy(io.Discard, getResp.Body)
	_ = getResp.Body.Close()
	if getResp.StatusCode != http.StatusMethodNotAllowed || getResp.Header.Get("Allow") != http.MethodPost {
		t.Fatalf("GET status=%d Allow=%q, want 405 POST", getResp.StatusCode, getResp.Header.Get("Allow"))
	}
	if status, _ := postSigned(t, client, srv.URL()+"/webhooks/terraform/unknown", bodyA, signHMACSHA512(secretA, bodyA)); status != http.StatusNotFound {
		t.Fatalf("unknown path status = %d, want 404", status)
	}

	// Malformed JSON and unsafe path-traversal run_id signed with valid secret -> 400.
	badJSON := []byte(`{"payload_version":1`)
	if status, _ := postSigned(t, client, srv.URL()+"/webhooks/terraform/org-a", badJSON, signHMACSHA512(secretA, badJSON)); status != http.StatusBadRequest {
		t.Fatalf("malformed json status = %d, want 400", status)
	}
	traversalBody := []byte(`{"payload_version":1,"run_id":"../admin","workspace_id":"ws-a-01","organization_name":"example-org","notifications":[{"trigger":"run:completed","run_status":"applied","run_updated_at":"2026-12-12T11:30:00Z"}]}`)
	if status, _ := postSigned(t, client, srv.URL()+"/webhooks/terraform/org-a", traversalBody, signHMACSHA512(secretA, traversalBody)); status != http.StatusBadRequest {
		t.Fatalf("path traversal run_id status = %d, want 400", status)
	}

	// Valid requests for both sources succeed independently.
	if status, _ := postSigned(t, client, srv.URL()+"/webhooks/terraform/org-a", bodyA, signHMACSHA512(secretA, bodyA)); status != http.StatusAccepted {
		t.Fatalf("valid org-a status = %d, want 202", status)
	}
	if status, _ := postSigned(t, client, srv.URL()+"/webhooks/terraform/org-b", bodyB, signHMACSHA512(secretB, bodyB)); status != http.StatusAccepted {
		t.Fatalf("valid org-b status = %d, want 202", status)
	}

	waitUntil(t, 3*time.Second, "two isolated hints reconciled", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(received) == 2
	})
}

func TestOversizedPayloadRejectedWithoutFullBuffering(t *testing.T) {
	serverTLS, clientTLS, _, _ := generateTestTLS(t)
	store, cat := newWebhookSnapshotStore(t, time.Now)

	const (
		secret   = "CANARY_OVERSIZE_SECRET"
		maxBytes = 2048
	)

	var reconcileCalls atomic.Int32
	srv, err := webhooks.NewServer(webhooks.ServerConfig{
		Listen:       "127.0.0.1:0",
		TLSConfig:    serverTLS,
		MaxBodyBytes: maxBytes,
		Sources: []webhooks.SourceConfig{
			{
				SourceID:         "example-org",
				Organization:     "example-org",
				OrganizationName: "example-org",
				OrganizationID:   "org-ex-01",
				Path:             "/webhooks/terraform/example-org",
				Secret:           config.NewSecret(secret),
			},
		},
		Writer:    store,
		Catalogue: cat,
	}, webhooks.ReconcilerFunc(func(_ context.Context, _ webhooks.Hint) error {
		reconcileCalls.Add(1)
		return nil
	}))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if err := srv.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = srv.Shutdown(context.Background()) })

	client := newHTTPSClient(clientTLS)
	endpoint := srv.URL() + "/webhooks/terraform/example-org"

	// 1. Declared oversized Content-Length -> immediate 413.
	bigBody := bytes.Repeat([]byte("a"), maxBytes+512)
	status, _ := postSigned(t, client, endpoint, bigBody, signHMACSHA512(secret, bigBody))
	if status != http.StatusRequestEntityTooLarge {
		t.Fatalf("declared oversized status = %d, want 413", status)
	}

	// 2. Streaming/chunked oversized body (ContentLength == -1) via httptest.NewTLSServer
	// proves the handler stops reading once MaxBytesReader trips. Count what the
	// handler reads: the client also counts what sits in the socket buffers, which
	// can be several MiB.
	var readBytes atomic.Int64
	ts := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Body = &countingBody{ReadCloser: r.Body, read: &readBytes}
		srv.Handler().ServeHTTP(w, r)
	}))
	t.Cleanup(ts.Close)

	const totalStream = 4 << 20 // 4 MiB
	streamReader := io.LimitReader(zeroReader{}, totalStream)

	req, err := http.NewRequest(http.MethodPost, ts.URL+"/webhooks/terraform/example-org", streamReader)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.ContentLength = -1 // force chunked transfer
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(webhooks.SignatureHeader, strings.Repeat("00", 64))

	resp, err := ts.Client().Do(req)
	if err != nil {
		t.Fatalf("streaming oversized POST: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("streaming oversized status = %d, want 413", resp.StatusCode)
	}
	if gotRead := readBytes.Load(); gotRead >= totalStream/4 {
		t.Fatalf("handler buffered too much of oversized stream: read %d bytes out of %d", gotRead, totalStream)
	}
	if reconcileCalls.Load() != 0 {
		t.Fatalf("reconcileCalls = %d, want 0", reconcileCalls.Load())
	}
	if got := counterSum(store.Read(), webhooks.MetricWebhookDeliveryCount, map[string]string{
		telemetry.AttrOutcome: webhooks.OutcomeRejected,
		telemetry.AttrReason:  webhooks.ReasonOversized,
	}); got != 2 {
		t.Fatalf("oversized counter = %v, want 2", got)
	}
}

type zeroReader struct{}

func (zeroReader) Read(p []byte) (int, error) {
	clear(p)
	return len(p), nil
}

type countingBody struct {
	io.ReadCloser
	read *atomic.Int64
}

func (b *countingBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	b.read.Add(int64(n))
	return n, err
}

func TestReplaySuppressionBoundedAndReorderedDeliveries(t *testing.T) {
	serverTLS, clientTLS, _, _ := generateTestTLS(t)

	var clockMu sync.Mutex
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	getNow := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		now = now.Add(d)
		clockMu.Unlock()
	}

	store, cat := newWebhookSnapshotStore(t, getNow)
	const secret = "CANARY_REPLAY_SECRET"

	var reconcileCalls atomic.Int32
	srv, err := webhooks.NewServer(webhooks.ServerConfig{
		Listen:             "127.0.0.1:0",
		TLSConfig:          serverTLS,
		MaxReplayEntries:   16,
		ReplayTTL:          10 * time.Minute,
		MaxTrackedEntities: 16,
		EntityTTL:          10 * time.Minute,
		Sources: []webhooks.SourceConfig{
			{
				SourceID:         "example-org",
				Organization:     "example-org",
				OrganizationName: "example-org",
				OrganizationID:   "org-ex-01",
				Path:             "/webhooks/terraform/example-org",
				Secret:           config.NewSecret(secret),
			},
		},
		Writer:    store,
		Catalogue: cat,
		Clock:     getNow,
	}, webhooks.ReconcilerFunc(func(_ context.Context, _ webhooks.Hint) error {
		reconcileCalls.Add(1)
		return nil
	}))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if err := srv.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = srv.Shutdown(context.Background()) })

	client := newHTTPSClient(clientTLS)
	endpoint := srv.URL() + "/webhooks/terraform/example-org"

	newerBody := []byte(`{"payload_version":1,"run_id":"run-ex-01","workspace_id":"ws-ex-01","organization_name":"example-org","notifications":[{"trigger":"run:completed","run_status":"applied","run_updated_at":"2026-12-12T11:30:00Z"}]}`)
	olderBody := []byte(`{"payload_version":1,"run_id":"run-ex-01","workspace_id":"ws-ex-01","organization_name":"example-org","notifications":[{"trigger":"run:planning","run_status":"planning","run_updated_at":"2026-12-12T11:25:00Z"}]}`)

	// 1. Fresh delivery accepted and reconciled.
	if status, _ := postSigned(t, client, endpoint, newerBody, signHMACSHA512(secret, newerBody)); status != http.StatusAccepted {
		t.Fatalf("first delivery status = %d, want 202", status)
	}
	waitUntil(t, 3*time.Second, "first reconcile", func() bool {
		return reconcileCalls.Load() == 1
	})

	// 2. Exact duplicate suppressed with 200 OK and zero additional reconcile.
	if status, body := postSigned(t, client, endpoint, newerBody, signHMACSHA512(secret, newerBody)); status != http.StatusOK || !strings.Contains(body, `"duplicate"`) {
		t.Fatalf("duplicate delivery = (%d, %q), want (200, duplicate)", status, body)
	}

	// 3. Reordered older delivery for same run suppressed with 200 OK ("stale").
	if status, body := postSigned(t, client, endpoint, olderBody, signHMACSHA512(secret, olderBody)); status != http.StatusOK || !strings.Contains(body, `"stale"`) {
		t.Fatalf("reordered delivery = (%d, %q), want (200, stale)", status, body)
	}
	if reconcileCalls.Load() != 1 {
		t.Fatalf("reconcileCalls = %d after duplicate and stale deliveries, want 1", reconcileCalls.Load())
	}

	// 4. Advance clock past TTL -> delivery allowed again.
	advance(11 * time.Minute)
	if status, _ := postSigned(t, client, endpoint, newerBody, signHMACSHA512(secret, newerBody)); status != http.StatusAccepted {
		t.Fatalf("post-TTL delivery status = %d, want 202", status)
	}
	waitUntil(t, 3*time.Second, "post-TTL reconcile", func() bool {
		return reconcileCalls.Load() == 2
	})

	// 5. Verify bounded replay cache cap under 40 distinct deliveries (cap is 16).
	for i := range 40 {
		payload := fmt.Appendf(nil,
			`{"payload_version":1,"run_id":"run-cap-%02d","workspace_id":"ws-ex-01","organization_name":"example-org","notifications":[{"trigger":"run:created","run_status":"pending","run_updated_at":"2026-12-12T12:00:%02dZ"}]}`,
			i, i%60,
		)
		if status, _ := postSigned(t, client, endpoint, payload, signHMACSHA512(secret, payload)); status != http.StatusAccepted {
			t.Fatalf("cap delivery %d status = %d, want 202", i, status)
		}
	}
	stats := srv.Stats()
	if stats.ReplayEntries > 16 || stats.TrackedEntities > 16 {
		t.Fatalf("bounded replay cache exceeded cap 16: %+v", stats)
	}
}

func TestBurstCoalescingAndQueueSaturation(t *testing.T) {
	serverTLS, clientTLS, _, _ := generateTestTLS(t)
	store, cat := newWebhookSnapshotStore(t, time.Now)
	const secret = "CANARY_BURST_SECRET"

	gate := make(chan struct{})
	firstStarted := make(chan struct{}, 1)
	var reconcileCalls atomic.Int32

	srv, err := webhooks.NewServer(webhooks.ServerConfig{
		Listen:       "127.0.0.1:0",
		TLSConfig:    serverTLS,
		MaxQueueSize: 4,
		Workers:      1,
		Sources: []webhooks.SourceConfig{
			{
				SourceID:         "example-org",
				Organization:     "example-org",
				OrganizationName: "example-org",
				OrganizationID:   "org-ex-01",
				Path:             "/webhooks/terraform/example-org",
				Secret:           config.NewSecret(secret),
			},
		},
		Writer:    store,
		Catalogue: cat,
	}, webhooks.ReconcilerFunc(func(ctx context.Context, _ webhooks.Hint) error {
		n := reconcileCalls.Add(1)
		if n == 1 {
			select {
			case firstStarted <- struct{}{}:
			default:
			}
			select {
			case <-gate:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if err := srv.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() {
		select {
		case <-gate:
		default:
			close(gate)
		}
		_ = srv.Shutdown(context.Background())
	})

	client := newHTTPSClient(clientTLS)
	endpoint := srv.URL() + "/webhooks/terraform/example-org"

	// Trigger first run-burst-01 delivery and wait until worker holds it in-flight.
	firstPayload := []byte(`{"payload_version":1,"run_id":"run-burst-01","workspace_id":"ws-ex-01","organization_name":"example-org","notifications":[{"trigger":"run:created","run_status":"pending","run_updated_at":"2026-12-12T12:00:00Z"}]}`)
	if status, _ := postSigned(t, client, endpoint, firstPayload, signHMACSHA512(secret, firstPayload)); status != http.StatusAccepted {
		t.Fatalf("first burst delivery status = %d, want 202", status)
	}
	select {
	case <-firstStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for first worker to start")
	}

	// Send 20 rapid newer transitions for the SAME run while worker is busy.
	// They must all coalesce into a single follow-up reconciliation!
	for i := 1; i <= 20; i++ {
		body := fmt.Appendf(nil,
			`{"payload_version":1,"run_id":"run-burst-01","workspace_id":"ws-ex-01","organization_name":"example-org","notifications":[{"trigger":"run:planning","run_status":"planning","run_updated_at":"2026-12-12T12:00:%02dZ"}]}`,
			i,
		)
		if status, _ := postSigned(t, client, endpoint, body, signHMACSHA512(secret, body)); status != http.StatusAccepted {
			t.Fatalf("burst delivery %d status = %d, want 202", i, status)
		}
	}

	// Saturate remaining queue slots with distinct runs (MaxQueueSize=4, 1 already in requeue).
	for i := range 8 {
		body := fmt.Appendf(nil,
			`{"payload_version":1,"run_id":"run-distinct-%02d","workspace_id":"ws-ex-01","organization_name":"example-org","notifications":[{"trigger":"run:created","run_status":"pending","run_updated_at":"2026-12-12T12:01:00Z"}]}`,
			i,
		)
		if status, _ := postSigned(t, client, endpoint, body, signHMACSHA512(secret, body)); status != http.StatusAccepted {
			t.Fatalf("distinct delivery %d status = %d, want 202", i, status)
		}
	}

	// Release worker and wait for queue drain.
	close(gate)
	waitUntil(t, 3*time.Second, "coalesced queue drained", func() bool {
		st := srv.Stats()
		return st.QueueDepth == 0 && st.InFlight == 0 && reconcileCalls.Load() >= 2
	})

	// Total reconciliations: 1 (initial) + 1 (20 coalesced into 1 follow-up) + 3 (distinct that fit in MaxQueueSize=4) = 5, never 29!
	if got := reconcileCalls.Load(); got != 5 {
		t.Fatalf("reconcileCalls = %d, want 5 (1 initial + 1 coalesced burst + 3 queued distinct)", got)
	}

	view := store.Read()
	if got := counterSum(view, webhooks.MetricWebhookDeliveryCount, map[string]string{
		telemetry.AttrOutcome: webhooks.OutcomeCoalesced,
		telemetry.AttrReason:  webhooks.ReasonPendingCoalesced,
	}); got != 20 {
		t.Fatalf("coalesced counter = %v, want 20", got)
	}
	if got := counterSum(view, webhooks.MetricWebhookDeliveryCount, map[string]string{
		telemetry.AttrOutcome: webhooks.OutcomeDropped,
		telemetry.AttrReason:  webhooks.ReasonQueueFull,
	}); got != 5 {
		t.Fatalf("queue_full dropped counter = %v, want 5", got)
	}
}

func TestEndToEndFixtureReconcileAndLostNotificationsPollingRepair(t *testing.T) {
	serverTLS, clientTLS, _, _ := generateTestTLS(t)

	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	fixedClock := func() time.Time { return now }

	// Start local fixture HCP Terraform server.
	_, fixtureTS, err := fixture.StartTestServer(fixture.Options{
		RequireAuth: true,
		ValidTokens: []string{"CANARY_FIXTURE_TOKEN_001"},
	})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	t.Cleanup(fixtureTS.Close)

	org := config.OrganizationConfig{
		Name:   "example-org",
		ID:     "org-ex-01",
		APIURL: fixtureTS.URL,
		Token:  config.NewSecret("CANARY_FIXTURE_TOKEN_001"),
	}

	newRunsEnv := func(t *testing.T) (*runs.Collector, *snapshot.Store, *checkpoint.Store, *transport.Client, *telemetry.Catalogue) {
		t.Helper()
		cat, err := webhooks.ExtendCatalogue(nil)
		if err != nil {
			t.Fatalf("ExtendCatalogue: %v", err)
		}
		snap, err := snapshot.NewStore(
			snapshot.WithCatalogue(cat),
			snapshot.WithClock(fixedClock),
		)
		if err != nil {
			t.Fatalf("NewStore: %v", err)
		}
		cp, err := checkpoint.Open(t.TempDir(), &checkpoint.Options{Clock: fixedClock})
		if err != nil {
			t.Fatalf("checkpoint.Open: %v", err)
		}
		t.Cleanup(func() { _ = cp.Close() })

		client, err := transport.NewClient(transport.ClientConfig{
			Origin:       fixtureTS.URL,
			Organization: org.EffectiveName(),
			Principal:    org.EffectivePrincipal(),
			AuthScope:    transport.AuthScopeAPI,
			Token:        org.Token,
		})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}

		emitLogs := false
		rc, err := runs.NewCollector(runs.Config{
			Writer:             snap,
			Checkpoints:        cp,
			Catalogue:          cat,
			EmitTransitionLogs: &emitLogs,
			Clock:              fixedClock,
		})
		if err != nil {
			t.Fatalf("runs.NewCollector: %v", err)
		}
		return rc, snap, cp, client, cat
	}

	// Scenario A: Webhook delivered ONLY for run-ex-01; notifications for
	// run-ex-02 (active planning) and run-ex-03 (errored) are LOST/DROPPED!
	runsA, snapA, cpA, clientA, catA := newRunsEnv(t)

	const secret = "CANARY_E2E_WEBHOOK_SECRET"
	var reconcileDone atomic.Int32
	srv, err := webhooks.NewServer(webhooks.ServerConfig{
		Listen:    "127.0.0.1:0",
		TLSConfig: serverTLS,
		Sources: []webhooks.SourceConfig{
			{
				SourceID:         org.EffectiveName(),
				Organization:     org.EffectiveName(),
				OrganizationName: org.Name,
				OrganizationID:   org.ID,
				Path:             "/webhooks/terraform/example-org",
				Secret:           config.NewSecret(secret),
			},
		},
		Writer:    snapA,
		Catalogue: catA,
		Clock:     fixedClock,
	}, webhooks.ReconcilerFunc(func(ctx context.Context, h webhooks.Hint) error {
		defer reconcileDone.Add(1)
		switch h.Kind {
		case webhooks.HintKindRun:
			_, err := runsA.ReconcileRun(ctx, org, clientA, h.RunID)
			return err
		case webhooks.HintKindWorkspace:
			_, err := runsA.ReconcileWorkspace(ctx, org, clientA, h.WorkspaceID)
			return err
		default:
			return webhooks.ErrReconcileSkipped
		}
	}))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if err := srv.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = srv.Shutdown(context.Background()) })

	httpClient := newHTTPSClient(clientTLS)
	runAppliedBody, err := fixture.LoadWebhookFixture("run_applied")
	if err != nil {
		t.Fatalf("LoadWebhookFixture(run_applied): %v", err)
	}
	status, _ := postSigned(t, httpClient, srv.URL()+"/webhooks/terraform/example-org", runAppliedBody, signHMACSHA512(secret, runAppliedBody))
	if status != http.StatusAccepted {
		t.Fatalf("run_applied webhook status = %d, want 202", status)
	}

	waitUntil(t, 5*time.Second, "webhook ReconcileRun completes", func() bool {
		return reconcileDone.Load() == 1
	})

	// 1. Snapshot immediately reflects run-ex-01 (applied == 1) from webhook hint!
	viewBeforePoll := snapA.Read()
	if got := orgScopeCounter(viewBeforePoll, telemetry.MetricRunCompleted, "applied"); got != 1 {
		t.Fatalf("before poll applied count = %v, want 1", got)
	}
	// 2. Webhook reconciliation MUST NOT advance polling HighWaterMark!
	sk := checkpoint.StreamKey{
		Product:      "terraform",
		Source:       strings.TrimPrefix(fixtureTS.URL, "http://"),
		Organization: org.ID,
		Stream:       "runs",
	}
	cursorBeforePoll, hasCursor, err := cpA.Cursor(sk)
	if err != nil {
		t.Fatalf("cpA.Cursor: %v", err)
	}
	if hasCursor && !cursorBeforePoll.HighWaterMark.IsZero() {
		t.Fatalf("webhook reconciliation must NOT advance HighWaterMark; got %v", cursorBeforePoll.HighWaterMark)
	}

	// 3. Send a late/reordered notification for run-ex-01 on a fresh server
	// (simulating restart where in-memory order cache is empty) -> still no double-counting or regression!
	if _, err := runsA.ReconcileRun(context.Background(), org, clientA, "run-ex-01"); err != nil {
		t.Fatalf("post-restart ReconcileRun: %v", err)
	}
	if got := orgScopeCounter(snapA.Read(), telemetry.MetricRunCompleted, "applied"); got != 1 {
		t.Fatalf("after duplicate ReconcileRun applied count = %v, want 1 (no double-counting)", got)
	}

	// 4. Now run normal periodic polling on Scenario A — it must repair the
	// lost notifications for run-ex-02 (active planning) and run-ex-03 (errored)
	// without double-counting run-ex-01!
	if _, err := runsA.CollectAt(context.Background(), org, clientA, now, time.Minute); err != nil {
		t.Fatalf("runsA.CollectAt: %v", err)
	}
	// Run a second polling tick to prove idempotency.
	if _, err := runsA.CollectAt(context.Background(), org, clientA, now.Add(time.Minute), time.Minute); err != nil {
		t.Fatalf("runsA.CollectAt second tick: %v", err)
	}

	// Scenario B: 100% lost notifications (polling only).
	runsB, snapB, _, clientB, _ := newRunsEnv(t)
	if _, err := runsB.CollectAt(context.Background(), org, clientB, now, time.Minute); err != nil {
		t.Fatalf("runsB.CollectAt: %v", err)
	}

	viewA := snapA.Read()
	viewB := snapB.Read()

	// Compare completed outcomes and active gauges between Scenario A and Scenario B:
	// zero data loss, zero double-counting!
	for _, outcome := range []string{"applied", "errored"} {
		gotA := orgScopeCounter(viewA, telemetry.MetricRunCompleted, outcome)
		gotB := orgScopeCounter(viewB, telemetry.MetricRunCompleted, outcome)
		if gotA != 1 || gotB != 1 {
			t.Fatalf("outcome %q counts mismatch: webhooks+poll=%v, poll-only=%v (want both 1)", outcome, gotA, gotB)
		}
	}
	activeA := orgScopeGauge(viewA, telemetry.MetricRunActive, telemetry.AttrPhase, "planning")
	activeB := orgScopeGauge(viewB, telemetry.MetricRunActive, telemetry.AttrPhase, "planning")
	if activeA != 1 || activeB != 1 {
		t.Fatalf("active planning gauge mismatch: webhooks+poll=%v, poll-only=%v (want both 1)", activeA, activeB)
	}
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestCanarySecretAndFreeTextAbsenceAcrossAllOutputs(t *testing.T) {
	serverTLS, clientTLS, _, _ := generateTestTLS(t)
	store, cat := newWebhookSnapshotStore(t, time.Now)

	const (
		canarySecret  = "CANARY_SECRET_TOKEN_987654321"
		canaryRunMsg  = "CANARY_FREE_TEXT_RUN_MSG_777"
		canaryNotif   = "CANARY_FREE_TEXT_NOTIF_MSG_888"
		canaryURL     = "https://canary-host.example.invalid/secret-run-link"
		canaryActor   = "canary-operator-email@example.invalid"
		canaryWSName  = "CANARY_WORKSPACE_NAME_555"
		canaryErrLeak = "atlasv1.CANARY_LEAKED_UPSTREAM_BEARER_TOKEN_XYZ"
	)

	var logBuf syncBuffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	var reconcileDone atomic.Int32
	srv, err := webhooks.NewServer(webhooks.ServerConfig{
		Listen:    "127.0.0.1:0",
		TLSConfig: serverTLS,
		Sources: []webhooks.SourceConfig{
			{
				SourceID:         "example-org",
				Organization:     "example-org",
				OrganizationName: "example-org",
				OrganizationID:   "org-ex-01",
				Path:             "/webhooks/terraform/example-org",
				Secret:           config.NewSecret(canarySecret),
			},
		},
		Writer:    store,
		Catalogue: cat,
		Logger:    logger,
	}, webhooks.ReconcilerFunc(func(_ context.Context, _ webhooks.Hint) error {
		defer reconcileDone.Add(1)
		return errors.New("upstream error with token " + canaryErrLeak + " and email " + canaryActor)
	}))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if err := srv.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = srv.Shutdown(context.Background()) })

	client := newHTTPSClient(clientTLS)
	endpoint := srv.URL() + "/webhooks/terraform/example-org"

	payload := fmt.Appendf(nil, `{
		"payload_version": 1,
		"notification_configuration_id": "nc-canary-01",
		"run_url": %q,
		"run_id": "run-canary-01",
		"run_message": %q,
		"run_created_by": %q,
		"workspace_id": "ws-ex-01",
		"workspace_name": %q,
		"organization_name": "example-org",
		"notifications": [{
			"message": %q,
			"trigger": "run:completed",
			"run_status": "applied",
			"run_updated_at": "2026-12-12T12:00:00Z",
			"run_updated_by": %q
		}]
	}`, canaryURL, canaryRunMsg, canaryActor, canaryWSName, canaryNotif, canaryActor)
	validSig := signHMACSHA512(canarySecret, payload)

	var responseDump strings.Builder
	// Exercise multiple response paths: 401, 202, 200 duplicate.
	_, b1 := postSigned(t, client, endpoint, payload, "deadbeef")
	responseDump.WriteString(b1)
	_, b2 := postSigned(t, client, endpoint, payload, validSig)
	responseDump.WriteString(b2)
	_, b3 := postSigned(t, client, endpoint, payload, validSig)
	responseDump.WriteString(b3)

	waitUntil(t, 3*time.Second, "reconciler error logged", func() bool {
		return reconcileDone.Load() == 1 && strings.Contains(logBuf.String(), "webhook hint reconciliation failed")
	})

	if err := srv.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	// Serialize all metrics in snapshot store for inspection.
	viewJSON, err := json.Marshal(store.Read())
	if err != nil {
		t.Fatalf("marshal ReadView: %v", err)
	}
	logsText := logBuf.String()
	if !strings.Contains(logsText, "[REDACTED]") || !strings.Contains(logsText, "[REDACTED_EMAIL]") {
		t.Fatalf("expected sanitized error placeholders in logs, got: %s", logsText)
	}

	canaries := []struct {
		name  string
		value string
	}{
		{"secret", canarySecret},
		{"signature", validSig},
		{"run_message", canaryRunMsg},
		{"notif_message", canaryNotif},
		{"run_url", canaryURL},
		{"actor_email", canaryActor},
		{"workspace_name", canaryWSName},
		{"upstream_bearer", canaryErrLeak},
	}

	surfaces := map[string]string{
		"http_responses": responseDump.String(),
		"metrics_json":   string(viewJSON),
		"logs":           logsText,
	}
	for surfaceName, content := range surfaces {
		for _, c := range canaries {
			if strings.Contains(content, c.value) {
				t.Errorf("canary %s (%q) leaked into %s", c.name, c.value, surfaceName)
			}
		}
	}
}

func orgScopeCounter(view *snapshot.ReadView, instrument, outcome string) float64 {
	for _, cp := range view.Counters {
		if cp.Observation.Instrument != instrument || cp.Observation.Scope != telemetry.ScopeOrganization {
			continue
		}
		for _, a := range cp.Observation.Attributes {
			if a.Key == telemetry.AttrOutcome && a.Value == outcome {
				return cp.Observation.Value
			}
		}
	}
	return 0
}

func orgScopeGauge(view *snapshot.ReadView, instrument, attrKey, attrVal string) float64 {
	for _, g := range view.Gauges {
		if g.Instrument != instrument || g.Scope != telemetry.ScopeOrganization {
			continue
		}
		for _, a := range g.Attributes {
			if a.Key == attrKey && a.Value == attrVal {
				return g.Value
			}
		}
	}
	return 0
}

func TestWorkspaceAndAssessmentHintsAndCoalesceDelay(t *testing.T) {
	serverTLS, clientTLS, _, _ := generateTestTLS(t)
	store, cat := newWebhookSnapshotStore(t, time.Now)
	const secret = "CANARY_HINTS_SECRET"

	var (
		mu    sync.Mutex
		hints []webhooks.Hint
	)
	srv, err := webhooks.NewServer(webhooks.ServerConfig{
		Listen:        "127.0.0.1:0",
		TLSConfig:     serverTLS,
		CoalesceDelay: 40 * time.Millisecond,
		Sources: []webhooks.SourceConfig{
			{
				SourceID:         "example-org",
				Organization:     "example-org",
				OrganizationName: "example-org",
				OrganizationID:   "org-ex-01",
				Path:             "/webhooks/terraform/example-org",
				Secret:           config.NewSecret(secret),
			},
		},
		Writer:    store,
		Catalogue: cat,
	}, webhooks.ReconcilerFunc(func(_ context.Context, h webhooks.Hint) error {
		mu.Lock()
		hints = append(hints, h)
		mu.Unlock()
		return nil
	}))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if err := srv.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = srv.Shutdown(context.Background()) })

	client := newHTTPSClient(clientTLS)
	endpoint := srv.URL() + "/webhooks/terraform/example-org"

	// 1. Workspace-only notification (run_id null) -> HintKindWorkspace.
	wsBody := []byte(`{"payload_version":1,"run_id":null,"workspace_id":"ws-ex-02","organization_name":"example-org","notifications":[{"trigger":"run:created","run_status":"pending","run_updated_at":"2026-12-12T12:00:00Z"}]}`)
	if status, _ := postSigned(t, client, endpoint, wsBody, signHMACSHA512(secret, wsBody)); status != http.StatusAccepted {
		t.Fatalf("workspace hint status = %d, want 202", status)
	}

	// 2. Assessment v2 notification -> HintKindAssessment with AssessmentID.
	asmtBody := []byte(`{"payload_version":"2","trigger":"assessment:drifted","workspace_id":"ws-ex-01","organizational_name":"example-org","details":{"id":"asmt-ex-01","created_at":"2026-12-12T12:00:05Z"}}`)
	if status, _ := postSigned(t, client, endpoint, asmtBody, signHMACSHA512(secret, asmtBody)); status != http.StatusAccepted {
		t.Fatalf("assessment hint status = %d, want 202", status)
	}

	// 3. Rapid burst of 5 distinct transitions for the same run within the 40ms
	// coalesce delay collapses into 1 run reconciliation.
	for i := range 5 {
		runBody := fmt.Appendf(nil,
			`{"payload_version":1,"run_id":"run-coal-01","workspace_id":"ws-ex-01","organization_name":"example-org","notifications":[{"trigger":"run:planning","run_status":"planning","run_updated_at":"2026-12-12T12:00:%02dZ"}]}`,
			10+i,
		)
		if status, _ := postSigned(t, client, endpoint, runBody, signHMACSHA512(secret, runBody)); status != http.StatusAccepted {
			t.Fatalf("coalesce burst %d status = %d, want 202", i, status)
		}
	}

	waitUntil(t, 3*time.Second, "workspace, assessment, and coalesced run hints dispatched", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(hints) == 3
	})

	// Ensure no extra run reconciliations arrive after the coalesce window.
	time.Sleep(100 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	if len(hints) != 3 {
		t.Fatalf("got %d hints, want 3 (1 workspace + 1 assessment + 1 coalesced run): %+v", len(hints), hints)
	}

	var gotWS, gotAsmt, gotRun bool
	for _, h := range hints {
		switch h.Kind {
		case webhooks.HintKindWorkspace:
			if h.WorkspaceID == "ws-ex-02" {
				gotWS = true
			}
		case webhooks.HintKindAssessment:
			if h.WorkspaceID == "ws-ex-01" && h.AssessmentID == "asmt-ex-01" {
				gotAsmt = true
			}
		case webhooks.HintKindRun:
			if h.RunID == "run-coal-01" {
				gotRun = true
			}
		}
	}
	if !gotWS || !gotAsmt || !gotRun {
		t.Fatalf("missing expected hint kinds: ws=%v asmt=%v run=%v (%+v)", gotWS, gotAsmt, gotRun, hints)
	}
}

func TestListenAddresses(t *testing.T) {
	noop := webhooks.ReconcilerFunc(func(_ context.Context, _ webhooks.Hint) error { return nil })
	sources := []webhooks.SourceConfig{{
		Organization: "example-org",
		Path:         "/webhooks/terraform/example-org",
		Secret:       config.NewSecret("CANARY_VALID_SECRET"),
	}}
	for _, tc := range []struct {
		name, addr string
		wantErr    bool
	}{
		{"missing_host", ":0", true},
		{"ephemeral_port", "127.0.0.1:0", false},
		{"padded_address", " [127.0.0.1]:0", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, err := webhooks.NewServer(webhooks.ServerConfig{Listen: tc.addr, Sources: sources}, noop)
			if srv != nil {
				defer func() { _ = srv.Shutdown(context.Background()) }()
			}
			if tc.wantErr {
				if !errors.Is(err, webhooks.ErrInvalidConfig) {
					t.Fatalf("NewServer error = %v, want ErrInvalidConfig", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("NewServer: %v", err)
			}
			if port := srv.Addr().(*net.TCPAddr).Port; port == 0 {
				t.Fatal("expected an assigned port")
			}
		})
	}
}

func TestNewServerValidationErrors(t *testing.T) {
	noop := webhooks.ReconcilerFunc(func(_ context.Context, _ webhooks.Hint) error { return nil })
	validSrc := webhooks.SourceConfig{
		Organization: "example-org",
		Path:         "/webhooks/terraform/example-org",
		Secret:       config.NewSecret("CANARY_VALID_SECRET"),
	}

	cases := []struct {
		name string
		cfg  webhooks.ServerConfig
		rec  webhooks.Reconciler
	}{
		{
			name: "nil reconciler",
			cfg:  webhooks.ServerConfig{Listen: "127.0.0.1:0", Sources: []webhooks.SourceConfig{validSrc}},
			rec:  nil,
		},
		{
			name: "empty sources",
			cfg:  webhooks.ServerConfig{Listen: "127.0.0.1:0"},
			rec:  noop,
		},
		{
			name: "missing secret",
			cfg: webhooks.ServerConfig{
				Listen:  "127.0.0.1:0",
				Sources: []webhooks.SourceConfig{{Organization: "example-org", Path: "/webhooks/terraform/example-org"}},
			},
			rec: noop,
		},
		{
			name: "duplicate path",
			cfg: webhooks.ServerConfig{
				Listen: "127.0.0.1:0",
				Sources: []webhooks.SourceConfig{
					validSrc,
					{Organization: "other-org", Path: validSrc.Path, Secret: config.NewSecret("CANARY_OTHER")},
				},
			},
			rec: noop,
		},
		{
			name: "cert without key",
			cfg: webhooks.ServerConfig{
				Listen:   "127.0.0.1:0",
				CertFile: "/nonexistent/cert.pem",
				Sources:  []webhooks.SourceConfig{validSrc},
			},
			rec: noop,
		},
		{
			name: "tls config without certificate",
			cfg: webhooks.ServerConfig{
				Listen:    "127.0.0.1:0",
				TLSConfig: &tls.Config{MinVersion: tls.VersionTLS12},
				Sources:   []webhooks.SourceConfig{validSrc},
			},
			rec: noop,
		},
		{
			name: "invalid listen address",
			cfg:  webhooks.ServerConfig{Listen: "not-a-host-port", Sources: []webhooks.SourceConfig{validSrc}},
			rec:  noop,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv, err := webhooks.NewServer(tc.cfg, tc.rec)
			if err == nil {
				_ = srv.Shutdown(context.Background())
				t.Fatalf("NewServer(%s) succeeded, want ErrInvalidConfig", tc.name)
			}
			if !errors.Is(err, webhooks.ErrInvalidConfig) {
				t.Fatalf("NewServer(%s) error = %v, want ErrInvalidConfig", tc.name, err)
			}
		})
	}
}

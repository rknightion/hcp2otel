package webhooks

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/otlp"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
)

type sourceEntry struct {
	sourceID         string
	organization     string
	organizationName string
	organizationID   string
	path             string
	secret           config.Secret
}

// Server serves isolated HTTP/HTTPS webhook ingress for HCP Terraform
// notifications, completely separate from Prometheus /metrics and private admin
// listeners.
type Server struct {
	cfg           ServerConfig
	sources       map[string]*sourceEntry
	replay        *replayGuard
	queue         *hintQueue
	writer        snapshot.Writer
	catalogue     *telemetry.Catalogue
	clock         func() time.Time
	logger        *slog.Logger
	orgIDResolver func(org string) string

	concurrencySem chan struct{}
	handler        http.Handler
	listener       net.Listener
	httpServer     *http.Server
	scheme         string

	mu           sync.Mutex
	started      bool
	closed       bool
	serveWG      sync.WaitGroup
	shutdownOnce sync.Once
	shutdownErr  error
}

// NewServer validates cfg, binds an isolated TCP (or TLS >= 1.2) listener, and
// constructs a Server ready to Start. No background goroutines are launched
// until Start is called.
func NewServer(cfg ServerConfig, reconciler Reconciler, opts ...ServerOption) (*Server, error) {
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if reconciler == nil {
		return nil, fmt.Errorf("%w: reconciler must not be nil", ErrInvalidConfig)
	}
	if len(cfg.Sources) == 0 {
		return nil, fmt.Errorf("%w: at least one webhook source is required", ErrInvalidConfig)
	}

	applyConfigDefaults(&cfg)
	if err := validateServerConfig(&cfg); err != nil {
		return nil, err
	}

	sources, err := buildSourceIndex(cfg.Sources)
	if err != nil {
		return nil, err
	}

	tlsCfg, useTLS, err := buildTLSConfig(cfg.CertFile, cfg.KeyFile, cfg.TLSConfig)
	if err != nil {
		return nil, err
	}

	cat := cfg.Catalogue
	if cat == nil {
		cat, err = ExtendCatalogue(nil)
		if err != nil {
			return nil, fmt.Errorf("%w: build catalogue: %w", ErrInvalidConfig, err)
		}
	}

	rawLn, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", cfg.Listen)
	if err != nil {
		return nil, fmt.Errorf("webhooks: listen on %q: %w", cfg.Listen, err)
	}

	ln := rawLn
	scheme := "http"
	if useTLS {
		ln = tls.NewListener(rawLn, tlsCfg)
		scheme = "https"
	}

	srv := &Server{
		cfg:            cfg,
		sources:        sources,
		replay:         newReplayGuard(cfg.MaxReplayEntries, cfg.ReplayTTL, cfg.MaxTrackedEntities, cfg.EntityTTL),
		writer:         cfg.Writer,
		catalogue:      cat,
		clock:          cfg.Clock,
		logger:         cfg.Logger,
		orgIDResolver:  cfg.OrgIDResolver,
		concurrencySem: make(chan struct{}, cfg.MaxConcurrentRequests),
		listener:       ln,
		scheme:         scheme,
	}

	srv.queue = newHintQueue(
		cfg.MaxQueueSize,
		cfg.Workers,
		cfg.CoalesceDelay,
		cfg.ReconcileTimeout,
		reconciler,
		cfg.Clock,
		cfg.Logger,
		srv.recordReconcileMetric,
	)

	srv.handler = http.HandlerFunc(srv.serveHTTP)
	srv.httpServer = &http.Server{
		Addr:              ln.Addr().String(),
		Handler:           srv.handler,
		ReadHeaderTimeout: cfg.ReadHeaderTimeout,
		ReadTimeout:       cfg.ReadTimeout,
		WriteTimeout:      cfg.WriteTimeout,
		IdleTimeout:       cfg.IdleTimeout,
		ErrorLog:          log.New(sanitizedHTTPLogWriter{logger: cfg.Logger}, "", 0),
	}
	if useTLS {
		srv.httpServer.TLSConfig = tlsCfg
	}

	return srv, nil
}

// Start launches the asynchronous hint worker pool and begins accepting
// requests on the isolated webhook listener.
func (s *Server) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	s.mu.Lock()
	if s.started {
		s.mu.Unlock()
		return ErrAlreadyStarted
	}
	if s.closed {
		s.mu.Unlock()
		return ErrStopped
	}
	s.started = true
	s.mu.Unlock()

	if err := s.queue.Start(ctx); err != nil {
		_ = s.Shutdown(context.Background())
		return err
	}

	s.serveWG.Add(1)
	go func() {
		defer s.serveWG.Done()
		if err := s.httpServer.Serve(s.listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			if s.logger != nil {
				s.logger.Warn("webhook ingress server stopped unexpectedly", "error", otlp.SanitizeErrorMessage(err.Error()))
			}
		}
	}()

	return nil
}

// Shutdown stops HTTP ingress admission, drains active HTTP handlers, closes
// the listener, and shuts down the asynchronous hint worker pool within ctx.
// Shutdown is idempotent.
func (s *Server) Shutdown(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	s.shutdownOnce.Do(func() {
		s.mu.Lock()
		wasStarted := s.started
		s.closed = true
		s.mu.Unlock()

		var errs []error
		if !wasStarted {
			if err := s.listener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
				errs = append(errs, fmt.Errorf("webhooks: close listener: %w", err))
			}
		}
		if err := s.httpServer.Shutdown(ctx); err != nil {
			_ = s.httpServer.Close()
			errs = append(errs, fmt.Errorf("webhooks: shutdown http server: %w", err))
		}
		if wasStarted {
			s.serveWG.Wait()
		}
		if err := s.queue.Shutdown(ctx); err != nil {
			errs = append(errs, fmt.Errorf("webhooks: shutdown hint queue: %w", err))
		}
		s.shutdownErr = errors.Join(errs...)
	})

	return s.shutdownErr
}

// Handler returns the isolated http.Handler for direct testing (for example
// with httptest.NewTLSServer).
func (s *Server) Handler() http.Handler {
	return s.handler
}

// Addr returns the bound listener network address.
func (s *Server) Addr() net.Addr {
	return s.listener.Addr()
}

// Scheme returns "https" when TLS is configured on the listener, or "http"
// when TLS is terminated upstream at a trusted proxy.
func (s *Server) Scheme() string {
	return s.scheme
}

// URL returns the base URL of the isolated webhook listener.
func (s *Server) URL() string {
	return s.scheme + "://" + s.listener.Addr().String()
}

// Stats returns safe, redacted runtime sizing counters for the webhook server.
func (s *Server) Stats() Stats {
	running, depth, inFlight := s.queue.stats()
	replayEntries, trackedEntities := s.replay.stats()
	return Stats{
		Running:         running,
		QueueDepth:      depth,
		InFlight:        inFlight,
		ReplayEntries:   replayEntries,
		TrackedEntities: trackedEntities,
	}
}

func (s *Server) serveHTTP(w http.ResponseWriter, r *http.Request) {
	// 1. Strict method check (POST only).
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		s.recordDeliveryMetric(nil, OutcomeRejected, ReasonMethodNotAllowed)
		writeWebhookJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}

	// 2. Exact per-source path routing.
	src, ok := s.sources[r.URL.Path]
	if !ok {
		s.recordDeliveryMetric(nil, OutcomeRejected, ReasonUnknownSource)
		writeWebhookJSON(w, http.StatusNotFound, map[string]string{"error": "not found"})
		return
	}

	// 3. Bounded concurrent handler admission before reading body.
	select {
	case s.concurrencySem <- struct{}{}:
		defer func() { <-s.concurrencySem }()
	default:
		w.Header().Set("Retry-After", "1")
		s.recordDeliveryMetric(src, OutcomeRejected, ReasonOverloaded)
		writeWebhookJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "overloaded"})
		return
	}

	// 4. Fast-path reject declared oversized payloads before allocating.
	if r.ContentLength > s.cfg.MaxBodyBytes {
		s.recordDeliveryMetric(src, OutcomeRejected, ReasonOversized)
		writeWebhookJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "payload too large"})
		return
	}

	// 5. Bounded body read with http.MaxBytesReader.
	limitedBody := http.MaxBytesReader(w, r.Body, s.cfg.MaxBodyBytes)
	rawBody, err := io.ReadAll(limitedBody)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			s.recordDeliveryMetric(src, OutcomeRejected, ReasonOversized)
			writeWebhookJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "payload too large"})
			return
		}
		s.recordDeliveryMetric(src, OutcomeRejected, ReasonReadError)
		writeWebhookJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid request body"})
		return
	}

	// 6. Per-source HMAC-SHA512 verification BEFORE any JSON parsing.
	sigValues := r.Header.Values(SignatureHeader)
	if len(sigValues) == 0 || strings.TrimSpace(sigValues[0]) == "" {
		s.recordDeliveryMetric(src, OutcomeRejected, ReasonMissingSignature)
		writeWebhookJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}
	if len(sigValues) > 1 || !VerifySignature(src.secret, rawBody, sigValues[0]) {
		s.recordDeliveryMetric(src, OutcomeRejected, ReasonInvalidSignature)
		writeWebhookJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}

	// 7. Strict allowlisted JSON parsing.
	parsed, err := ParseNotification(rawBody)
	if err != nil {
		s.recordDeliveryMetric(src, OutcomeRejected, ReasonMalformedPayload)
		writeWebhookJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid payload"})
		return
	}

	// 8. Cross-organisation sanity check on verified payloads.
	if parsed.OrganizationName != "" && src.organizationName != "" &&
		!strings.EqualFold(parsed.OrganizationName, src.organizationName) {
		s.recordDeliveryMetric(src, OutcomeRejected, ReasonOrganizationMismatch)
		writeWebhookJSON(w, http.StatusForbidden, map[string]string{"error": "organization mismatch"})
		return
	}

	// 9. HCP Terraform verification handshake (only after signature verified!).
	if parsed.IsVerification {
		s.recordDeliveryMetric(src, OutcomeVerified, ReasonVerification)
		writeWebhookJSON(w, http.StatusOK, map[string]string{"status": "verified"})
		return
	}

	// 10. Build polling hint from allowlisted fields only.
	now := s.clock().UTC()
	hint, actionable := s.buildHint(src, parsed, now)
	if !actionable {
		s.recordDeliveryMetric(src, OutcomeDropped, ReasonUnsupportedTrigger)
		writeWebhookJSON(w, http.StatusOK, map[string]string{"status": "ignored"})
		return
	}

	// 11. Bounded replay suppression and out-of-order protection.
	fp := deliveryFingerprint(src.sourceID, parsed, rawBody)
	entityKey := entityOrderKey(src.sourceID, hint)
	switch s.replay.CheckAndRecord(now, fp, entityKey, hint.SourceTime) {
	case verdictDuplicate:
		s.recordDeliveryMetric(src, OutcomeReplayed, ReasonDuplicate)
		writeWebhookJSON(w, http.StatusOK, map[string]string{"status": "duplicate"})
		return
	case verdictStaleOrder:
		s.recordDeliveryMetric(src, OutcomeReplayed, ReasonStaleOrder)
		writeWebhookJSON(w, http.StatusOK, map[string]string{"status": "stale"})
		return
	}

	// 12. Asynchronous bounded coalescing dispatch (never blocks on HCP API).
	switch s.queue.Enqueue(hint) {
	case enqueueAccepted:
		s.recordDeliveryMetric(src, OutcomeAccepted, ReasonEnqueued)
		writeWebhookJSON(w, http.StatusAccepted, map[string]string{"status": "accepted"})
	case enqueueCoalesced:
		s.recordDeliveryMetric(src, OutcomeCoalesced, ReasonPendingCoalesced)
		writeWebhookJSON(w, http.StatusAccepted, map[string]string{"status": "coalesced"})
	case enqueueDropped:
		s.recordDeliveryMetric(src, OutcomeDropped, ReasonQueueFull)
		writeWebhookJSON(w, http.StatusAccepted, map[string]string{"status": "dropped"})
	case enqueueStopped:
		s.recordDeliveryMetric(src, OutcomeRejected, ReasonOverloaded)
		writeWebhookJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "shutting down"})
	}
}

func (s *Server) buildHint(src *sourceEntry, parsed ParsedNotification, now time.Time) (Hint, bool) {
	latestEntry := selectLatestNotification(parsed.Notifications)

	hint := Hint{
		SourceID:       src.sourceID,
		Organization:   src.organization,
		OrganizationID: s.resolveOrgID(src),
		RunID:          parsed.RunID,
		WorkspaceID:    parsed.WorkspaceID,
		AssessmentID:   parsed.AssessmentID,
		Trigger:        latestEntry.Trigger,
		RunStatus:      latestEntry.RunStatus,
		SourceTime:     latestEntry.RunUpdatedAt,
		ReceivedAt:     now,
	}

	switch {
	case strings.HasPrefix(latestEntry.Trigger, "assessment:"):
		if hint.WorkspaceID == "" {
			return Hint{}, false
		}
		hint.Kind = HintKindAssessment
		return hint, true
	case hint.RunID != "":
		hint.Kind = HintKindRun
		return hint, true
	case hint.WorkspaceID != "":
		hint.Kind = HintKindWorkspace
		return hint, true
	default:
		return Hint{}, false
	}
}

func selectLatestNotification(entries []NotificationEntry) NotificationEntry {
	if len(entries) == 0 {
		return NotificationEntry{}
	}
	best := entries[0]
	for _, e := range entries[1:] {
		if e.RunUpdatedAt.After(best.RunUpdatedAt) || (e.RunUpdatedAt.Equal(best.RunUpdatedAt) && !e.RunUpdatedAt.IsZero()) {
			best = e
		} else if best.RunUpdatedAt.IsZero() {
			best = e
		}
	}
	return best
}

func (s *Server) resolveOrgID(src *sourceEntry) string {
	if src == nil {
		return ""
	}
	if src.organizationID != "" {
		return src.organizationID
	}
	return s.lookupOrgID(src.organization)
}

// lookupOrgID returns the immutable organisation ID for an organisation name,
// or "" while it is not yet known. The name is never substituted for the ID.
func (s *Server) lookupOrgID(name string) string {
	if s.orgIDResolver == nil {
		return ""
	}
	return strings.TrimSpace(s.orgIDResolver(name))
}

func (s *Server) recordDeliveryMetric(src *sourceEntry, outcome, reason string) {
	if s.writer == nil {
		return
	}
	scope := telemetry.ScopeGlobal
	orgID := ""
	if src != nil {
		if id := s.resolveOrgID(src); id != "" && telemetry.ValidateSafeValue(id) == nil {
			scope = telemetry.ScopeOrganization
			orgID = id
		}
	}
	obs := telemetry.NewCounter(
		MetricWebhookDeliveryCount,
		scope,
		orgID,
		1,
		telemetry.Attribute{Key: telemetry.AttrOutcome, Value: outcome},
		telemetry.Attribute{Key: telemetry.AttrReason, Value: reason},
	).WithObservedAt(s.clock().UTC())
	_ = s.writer.AddCounter(obs)
}

func (s *Server) recordReconcileMetric(hint Hint, outcome string) {
	if s.writer == nil {
		return
	}
	orgID := hint.OrganizationID
	if orgID == "" {
		orgID = s.lookupOrgID(hint.Organization)
	}
	// The metric is organisation scoped only; without an immutable ID there
	// is nothing safe to label it with, and the configured name is not an ID.
	if orgID == "" || telemetry.ValidateSafeValue(orgID) != nil {
		return
	}
	kind := string(hint.Kind)
	if kind == "" {
		kind = telemetry.ValueUnknown
	}
	obs := telemetry.NewCounter(
		MetricWebhookReconcileCount,
		telemetry.ScopeOrganization,
		orgID,
		1,
		telemetry.Attribute{Key: AttrHintKind, Value: kind},
		telemetry.Attribute{Key: telemetry.AttrOutcome, Value: outcome},
	).WithObservedAt(s.clock().UTC())
	_ = s.writer.AddCounter(obs)
}

func writeWebhookJSON(w http.ResponseWriter, status int, payload map[string]string) {
	body, err := json.Marshal(payload)
	if err != nil {
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	body = append(body, '\n')
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

func applyConfigDefaults(cfg *ServerConfig) {
	if strings.TrimSpace(cfg.Listen) == "" {
		cfg.Listen = config.DefaultWebhookListen
	}
	if cfg.MaxBodyBytes <= 0 {
		cfg.MaxBodyBytes = DefaultMaxBodyBytes
	}
	if cfg.MaxConcurrentRequests <= 0 {
		cfg.MaxConcurrentRequests = DefaultMaxConcurrentRequests
	}
	if cfg.MaxReplayEntries <= 0 {
		cfg.MaxReplayEntries = DefaultMaxReplayEntries
	}
	if cfg.ReplayTTL <= 0 {
		cfg.ReplayTTL = DefaultReplayTTL
	}
	if cfg.MaxTrackedEntities <= 0 {
		cfg.MaxTrackedEntities = DefaultMaxTrackedEntities
	}
	if cfg.EntityTTL <= 0 {
		cfg.EntityTTL = DefaultEntityTTL
	}
	if cfg.MaxQueueSize <= 0 {
		cfg.MaxQueueSize = DefaultMaxQueueSize
	}
	if cfg.Workers <= 0 {
		cfg.Workers = DefaultWorkers
	}
	if cfg.ReconcileTimeout <= 0 {
		cfg.ReconcileTimeout = DefaultReconcileTimeout
	}
	if cfg.ReadHeaderTimeout <= 0 {
		cfg.ReadHeaderTimeout = DefaultReadHeaderTimeout
	}
	if cfg.ReadTimeout <= 0 {
		cfg.ReadTimeout = DefaultReadTimeout
	}
	if cfg.WriteTimeout <= 0 {
		cfg.WriteTimeout = DefaultWriteTimeout
	}
	if cfg.IdleTimeout <= 0 {
		cfg.IdleTimeout = DefaultIdleTimeout
	}
	if cfg.Clock == nil {
		cfg.Clock = time.Now
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
}

func validateServerConfig(cfg *ServerConfig) error {
	host, port, err := net.SplitHostPort(strings.TrimSpace(cfg.Listen))
	if err != nil || host == "" || port == "" {
		return fmt.Errorf("%w: invalid listen address %q", ErrInvalidConfig, cfg.Listen)
	}
	if (cfg.CertFile == "") != (cfg.KeyFile == "") {
		return fmt.Errorf("%w: cert_file and key_file must both be set together", ErrInvalidConfig)
	}
	if cfg.CoalesceDelay < 0 {
		return fmt.Errorf("%w: coalesce_delay must be >= 0", ErrInvalidConfig)
	}
	return nil
}

func buildSourceIndex(cfgs []SourceConfig) (map[string]*sourceEntry, error) {
	index := make(map[string]*sourceEntry, len(cfgs))
	seenIDs := make(map[string]struct{}, len(cfgs))

	for i, sc := range cfgs {
		org := strings.TrimSpace(sc.Organization)
		if org == "" {
			return nil, fmt.Errorf("%w: sources[%d] organization is required", ErrInvalidConfig, i)
		}
		sourceID := strings.TrimSpace(sc.SourceID)
		if sourceID == "" {
			sourceID = org
		}
		if _, dup := seenIDs[sourceID]; dup {
			return nil, fmt.Errorf("%w: duplicate source_id %q", ErrInvalidConfig, sourceID)
		}
		seenIDs[sourceID] = struct{}{}

		path := strings.TrimSpace(sc.Path)
		if path == "" || !strings.HasPrefix(path, "/") || strings.ContainsAny(path, " \t\r\n?#") {
			return nil, fmt.Errorf("%w: sources[%d] invalid path %q", ErrInvalidConfig, i, sc.Path)
		}
		if _, dup := index[path]; dup {
			return nil, fmt.Errorf("%w: duplicate webhook path %q", ErrInvalidConfig, path)
		}
		if !sc.Secret.IsSet() {
			return nil, fmt.Errorf("%w: sources[%d] webhook secret is required", ErrInvalidConfig, i)
		}

		index[path] = &sourceEntry{
			sourceID:         sourceID,
			organization:     org,
			organizationName: strings.TrimSpace(sc.OrganizationName),
			organizationID:   strings.TrimSpace(sc.OrganizationID),
			path:             path,
			secret:           sc.Secret,
		}
	}
	return index, nil
}

func buildTLSConfig(certFile, keyFile string, custom *tls.Config) (*tls.Config, bool, error) {
	if certFile == "" && keyFile == "" && custom == nil {
		return nil, false, nil
	}

	var tlsCfg *tls.Config
	if custom != nil {
		tlsCfg = custom.Clone()
	} else {
		tlsCfg = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	if tlsCfg.MinVersion < tls.VersionTLS12 {
		tlsCfg.MinVersion = tls.VersionTLS12
	}

	if certFile != "" && keyFile != "" {
		cert, err := tls.LoadX509KeyPair(certFile, keyFile)
		if err != nil {
			return nil, false, fmt.Errorf("%w: load TLS key pair: %w", ErrInvalidConfig, err)
		}
		tlsCfg.Certificates = append([]tls.Certificate{cert}, tlsCfg.Certificates...)
	}

	if len(tlsCfg.Certificates) == 0 && tlsCfg.GetCertificate == nil && tlsCfg.GetConfigForClient == nil {
		return nil, false, fmt.Errorf("%w: TLS config must provide a certificate", ErrInvalidConfig)
	}
	return tlsCfg, true, nil
}

type sanitizedHTTPLogWriter struct {
	logger *slog.Logger
}

func (w sanitizedHTTPLogWriter) Write(p []byte) (int, error) {
	if w.logger != nil {
		msg := otlp.SanitizeErrorMessage(string(p))
		if msg != "" {
			w.logger.Debug("webhook http server diagnostic", "detail", msg)
		}
	}
	return len(p), nil
}

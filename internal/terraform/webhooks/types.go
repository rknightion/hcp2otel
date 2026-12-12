package webhooks

import (
	"context"
	"crypto/tls"
	"errors"
	"log/slog"
	"time"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
)

const (
	// CollectorName is the canonical collector stream name used in telemetry.
	CollectorName = "webhooks"

	// SignatureHeader is the HTTP header carrying the hex-encoded HMAC-SHA512
	// signature computed over the raw webhook request body.
	SignatureHeader = "X-TFE-Notification-Signature"

	// DefaultMaxBodyBytes is the default upper bound on incoming webhook bodies.
	DefaultMaxBodyBytes int64 = 64 << 10 // 64 KiB

	// DefaultMaxConcurrentRequests caps simultaneous in-flight webhook HTTP
	// handlers to bound memory usage under hostile traffic.
	DefaultMaxConcurrentRequests = 32

	// DefaultMaxReplayEntries bounds the replay suppression cache size.
	DefaultMaxReplayEntries = 4096

	// DefaultReplayTTL is the default retention window for duplicate suppression.
	DefaultReplayTTL = 15 * time.Minute

	// DefaultMaxTrackedEntities bounds the per-entity timestamp cache used to
	// suppress stale out-of-order deliveries.
	DefaultMaxTrackedEntities = 4096

	// DefaultEntityTTL is the default retention window for per-entity ordering state.
	DefaultEntityTTL = 30 * time.Minute

	// DefaultMaxQueueSize bounds pending coalesced hints awaiting reconciliation.
	DefaultMaxQueueSize = 256

	// DefaultWorkers is the default number of asynchronous hint worker goroutines.
	DefaultWorkers = 2

	// DefaultReconcileTimeout bounds each asynchronous upstream reconciliation call.
	DefaultReconcileTimeout = 30 * time.Second

	// DefaultReadHeaderTimeout bounds HTTP request header reads.
	DefaultReadHeaderTimeout = 5 * time.Second
	// DefaultReadTimeout bounds full HTTP request reads.
	DefaultReadTimeout = 10 * time.Second
	// DefaultWriteTimeout bounds HTTP response writes.
	DefaultWriteTimeout = 15 * time.Second
	// DefaultIdleTimeout bounds keep-alive idle connections.
	DefaultIdleTimeout = 60 * time.Second

	maxNotificationsPerPayload = 64
)

// Sentinel errors returned by webhook validation, verification, and lifecycle methods.
var (
	ErrInvalidConfig        = errors.New("webhooks: invalid configuration")
	ErrInvalidSignature     = errors.New("webhooks: invalid signature")
	ErrPayloadTooLarge      = errors.New("webhooks: payload too large")
	ErrMalformedPayload     = errors.New("webhooks: malformed payload")
	ErrUnsupportedVersion   = errors.New("webhooks: unsupported payload version")
	ErrOrganizationMismatch = errors.New("webhooks: organization mismatch")
	ErrAlreadyStarted       = errors.New("webhooks: server already started")
	ErrStopped              = errors.New("webhooks: server stopped")
	ErrReconcileSkipped     = errors.New("webhooks: reconciliation skipped")
)

// HintKind identifies which bounded reconciliation operation a verified webhook
// delivery hints at.
type HintKind string

const (
	HintKindRun        HintKind = "run"
	HintKindWorkspace  HintKind = "workspace"
	HintKindAssessment HintKind = "assessment"
)

// SourceConfig defines one isolated webhook source endpoint with its own
// per-source HMAC-SHA512 secret.
type SourceConfig struct {
	// SourceID uniquely identifies this notification source (defaults to Organization).
	SourceID string
	// Organization is the configured organisation effective name (alias or name).
	Organization string
	// OrganizationName is the HCP Terraform organisation name checked against
	// payload organization_name when both are non-empty.
	OrganizationName string
	// OrganizationID is the optional immutable HCP organisation ID used on
	// organisation-scoped metrics.
	OrganizationID string
	// Path is the exact HTTP request path served for this source (must start with '/').
	Path string
	// Secret is the per-source HMAC-SHA512 shared secret.
	Secret config.Secret
}

// ServerConfig configures the isolated webhook ingress Server.
type ServerConfig struct {
	// Listen is the host:port address for the isolated webhook listener.
	Listen string
	// Sources configures one or more isolated per-source endpoints and secrets.
	Sources []SourceConfig

	// CertFile and KeyFile optionally enable TLS directly on the listener
	// (enforcing TLS 1.2+); both must be set together.
	CertFile string
	KeyFile  string
	// TLSConfig optionally supplies a custom *tls.Config (cloned with
	// MinVersion >= tls.VersionTLS12).
	TLSConfig *tls.Config

	MaxBodyBytes          int64
	MaxConcurrentRequests int
	MaxReplayEntries      int
	ReplayTTL             time.Duration
	MaxTrackedEntities    int
	EntityTTL             time.Duration
	MaxQueueSize          int
	Workers               int
	CoalesceDelay         time.Duration
	ReconcileTimeout      time.Duration

	ReadHeaderTimeout time.Duration
	ReadTimeout       time.Duration
	WriteTimeout      time.Duration
	IdleTimeout       time.Duration

	Writer        snapshot.Writer
	Catalogue     *telemetry.Catalogue
	Clock         func() time.Time
	Logger        *slog.Logger
	OrgIDResolver func(org string) string
}

// ServerOption customises a ServerConfig before constructing a Server.
type ServerOption func(*ServerConfig)

// WithListen overrides the TCP listen address (for example "127.0.0.1:0" in tests).
func WithListen(addr string) ServerOption {
	return func(c *ServerConfig) {
		if addr != "" {
			c.Listen = addr
		}
	}
}

// WithTLSFiles configures PEM certificate and private key files on the listener.
func WithTLSFiles(certFile, keyFile string) ServerOption {
	return func(c *ServerConfig) {
		c.CertFile = certFile
		c.KeyFile = keyFile
	}
}

// WithTLSConfig configures a custom TLS configuration on the listener. The
// supplied config is cloned and always enforces at least TLS 1.2.
func WithTLSConfig(tlsCfg *tls.Config) ServerOption {
	return func(c *ServerConfig) {
		c.TLSConfig = tlsCfg
	}
}

// WithMaxBodyBytes overrides the maximum accepted webhook request body size.
func WithMaxBodyBytes(n int64) ServerOption {
	return func(c *ServerConfig) {
		if n > 0 {
			c.MaxBodyBytes = n
		}
	}
}

// WithMaxConcurrentRequests overrides the maximum simultaneous in-flight HTTP handlers.
func WithMaxConcurrentRequests(n int) ServerOption {
	return func(c *ServerConfig) {
		if n > 0 {
			c.MaxConcurrentRequests = n
		}
	}
}

// WithReplayCache overrides the replay suppression cache capacity and TTL.
func WithReplayCache(maxEntries int, ttl time.Duration) ServerOption {
	return func(c *ServerConfig) {
		if maxEntries > 0 {
			c.MaxReplayEntries = maxEntries
		}
		if ttl > 0 {
			c.ReplayTTL = ttl
		}
	}
}

// WithQueueSize overrides the bounded coalescing hint queue capacity.
func WithQueueSize(maxQueue int) ServerOption {
	return func(c *ServerConfig) {
		if maxQueue > 0 {
			c.MaxQueueSize = maxQueue
		}
	}
}

// WithWorkers overrides the number of asynchronous hint reconciliation workers.
func WithWorkers(workers int) ServerOption {
	return func(c *ServerConfig) {
		if workers > 0 {
			c.Workers = workers
		}
	}
}

// WithCoalesceDelay sets an optional delay before newly queued hints are
// dispatched so rapid bursts collapse into a single reconciliation call.
func WithCoalesceDelay(d time.Duration) ServerOption {
	return func(c *ServerConfig) {
		if d >= 0 {
			c.CoalesceDelay = d
		}
	}
}

// WithReconcileTimeout overrides the per-hint upstream reconciliation deadline.
func WithReconcileTimeout(d time.Duration) ServerOption {
	return func(c *ServerConfig) {
		if d > 0 {
			c.ReconcileTimeout = d
		}
	}
}

// WithTimeouts overrides HTTP server read/write/idle timeouts.
func WithTimeouts(readHeader, read, write, idle time.Duration) ServerOption {
	return func(c *ServerConfig) {
		if readHeader > 0 {
			c.ReadHeaderTimeout = readHeader
		}
		if read > 0 {
			c.ReadTimeout = read
		}
		if write > 0 {
			c.WriteTimeout = write
		}
		if idle > 0 {
			c.IdleTimeout = idle
		}
	}
}

// WithCounterWriter sets the snapshot.Writer receiving bounded webhook counters.
func WithCounterWriter(w snapshot.Writer) ServerOption {
	return func(c *ServerConfig) {
		if w != nil {
			c.Writer = w
		}
	}
}

// WithCatalogue sets the telemetry catalogue used to validate emitted counters.
func WithCatalogue(cat *telemetry.Catalogue) ServerOption {
	return func(c *ServerConfig) {
		if cat != nil {
			c.Catalogue = cat
		}
	}
}

// WithClock overrides the clock used for TTL expiry and observation timestamps.
func WithClock(clock func() time.Time) ServerOption {
	return func(c *ServerConfig) {
		if clock != nil {
			c.Clock = clock
		}
	}
}

// WithLogger overrides the structured logger used for sanitized operational logs.
func WithLogger(logger *slog.Logger) ServerOption {
	return func(c *ServerConfig) {
		if logger != nil {
			c.Logger = logger
		}
	}
}

// WithOrgIDResolver provides an optional callback resolving an organisation's
// immutable HCP ID at runtime (for example from cached inventory).
func WithOrgIDResolver(fn func(org string) string) ServerOption {
	return func(c *ServerConfig) {
		if fn != nil {
			c.OrgIDResolver = fn
		}
	}
}

// NotificationEntry holds strictly allowlisted fields extracted from one entry
// in an HCP Terraform webhook payload's notifications array.
type NotificationEntry struct {
	Trigger      string
	RunStatus    string
	RunUpdatedAt time.Time
}

// ParsedNotification holds strictly allowlisted metadata extracted from a
// signature-verified HCP Terraform notification payload. Free-text messages,
// URLs, actor fields, and arbitrary JSON properties are discarded.
type ParsedNotification struct {
	PayloadVersion   int
	RunID            string
	WorkspaceID      string
	OrganizationName string
	AssessmentID     string
	Notifications    []NotificationEntry
	IsVerification   bool
}

// Hint represents a validated, coalesced advisory polling hint dispatched
// asynchronously to reconcile authoritative state from HCP Terraform.
type Hint struct {
	SourceID       string
	Organization   string
	OrganizationID string
	Kind           HintKind
	RunID          string
	WorkspaceID    string
	AssessmentID   string
	Trigger        string
	RunStatus      string
	SourceTime     time.Time
	ReceivedAt     time.Time
}

// Reconciler executes bounded upstream reconciliation in response to a verified
// webhook hint. Implementations must respect the shared HCP API rate budget and
// must never advance polling high-water marks based on untrusted hint claims.
type Reconciler interface {
	ReconcileHint(ctx context.Context, hint Hint) error
}

// ReconcilerFunc adapts a function to the Reconciler interface.
type ReconcilerFunc func(ctx context.Context, hint Hint) error

// ReconcileHint invokes f(ctx, hint).
func (f ReconcilerFunc) ReconcileHint(ctx context.Context, hint Hint) error {
	return f(ctx, hint)
}

// Stats reports safe, redacted runtime sizing for the webhook server.
type Stats struct {
	Running         bool
	QueueDepth      int
	InFlight        int
	ReplayEntries   int
	TrackedEntities int
}

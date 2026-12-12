package promexporter

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
)

const (
	defaultReadHeaderTimeout = 5 * time.Second
	defaultReadTimeout       = 10 * time.Second
	defaultWriteTimeout      = 30 * time.Second
	defaultIdleTimeout       = 60 * time.Second
)

type serverOptions struct {
	collectorOpts     []CollectorOption
	registry          *prometheus.Registry
	errorLog          promhttp.Logger
	readHeaderTimeout time.Duration
	readTimeout       time.Duration
	writeTimeout      time.Duration
	idleTimeout       time.Duration
}

// ServerOption configures a Prometheus HTTP scrape Server.
type ServerOption func(*serverOptions)

// WithServerResource overrides the OpenTelemetry resource identity reported on
// hcp2otel_target_info.
func WithServerResource(res telemetry.Resource) ServerOption {
	return func(o *serverOptions) {
		o.collectorOpts = append(o.collectorOpts, WithResource(res))
	}
}

// WithServerTargetInfo controls whether hcp2otel_target_info is emitted.
func WithServerTargetInfo(enabled bool) ServerOption {
	return func(o *serverOptions) {
		o.collectorOpts = append(o.collectorOpts, WithTargetInfo(enabled))
	}
}

// WithRegistry supplies a custom isolated prometheus.Registry instead of
// creating a fresh one. Callers must not pass prometheus.DefaultRegisterer.
func WithRegistry(reg *prometheus.Registry) ServerOption {
	return func(o *serverOptions) {
		o.registry = reg
	}
}

// WithErrorLog sets an optional logger for promhttp scrape handling errors.
func WithErrorLog(logger promhttp.Logger) ServerOption {
	return func(o *serverOptions) {
		o.errorLog = logger
	}
}

// WithReadHeaderTimeout overrides the HTTP server ReadHeaderTimeout.
func WithReadHeaderTimeout(d time.Duration) ServerOption {
	return func(o *serverOptions) {
		o.readHeaderTimeout = d
	}
}

// WithReadTimeout overrides the HTTP server ReadTimeout.
func WithReadTimeout(d time.Duration) ServerOption {
	return func(o *serverOptions) {
		o.readTimeout = d
	}
}

// WithWriteTimeout overrides the HTTP server WriteTimeout.
func WithWriteTimeout(d time.Duration) ServerOption {
	return func(o *serverOptions) {
		o.writeTimeout = d
	}
}

// WithIdleTimeout overrides the HTTP server IdleTimeout.
func WithIdleTimeout(d time.Duration) ServerOption {
	return func(o *serverOptions) {
		o.idleTimeout = d
	}
}

// Server is a dedicated, isolated HTTP listener serving Prometheus scrapes
// directly from a snapshot.Reader without triggering upstream calls.
type Server struct {
	path       string
	collector  *Collector
	registry   *prometheus.Registry
	handler    http.Handler
	listener   net.Listener
	httpServer *http.Server

	mu      sync.Mutex
	serving bool
	closed  bool
}

// NewServer validates cfg and the snapshot reader's telemetry catalogue,
// registers the Collector into an isolated registry, binds the configured TCP
// listener, and returns a Server ready to Serve.
func NewServer(cfg config.PrometheusConfig, reader snapshot.Reader, opts ...ServerOption) (*Server, error) {
	if !cfg.Enabled {
		return nil, ErrDisabled
	}

	listen := strings.TrimSpace(cfg.Listen)
	if listen == "" {
		listen = config.DefaultPrometheusListen
	}
	host, port, err := net.SplitHostPort(listen)
	if err != nil || host == "" || port == "" {
		return nil, fmt.Errorf("%w: invalid listen address %q", ErrInvalidConfig, listen)
	}

	path := cfg.Path
	if path == "" {
		path = config.DefaultPrometheusPath
	}
	if !strings.HasPrefix(path, "/") || strings.ContainsAny(path, " \t\r\n?#") {
		return nil, fmt.Errorf("%w: invalid metrics path %q", ErrInvalidConfig, path)
	}

	so := serverOptions{
		readHeaderTimeout: defaultReadHeaderTimeout,
		readTimeout:       defaultReadTimeout,
		writeTimeout:      defaultWriteTimeout,
		idleTimeout:       defaultIdleTimeout,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&so)
		}
	}
	if so.readHeaderTimeout <= 0 || so.readTimeout <= 0 || so.writeTimeout <= 0 || so.idleTimeout <= 0 {
		return nil, fmt.Errorf("%w: server timeouts must be positive", ErrInvalidConfig)
	}

	collector, err := NewCollector(reader, so.collectorOpts...)
	if err != nil {
		return nil, err
	}

	reg := so.registry
	if reg == nil {
		reg, err = NewRegistry(collector)
		if err != nil {
			return nil, err
		}
	} else if err := reg.Register(collector); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrCollision, err)
	}

	promHandler := promhttp.HandlerFor(reg, promhttp.HandlerOpts{
		ErrorLog:      so.errorLog,
		ErrorHandling: promhttp.HTTPErrorOnError,
	})
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != path {
			http.NotFound(w, r)
			return
		}
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		promHandler.ServeHTTP(w, r)
	})

	ln, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", listen)
	if err != nil {
		return nil, fmt.Errorf("listen prometheus on %q: %w", listen, err)
	}

	httpSrv := &http.Server{
		Addr:              ln.Addr().String(),
		Handler:           handler,
		ReadHeaderTimeout: so.readHeaderTimeout,
		ReadTimeout:       so.readTimeout,
		WriteTimeout:      so.writeTimeout,
		IdleTimeout:       so.idleTimeout,
	}

	return &Server{
		path:       path,
		collector:  collector,
		registry:   reg,
		handler:    handler,
		listener:   ln,
		httpServer: httpSrv,
	}, nil
}

// Addr returns the bound listener network address (useful when Listen uses :0).
func (s *Server) Addr() net.Addr {
	return s.listener.Addr()
}

// Path returns the configured HTTP scrape path (default /metrics).
func (s *Server) Path() string {
	return s.path
}

// URL returns the full HTTP scrape URL for the bound listener.
func (s *Server) URL() string {
	return "http://" + s.listener.Addr().String() + s.path
}

// Handler returns the HTTP handler serving scrapes and method/path checks.
func (s *Server) Handler() http.Handler {
	return s.handler
}

// Registry returns the dedicated Prometheus registry backing this server.
func (s *Server) Registry() *prometheus.Registry {
	return s.registry
}

// Collector returns the snapshot-backed Prometheus collector.
func (s *Server) Collector() *Collector {
	return s.collector
}

// Serve accepts and serves Prometheus scrape requests until Shutdown is called.
// It returns nil when shut down cleanly.
func (s *Server) Serve() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.serving = true
	s.mu.Unlock()

	err := s.httpServer.Serve(s.listener)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// Shutdown gracefully drains active scrape connections and closes the listener.
func (s *Server) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	wasClosed := s.closed
	wasServing := s.serving
	s.closed = true
	s.mu.Unlock()

	if wasClosed {
		return nil
	}
	if !wasServing {
		// http.Server.Shutdown only closes listeners registered by Serve().
		err := s.listener.Close()
		if err != nil && !errors.Is(err, net.ErrClosed) {
			return err
		}
		return s.httpServer.Shutdown(ctx)
	}
	return s.httpServer.Shutdown(ctx)
}

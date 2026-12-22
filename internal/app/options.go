package app

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"github.com/rknightion/hcp2otel/internal/checkpoint"
	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/otlp"
	"github.com/rknightion/hcp2otel/internal/promexporter"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/assessments"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
	"github.com/rknightion/hcp2otel/internal/terraform/runs"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

const (
	defaultVersion              = "dev"
	defaultMaxOTLPMetricsPeriod = 15 * time.Second
	defaultMinOTLPMetricsPeriod = 100 * time.Millisecond
	defaultMaxOutboxDrainPeriod = 2 * time.Second
	defaultMinOutboxDrainPeriod = 100 * time.Millisecond
	defaultMaxStateSavePeriod   = 30 * time.Second
	defaultMinStateSavePeriod   = 250 * time.Millisecond
)

// DefaultShutdownTimeout bounds graceful shutdown unless WithShutdownTimeout
// sets another value.
const DefaultShutdownTimeout = 15 * time.Second

// CollectorDependencies exposes the shared composed dependencies of a Service
// to pluggable collector factories (such as run detail, policy, cost, or future
// product collectors) and webhook ingress hooks.
type CollectorDependencies struct {
	Config      config.Config
	Catalogue   *telemetry.Catalogue
	Snapshot    *snapshot.Store
	Checkpoints *checkpoint.Store
	Inventory   inventory.Provider
	Runs        *runs.Collector
	Assessments *assessments.Collector
	OTLP        *otlp.Pipeline
	Scheduler   *scheduler.Scheduler
	Budget      *scheduler.Budget
	OrgClients  map[string]*transport.OrgClients
	Clock       scheduler.Clock
}

// ExtraCollectorFunc constructs additional scheduler jobs to register on the
// service's scheduler before Start.
type ExtraCollectorFunc func(deps CollectorDependencies) ([]scheduler.Job, error)

// WebhookHook integrates webhook ingress lifecycle management (Start/Shutdown)
// with Service without coupling internal/app to webhook payload parsing.
type WebhookHook interface {
	Start(ctx context.Context, deps CollectorDependencies) error
	Shutdown(ctx context.Context) error
}

// OptionalCollectors enables opt-in Terraform collectors programmatically for
// all configured organisations (in addition to per-organisation YAML flags in
// OrganizationCollectorsConfig).
type OptionalCollectors struct {
	Stacks                bool
	StacksInterval        time.Duration
	Registry              bool
	RegistryInterval      time.Duration
	Governance            bool
	GovernanceInterval    time.Duration
	State                 bool
	StateInterval         time.Duration
	Subscriptions         bool
	SubscriptionsInterval time.Duration
	VCS                   bool
	VCSInterval           time.Duration
}

// ListenerAddresses reports the bound network addresses of active HTTP listeners.
type ListenerAddresses struct {
	Admin      string `json:"admin,omitempty"`
	Prometheus string `json:"prometheus,omitempty"`
}

// PartitionSummary is a safe, redacted status view of one snapshot partition.
type PartitionSummary struct {
	Product          string            `json:"product"`
	Host             string            `json:"host"`
	OrganizationID   string            `json:"organization_id,omitempty"`
	Collector        string            `json:"collector"`
	Scope            telemetry.Scope   `json:"scope"`
	Coverage         snapshot.Coverage `json:"coverage"`
	ReportedCoverage snapshot.Coverage `json:"reported_coverage"`
	HasSuccess       bool              `json:"has_success"`
	LastSuccessAt    time.Time         `json:"last_success_at,omitempty"`
	LastAttemptAt    time.Time         `json:"last_attempt_at,omitempty"`
	AgeSeconds       float64           `json:"age_seconds"`
	Expired          bool              `json:"expired"`
	Generation       uint64            `json:"generation"`
	ObservationCount int               `json:"observation_count"`
}

// ServiceStatus is an immutable, redacted operational status snapshot suitable
// for readiness probes and private admin status endpoints.
type ServiceStatus struct {
	Version           string                   `json:"version"`
	InstanceID        string                   `json:"instance_id"`
	ExportMode        promexporter.ExportMode  `json:"export_mode"`
	Ready             bool                     `json:"ready"`
	ReadyReason       string                   `json:"ready_reason,omitempty"`
	Degraded          bool                     `json:"degraded"`
	StartedAt         time.Time                `json:"started_at,omitempty"`
	Listeners         ListenerAddresses        `json:"listeners"`
	Organizations     []string                 `json:"organizations"`
	Partitions        []PartitionSummary       `json:"partitions"`
	Scheduler         scheduler.SchedulerStats `json:"scheduler"`
	CheckpointOutbox  int64                    `json:"checkpoint_outbox_bytes"`
	CheckpointStreams int                      `json:"checkpoint_streams"`
}

type serviceOptions struct {
	version             string
	instanceID          string
	clock               scheduler.Clock
	logger              *slog.Logger
	otlpMetricsInterval time.Duration
	outboxDrainInterval time.Duration
	stateSaveInterval   time.Duration
	shutdownTimeout     time.Duration
	initialJitter       time.Duration
	hasInitialJitter    bool
	transportRetry      *transport.RetryPolicy
	otlpOpts            []otlp.Option
	extraInstruments    []telemetry.Instrument
	optionalCollectors  OptionalCollectors
	adminHandler        http.Handler
	extraCollectors     []ExtraCollectorFunc
	runObservers        []runs.ChangeObserver
	webhookHooks        []WebhookHook
	adminListenOverride string
	promListenOverride  string
}

// Option customizes a Service constructed by New.
type Option func(*serviceOptions)

// WithVersion sets the service build version attached to telemetry.Resource and
// HTTP User-Agent headers.
func WithVersion(version string) Option {
	return func(o *serviceOptions) {
		if version != "" {
			o.version = version
		}
	}
}

// WithInstanceID sets an explicit service.instance.id on telemetry.Resource.
// When omitted, New generates a unique synthetic instance identifier.
func WithInstanceID(id string) Option {
	return func(o *serviceOptions) {
		if id != "" {
			o.instanceID = id
		}
	}
}

// WithClock overrides the clock used across checkpoint storage, snapshot store,
// scheduler, rolling rate budget, OTLP exporters, and collectors.
func WithClock(clk scheduler.Clock) Option {
	return func(o *serviceOptions) {
		if clk != nil {
			o.clock = clk
		}
	}
}

// WithLogger sets the structured logger used for lifecycle diagnostics.
func WithLogger(logger *slog.Logger) Option {
	return func(o *serviceOptions) {
		if logger != nil {
			o.logger = logger
		}
	}
}

// WithOTLPMetricsInterval overrides the periodic OTLP snapshot push interval.
func WithOTLPMetricsInterval(d time.Duration) Option {
	return func(o *serviceOptions) {
		if d > 0 {
			o.otlpMetricsInterval = d
		}
	}
}

// WithOutboxDrainInterval overrides how often the durable log outbox is polled
// for pending run transition and audit events.
func WithOutboxDrainInterval(d time.Duration) Option {
	return func(o *serviceOptions) {
		if d > 0 {
			o.outboxDrainInterval = d
		}
	}
}

// WithStatePersistInterval overrides how often snapshot cumulative state is
// persisted into checkpoint.Store during steady-state operation.
func WithStatePersistInterval(d time.Duration) Option {
	return func(o *serviceOptions) {
		if d > 0 {
			o.stateSaveInterval = d
		}
	}
}

// WithShutdownTimeout sets the fallback shutdown deadline when Shutdown is
// called with a context that has no deadline.
func WithShutdownTimeout(d time.Duration) Option {
	return func(o *serviceOptions) {
		if d > 0 {
			o.shutdownTimeout = d
		}
	}
}

// WithSchedulerInitialJitter overrides initial job startup jitter (pass
// scheduler.NoJitter to dispatch immediately in deterministic tests).
func WithSchedulerInitialJitter(d time.Duration) Option {
	return func(o *serviceOptions) {
		o.initialJitter = d
		o.hasInitialJitter = true
	}
}

// WithTransportRetry overrides the Terraform transport retry policy.
func WithTransportRetry(policy transport.RetryPolicy) Option {
	return func(o *serviceOptions) {
		cp := policy
		o.transportRetry = &cp
	}
}

// WithOTLPOptions appends additional options passed to otlp.NewPipeline.
func WithOTLPOptions(opts ...otlp.Option) Option {
	return func(o *serviceOptions) {
		o.otlpOpts = append(o.otlpOpts, opts...)
	}
}

// WithExtraInstruments registers additional validated metric instruments into
// the service's telemetry catalogue before constructing the snapshot store.
func WithExtraInstruments(insts ...telemetry.Instrument) Option {
	return func(o *serviceOptions) {
		o.extraInstruments = append(o.extraInstruments, insts...)
	}
}

// WithOptionalCollectors enables opt-in Terraform collectors (stacks, registry,
// governance, state metadata).
func WithOptionalCollectors(opt OptionalCollectors) Option {
	return func(o *serviceOptions) {
		o.optionalCollectors = opt
	}
}

// WithAdminHandler replaces the default admin HTTP handler (/healthz, /readyz,
// /status) served on the admin listener so dedicated admin packages (#22) can
// mount custom diagnostics while reusing Service.HealthzHandler,
// Service.ReadyzHandler, and Service.Status.
func WithAdminHandler(handler http.Handler) Option {
	return func(o *serviceOptions) {
		o.adminHandler = handler
	}
}

// WithExtraCollectors registers pluggable collector factories invoked during
// New to add scheduler jobs with access to shared service dependencies.
func WithExtraCollectors(fns ...ExtraCollectorFunc) Option {
	return func(o *serviceOptions) {
		for _, fn := range fns {
			if fn != nil {
				o.extraCollectors = append(o.extraCollectors, fn)
			}
		}
	}
}

// WithRunObservers registers runs.ChangeObserver listeners on the runs
// collector (used by detail, policy, task, and cost collectors).
func WithRunObservers(observers ...runs.ChangeObserver) Option {
	return func(o *serviceOptions) {
		for _, obs := range observers {
			if obs != nil {
				o.runObservers = append(o.runObservers, obs)
			}
		}
	}
}

// WithWebhookHooks registers webhook ingress lifecycle hooks started after the
// scheduler is wired and shut down before worker draining.
func WithWebhookHooks(hooks ...WebhookHook) Option {
	return func(o *serviceOptions) {
		for _, h := range hooks {
			if h != nil {
				o.webhookHooks = append(o.webhookHooks, h)
			}
		}
	}
}

// WithAdminListen overrides the bound TCP address of the admin listener (for
// example "127.0.0.1:0" in tests or offline demos) after config validation.
func WithAdminListen(addr string) Option {
	return func(o *serviceOptions) {
		o.adminListenOverride = addr
	}
}

// WithPrometheusListen overrides the bound TCP address of the Prometheus
// listener (for example "127.0.0.1:0" in tests or offline demos) after config
// validation.
func WithPrometheusListen(addr string) Option {
	return func(o *serviceOptions) {
		o.promListenOverride = addr
	}
}
